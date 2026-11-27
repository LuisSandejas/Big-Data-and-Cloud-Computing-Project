# Fault tolerance experiments

Run only after the Spark hub matrix (`make hub-matrix-spark`) works on this machine or EMR.

## 5a Hub-matrix executor kill

1. Start chunked Spark BF:  
   `source scripts/require_java17.sh && export SPARK_LOCAL_IP=127.0.0.1`  
   `.venv/bin/python -m pipelines.build_hub_matrix_spark --chunk-size 6`
2. Mid-run (after chunk 2 log line), kill one executor thread / worker:  
   - local: `kill -9 <executor_pid>` (from Spark UI / jps)  
   - EMR: stop one core instance briefly or `yarn application -kill` is too coarse — prefer killing a single executor via Spark UI
3. Record:
   - wall time with fault vs clean run (`results/hub_matrix_spark_*.meta.json`)
   - time penalty = T_fault − T_clean
   - final matrix vs NetworkX: max/mean abs diff must still match clean tolerance
4. Log row → `results/fault_tolerance_log.csv`

## 5b Streaming checkpoint restart

Automated by `experiments.streaming_recovery` (Kafka running, Java 17):

```
.venv/bin/python -m experiments.streaming_recovery --downtime 0 30 60
```

Each trial runs the simulator live, kills the stream and its Spark JVM with
SIGKILL after `--kill-after` seconds (default 60) while the simulator keeps
producing, waits the downtime, and restarts on the **same** checkpoint. A
control trial runs without a crash, and a mid-batch trial waits until a batch is
in flight before the kill, so Spark has to replay it. It records restart time, outage, backlog,
time back to normal latency, duplicate surge messages, and checks the output
against the offline scorer (no missing or extra `(district, window_start)`,
identical counts and surge). Rows → `results/streaming_recovery.csv`, summary
→ `results/fault_tolerance_log.csv`, timeline → `results/fault_recovery.csv`.
The four crash trials recorded on 2026-11-12 were added to the summary later,
from the rows already in `streaming_recovery.csv` (no rerun):
`experiments.streaming_recovery --fault-log-from-csv`. Their `penalty_s` is
the outage minus the control trial's normal gap between publishes (10.52 s);
the 0 s downtime trial comes out at -0.51 s, i.e. no measurable penalty.

## Status

| Experiment | Status |
|------------|--------|
| Executor kill during hub BF | **Run; job aborted, penalty not measurable** (`results/fault_tolerance_log.csv`): clean run on `local-cluster[4,1,1024]` 2,780.680 s, 3,805 rounds, 2,916 pairs, max difference vs NetworkX 0.0 s. Fault run: `kill -9` of executor 2 about 9 s after chunk 2/9 started; Spark logged the lost executor (exit 137), then `CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND` on `localCheckpoint`; the driver exited 1 at 473.5 s and wrote no matrix |
| Streaming checkpoint restart | Correctness **verified** (`experiments.streaming_e2e_check --mode restart`, `results/streaming_e2e_check.csv`); recovery timing **measured** (`experiments.streaming_recovery`, `results/streaming_recovery.csv`): restart 3.6-4.9 s, outage about downtime + 4 s + up to one trigger, output identical to offline in every trial, including a crash mid-batch |

### Why the executor kill aborted instead of recovering

The hub matrix runs `bellman_ford_batch` in chunks of 6 sources. For batches
under 100 sources, `pipelines/bf_spark.py` cuts the lineage with
`localCheckpoint(eager=True)`: once for the edge table and the start labels
(`_init_cut`) and on most rounds (`_lineage_cut`), with a Parquet reload only
on convergence-check rounds. A local checkpoint stores a single copy of each
block on the executor that computed it, not on reliable storage, and the
lineage behind it is discarded. When that executor dies, those blocks are gone
and Spark cannot recompute them, so the job fails instead of retrying the lost
tasks. Measuring a recovery penalty would need reliable cuts (the code already
uses `checkpoint(eager=True)` to the checkpoint directory for batches of 100+
sources; on EMR that directory would be on HDFS or S3), at the cost of slower
rounds. That was not run.

Template CSV header:

```
timestamp_utc,experiment,fault_action,clean_wall_s,fault_wall_s,penalty_s,result_ok,notes
```
