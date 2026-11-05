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

1. Run `python -m pipelines.surge_stream --checkpoint data/streaming/surge_ckpt_ft --parquet-dir data/streaming/surge_out_ft`
2. After ≥3 batches, kill the driver (`kill -9`)
3. Restart with the **same** checkpoint dir
4. Verify:
   - no missing `window_start` gaps for districts that had traffic
   - no duplicated `(district, window_start)` after consolidate (dedupe check)
5. Timeline → `results/fault_tolerance_log.csv`

## Status

| Experiment | Status |
|------------|--------|
| Executor kill during hub BF | **PENDING** — not run yet |
| Streaming checkpoint restart | Correctness **verified** (`experiments.streaming_e2e_check --mode restart`, `results/streaming_e2e_check.csv`); recovery timing not measured yet |

Template CSV header:

```
timestamp_utc,experiment,fault_action,clean_wall_s,fault_wall_s,penalty_s,result_ok,notes
```
