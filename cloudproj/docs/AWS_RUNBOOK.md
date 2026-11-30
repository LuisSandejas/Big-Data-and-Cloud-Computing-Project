# AWS runbook (EMR / EC2)

> **Plan vs what ran.** The budget, cluster shapes, scripts and workload list
> below are the original plan, kept for reference. What actually ran on AWS
> (instances, EMR release, `spark-submit` command, cost, termination) is in
> [`../aws_setup_notes.md`](../aws_setup_notes.md); results are summarised
> under *Runs done so far* at the end of this file.

**Do not create cloud resources without explicit confirmation.**  
Always tag resources and terminate clusters after each run. Log cost per run.

## Budget (plan)

| Item | Cap (suggest) | Notes |
|------|---------------|-------|
| EMR cluster hours | ≤ 8 h / week | spot workers preferred |
| EC2 Kafka | ≤ 1× m5.large | terminate after demo |
| S3 storage | ≤ 20 GB | graph + matrices + logs |
| Hard stop | ask before spend > USD 25 | |

Tag every resource: `Project=COMP4651`, `Owner=<your_login>`, `Experiment=<name>`.

## Cluster shapes (plan; only the 2-worker `m4.large` cluster below was run)

| Workers | Instance | Role |
|---------|----------|------|
| 1 | m5.xlarge | baseline |
| 2 / 4 / 8 | m5.xlarge workers + 1 master | strong scaling |

HDFS for `edges.parquet`, `hub_matrix*.parquet`. Kafka on a separate EC2 (not EMR master).

## Scripts (templates, not used for the reported runs)

```bash
# After confirmation only:
# ./scripts/aws_emr_create.sh --workers 2 --confirm YES
# ./scripts/aws_emr_submit_bf.sh --batch 10   # not written yet
# ./scripts/aws_emr_terminate.sh --confirm YES
```

See `scripts/aws_*.sh` for templates. They refuse to run unless `--confirm YES`.

## Workloads to record (plan)

1. Batch BF `frontier_v2` batch sizes 10 / 100 / 1000 (if feasible)
2. Hub-matrix refresh on `edges_live` (chunked Spark)
3. Streaming surge job (Kafka → Structured Streaming)
4. Small S3 vs HDFS read-time comparison for edges parquet

## Metrics (plan; recorded instead in the per-experiment CSVs below)

Columns: `timestamp_utc, workers, batch_size, runtime_s, speedup, efficiency, shuffle_bytes, cost_usd, notes`

Speedup = T₁ / Tₙ ; efficiency = speedup / n.

## Runs done so far

### EMR: 2 executors x 2 cores (`results/bf_cluster_benchmark.csv`)

What the CSV records (2 rows, 2026-11-24): `frontier_v2` batch Bellman-Ford,
`platform=emr_yarn`, 2 executors x 2 cores, 4 shuffle partitions, batch 1 and
batch 10; rounds, total and per-source seconds, the NetworkX time for the same
sources, and `spark_dist_rows == networkx_reached` (95,939 nodes reached per
source). `hosts` lists three EC2 internal hostnames.

Setup, from `../aws_setup_notes.md`: `emr-spark-8.0.0` (Spark 4.0.2), us-east-1,
1 primary + 2 core `m4.large`; `experiments/run_bf_cluster.py` submitted with
`--num-executors 2 --executor-cores 2 --executor-memory 3g --driver-memory 1g`
(full command in the notes); graph from `data/graph/` put on HDFS; sources are
the first N of `results/bf_batch_source_pool.txt`, the seeded pool that
`experiments.run_bf_batch_eval` writes (seed 4651; the file is generated, not
in git), so the batch matches the local runs. Both clusters are recorded as
terminated; Learner Lab spend for the EMR work was about USD 4.2 (upper bound).

- [x] EMR release label and region
- [x] Instance types and counts
- [x] Exact `spark-submit` command
- [x] The script that wrote `bf_cluster_benchmark.csv` (`experiments/run_bf_cluster.py`)
- [x] Input location and graph size
- [x] Source nodes / seed
- [x] Cost
- [x] Termination
- [ ] Which of the three `hosts` is the primary (not recorded)

This is one cluster size, so it is a single data point, not a scaling curve.

### EC2 t3.large: Spark local mode (`results/bf_batch_benchmark.csv`)

Four `frontier_v2` rows with `instance_type=t3.large` (1 and 2 local cores,
batch 1 and 10), recorded with run id, timestamp, commit and graph size.

Instance details (2 vCPU, about 7.6 GiB visible; 4 GB driver heap, 3 GB for
the 2-core batch-10 cell because the 4 GB run was OOM-killed) are recorded in
`../aws_setup_notes.md`.

## Tear-down checklist

- [ ] EMR terminate
- [ ] EC2 Kafka stop/terminate
- [ ] Cancel spot requests
- [ ] Confirm billing console ≈ expected
