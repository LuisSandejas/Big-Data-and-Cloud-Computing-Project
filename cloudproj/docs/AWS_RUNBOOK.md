# AWS runbook (EMR / EC2)

**Do not create cloud resources without explicit confirmation.**  
Always tag resources and terminate clusters after each run. Log cost per run.

## Budget

| Item | Cap (suggest) | Notes |
|------|---------------|-------|
| EMR cluster hours | ≤ 8 h / week | spot workers preferred |
| EC2 Kafka | ≤ 1× m5.large | terminate after demo |
| S3 storage | ≤ 20 GB | graph + matrices + logs |
| Hard stop | ask before spend > USD 25 | |

Tag every resource: `Project=COMP4651`, `Owner=<your_login>`, `Experiment=<name>`.

## Cluster shapes (scaling)

| Workers | Instance | Role |
|---------|----------|------|
| 1 | m5.xlarge | baseline |
| 2 / 4 / 8 | m5.xlarge workers + 1 master | strong scaling |

HDFS for `edges.parquet`, `hub_matrix*.parquet`. Kafka on a separate EC2 (not EMR master).

## Scripts (local stubs — fill account IDs after confirm)

```bash
# After confirmation only:
# ./scripts/aws_emr_create.sh --workers 2 --confirm YES
# ./scripts/aws_emr_submit_bf.sh --batch 10   # not written yet
# ./scripts/aws_emr_terminate.sh --confirm YES
```

See `scripts/aws_*.sh` for templates. They refuse to run unless `--confirm YES`.

## Workloads to record

1. Batch BF `frontier_v2` batch sizes 10 / 100 / 1000 (if feasible)
2. Hub-matrix refresh on `edges_live` (chunked Spark)
3. Streaming surge job (Kafka → Structured Streaming)
4. Small S3 vs HDFS read-time comparison for edges parquet

## Metrics → `results/aws_runs.csv`

Columns: `timestamp_utc, workers, batch_size, runtime_s, speedup, efficiency, shuffle_bytes, cost_usd, notes`

Speedup = T₁ / Tₙ ; efficiency = speedup / n.

## Runs done so far

### EMR: 2 executors x 2 cores (`results/bf_cluster_benchmark.csv`)

What the CSV records (2 rows, 2026-11-24): `frontier_v2` batch Bellman-Ford,
`platform=emr_yarn`, 2 executors x 2 cores, 4 shuffle partitions, batch 1 and
batch 10; rounds, total and per-source seconds, the NetworkX time for the same
sources, and `spark_dist_rows == networkx_reached` (95,939 nodes reached per
source). `hosts` lists three EC2 internal hostnames.

**TODO (Lexie): missing, needed before this run can be reproduced or quoted
with its setup.** No script in the repo produced the CSV, and
`scripts/aws_emr_create.sh` / `aws_emr_terminate.sh` are still templates.

- [ ] EMR release label and region
- [ ] Instance types and counts (primary node, core/task nodes); which of the
      three `hosts` is the primary
- [ ] Exact `spark-submit` command (or EMR step definition), including
      `--num-executors`, `--executor-cores`, `--executor-memory`,
      `--driver-memory` and any `--conf`
- [ ] The script or notebook that wrote `bf_cluster_benchmark.csv` (commit it
      under `experiments/` or `scripts/`)
- [ ] Where the input came from (S3 path or HDFS) and which `edges.parquet`
      (graph size, ideally the repo commit used)
- [ ] Source node ids or the seed used to pick them, so the batch matches the
      local runs
- [ ] Cluster wall time (start to terminate) and the cost from the billing
      console, if available; otherwise state that cost was not recorded
- [ ] Confirmation that the cluster was terminated

This is one cluster size, so it is a single data point, not a scaling curve.

### EC2 t3.large: Spark local mode (`results/bf_batch_benchmark.csv`)

Four `frontier_v2` rows with `instance_type=t3.large` (1 and 2 local cores,
batch 1 and 10), recorded with run id, timestamp, commit and graph size.

**TODO (Lexie):** the README notes for these runs (2 vCPU / 7.6 GiB, a 3 GB
driver heap because a 4 GB heap was OOM-killed) are not in a results file;
add them to the run metadata or a `.meta.json`.

## Tear-down checklist

- [ ] EMR terminate
- [ ] EC2 Kafka stop/terminate
- [ ] Cancel spot requests
- [ ] Confirm billing console ≈ expected
