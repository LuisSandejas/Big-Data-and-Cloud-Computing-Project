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

## Tear-down checklist

- [ ] EMR terminate
- [ ] EC2 Kafka stop/terminate
- [ ] Cancel spot requests
- [ ] Confirm billing console ≈ expected
