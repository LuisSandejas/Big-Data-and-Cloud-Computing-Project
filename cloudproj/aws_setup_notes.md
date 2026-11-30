# AWS setup

All AWS work ran in the AWS Academy Learner Lab (USD 50 budget), region us-east-1.

## EC2 (dashboard + local Spark benchmark)

| Item | Value |
|---|---|
| Instance type | `t3.large`: 2 vCPU, 8 GiB nominal, about 7.6 GiB visible to Ubuntu (`free -h`) |
| OS / runtime | Ubuntu 24.04, Python 3.12 venv (`make setup`), Java 17 |
| Used for | Streamlit dashboard (`app/dashboard.py`, port 8501) and `results/bf_batch_benchmark.csv` |
| Security group | SSH 22 and TCP 8501, source = My IP only |
| Spark mode | `local[1]` and `local[2]` |
| Driver heap | 4 GB for most cells; the 2-core, batch-10 cell used **3 GB** because the 4 GB run was OOM-killed on the 8 GiB instance |

## EMR (two-worker benchmark)

| Item | Value |
|---|---|
| Cluster name / ID | `lexie-bf-cluster`, `j-01800552UT896UE3JLGD` (benchmark run) |
| EMR release | `emr-spark-8.0.0` |
| Applications | Spark 4.0.2 (also installed by default: Livy 0.8.0, JupyterEnterpriseGateway 2.6.0) |
| OS | Amazon Linux 2023.12.20261109.0 |
| Nodes | 1 primary + 2 core + 0 task, all `m4.large` (2 vCPU, 8 GiB) |
| Zone / key / roles | us-east-1d, key pair `vockey`, `EMR_DefaultRole`, `EMR_EC2_DefaultRole` |
| Logs | S3 logging off |
| Script | `experiments/run_bf_cluster.py`: `bellman_ford_batch(..., mode="frontier_v2", converge_every=5)` |
| Input | Full HK graph from `data/graph/` (96,243 nodes, 176,150 edges), put on HDFS; sources from `results/bf_batch_source_pool.txt` |
| Seed | 4651 |
| Batch sizes | 1 and 10 sources (one run each) |
| Primary-node fixes | Stopped Livy, Jupyter Enterprise Gateway, YARN timeline server and MR history server; added 4 GB swap (driver was OOM-killed twice before this) |
| Output | `results/bf_cluster_benchmark.csv` |

spark-submit (run on the primary node, from `cloudproj/`):

```bash
spark-submit --master yarn --deploy-mode client \
  --num-executors 2 --executor-cores 2 --executor-memory 3g --driver-memory 1g \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.adaptive.enabled=false \
  --conf spark.pyspark.driver.python=/usr/bin/python3 \
  --conf spark.pyspark.python=/usr/bin/python3 \
  experiments/run_bf_cluster.py
```

## Cluster terminated (confirmed in EMR console)

| Cluster ID | Created (HKT) | Ran for | Status |
|---|---|---|---|
| `j-01379753TCSNDUH5MJIX` | 24 Nov 2026 21:16 | 1 h 19 min | Terminated (auto-terminate, idle) — first attempt / smoke test |
| `j-01800552UT896UE3JLGD` | 24 Nov 2026 22:39 | 3 h 5 min | Terminated (user request) 25 Nov 01:44 — benchmark run |

Auto-terminate after idle time (3 h) was on. Termination protection was off.

## Cost

Learner Lab budget used: **USD 16.9 before EMR → USD 21.1 now**, so about **USD 4.2** for the EMR work (both clusters). This is an upper bound: the lab meter also includes any EC2 use in the same period.
