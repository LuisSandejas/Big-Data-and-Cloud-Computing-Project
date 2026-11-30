"""frontier_v2 batch Bellman-Ford on a YARN cluster (EMR). Does not change the local benchmark."""

import argparse
import csv
import gc
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import networkx as nx
import pandas as pd
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipelines.bf_spark import bellman_ford_batch, edges_from_parquet  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--batch-size", type=int, required=True)
ap.add_argument("--partitions", type=int, default=4)
ap.add_argument("--hdfs-edges", default="data/graph/edges.parquet")
ap.add_argument("--out", default="results/bf_cluster_benchmark.csv")
args = ap.parse_args()

# Same source pool as the local runs; first N sources.
sources = []
for line in open("results/bf_batch_source_pool.txt"):
    tok = line.strip().split(",")[0]
    if tok.lstrip("-").isdigit():
        sources.append(int(tok))
sources = sources[: args.batch_size]
assert len(sources) == args.batch_size, "not enough sources in pool"

# NetworkX baseline on the primary node.
df = pd.read_parquet("data/graph/edges.parquet")
wcol = "live_travel_time" if "live_travel_time" in df.columns else "travel_time"
G = nx.DiGraph()
G.add_weighted_edges_from(zip(df["u"], df["v"], df[wcol]), weight="travel_time")
t0 = time.perf_counter()
nx_reached = sum(
    len(nx.single_source_dijkstra_path_length(G, s, weight="travel_time")) for s in sources
)
nx_seconds = time.perf_counter() - t0
del G, df
gc.collect()

spark = (
    SparkSession.builder.appName(f"bf-cluster-b{args.batch_size}")
    .config("spark.sql.shuffle.partitions", str(args.partitions))
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(f"/tmp/ckpt-bf-cluster-{uuid.uuid4().hex}")  # HDFS on EMR


def hosts():
    try:
        infos = spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()
        return sorted({i.host() for i in infos})
    except Exception as e:
        return [f"unknown: {e}"]


try:
    edges = edges_from_parquet(spark, args.hdfs_edges).cache()
    edges.count()
    print("hosts before run (incl. driver):", hosts(), flush=True)
    t0 = time.perf_counter()
    dist_df, stats = bellman_ford_batch(spark, edges, sources, mode="frontier_v2", converge_every=5)
    n_rows = dist_df.count()
    wall = time.perf_counter() - t0
    h = hosts()
    row = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "mode": "frontier_v2",
        "platform": "emr_yarn",
        "executors": int(spark.conf.get("spark.executor.instances", "0")),
        "executor_cores": int(spark.conf.get("spark.executor.cores", "0")),
        "batch_size": args.batch_size,
        "shuffle_partitions": args.partitions,
        "rounds": int(stats["rounds"]),
        "total_seconds": round(wall, 3),
        "seconds_per_source": round(wall / args.batch_size, 3),
        "networkx_seconds": round(nx_seconds, 3),
        "spark_dist_rows": n_rows,
        "networkx_reached": nx_reached,
        "hosts": ";".join(h),
    }
    print(f"bench {row}", flush=True)
    out = Path(args.out)
    new = not out.exists()
    with out.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
finally:
    spark.stop()
