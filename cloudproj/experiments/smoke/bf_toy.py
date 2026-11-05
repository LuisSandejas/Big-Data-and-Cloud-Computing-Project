"""Frontier-only Bellman-Ford toy + optional real-graph check vs NetworkX."""

from __future__ import annotations

import os
import pathlib
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def run_toy(spark: SparkSession) -> int:
    """Frontier BF on a 4-node toy graph; returns the number of rounds."""
    edges = spark.createDataFrame(
        [(1, 2, 4.0), (1, 3, 1.0), (3, 2, 2.0), (2, 4, 1.0), (3, 4, 5.0)],
        ["src", "dst", "w"],
    )
    source = 1
    dist = spark.createDataFrame([(source, 0.0)], ["v", "d"])
    frontier = dist
    rounds = 0

    for i in range(1000):
        rounds = i
        cand = (
            frontier.join(edges, frontier.v == edges.src)
            .select(F.col("dst").alias("v"), (F.col("d") + F.col("w")).alias("d"))
            .groupBy("v")
            .agg(F.min("d").alias("d"))
        )
        improved = (
            cand.join(dist.withColumnRenamed("d", "old"), "v", "left")
            .where(F.col("old").isNull() | (F.col("d") < F.col("old")))
            .select("v", "d")
            .cache()
        )
        if improved.count() == 0:
            break
        dist = dist.join(improved.withColumnRenamed("d", "nd"), "v", "full").select(
            "v", F.least("d", "nd").alias("d")
        )
        frontier = improved
        if i % 10 == 9:
            dist = dist.checkpoint()

    print(rounds, "rounds")
    dist.orderBy("v").show()
    rows = {int(r["v"]): float(r["d"]) for r in dist.collect()}
    expected = {1: 0.0, 2: 3.0, 3: 1.0, 4: 4.0}
    assert rows == expected, f"toy mismatch: {rows} != {expected}"
    print("TOY_OK", rows)
    return rounds


def run_real_sample(spark: SparkSession) -> None:
    """BF vs NetworkX on a small sample of the real graph (skips if absent)."""
    path = pathlib.Path("data/graph/edges.parquet")
    if not path.exists():
        print("skip real-graph check: missing", path)
        return

    import networkx as nx
    import pandas as pd

    pdf = pd.read_parquet(path)
    # small connected sample: take edges among first 400 unique nodes
    nodes = sorted(set(pdf["u"]).union(pdf["v"]))[:400]
    node_set = set(nodes)
    sub = pdf[pdf["u"].isin(node_set) & pdf["v"].isin(node_set)].copy()
    if sub.empty:
        print("skip real-graph: empty subgraph")
        return

    edges = spark.createDataFrame(
        sub.rename(columns={"u": "src", "v": "dst", "travel_time": "w"})[["src", "dst", "w"]]
    )
    source = int(nodes[0])
    dist = spark.createDataFrame([(source, 0.0)], ["v", "d"])
    frontier = dist
    for i in range(2000):
        cand = (
            frontier.join(edges, frontier.v == edges.src)
            .select(F.col("dst").alias("v"), (F.col("d") + F.col("w")).alias("d"))
            .groupBy("v")
            .agg(F.min("d").alias("d"))
        )
        improved = (
            cand.join(dist.withColumnRenamed("d", "old"), "v", "left")
            .where(F.col("old").isNull() | (F.col("d") < F.col("old")))
            .select("v", "d")
            .cache()
        )
        if improved.count() == 0:
            print("real BF converged in", i, "rounds")
            break
        dist = dist.join(improved.withColumnRenamed("d", "nd"), "v", "full").select(
            "v", F.least("d", "nd").alias("d")
        )
        frontier = improved
        if i % 10 == 9:
            dist = dist.checkpoint()

    spark_dist = {int(r["v"]): float(r["d"]) for r in dist.collect()}

    G = nx.DiGraph()
    for row in sub.itertuples(index=False):
        G.add_edge(int(row.u), int(row.v), travel_time=float(row.travel_time))
    targets = [n for n in list(spark_dist)[:8] if n != source and nx.has_path(G, source, n)]
    ok = 0
    for t in targets:
        nx_d = nx.shortest_path_length(G, source, t, weight="travel_time")
        sp = spark_dist[t]
        if abs(nx_d - sp) < 1e-6:
            ok += 1
        print(f"compare src={source} dst={t}: spark={sp:.6f} nx={nx_d:.6f}")
    print(f"REAL_CHECK matched {ok}/{len(targets)}")


def main() -> None:
    """CLI entry point: ``python -m experiments.smoke.bf_toy`` (see module docstring)."""
    # Spark workers must use this interpreter, not whatever python3 is on PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("bf-toy")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setCheckpointDir("/tmp/ckpt")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_toy(spark)
        if "--real" in sys.argv:
            run_real_sample(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
