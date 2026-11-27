"""Correctness, benchmark, and nearest-k demo for the LEGACY bf_spark modes.

Benchmarks ``bellman_ford(mode="naive" | "frontier")`` and writes
``results/bf_benchmark.csv``. The rows in git are on the full Hong Kong graph
(96,243 nodes); the older Island+Kowloon rows are in
``results/archive/bf_benchmark_island_kowloon.csv``.
"""

from __future__ import annotations

import pathlib
import random
import time

import networkx as nx
import pandas as pd
from pyspark.sql import SparkSession

from pipelines.bf_spark import (
    bellman_ford,
    configure_small_local_spark,
    edges_from_parquet,
    nearest_k_to,
)
from pipelines.experiment_log import append_csv_row, run_metadata, spark_rest_metrics

EDGES_PATH = "data/graph/edges.parquet"
NODES_PATH = "data/graph/nodes.parquet"
RESULTS_CSV = pathlib.Path("results/bf_benchmark.csv")
RNG = random.Random(4651)


def load_networkx() -> nx.DiGraph:
    """Static-weight NetworkX digraph (parallel arcs collapsed to the minimum)."""
    pdf = pd.read_parquet(EDGES_PATH)
    G = nx.DiGraph()
    for row in pdf.itertuples(index=False):
        u, v, w = int(row.u), int(row.v), float(row.travel_time)
        if G.has_edge(u, v):
            G[u][v]["travel_time"] = min(G[u][v]["travel_time"], w)
        else:
            G.add_edge(u, v, travel_time=w)
    return G


def sample_connected_pairs(G: nx.DiGraph, n_pairs: int = 50) -> list[tuple[int, int]]:
    """Sample connected pairs, preferring few sources (fewer Spark BF runs)."""
    hubs = [n for n, d in G.out_degree() if d >= 3]
    RNG.shuffle(hubs)
    pairs: list[tuple[int, int]] = []
    for source in hubs:
        if len(pairs) >= n_pairs:
            break
        reachable = [
            t
            for t, dist in nx.single_source_dijkstra_path_length(
                G, source, weight="travel_time"
            ).items()
            if t != source
        ]
        if len(reachable) < 5:
            continue
        RNG.shuffle(reachable)
        take = min(10, len(reachable), n_pairs - len(pairs))
        for t in reachable[:take]:
            pairs.append((source, t))
    if len(pairs) < n_pairs:
        raise RuntimeError(f"Only found {len(pairs)} connected pairs")
    return pairs[:n_pairs]


def run_correctness(spark: SparkSession, G: nx.DiGraph) -> dict:
    """Compare legacy Spark frontier BF with NetworkX on 50 connected pairs."""
    pairs = sample_connected_pairs(G, 50)
    by_source: dict[int, list[int]] = {}
    for s, t in pairs:
        by_source.setdefault(s, []).append(t)

    edges = edges_from_parquet(spark, EDGES_PATH).cache()
    edges.count()

    matched = 0
    mismatched: list[tuple[int, int, float, float]] = []
    unreachable_spark: list[tuple[int, int]] = []

    for source, targets in by_source.items():
        dist_df, _stats = bellman_ford(
            spark, edges, sources=[source], mode="frontier", checkpoint_every=2
        )
        spark_map = {int(r["v"]): float(r["d"]) for r in dist_df.collect()}
        for t in targets:
            if t not in spark_map:
                unreachable_spark.append((source, t))
                continue
            nx_d = nx.shortest_path_length(G, source, t, weight="travel_time")
            sp = spark_map[t]
            if abs(sp - nx_d) <= 1e-6:
                matched += 1
            else:
                mismatched.append((source, t, sp, nx_d))

    assert not mismatched, f"mismatches: {mismatched[:5]}"
    # Pairs were NetworkX-connected; Spark should reach them all.
    assert not unreachable_spark, f"unreachable in Spark: {unreachable_spark[:5]}"

    return {
        "pairs": len(pairs),
        "unique_sources": len(by_source),
        "matched": matched,
        "mismatched": len(mismatched),
        "unreachable_spark": len(unreachable_spark),
    }


def run_benchmark(G: nx.DiGraph) -> list[dict]:
    """Time legacy naive/frontier BF on 5 sources at 1, 2 and 4 cores."""
    # Prefer sources with sizable out-component.
    candidates = [n for n, d in G.out_degree() if d >= 2]
    RNG.shuffle(candidates)
    sources = candidates[:5]
    if len(sources) < 5:
        sources = list(G.nodes())[:5]

    masters = [("local[1]", 1), ("local[2]", 2), ("local[4]", 4)]
    modes = ("naive", "frontier")
    rows: list[dict] = []

    for master, cores in masters:
        # Fresh JVM / session per core setting.
        spark = configure_small_local_spark(
            master=master,
            app_name=f"bf-bench-{cores}",
            checkpoint_dir=f"/tmp/ckpt-bf-bench-{cores}",
        )
        try:
            edges = edges_from_parquet(spark, EDGES_PATH).cache()
            edges.count()
            for mode in modes:
                for source in sources:
                    rest_before = spark_rest_metrics()
                    t0 = time.perf_counter()
                    _dist, stats = bellman_ford(
                        spark,
                        edges,
                        sources=[int(source)],
                        mode=mode,  # type: ignore[arg-type]
                        checkpoint_every=2,
                    )
                    # Force full materialisation beyond stats collection.
                    n_reached = _dist.count()
                    wall = time.perf_counter() - t0
                    rest_after = spark_rest_metrics()
                    for field in (
                        "stage_shuffle_read_bytes",
                        "stage_shuffle_write_bytes",
                    ):
                        if rest_after.get(field) is not None and rest_before.get(field) is not None:
                            rest_after[field] = max(
                                0, int(rest_after[field]) - int(rest_before[field])
                            )
                    rows.append(
                        {
                            **run_metadata(
                                workers=cores,
                                batch_size=1,
                                edges_path=EDGES_PATH,
                                seed=4651,
                            ),
                            "mode": mode,
                            "cores": cores,
                            "source": int(source),
                            "rounds": int(stats["rounds"]),
                            "total_seconds": round(wall, 6),
                            "shuffle_note": (
                                f"spark.sql.shuffle.partitions=8; "
                                f"AQE=on; reached={n_reached}; "
                                f"algo_total_seconds={stats['total_seconds']:.6f}"
                            ),
                            **rest_after,
                        }
                    )
                    print(
                        f"bench mode={mode} cores={cores} source={source} "
                        f"rounds={stats['rounds']} total_seconds={wall:.3f}",
                        flush=True,
                    )
        finally:
            spark.stop()
            # Allow JVM cleanup between masters.
            time.sleep(1.0)

    for row in rows:
        append_csv_row(RESULTS_CSV, row)
    return rows


def demo_nearest_k(spark: SparkSession, G: nx.DiGraph) -> list[tuple[int, float]]:
    """Demo ``nearest_k_to``: 5 nearest of 40 drivers to a busy pickup node."""
    # Pickup: high in-degree node; drivers: random reachable predecessors on reverse.
    in_deg = sorted(G.in_degree(), key=lambda x: x[1], reverse=True)
    pickup = int(in_deg[0][0])
    # Sample drivers that can reach pickup on the original digraph
    # (i.e. path driver → pickup), equivalently pickup reaches them on reverse.
    Grev = G.reverse(copy=False)
    reachable = list(nx.single_source_shortest_path_length(Grev, pickup, cutoff=12))
    reachable = [n for n in reachable if n != pickup]
    RNG.shuffle(reachable)
    drivers = reachable[:40]
    k = 5
    nearest = nearest_k_to(spark, pickup, drivers, k, edges_path=EDGES_PATH, mode="frontier")
    print(f"nearest_k_to pickup={pickup} k={k} drivers_pool={len(drivers)}")
    for rank, (node, sec) in enumerate(nearest, 1):
        print(f"  #{rank} driver={node} travel_time_s={sec:.6f}")
    return nearest


def print_summary(correct: dict, bench_rows: list[dict], nearest: list[tuple[int, float]]) -> None:
    """Print correctness, benchmark and nearest-k results."""
    print("\n========== SUMMARY ==========")
    print("Correctness (Spark frontier vs NetworkX, 50 connected pairs)")
    print(
        f"  pairs={correct['pairs']} unique_sources={correct['unique_sources']} "
        f"matched={correct['matched']} mismatched={correct['mismatched']} "
        f"unreachable_in_spark={correct['unreachable_spark']}"
    )
    print("\nBenchmark (measured total_seconds; no performance conclusions)")
    print(f"{'mode':<10}{'cores':>6}{'source':>14}{'rounds':>8}{'total_s':>12}")
    for r in bench_rows:
        print(
            f"{r['mode']:<10}{r['cores']:>6}{r['source']:>14}"
            f"{r['rounds']:>8}{r['total_seconds']:>12.3f}"
        )
    print(f"\nWrote {RESULTS_CSV}")
    print("\nNearest-k demo (reversed-edge BF)")
    if not nearest:
        print("  (empty)")
    for i, (node, sec) in enumerate(nearest, 1):
        print(f"  {i}. node={node} travel_time_s={sec:.6f}")
    print("==============================\n")


def main() -> None:
    """CLI entry point: ``python -m experiments.run_bf_eval`` (see module docstring)."""
    RESULTS_CSV.parent.mkdir(parents=True, exist_ok=True)
    print("Loading NetworkX digraph from parquet...", flush=True)
    G = load_networkx()
    print(f"NetworkX: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges", flush=True)

    spark = configure_small_local_spark(master="local[*]", app_name="bf-correctness")
    try:
        print("AQE =", spark.conf.get("spark.sql.adaptive.enabled"))
        print("shuffle.partitions =", spark.conf.get("spark.sql.shuffle.partitions"))
        correct = run_correctness(spark, G)
        print("CORRECTNESS_OK", correct, flush=True)
        nearest = demo_nearest_k(spark, G)
    finally:
        spark.stop()

    print("Starting benchmark grid...", flush=True)
    bench_rows = run_benchmark(G)
    print_summary(correct, bench_rows, nearest)


if __name__ == "__main__":
    main()
