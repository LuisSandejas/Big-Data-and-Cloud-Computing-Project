"""Per-round overhead (v2) + multi-source batch benchmark vs NetworkX.

Compares the LEGACY naive/frontier modes with frontier_v2 and appends each row
to ``results/bf_batch_benchmark.csv`` as it finishes. The rows in git are on the
full Hong Kong graph and record their machine (``instance_type``, cores,
workers); the older Island+Kowloon rows are in
``results/archive/bf_batch_benchmark_island_kowloon.csv``.
"""

from __future__ import annotations

import csv
import os
import pathlib
import random
import subprocess
import sys
import time

import networkx as nx
import pandas as pd

from pipelines.bf_spark import (
    bellman_ford,
    bellman_ford_batch,
    bellman_ford_v2,
    configure_bf_v2_spark,
    configure_small_local_spark,
    edges_from_parquet,
)
from pipelines.experiment_log import append_csv_row as append_schema_row
from pipelines.experiment_log import run_metadata, spark_rest_metrics

EDGES_PATH = "data/graph/edges.parquet"
RESULTS_CSV = pathlib.Path("results/bf_batch_benchmark.csv")
CSV_FIELDS = [
    "run_id",
    "timestamp_utc",
    "git_commit",
    "workers",
    "instance_type",
    "graph_nodes",
    "graph_edges",
    "seed",
    "mode",
    "cores",
    "batch_size",
    "rounds",
    "total_seconds",
    "seconds_per_source",
    "networkx_seconds",
    "stage_shuffle_read_bytes",
    "stage_shuffle_write_bytes",
    "peak_executor_memory_bytes",
    "active_executors",
]
RNG = random.Random(4651)
RUN_TIMEOUT_S = 10 * 60  # 10 minutes per Spark cell


def max_driver_memory() -> str:
    """Pick a large driver heap for this machine (~25 GB RAM)."""
    try:
        import psutil

        # Leave ~4 GB for OS / Python / file cache.
        gb = max(8, int(psutil.virtual_memory().total / (1024**3)) - 4)
        return f"{min(gb, 16)}g"
    except Exception:
        return "12g"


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


def pick_sources(G: nx.DiGraph, n: int) -> list[int]:
    """Pick ``n`` random source nodes, preferring out-degree >= 2."""
    candidates = [node for node, deg in G.out_degree() if deg >= 2]
    RNG.shuffle(candidates)
    if len(candidates) < n:
        candidates = list(G.nodes())
        RNG.shuffle(candidates)
    return [int(x) for x in candidates[:n]]


def mean_round_seconds(stats: dict) -> float:
    """Mean seconds per BF round from a stats dict."""
    rounds = int(stats["rounds"])
    if rounds <= 0:
        return 0.0
    return float(stats["total_seconds"]) / rounds


def append_csv_row(row: dict) -> None:
    """Append one benchmark row to ``bf_batch_benchmark.csv``."""
    append_schema_row(RESULTS_CSV, {k: row.get(k) for k in CSV_FIELDS})


def seed_naive_local1_rows(nx_cache: dict[int, float]) -> list[dict]:
    """Record completed naive/local[1] timings from the interrupted run."""
    seeded = [
        {
            "mode": "naive",
            "cores": 1,
            "batch_size": 1,
            "rounds": 155,
            "total_seconds": 51.121,
            "seconds_per_source": 51.121,
            "networkx_seconds": round(nx_cache[1], 6),
        },
        {
            "mode": "naive",
            "cores": 1,
            "batch_size": 10,
            "rounds": 305,
            "total_seconds": 181.272,
            "seconds_per_source": 18.1272,
            "networkx_seconds": round(nx_cache[10], 6),
        },
        {
            "mode": "naive",
            "cores": 1,
            "batch_size": 100,
            "rounds": 320,
            "total_seconds": 834.541,
            "seconds_per_source": 8.34541,
            "networkx_seconds": round(nx_cache[100], 6),
        },
        {
            "mode": "naive",
            "cores": 1,
            "batch_size": 1000,
            "rounds": "",
            "total_seconds": "skipped (est. > 1 hour)",
            "seconds_per_source": "",
            "networkx_seconds": round(nx_cache[1000], 6),
        },
    ]
    if RESULTS_CSV.exists():
        RESULTS_CSV.unlink()
    for row in seeded:
        append_csv_row(row)
        print(
            f"seeded mode={row['mode']} cores={row['cores']} "
            f"batch_size={row['batch_size']} total_seconds={row['total_seconds']}",
            flush=True,
        )
    return seeded


def networkx_batch_seconds(G: nx.DiGraph, sources: list[int]) -> float:
    """Wall seconds for NetworkX Dijkstra from every source."""
    t0 = time.perf_counter()
    for s in sources:
        nx.single_source_dijkstra_path_length(G, s, weight="travel_time")
    return time.perf_counter() - t0


def run_one_frontier_cell(
    *,
    cores: int,
    batch_size: int,
    sources: list[int],
    nx_seconds: float,
    driver_memory: str,
) -> dict:
    """Benchmark one (cores, batch size) cell of frontier_v2 batch BF."""
    master = f"local[{cores}]"
    spark = configure_bf_v2_spark(
        master=master,
        app_name=f"bf-batch-v2-c{cores}-b{batch_size}",
        checkpoint_dir=f"/tmp/ckpt-bf-batch-v2-c{cores}-b{batch_size}-{os.getpid()}",
        shuffle_partitions=4,
        driver_memory=driver_memory,
    )
    try:
        edges = edges_from_parquet(spark, EDGES_PATH).cache()
        edges.count()
        t0 = time.perf_counter()
        dist_df, stats = bellman_ford_batch(
            spark,
            edges,
            sources,
            mode="frontier_v2",
            converge_every=5,
        )
        n_rows = dist_df.count()
        wall = time.perf_counter() - t0
        row = {
            **run_metadata(
                workers=cores,
                batch_size=batch_size,
                edges_path=EDGES_PATH,
                seed=4651,
            ),
            "mode": "frontier_v2",
            "cores": cores,
            "batch_size": batch_size,
            "rounds": int(stats["rounds"]),
            "total_seconds": round(wall, 6),
            "seconds_per_source": round(wall / batch_size, 6),
            "networkx_seconds": round(nx_seconds, 6),
            **spark_rest_metrics(),
        }
        print(
            f"bench mode=frontier_v2 cores={cores} batch_size={batch_size} "
            f"rounds={stats['rounds']} total_seconds={wall:.3f} "
            f"sec/src={wall / batch_size:.3f} nx={nx_seconds:.3f} "
            f"dist_rows={n_rows} heavy={stats.get('heavy_lineage')}",
            flush=True,
        )
        return row
    finally:
        spark.stop()


def run_frontier_grid_with_timeout(
    G: nx.DiGraph, pool: list[int], nx_cache: dict[int, float]
) -> list[dict]:
    """frontier_v2: (1,10,100)×{1,4 cores} + batch 1000 on local[4] only.

    Each cell runs in a subprocess with a 10-minute hard timeout; on timeout the
    CSV gets total_seconds='timeout'.
    """
    driver_memory = max_driver_memory()
    print(f"Using spark.driver.memory={driver_memory}", flush=True)

    # Persist source pool so child processes use the same nodes.
    pool_path = pathlib.Path("results/bf_batch_source_pool.txt")
    pool_path.parent.mkdir(parents=True, exist_ok=True)
    pool_path.write_text("\n".join(str(s) for s in pool) + "\n")

    cells: list[tuple[int, int]] = [
        (1, 1),
        (1, 10),
        (1, 100),
        (4, 1),
        (4, 10),
        (4, 100),
        (4, 1000),
    ]
    rows: list[dict] = []
    for cores, bs in cells:
        print(
            f"bench mode=frontier_v2 cores={cores} batch_size={bs} (timeout={RUN_TIMEOUT_S}s) ...",
            flush=True,
        )
        cmd = [
            sys.executable,
            "-m",
            "experiments.run_bf_batch_eval",
            "--cell",
            f"--cores={cores}",
            f"--batch-size={bs}",
            f"--nx-seconds={nx_cache[bs]}",
            f"--driver-memory={driver_memory}",
            f"--pool-file={pool_path}",
        ]
        env = os.environ.copy()
        try:
            completed = subprocess.run(
                cmd,
                cwd=str(pathlib.Path(__file__).resolve().parents[1]),
                env=env,
                timeout=RUN_TIMEOUT_S,
                check=False,
            )
            if completed.returncode != 0:
                row = {
                    **run_metadata(
                        workers=cores,
                        batch_size=bs,
                        edges_path=EDGES_PATH,
                        seed=4651,
                    ),
                    "mode": "frontier_v2",
                    "cores": cores,
                    "batch_size": bs,
                    "rounds": "",
                    "total_seconds": "error",
                    "seconds_per_source": "",
                    "networkx_seconds": round(nx_cache[bs], 6),
                }
                append_csv_row(row)
                rows.append(row)
                print(
                    f"bench mode=frontier_v2 cores={cores} batch_size={bs} "
                    f"FAILED exit={completed.returncode}",
                    flush=True,
                )
            else:
                # Child already appended; mirror last line for summary.
                with RESULTS_CSV.open() as f:
                    last = list(csv.DictReader(f))[-1]
                rows.append(last)
        except subprocess.TimeoutExpired:
            row = {
                **run_metadata(
                    workers=cores,
                    batch_size=bs,
                    edges_path=EDGES_PATH,
                    seed=4651,
                ),
                "mode": "frontier_v2",
                "cores": cores,
                "batch_size": bs,
                "rounds": "",
                "total_seconds": "timeout",
                "seconds_per_source": "",
                "networkx_seconds": round(nx_cache[bs], 6),
            }
            append_csv_row(row)
            rows.append(row)
            print(
                f"bench mode=frontier_v2 cores={cores} batch_size={bs} timeout",
                flush=True,
            )
            # Best-effort: kill leftover Spark JVMs from the timed-out child.
            subprocess.run(
                ["pkill", "-f", f"bf-batch-v2-c{cores}-b{bs}"],
                check=False,
                capture_output=True,
            )
            time.sleep(1.0)
    return rows


def run_cell_main(argv: list[str]) -> int:
    """Worker entry: run one frontier_v2 cell and append CSV."""
    cores = 1
    batch_size = 1
    nx_seconds = 0.0
    driver_memory = "12g"
    pool_file = "results/bf_batch_source_pool.txt"
    for arg in argv:
        if arg.startswith("--cores="):
            cores = int(arg.split("=", 1)[1])
        elif arg.startswith("--batch-size="):
            batch_size = int(arg.split("=", 1)[1])
        elif arg.startswith("--nx-seconds="):
            nx_seconds = float(arg.split("=", 1)[1])
        elif arg.startswith("--driver-memory="):
            driver_memory = arg.split("=", 1)[1]
        elif arg.startswith("--pool-file="):
            pool_file = arg.split("=", 1)[1]

    pool = [int(x) for x in pathlib.Path(pool_file).read_text().split() if x.strip()]
    sources = pool[:batch_size]
    row = run_one_frontier_cell(
        cores=cores,
        batch_size=batch_size,
        sources=sources,
        nx_seconds=nx_seconds,
        driver_memory=driver_memory,
    )
    append_csv_row(row)
    return 0


def read_csv_rows() -> list[dict]:
    """Rows already in ``bf_batch_benchmark.csv`` (empty if absent)."""
    if not RESULTS_CSV.exists():
        return []
    with RESULTS_CSV.open() as f:
        return list(csv.DictReader(f))


def print_summary(bench: list[dict]) -> None:
    """Print benchmark rows as a table (numbers only)."""
    print("\n========== SUMMARY ==========")
    print("Batch benchmark (measured numbers only; no performance conclusions)")
    print(
        f"{'mode':<14}{'cores':>6}{'batch':>8}{'rounds':>10}"
        f"{'total_s':>22}{'s/src':>12}{'nx_s':>10}"
    )
    for r in bench:
        rounds = r.get("rounds", "")
        total = r.get("total_seconds", "")
        sps = r.get("seconds_per_source", "")
        nx_s = r.get("networkx_seconds", "")
        print(
            f"{str(r.get('mode', '')):<14}"
            f"{str(r.get('cores', '')):>6}"
            f"{str(r.get('batch_size', '')):>8}"
            f"{str(rounds):>10}"
            f"{str(total):>22}"
            f"{str(sps):>12}"
            f"{str(nx_s):>10}"
        )
    print(f"\nWrote {RESULTS_CSV}")
    print("==============================\n")


def run_per_round_microbench(G: nx.DiGraph, sources: list[int]) -> list[dict]:
    """Optional legacy microbench (not run by default main)."""
    rows: list[dict] = []
    print("\n=== Per-round overhead (2 sources) ===", flush=True)
    spark = configure_small_local_spark(
        master="local[1]",
        app_name="bf-micro-legacy",
        checkpoint_dir="/tmp/ckpt-bf-micro-legacy",
    )
    try:
        edges = edges_from_parquet(spark, EDGES_PATH).cache()
        edges.count()
        for mode in ("naive", "frontier"):
            for src in sources:
                _dist, stats = bellman_ford(
                    spark,
                    edges,
                    sources=[src],
                    mode=mode,
                    checkpoint_every=2,  # type: ignore[arg-type]
                )
                _dist.count()
                mrs = mean_round_seconds(stats)
                rows.append(
                    {
                        "variant": mode,
                        "shuffle_partitions": 8,
                        "source": src,
                        "rounds": int(stats["rounds"]),
                        "total_seconds": round(float(stats["total_seconds"]), 6),
                        "mean_round_seconds": round(mrs, 6),
                    }
                )
                print(
                    f"  {mode:12} parts=8 src={src} rounds={stats['rounds']} "
                    f"total={stats['total_seconds']:.3f}s mean_round={mrs:.4f}s",
                    flush=True,
                )
    finally:
        spark.stop()
        time.sleep(1.0)

    for parts in (4, 8):
        spark = configure_bf_v2_spark(
            master="local[1]",
            app_name=f"bf-micro-v2-p{parts}",
            checkpoint_dir=f"/tmp/ckpt-bf-micro-v2-p{parts}",
            shuffle_partitions=parts,
            driver_memory=max_driver_memory(),
        )
        try:
            edges = edges_from_parquet(spark, EDGES_PATH).cache()
            edges.count()
            for src in sources:
                _dist, stats = bellman_ford_v2(spark, edges, sources=[src])
                _dist.count()
                mrs = mean_round_seconds(stats)
                rows.append(
                    {
                        "variant": "frontier_v2",
                        "shuffle_partitions": parts,
                        "source": src,
                        "rounds": int(stats["rounds"]),
                        "total_seconds": round(float(stats["total_seconds"]), 6),
                        "mean_round_seconds": round(mrs, 6),
                    }
                )
                print(
                    f"  frontier_v2  parts={parts} src={src} rounds={stats['rounds']} "
                    f"total={stats['total_seconds']:.3f}s mean_round={mrs:.4f}s",
                    flush=True,
                )
        finally:
            spark.stop()
            time.sleep(1.0)
    return rows


def main() -> None:
    """CLI entry point: ``python -m experiments.run_bf_batch_eval`` (see module docstring)."""
    if "--cell" in sys.argv:
        raise SystemExit(run_cell_main(sys.argv[1:]))

    RESULTS_CSV.parent.mkdir(parents=True, exist_ok=True)
    print("Loading NetworkX digraph...", flush=True)
    G = load_networkx()
    print(
        f"NetworkX: {G.number_of_nodes()} nodes, {G.number_of_edges()} edges",
        flush=True,
    )

    pool = pick_sources(G, 1000)
    nx_cache: dict[int, float] = {}
    for bs in (1, 10, 100, 1000):
        nx_cache[bs] = networkx_batch_seconds(G, pool[:bs])
        print(
            f"NetworkX Dijkstra batch_size={bs} seconds={nx_cache[bs]:.6f}",
            flush=True,
        )

    print("Appending frontier_v2 benchmark grid (existing rows preserved)...", flush=True)
    run_frontier_grid_with_timeout(G, pool, nx_cache)
    print_summary(read_csv_rows())


if __name__ == "__main__":
    main()
