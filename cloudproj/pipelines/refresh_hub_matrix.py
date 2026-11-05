"""Phase 1b: refresh hub matrix — Spark Bellman–Ford is the default engine.

NetworkX Dijkstra is kept only for validation (max abs difference).

Examples:
  source scripts/require_java17.sh && export SPARK_LOCAL_IP=127.0.0.1
  .venv/bin/python -m pipelines.refresh_hub_matrix \\
      --edges data/graph/edges_live.parquet --snapshot-id live_default

  # NX-only (debug / when Spark unavailable)
  .venv/bin/python -m pipelines.refresh_hub_matrix --engine nx \\
      --edges data/graph/edges_live.parquet --snapshot-id live_default
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import pandas as pd

from pipelines.experiment_log import append_csv_row, run_metadata

RESULTS_LOG = Path("results/hub_matrix_refresh_log.csv")
OUT_DIR = Path("data/graph/hub_matrix_snapshots")
NX_VALIDATE_DIR = Path("data/graph/hub_matrix_nx_validate")


LOG_FIELDS = [
    "run_id",
    "timestamp_utc",
    "git_commit",
    "workers",
    "instance_type",
    "batch_size",
    "graph_nodes",
    "graph_edges",
    "seed",
    "stage_shuffle_read_bytes",
    "stage_shuffle_write_bytes",
    "peak_executor_memory_bytes",
    "active_executors",
    "snapshot_id",
    "edges_file",
    "engine",
    "rounds",
    "wall_seconds",
    "algo_seconds",
    "matrix_rows",
    "nx_max_abs_diff_seconds",
    "nx_mean_abs_diff_seconds",
    "nx_n_pairs",
    "out",
]


def append_log(row: dict) -> None:
    """Append one row to ``hub_matrix_refresh_log.csv``."""
    append_csv_row(RESULTS_LOG, {k: row.get(k) for k in LOG_FIELDS})


def refresh_nx(edges_path: Path, out: Path) -> dict:
    """Recompute the hub matrix with NetworkX Dijkstra on ``edges_path``."""
    import networkx as nx

    hubs = pd.read_parquet("data/graph/hubs.parquet")
    edges = pd.read_parquet(edges_path)
    weight_col = "live_travel_time" if "live_travel_time" in edges.columns else "travel_time"
    G = nx.DiGraph()
    for r in edges.itertuples(index=False):
        u, v = int(r.u), int(r.v)
        w = float(getattr(r, weight_col))
        if not (w > 0):
            continue
        if G.has_edge(u, v):
            G[u][v]["travel_time"] = min(G[u][v]["travel_time"], w)
        else:
            G.add_edge(u, v, travel_time=w)

    hub_nodes = {int(r.hub_id): int(r.node_id) for r in hubs.itertuples(index=False)}
    t0 = time.perf_counter()
    rows = []
    for src_hub, src_node in hub_nodes.items():
        if src_node not in G:
            continue
        dist = nx.single_source_dijkstra_path_length(G, src_node, weight="travel_time")
        for dst_hub, dst_node in hub_nodes.items():
            d = dist.get(dst_node)
            if d is None:
                continue
            rows.append({"src_hub": src_hub, "dst_hub": dst_hub, "seconds": float(d)})
    wall = time.perf_counter() - t0
    pdf = pd.DataFrame(rows)
    out.parent.mkdir(parents=True, exist_ok=True)
    pdf.to_parquet(out, index=False)
    return {
        "engine": "networkx_dijkstra",
        "rounds": 0,
        "wall_seconds": wall,
        "algo_seconds": wall,
        "matrix_rows": len(pdf),
        "pdf": pdf,
    }


def refresh_spark(edges_path: Path, snapshot_id: str, out: Path, chunk_size: int) -> dict:
    """Recompute the hub matrix with chunked Spark BF on ``edges_path``."""
    from pipelines.build_hub_matrix_spark import run_chunked

    meta = run_chunked(
        edges_path=edges_path,
        out_path=out,
        chunk_size=chunk_size,
        driver_memory="12g",
        master="local[4]",
        snapshot_id=snapshot_id,
    )
    return {
        "engine": "spark_bf_frontier_v2_chunked",
        "rounds": int(meta.get("total_rounds") or 0),
        "wall_seconds": float(meta.get("wall_seconds") or 0),
        "algo_seconds": float(sum(c.get("algo_seconds", 0) for c in meta.get("chunks", []))),
        "matrix_rows": int(meta.get("matrix_rows") or 0),
        "pdf": pd.read_parquet(out),
        "stage_shuffle_read_bytes": meta.get("stage_shuffle_read_bytes"),
        "stage_shuffle_write_bytes": meta.get("stage_shuffle_write_bytes"),
        "peak_executor_memory_bytes": meta.get("peak_executor_memory_bytes"),
        "active_executors": meta.get("active_executors"),
    }


def compare_nx(spark_pdf: pd.DataFrame, nx_pdf: pd.DataFrame) -> dict:
    """Max/mean absolute difference between Spark and NetworkX matrices."""
    merged = spark_pdf.merge(
        nx_pdf, on=["src_hub", "dst_hub"], how="inner", suffixes=("_spark", "_nx")
    )
    if merged.empty:
        return {
            "nx_max_abs_diff_seconds": None,
            "nx_mean_abs_diff_seconds": None,
            "nx_n_pairs": 0,
        }
    diff = (merged["seconds_spark"] - merged["seconds_nx"]).abs()
    return {
        "nx_max_abs_diff_seconds": round(float(diff.max()), 6),
        "nx_mean_abs_diff_seconds": round(float(diff.mean()), 6),
        "nx_n_pairs": int(len(merged)),
    }


def main() -> None:
    """CLI entry point: ``python -m pipelines.refresh_hub_matrix`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--edges", type=Path, required=True)
    ap.add_argument("--snapshot-id", required=True)
    ap.add_argument(
        "--engine",
        choices=("spark", "nx"),
        default="spark",
        help="Default: Spark BF frontier_v2 chunked. NX is validation-only.",
    )
    ap.add_argument("--chunk-size", type=int, default=6)
    ap.add_argument("--out", type=Path, default=None)
    ap.add_argument(
        "--skip-nx-validate",
        action="store_true",
        help="Skip NetworkX validation (Spark path only).",
    )
    args = ap.parse_args()
    out = args.out or (OUT_DIR / f"{args.snapshot_id}.parquet")

    t0 = time.perf_counter()
    if args.engine == "spark":
        stats = refresh_spark(args.edges, args.snapshot_id, out, args.chunk_size)
        nx_stats = {
            "nx_max_abs_diff_seconds": "",
            "nx_mean_abs_diff_seconds": "",
            "nx_n_pairs": "",
        }
        if not args.skip_nx_validate:
            nx_out = NX_VALIDATE_DIR / f"{args.snapshot_id}.parquet"
            print("NX validation Dijkstra…", flush=True)
            nx_res = refresh_nx(args.edges, nx_out)
            nx_stats = compare_nx(stats["pdf"], nx_res["pdf"])
            print(f"NX validate: {nx_stats}", flush=True)
    else:
        stats = refresh_nx(args.edges, out)
        nx_stats = {
            "nx_max_abs_diff_seconds": 0.0,
            "nx_mean_abs_diff_seconds": 0.0,
            "nx_n_pairs": stats["matrix_rows"],
        }

    wall = time.perf_counter() - t0
    row = {
        **run_metadata(
            workers=4 if args.engine == "spark" else 1,
            batch_size=args.chunk_size,
            edges_path=args.edges,
            seed=4651,
        ),
        "snapshot_id": args.snapshot_id,
        "edges_file": str(args.edges),
        "engine": stats["engine"],
        "rounds": stats["rounds"],
        "wall_seconds": round(wall, 3),
        "algo_seconds": round(float(stats["algo_seconds"]), 3),
        "matrix_rows": stats["matrix_rows"],
        "out": str(out),
        **nx_stats,
        "stage_shuffle_read_bytes": stats.get("stage_shuffle_read_bytes"),
        "stage_shuffle_write_bytes": stats.get("stage_shuffle_write_bytes"),
        "peak_executor_memory_bytes": stats.get("peak_executor_memory_bytes"),
        "active_executors": stats.get("active_executors"),
    }
    append_log(row)
    print(f"refresh OK {row}", flush=True)


if __name__ == "__main__":
    main()
