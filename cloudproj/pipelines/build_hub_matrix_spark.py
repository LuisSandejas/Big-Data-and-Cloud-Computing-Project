"""Phase 1: hub×hub matrix via Spark Bellman–Ford (frontier_v2), chunked.

NetworkX Dijkstra matrix is the validation baseline (already in
``data/graph/hub_matrix.parquet`` / ``hub_matrix_nx.parquet``).

Usage:
  source scripts/require_java17.sh && export SPARK_LOCAL_IP=127.0.0.1
  .venv/bin/python -m pipelines.build_hub_matrix_spark --chunk-size 6
  .venv/bin/python -m pipelines.build_hub_matrix_spark --edges data/graph/edges_live.parquet \\
      --snapshot-id live_now --out data/graph/hub_matrix_live.parquet
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from pipelines.bf_spark import bellman_ford_batch, configure_bf_v2_spark, edges_from_parquet
from pipelines.experiment_log import append_experiment_row, spark_rest_metrics

HUBS = Path("data/graph/hubs.parquet")
EDGES_DEFAULT = Path("data/graph/edges.parquet")
OUT_SPARK = Path("data/graph/hub_matrix_spark.parquet")
OUT_NX_COPY = Path("data/graph/hub_matrix_nx.parquet")
NX_BASELINE = Path("data/graph/hub_matrix.parquet")
RESULTS = Path("results")
CKPT = Path("data/streaming/ckpt_hub_matrix_spark")


def ensure_nx_baseline() -> Path:
    """Path of the NetworkX hub-matrix baseline, copying it if needed."""
    if OUT_NX_COPY.exists():
        return OUT_NX_COPY
    if NX_BASELINE.exists():
        shutil.copy2(NX_BASELINE, OUT_NX_COPY)
        print(f"copied NX baseline → {OUT_NX_COPY}", flush=True)
        return OUT_NX_COPY
    raise FileNotFoundError("no NetworkX hub_matrix — run build_hub_matrix.py --engine nx")


def compare_to_nx(spark_pdf: pd.DataFrame, nx_path: Path) -> dict:
    """Absolute-difference summary of a Spark hub matrix vs the NetworkX one."""
    nx = pd.read_parquet(nx_path)
    merged = spark_pdf.merge(nx, on=["src_hub", "dst_hub"], how="inner", suffixes=("_spark", "_nx"))
    if merged.empty:
        return {"n_pairs": 0, "error": "no overlapping hub pairs"}
    diff = (merged["seconds_spark"] - merged["seconds_nx"]).abs()
    summary = {
        "n_pairs": int(len(merged)),
        "max_abs_diff_seconds": float(diff.max()),
        "mean_abs_diff_seconds": float(diff.mean()),
        "median_abs_diff_seconds": float(diff.median()),
        "p95_abs_diff_seconds": float(diff.quantile(0.95)),
        "n_exact_zero": int((diff < 1e-6).sum()),
        "nx_rows": int(len(nx)),
        "spark_rows": int(len(spark_pdf)),
    }
    detail = merged.assign(abs_diff=diff).nlargest(20, "abs_diff")
    detail_path = RESULTS / "hub_matrix_spark_vs_nx_top_diffs.csv"
    detail.to_csv(detail_path, index=False)
    summary_path = RESULTS / "hub_matrix_spark_vs_nx.csv"
    pd.DataFrame([summary]).to_csv(summary_path, index=False)
    print(
        f"Spark vs NX: n={summary['n_pairs']} "
        f"max_abs={summary['max_abs_diff_seconds']:.6f}s "
        f"mean_abs={summary['mean_abs_diff_seconds']:.6f}s "
        f"→ {summary_path}",
        flush=True,
    )
    return summary


def run_chunked(
    *,
    edges_path: Path,
    out_path: Path,
    chunk_size: int,
    driver_memory: str,
    master: str,
    snapshot_id: str | None,
) -> dict:
    """Spark BF hub matrix in chunks of ``chunk_size`` sources; writes ``out_path``.

    Returns run metadata (rounds, wall time, per-chunk stats).
    """
    hubs = pd.read_parquet(HUBS)
    hub_rows = list(hubs.itertuples(index=False))
    sources = [int(r.node_id) for r in hub_rows]
    node_to_hub = {int(r.node_id): int(r.hub_id) for r in hub_rows}
    hub_nodes = list(node_to_hub.keys())

    if CKPT.exists():
        shutil.rmtree(CKPT, ignore_errors=True)
    CKPT.mkdir(parents=True, exist_ok=True)

    chunks = [sources[i : i + chunk_size] for i in range(0, len(sources), chunk_size)]
    print(
        f"Spark BF hub matrix: hubs={len(sources)} chunks={len(chunks)} "
        f"chunk_size={chunk_size} edges={edges_path} mem={driver_memory}",
        flush=True,
    )

    spark = configure_bf_v2_spark(
        master=master,
        app_name=f"hub-matrix-spark-{snapshot_id or 'static'}",
        checkpoint_dir=str(CKPT),
        shuffle_partitions=4,
        driver_memory=driver_memory,
    )
    all_parts: list[pd.DataFrame] = []
    chunk_logs: list[dict] = []
    rest_metrics: dict = {}
    t_all = time.perf_counter()
    try:
        edges = edges_from_parquet(spark, str(edges_path)).cache()
        n_edges = edges.count()
        print(f"edges cached n={n_edges}", flush=True)

        hub_dest = spark.createDataFrame(
            [(n, node_to_hub[n]) for n in hub_nodes],
            ["v", "dst_hub"],
        ).cache()
        hub_dest.count()

        for ci, chunk in enumerate(chunks):
            t0 = time.perf_counter()
            print(
                f"chunk {ci + 1}/{len(chunks)} sources={len(chunk)} …",
                flush=True,
            )
            work = CKPT / f"chunk_{ci:02d}"
            if work.exists():
                shutil.rmtree(work, ignore_errors=True)
            dist_df, stats = bellman_ford_batch(
                spark,
                edges,
                chunk,
                mode="frontier_v2",
                converge_every=5,
                work_dir=str(work),
            )
            hub_src = spark.createDataFrame(
                [(s, node_to_hub[s]) for s in chunk],
                ["src_id", "src_hub"],
            )
            matrix = (
                dist_df.join(hub_src, "src_id", "inner")
                .join(hub_dest, "v", "inner")
                .select("src_hub", "dst_hub", dist_df["d"].alias("seconds"))
            )
            part = matrix.toPandas()
            wall = time.perf_counter() - t0
            log = {
                "chunk": ci,
                "n_sources": len(chunk),
                "rounds": int(stats["rounds"]),
                "algo_seconds": float(stats["total_seconds"]),
                "wall_seconds": wall,
                "matrix_rows": int(len(part)),
            }
            chunk_logs.append(log)
            all_parts.append(part)
            print(
                f"  chunk {ci + 1} done rounds={log['rounds']} "
                f"algo_s={log['algo_seconds']:.1f} wall_s={wall:.1f} "
                f"rows={len(part)}",
                flush=True,
            )
            # Drop lineage for this chunk's distance table.
            try:
                dist_df.unpersist()
            except Exception:
                pass
            spark.sparkContext.setCheckpointDir(str(CKPT / f"ckpt_after_{ci:02d}"))
    finally:
        rest_metrics = spark_rest_metrics()
        spark.stop()

    pdf = pd.concat(all_parts, ignore_index=True)
    # Dedup if any overlap
    pdf = pdf.drop_duplicates(subset=["src_hub", "dst_hub"], keep="last")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pdf.to_parquet(out_path, index=False)

    wall_all = time.perf_counter() - t_all
    meta = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "engine": "spark_bf_frontier_v2_chunked",
        "edges": str(edges_path),
        "snapshot_id": snapshot_id,
        "chunk_size": chunk_size,
        "n_hubs": len(sources),
        "n_chunks": len(chunks),
        "matrix_rows": int(len(pdf)),
        "wall_seconds": wall_all,
        "driver_memory": driver_memory,
        "chunks": chunk_logs,
        "total_rounds": int(sum(c["rounds"] for c in chunk_logs)),
        "mean_chunk_wall_s": float(np.mean([c["wall_seconds"] for c in chunk_logs]))
        if chunk_logs
        else None,
        **rest_metrics,
    }
    meta_path = RESULTS / (f"hub_matrix_spark_{snapshot_id or 'static'}.meta.json")
    meta_path.write_text(json.dumps(meta, indent=2))
    pd.DataFrame(chunk_logs).to_csv(
        RESULTS / f"hub_matrix_spark_chunks_{snapshot_id or 'static'}.csv",
        index=False,
    )
    print(
        f"wrote {out_path} rows={len(pdf)} wall_s={wall_all:.1f} meta={meta_path}",
        flush=True,
    )
    return meta


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_hub_matrix_spark`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--edges", type=Path, default=EDGES_DEFAULT)
    ap.add_argument("--out", type=Path, default=OUT_SPARK)
    ap.add_argument("--chunk-size", type=int, default=6)
    ap.add_argument("--driver-memory", default="12g")
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--snapshot-id", default=None)
    ap.add_argument("--skip-compare", action="store_true")
    ap.add_argument(
        "--promote",
        action="store_true",
        help="Also write data/graph/hub_matrix.parquet from Spark result",
    )
    args = ap.parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    nx_path = ensure_nx_baseline()

    meta = run_chunked(
        edges_path=args.edges,
        out_path=args.out,
        chunk_size=max(1, min(9, int(args.chunk_size))),
        driver_memory=args.driver_memory,
        master=args.master,
        snapshot_id=args.snapshot_id,
    )
    try:
        workers = int(args.master.split("[", 1)[1].rstrip("]"))
    except (IndexError, ValueError):
        workers = None
    append_experiment_row(
        "hub_matrix_spark_runs",
        {k: v for k, v in meta.items() if k not in {"chunks"}},
        config={
            "workers": workers,
            "batch_size": args.chunk_size,
            "edges_path": args.edges,
            "seed": 4651,
        },
    )

    if not args.skip_compare and args.edges.resolve() == EDGES_DEFAULT.resolve():
        spark_pdf = pd.read_parquet(args.out)
        compare_to_nx(spark_pdf, nx_path)

    if args.promote:
        shutil.copy2(args.out, NX_BASELINE)
        print(f"promoted Spark matrix → {NX_BASELINE}", flush=True)

    status = {
        "phase": 1,
        "status": "done",
        "wall_seconds": meta.get("wall_seconds"),
        "total_rounds": meta.get("total_rounds"),
        "out": str(args.out),
    }
    (RESULTS / "PHASE1_spark_hub_partial.json").write_text(json.dumps(status, indent=2))


if __name__ == "__main__":
    main()
