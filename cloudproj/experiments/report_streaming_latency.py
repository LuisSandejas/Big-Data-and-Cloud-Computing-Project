"""Report measured produced_at → published_at streaming latency."""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from pipelines.experiment_log import append_experiment_row
from pipelines.surge_io import as_utc


def load_outputs(path: Path) -> pd.DataFrame:
    """Load surge outputs from a parquet dir of batches, a parquet file or a CSV."""
    if path.is_dir():
        files = sorted(path.glob("surge_batch_*.parquet"))
        return (
            pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
            if files
            else pd.DataFrame()
        )
    if path.suffix == ".parquet":
        return pd.read_parquet(path)
    return pd.read_csv(path)


def main() -> None:
    """CLI entry point: ``python -m experiments.report_streaming_latency`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", type=Path, default=Path("data/streaming/surge_out"))
    ap.add_argument("--seed", type=int, default=4651)
    args = ap.parse_args()
    df = load_outputs(args.input)
    required = {"last_produced_at", "published_at"}
    if df.empty or not required.issubset(df.columns):
        raise SystemExit("not run yet: outputs do not contain latency timestamps")
    # last_produced_at is a naive local time from Spark; published_at carries an offset.
    df["last_produced_at"] = as_utc(df["last_produced_at"])
    df["published_at"] = as_utc(df["published_at"])
    df["latency_ms"] = (df["published_at"] - df["last_produced_at"]).dt.total_seconds() * 1000.0
    valid = df.loc[df["latency_ms"].notna() & (df["latency_ms"] >= 0)].copy()
    if valid.empty:
        raise SystemExit("not run yet: no valid produced/published timestamp pairs")
    append_experiment_row(
        "streaming_latency",
        {
            "n_samples": len(valid),
            "p50_latency_ms": float(valid["latency_ms"].quantile(0.50)),
            "p95_latency_ms": float(valid["latency_ms"].quantile(0.95)),
            "min_latency_ms": float(valid["latency_ms"].min()),
            "max_latency_ms": float(valid["latency_ms"].max()),
            "source": str(args.input),
        },
        config={"seed": args.seed},
    )
    timeline = (
        valid.set_index("published_at")["latency_ms"]
        .resample("1min")
        .agg(p50_latency_ms="median", p95_latency_ms=lambda s: s.quantile(0.95))
        .reset_index()
    )
    timeline.to_csv("results/latency_timeseries.csv", index=False)
    print(
        f"latency n={len(valid)} p50={valid['latency_ms'].quantile(0.5):.1f} ms "
        f"p95={valid['latency_ms'].quantile(0.95):.1f} ms",
        flush=True,
    )


if __name__ == "__main__":
    main()
