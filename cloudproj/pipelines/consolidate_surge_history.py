"""Merge Spark surge batch parquet → results/surge_history.parquet.

Usage:
  .venv/bin/python -m pipelines.consolidate_surge_history
  .venv/bin/python -m pipelines.consolidate_surge_history --parquet-dir data/streaming/surge_out
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pipelines.surge_io import consolidate_batches


def main() -> None:
    """CLI entry point: ``python -m pipelines.consolidate_surge_history`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--parquet-dir", default="data/streaming/surge_out")
    ap.add_argument("--out", default="results/surge_history.parquet")
    ap.add_argument("--config", default="config.yaml")
    args = ap.parse_args()
    note = f"config={args.config}; consolidated_at={datetime.now(timezone.utc).isoformat()}"
    consolidate_batches(args.parquet_dir, args.out, config_note=note)


if __name__ == "__main__":
    main()
