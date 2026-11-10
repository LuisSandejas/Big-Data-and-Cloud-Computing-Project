"""Compare a Kafka + Spark simulated day with the offline scorer on the same config.

``run_phase0_sim_day.sh`` streams a SYNTHETIC day through Kafka and
``pipelines.surge_stream``. The offline path (``pipelines.run_sim_surge_offline``)
draws the same events from the same seed without Kafka, so the two should agree
for every district-window:

- request and idle-driver counts exactly (the stream counts distinct idle
  drivers with ``collect_set``, not an estimate);
- surge and smoothed surge up to floating-point noise (``--tolerance``).

Append mode only emits a window once the watermark passes it, so the last
windows of the day are missing from a replay. They are counted separately
(``only_offline_after_stream_end``) and are not a mismatch.

Run on the machine that ran the stream, because Spark writes naive local
timestamps::

  .venv/bin/python -m experiments.compare_stream_vs_offline \\
      --config config_phase0_day.yaml --parquet-dir data/streaming/surge_out_phase0

Appends one row to ``results/stream_vs_offline.csv``. The offline scores go to
``data/streaming/surge_out_offline/<config name>.parquet`` (ignored by git) for inspection.
Exits with status 1 when the outputs do not match.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, tzinfo
from pathlib import Path
from typing import Any

import pandas as pd

from pipelines.config import load_config
from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.run_sim_surge_offline import run_sim_collect, score_windows
from pipelines.surge_io import as_utc

COMPARED = ["n_requests", "n_idle", "surge", "smoothed_surge"]
# Covered by the surge_out*/ rule in .gitignore.
OFFLINE_DIR = Path("data/streaming/surge_out_offline")


def load_stream(parquet_dir: Path) -> pd.DataFrame:
    """All ``surge_batch_*.parquet`` files written by one streaming run."""
    files = sorted(parquet_dir.glob("surge_batch_*.parquet"))
    if not files:
        raise FileNotFoundError(f"no surge_batch_*.parquet under {parquet_dir}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def compare_outputs(
    stream: pd.DataFrame,
    offline: pd.DataFrame,
    *,
    local_tz: tzinfo,
    tolerance: float,
) -> dict[str, Any]:
    """Match stream and offline rows on (district, window start) and summarise.

    ``match`` requires every offline window up to the stream's last window to be
    present, no extra stream windows, identical request and idle counts and
    smoothed surge within ``tolerance``.
    """
    stream = stream.dropna(subset=["district"])
    if stream.empty:
        raise ValueError("the stream output has no rows")
    duplicates = int(stream.duplicated(["district", "window_start"]).sum())
    # A replayed batch rewrites the same windows; keep the latest copy.
    stream = stream.drop_duplicates(["district", "window_start"], keep="last")

    off = offline.assign(key=as_utc(offline["window_start"], local_tz))
    st = stream.assign(key=as_utc(stream["window_start"], local_tz))
    m = off.merge(
        st, on=["district", "key"], suffixes=("_off", "_str"), how="outer", indicator=True
    )
    only_off = m["_merge"] == "left_only"
    after_end = only_off & (m["key"] > st["key"].max())
    both = m[m["_merge"] == "both"]

    row: dict[str, Any] = {
        "offline_rows": len(off),
        "stream_rows": len(st),
        "matched_rows": len(both),
        "duplicate_stream_rows": duplicates,
        "only_offline": int((only_off & ~after_end).sum()),
        "only_offline_after_stream_end": int(after_end.sum()),
        "only_stream": int((m["_merge"] == "right_only").sum()),
    }
    for col in COMPARED:
        diff = (both[f"{col}_off"].astype(float) - both[f"{col}_str"].astype(float)).abs()
        row[f"{col}_max_abs_diff"] = float(diff.max()) if len(diff) else None
        row[f"{col}_rows_differing"] = int((diff > 1e-9).sum())
    idle_off = both["n_idle_off"].astype(float)
    idle_rel = (idle_off - both["n_idle_str"].astype(float)).abs() / idle_off.clip(lower=1.0)
    row["n_idle_max_rel_diff"] = float(idle_rel.max()) if len(idle_rel) else None

    smoothed = row["smoothed_surge_max_abs_diff"]
    row["tolerance"] = tolerance
    row["match"] = (
        row["matched_rows"] > 0
        and row["only_offline"] == 0
        and row["only_stream"] == 0
        and row["n_requests_rows_differing"] == 0
        and row["n_idle_rows_differing"] == 0
        and smoothed is not None
        and smoothed <= tolerance
    )
    return row


def offline_scores(cfg: dict[str, Any]) -> tuple[pd.DataFrame, float]:
    """Offline district-window scores for ``cfg`` and the wall time they took."""
    scfg = cfg.get("surge", {})
    t0 = time.perf_counter()
    requests, idles, _ = run_sim_collect(cfg, max_speed=True)
    scores = score_windows(
        requests,
        idles,
        window_s=int(scfg.get("window_seconds", 300)),
        k=float(scfg.get("k", 0.5)),
        cap=float(scfg.get("cap", 3.0)),
        alpha=float(scfg.get("ema_alpha", 0.4)),
    )
    return scores, time.perf_counter() - t0


def main() -> None:
    """CLI entry point: ``python -m experiments.compare_stream_vs_offline`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument("--parquet-dir", type=Path, default=Path("data/streaming/surge_out_phase0"))
    ap.add_argument(
        "--offline",
        type=Path,
        help="Reuse offline scores from this parquet file instead of rerunning the simulator",
    )
    ap.add_argument(
        "--tolerance",
        type=float,
        default=1e-9,
        help="Largest smoothed-surge difference still counted as a match (default 1e-9)",
    )
    ap.add_argument("--out", type=Path, default=Path("results/stream_vs_offline.csv"))
    args = ap.parse_args()

    cfg = load_config(args.config)
    scfg = cfg.get("surge", {})
    seed = cfg["simulation"].get("random_seed")
    stream = load_stream(args.parquet_dir)

    if args.offline:
        offline, offline_wall_s = pd.read_parquet(args.offline), None
        offline_path = args.offline
    else:
        offline, offline_wall_s = offline_scores(cfg)
        offline_path = OFFLINE_DIR / f"{Path(args.config).stem}.parquet"
        offline_path.parent.mkdir(parents=True, exist_ok=True)
        offline.to_parquet(offline_path, index=False)

    local_tz = datetime.now().astimezone().tzinfo
    result = compare_outputs(stream, offline, local_tz=local_tz, tolerance=args.tolerance)
    append_csv_row(
        args.out,
        {
            **run_metadata(seed=seed),
            "label": "SYNTHETIC",
            "config": args.config,
            "stream_dir": str(args.parquet_dir),
            "offline_scores": str(offline_path),
            "offline_wall_seconds": offline_wall_s,
            "window_seconds": scfg.get("window_seconds"),
            "watermark_seconds": scfg.get("watermark_seconds"),
            "local_tz": str(local_tz),
            **result,
        },
    )

    print(
        f"{'MATCH' if result['match'] else 'MISMATCH'}: {result['matched_rows']} matched, "
        f"{result['only_offline']} only offline, {result['only_stream']} only stream, "
        f"{result['only_offline_after_stream_end']} after the stream's last window; "
        f"max |smoothed diff|={result['smoothed_surge_max_abs_diff']}, "
        f"n_requests rows differing={result['n_requests_rows_differing']} → {args.out}",
        flush=True,
    )
    if not result["match"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
