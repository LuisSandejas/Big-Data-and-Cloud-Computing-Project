"""Shared loaders for simulated district surge.

Provenance order (never silent seed in demo/results paths):
  1. results/surge_history.parquet   — consolidated streaming output
  2. data/streaming/surge_out/*.parquet
  3. results/surge_python_demo.csv
  4. results/surge_offline_demo.csv  — offline smoke only

The NT/Lantau seed table lives under results/fixtures/ and is opt-in
via allow_test_fixture=True (tests only).
"""

from __future__ import annotations

from datetime import datetime, tzinfo
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SURGE_HISTORY = ROOT / "results/surge_history.parquet"
SURGE_PARQUET = ROOT / "data/streaming/surge_out"
SURGE_CSV = ROOT / "results/surge_python_demo.csv"
SURGE_OFFLINE = ROOT / "results/surge_offline_demo.csv"
TEST_FIXTURE = ROOT / "results/fixtures/surge_all18_seed_TEST_ONLY.csv"


def as_utc(values: pd.Series, local_tz: tzinfo | None = None) -> pd.Series:
    """Timestamps from surge outputs as UTC instants.

    The stream's batch files hold naive timestamps (``window_start``,
    ``last_produced_at``) because Spark returns datetimes in the local time zone
    of the machine that ran it; those are read in ``local_tz`` (default: this
    machine's zone). Values with an offset, such as ``published_at``, are
    converted as they are.
    """
    ts = pd.to_datetime(values)
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize(local_tz or datetime.now().astimezone().tzinfo)
    return ts.dt.tz_convert("UTC")


def _ensure_cols(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    if "smoothed_surge" not in df.columns and "surge" in df.columns:
        df["smoothed_surge"] = df["surge"]
    if "surge" not in df.columns and "smoothed_surge" in df.columns:
        df["surge"] = df["smoothed_surge"]
    return df


def load_surge_history(*, allow_test_fixture: bool = False) -> tuple[pd.DataFrame, str]:
    """Full window history of simulated district surge."""
    if SURGE_HISTORY.exists():
        return _ensure_cols(pd.read_parquet(SURGE_HISTORY)), "surge_history"
    files = sorted(SURGE_PARQUET.glob("surge_batch_*.parquet")) if SURGE_PARQUET.exists() else []
    if files:
        df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        return _ensure_cols(df), "streaming_batches"
    if SURGE_CSV.exists():
        return _ensure_cols(pd.read_csv(SURGE_CSV)), "python_demo"
    if SURGE_OFFLINE.exists():
        return _ensure_cols(pd.read_csv(SURGE_OFFLINE)), "offline_demo"
    if allow_test_fixture and TEST_FIXTURE.exists():
        return _ensure_cols(pd.read_csv(TEST_FIXTURE)), "test_fixture"
    raise FileNotFoundError(
        "No simulated surge history. Run simulator + surge_stream, then "
        "python -m pipelines.consolidate_surge_history"
    )


def district_peak_surge(*, allow_test_fixture: bool = False) -> tuple[pd.Series, str]:
    """Peak smoothed_surge per district across windows (for map downscale)."""
    df, src = load_surge_history(allow_test_fixture=allow_test_fixture)
    peak = df.groupby("district")["smoothed_surge"].max().astype(float)
    return peak, src


def request_density_by_district(*, allow_test_fixture: bool = False) -> pd.Series | None:
    """Mean n_requests per district from surge history (synthetic demand proxy)."""
    try:
        df, _ = load_surge_history(allow_test_fixture=allow_test_fixture)
    except FileNotFoundError:
        return None
    if "n_requests" not in df.columns:
        return None
    return df.groupby("district")["n_requests"].mean().astype(float)


def consolidate_batches(
    parquet_dir: Path | str = SURGE_PARQUET,
    out: Path | str = SURGE_HISTORY,
    *,
    config_note: str | None = None,
) -> Path:
    """Merge streaming batch files into results/surge_history.parquet + sidecar meta."""
    from datetime import datetime, timezone

    parquet_dir = Path(parquet_dir)
    out = Path(out)
    files = sorted(parquet_dir.glob("surge_batch_*.parquet"))
    if not files:
        raise FileNotFoundError(f"no surge_batch_*.parquet under {parquet_dir}")
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    df = _ensure_cols(df)
    if "window_start" in df.columns:
        df = df.sort_values(["window_start", "district"]).reset_index(drop=True)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out, index=False)

    meta = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "n_rows": int(len(df)),
        "n_districts": int(df["district"].nunique()) if "district" in df.columns else 0,
        "n_batch_files": len(files),
        "source_dir": str(parquet_dir),
        "label": "SIMULATED district surge from Kafka ride-requests + idle drivers",
        "config_note": config_note or "",
        "districts": sorted(df["district"].dropna().unique().tolist())
        if "district" in df.columns
        else [],
    }
    meta_path = out.with_suffix(".meta.json")
    import json

    meta_path.write_text(json.dumps(meta, indent=2))
    print(
        f"wrote {out} rows={len(df)} districts={meta['n_districts']} "
        f"batches={len(files)} → {meta_path}",
        flush=True,
    )
    return out
