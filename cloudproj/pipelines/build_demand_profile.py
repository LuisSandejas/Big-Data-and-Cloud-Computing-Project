"""Calibrate hourly demand weights from TD rawSpeedVol detector volumes.

There is no public Hong Kong taxi trip feed, so the time-of-day *shape* of road
traffic on strategic roads is used as a proxy for ride demand.

Method
  1. Read archived rawSpeedVol snapshots (``make historical-speeds`` writes
     ``data/raw/speed_vol_hist/YYYYMMDD/HHMM.xml``). Each holds 30-second periods
     with per-lane vehicle counts.
  2. Time each period from the file's own ``<date>`` + ``period_from`` (the
     archive serves the nearest version, so file names are only approximate).
  3. Per period: total volume of valid lanes / number of valid lanes. Dividing by
     active lanes keeps detector outages from looking like low demand.
  4. Per hour of day: mean over periods on the chosen day type (weekday by
     default; the simulated day is a Tuesday). Weight = hourly mean / 24-hour mean.
  5. If any hour has fewer than ``MIN_PERIODS_PER_HOUR`` periods, keep the
     hand-tuned fallback profile.

Writes ``data/static/hourly_demand_weights.csv`` (hour, weight, source) and
``results/hourly_demand_weights.meta.json`` (inputs, coverage per hour, method).
"""

from __future__ import annotations

import argparse
import gzip
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from lxml import etree

HIST_DIR = Path("data/raw/speed_vol_hist")
RAW_VOL_DIR = Path("data/raw/speed_vol")  # older single-snapshot archive layout
OUT = Path("data/static/hourly_demand_weights.csv")
META = Path("results/hourly_demand_weights.meta.json")
POP_EMP = Path("data/static/district_pop_emp.csv")
# Need this many 30-second periods in every hour before replacing the hand profile.
MIN_PERIODS_PER_HOUR = 4
PERIOD_COLUMNS = ["timestamp", "volume_sum", "n_lanes", "snapshot"]


def _read_bytes(path: Path) -> bytes:
    raw = path.read_bytes()
    if path.suffix == ".gz" or raw[:2] == b"\x1f\x8b":
        return gzip.decompress(raw)
    return raw


def parse_lane_volumes(path: Path) -> pd.DataFrame:
    """Per-period total volume and valid-lane count from one rawSpeedVol snapshot."""
    root = etree.fromstring(_read_bytes(path))
    day = (root.findtext("date") or "").strip()
    rows = []
    for period in root.findall(".//period"):
        t_from = (period.findtext("period_from") or period.get("period_from") or "").strip()
        ts = pd.to_datetime(
            f"{day} {t_from}" if day and "T" not in t_from else t_from, errors="coerce"
        )
        if pd.isna(ts):
            continue
        vol_sum = 0.0
        n_lanes = 0
        for lane in period.findall(".//lanes/lane"):
            if (lane.findtext("valid") or "").strip().upper() != "Y":
                continue
            try:
                vol = float(lane.findtext("volume") or "nan")
            except ValueError:
                continue
            if not np.isfinite(vol) or vol < 0:
                continue
            vol_sum += vol
            n_lanes += 1
        if n_lanes:
            rows.append(
                {
                    "timestamp": ts.tz_localize(None) if ts.tzinfo else ts,
                    "volume_sum": vol_sum,
                    "n_lanes": n_lanes,
                    "snapshot": str(path),
                }
            )
    return pd.DataFrame(rows, columns=PERIOD_COLUMNS)


def collect_periods(paths: list[Path]) -> pd.DataFrame:
    """Periods from every snapshot (duplicates across files dropped); bad files skipped."""
    frames = []
    for p in paths:
        try:
            df = parse_lane_volumes(p)
            if not df.empty:
                frames.append(df)
        except Exception as e:
            print(f"skip {p}: {e}", flush=True)
    if not frames:
        return pd.DataFrame(columns=PERIOD_COLUMNS)
    periods = pd.concat(frames, ignore_index=True)
    # Neighbouring slots can be served the same archive version.
    return periods.drop_duplicates(subset=["timestamp"]).reset_index(drop=True)


_FALLBACK = {
    0: 0.15,
    1: 0.10,
    2: 0.08,
    3: 0.08,
    4: 0.12,
    5: 0.25,
    6: 0.55,
    7: 1.20,
    8: 1.80,
    9: 1.10,
    10: 0.70,
    11: 0.65,
    12: 0.75,
    13: 0.70,
    14: 0.65,
    15: 0.70,
    16: 0.90,
    17: 1.40,
    18: 1.85,
    19: 1.30,
    20: 0.95,
    21: 0.70,
    22: 0.45,
    23: 0.25,
}

DAY_TYPES = {"weekday": [0, 1, 2, 3, 4], "weekend": [5, 6], "all": list(range(7))}


def hourly_weights_from_volumes(
    periods: pd.DataFrame, *, day_type: str = "weekday"
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Hour-of-day weights (mean 1) from per-lane volume, plus per-hour coverage.

    Returns ``(weights, coverage)``. ``weights`` falls back to the hand-tuned
    profile when any hour has fewer than ``MIN_PERIODS_PER_HOUR`` periods.
    """
    fallback = pd.DataFrame(
        {"hour": list(_FALLBACK), "weight": list(_FALLBACK.values()), "source": "fallback_hand"}
    )
    empty_cov = pd.DataFrame(columns=["hour", "n_periods", "n_days", "vol_per_lane"])
    if periods.empty:
        return fallback, empty_cov
    p = periods.copy()
    p["timestamp"] = pd.to_datetime(p["timestamp"])
    p = p[p["timestamp"].dt.dayofweek.isin(DAY_TYPES[day_type])]
    if p.empty:
        return fallback, empty_cov
    p["hour"] = p["timestamp"].dt.hour
    p["vol_per_lane"] = p["volume_sum"] / p["n_lanes"]
    cov = (
        p.groupby("hour")
        .agg(
            n_periods=("vol_per_lane", "size"),
            n_days=("timestamp", lambda s: s.dt.date.nunique()),
            vol_per_lane=("vol_per_lane", "mean"),
        )
        .reindex(range(24))
        .rename_axis("hour")
        .reset_index()
    )
    cov["n_periods"] = cov["n_periods"].fillna(0).astype(int)
    cov["n_days"] = cov["n_days"].fillna(0).astype(int)
    thin = cov.loc[cov["n_periods"] < MIN_PERIODS_PER_HOUR, "hour"].tolist()
    if thin:
        print(
            f"  hours below {MIN_PERIODS_PER_HOUR} periods: {thin} -> keep hand profile", flush=True
        )
        return fallback, cov
    weight = cov["vol_per_lane"] / cov["vol_per_lane"].mean()
    out = pd.DataFrame(
        {"hour": cov["hour"], "weight": weight.round(4), "source": f"detector_volume_{day_type}"}
    )
    return out, cov


def gravity_sanity(pop_emp_path: Path) -> None:
    """Print the top origin/destination districts of the AM gravity model."""
    pe = pd.read_csv(pop_emp_path)
    pe["pop_w"] = pe["population"] / pe["population"].sum()
    pe["emp_w"] = pe["employment"] / pe["employment"].sum()
    # AM gravity mass for O→D ∝ pop_o * emp_d (excluding self for display).
    print("=== Gravity OD sanity (AM: origin∝pop, dest∝emp) ===", flush=True)
    print(
        "  top origin districts: " + ", ".join(pe.nlargest(3, "pop_w")["district"].tolist()),
        flush=True,
    )
    print(
        "  top dest districts:   " + ", ".join(pe.nlargest(3, "emp_w")["district"].tolist()),
        flush=True,
    )
    for name in ["Sha Tin", "Kwun Tong", "Yuen Long", "Wan Chai"]:
        row = pe[pe["district"] == name]
        if row.empty:
            print(f"  {name}: not in {pop_emp_path.name}", flush=True)
        else:
            print(
                f"  {name}: pop={int(row.iloc[0]['population'])} "
                f"emp={int(row.iloc[0]['employment'])}",
                flush=True,
            )


def default_snapshots() -> list[Path]:
    """Archived snapshots: speed_vol_hist/*/*.xml plus the older speed_vol layout."""
    paths = sorted(HIST_DIR.glob("*/*.xml")) if HIST_DIR.exists() else []
    if RAW_VOL_DIR.exists():
        paths += sorted(RAW_VOL_DIR.glob("rawSpeedVol_*"))
    return paths


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_demand_profile`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshots", nargs="*", default=None, help="rawSpeedVol XML/XML.GZ paths")
    ap.add_argument("--day-type", choices=sorted(DAY_TYPES), default="weekday")
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()

    paths = [Path(p) for p in args.snapshots] if args.snapshots else default_snapshots()
    print(f"scanning {len(paths)} snapshot(s)", flush=True)
    periods = collect_periods(paths)
    print(f"  parsed periods={len(periods)}", flush=True)
    weights, cov = hourly_weights_from_volumes(periods, day_type=args.day_type)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    weights.to_csv(args.out, index=False)
    print(f"wrote {args.out}", flush=True)
    print(weights.to_string(index=False), flush=True)

    days = (
        sorted({str(t.date()) for t in pd.to_datetime(periods["timestamp"])})
        if len(periods)
        else []
    )
    meta = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "method": (
            "mean valid-lane volume per 30 s period, by hour of day, over "
            f"{args.day_type} days; weight = hour mean / 24-hour mean"
        ),
        "source": str(weights["source"].iloc[0]),
        "day_type": args.day_type,
        "n_snapshot_files": len(paths),
        "n_periods_all_days": int(len(periods)),
        "days_in_archive": days,
        "min_periods_per_hour": MIN_PERIODS_PER_HOUR,
        "coverage": cov.assign(vol_per_lane=cov["vol_per_lane"].round(4)).to_dict(orient="records"),
        "peak_hour": int(weights.loc[weights["weight"].idxmax(), "hour"]),
        "peak_to_mean": round(float(weights["weight"].max() / weights["weight"].mean()), 3),
        "note": "General road traffic on strategic roads is a proxy for ride demand, not taxi trips.",
    }
    if args.out == OUT:
        META.parent.mkdir(parents=True, exist_ok=True)
        META.write_text(json.dumps(meta, indent=2, default=str))
        print(f"wrote {META}", flush=True)

    if POP_EMP.exists():
        gravity_sanity(POP_EMP)
    print(
        f"\nTOD peak/mean weight = {meta['peak_to_mean']}x at {meta['peak_hour']:02d}:00 "
        f"(source={meta['source']})",
        flush=True,
    )


if __name__ == "__main__":
    main()
