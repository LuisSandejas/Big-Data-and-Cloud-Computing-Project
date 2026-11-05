"""Calibrate hourly demand weights from rawSpeedVol detector volumes.

Plan §1: no public HK taxi trip data → use detector volume shape as TOD proxy.
Writes ``data/static/hourly_demand_weights.csv`` (hour, weight, relative to mean).

Also emits a gravity OD sanity check against district_pop_emp.csv (AM: pop→emp).
"""

from __future__ import annotations

import argparse
import gzip
from pathlib import Path

import numpy as np
import pandas as pd
from lxml import etree

RAW_VOL_DIR = Path("data/raw/speed_vol")
STATIC_VOL = Path("data/static/rawSpeedVol-all.xml")
OUT = Path("data/static/hourly_demand_weights.csv")
POP_EMP = Path("data/static/district_pop_emp.csv")


def _read_bytes(path: Path) -> bytes:
    raw = path.read_bytes()
    if path.suffix == ".gz" or raw[:2] == b"\x1f\x8b":
        return gzip.decompress(raw)
    return raw


def parse_lane_volumes(path: Path) -> pd.DataFrame:
    """Per-period aggregate volume from one rawSpeedVol snapshot."""
    root = etree.fromstring(_read_bytes(path))
    rows = []
    for period in root.findall(".//period"):
        # period_from / period_to look like 2026-11-03T15:43:00+08:00
        t_from = period.get("period_from") or period.findtext("period_from") or ""
        vol_sum = 0.0
        n_lanes = 0
        for lane in period.findall(".//lanes/lane"):
            valid = (lane.findtext("valid") or "").strip().upper()
            if valid != "Y":
                continue
            try:
                vol = float(lane.findtext("volume") or "nan")
            except ValueError:
                continue
            if not np.isfinite(vol) or vol < 0:
                continue
            vol_sum += vol
            n_lanes += 1
        if n_lanes == 0:
            continue
        rows.append(
            {
                "period_from": t_from,
                "volume_sum": vol_sum,
                "n_lanes": n_lanes,
                "snapshot": str(path),
            }
        )
    return pd.DataFrame(rows)


def collect_periods(paths: list[Path]) -> pd.DataFrame:
    """Lane volumes from every rawSpeedVol snapshot; unreadable files skipped."""
    frames = []
    for p in paths:
        try:
            df = parse_lane_volumes(p)
            if not df.empty:
                frames.append(df)
        except Exception as e:
            print(f"skip {p}: {e}", flush=True)
    if not frames:
        return pd.DataFrame(columns=["period_from", "volume_sum", "n_lanes", "snapshot"])
    return pd.concat(frames, ignore_index=True)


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
# Need this many distinct clock-hours of volume before replacing the hand profile.
MIN_HOURS_FOR_VOLUME_PROFILE = 8


def _parse_hour(period_from: str) -> float:
    """rawSpeedVol uses ``HH:MM:SS`` (no date) in current feed dumps."""
    s = (period_from or "").strip()
    if not s:
        return float("nan")
    # Full ISO datetime.
    ts = pd.to_datetime(s, errors="coerce")
    if pd.notna(ts):
        return float(ts.hour)
    # Time-only.
    try:
        parts = s.split(":")
        return float(int(parts[0]))
    except (ValueError, IndexError):
        return float("nan")


def hourly_weights_from_volumes(periods: pd.DataFrame) -> pd.DataFrame:
    """Map periods to hour-of-day; average volume → relative weight.

    Until the archiver has covered enough of the day, keep the hand-tuned
    bimodal commute profile so the simulator still has AM/PM peaks.
    """
    fallback_df = pd.DataFrame(
        {
            "hour": list(_FALLBACK),
            "weight": list(_FALLBACK.values()),
            "source": "fallback_hand",
        }
    )
    if periods.empty:
        return fallback_df

    hours = periods["period_from"].map(_parse_hour)
    periods = periods.assign(hour=hours).dropna(subset=["hour"])
    periods["hour"] = periods["hour"].astype(int)
    by_hour = periods.groupby("hour", as_index=False)["volume_sum"].mean()
    n_hours = int(by_hour["hour"].nunique())
    print(f"  distinct hours with volume={n_hours}", flush=True)
    if n_hours < MIN_HOURS_FOR_VOLUME_PROFILE:
        print(
            f"  <{MIN_HOURS_FOR_VOLUME_PROFILE} hours covered → keep hand TOD; "
            "re-run after archiver collects a fuller day",
            flush=True,
        )
        return fallback_df

    full = pd.DataFrame({"hour": np.arange(24)})
    full = full.merge(by_hour, on="hour", how="left")
    # Circular-ish fill: interpolate interior gaps, then fill edges with mean of observed.
    if full["volume_sum"].notna().sum() >= 2:
        full["volume_sum"] = full["volume_sum"].interpolate(limit_direction="both")
    full["volume_sum"] = full["volume_sum"].fillna(full["volume_sum"].mean())
    mean_v = float(full["volume_sum"].mean()) or 1.0
    full["weight"] = full["volume_sum"] / mean_v
    full["source"] = "detector_volume"
    return full[["hour", "weight", "source"]]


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
    # Census check: Sha Tin / Kwun Tong high pop; Wan Chai low.
    for name in ["Sha Tin", "Kwun Tong", "Yuen Long", "Wan Chai"]:
        row = pe[pe["district"] == name]
        if row.empty:
            print(f"  {name}: not in Island+Kowloon subset", flush=True)
        else:
            print(
                f"  {name}: pop={int(row.iloc[0]['population'])} "
                f"emp={int(row.iloc[0]['employment'])}",
                flush=True,
            )


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_demand_profile`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--snapshots",
        nargs="*",
        default=None,
        help="rawSpeedVol XML/XML.GZ paths (default: static + data/raw/speed_vol/*)",
    )
    args = ap.parse_args()

    if args.snapshots:
        paths = [Path(p) for p in args.snapshots]
    else:
        paths = []
        if STATIC_VOL.exists():
            paths.append(STATIC_VOL)
        if RAW_VOL_DIR.exists():
            paths.extend(sorted(RAW_VOL_DIR.glob("rawSpeedVol_*")))
    print(f"scanning {len(paths)} snapshot(s)", flush=True)
    periods = collect_periods(paths)
    print(f"  parsed periods={len(periods)}", flush=True)
    if not periods.empty:
        print(
            f"  time span: {periods['period_from'].min()} → {periods['period_from'].max()}",
            flush=True,
        )

    weights = hourly_weights_from_volumes(periods)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    weights.to_csv(OUT, index=False)
    print(f"wrote {OUT}", flush=True)
    print(weights.to_string(index=False), flush=True)

    if POP_EMP.exists():
        gravity_sanity(POP_EMP)

    # Peak-load scale note from plan: ~682600 pax/day → ~10–15 req/s at peak.
    peak_w = float(weights["weight"].max())
    mean_w = float(weights["weight"].mean())
    print(
        f"\nTOD peak/mean weight = {peak_w / mean_w:.2f}x (source={weights['source'].iloc[0]})",
        flush=True,
    )


if __name__ == "__main__":
    main()
