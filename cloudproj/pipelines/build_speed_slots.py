"""Build edges_live per 15-minute TOD slot from historical rawSpeedVol dumps.

For each HHMM slot, take the median congestion ratio across available days,
then write ``data/graph/speed_slots/edges_HHMM.parquet``. Also writes
``data/graph/speed_slots/index.parquet`` listing slots.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

from pipelines.build_live_speeds import (
    DET_MAP,
    RATIO_HI,
    RATIO_LO,
    SPEED_FLOOR_KPH,
    _clip_ratio,
    _district_for_edges,
    _edge_table,
    _idw_predict,
    _project_hk1980,
    detector_mean_speeds,
    parse_raw_speed_vol_lanes,
)

HIST = Path("data/raw/speed_vol_hist")
OUT_DIR = Path("data/graph/speed_slots")
META = Path("results/speed_slots.meta.json")


def detector_ratios_for_snapshot(snapshot: Path) -> pd.DataFrame:
    """Per-detector speed / free-flow ratio for one rawSpeedVol snapshot."""
    lanes, _ = parse_raw_speed_vol_lanes(snapshot)
    det = detector_mean_speeds(lanes)
    if det.empty:
        return pd.DataFrame(
            columns=["detector_id", "edge_id", "det_speed_kph", "ratio", "highway_primary"]
        )
    mapping = pd.read_parquet(DET_MAP)
    mapping = mapping.loc[mapping["matched"], ["detector_id", "edge_id"]].copy()
    mapping["edge_id"] = mapping["edge_id"].astype(int)
    mapping["detector_id"] = mapping["detector_id"].astype(str)
    edges = _edge_table()[["edge_id", "speed_kph", "highway_primary"]].rename(
        columns={"speed_kph": "osm_speed_kph"}
    )
    m = mapping.merge(det, on="detector_id", how="inner")
    m = m.merge(edges, on="edge_id", how="left")
    m["ratio"] = _clip_ratio((m["speed_kph"] / m["osm_speed_kph"].replace(0, np.nan)).to_numpy())
    return m.rename(columns={"speed_kph": "det_speed_kph"})[
        ["detector_id", "edge_id", "det_speed_kph", "ratio", "highway_primary"]
    ]


def build_edges_from_median_ratios(edge_ratio: pd.Series) -> pd.DataFrame:
    """Edge table with live speeds from measured ratios plus IDW fill-in."""
    edges = _edge_table()
    edges = edges.merge(
        edge_ratio.rename("live_ratio_measured").reset_index(),
        on="edge_id",
        how="left",
    )
    measured_mask = edges["live_ratio_measured"].notna() & np.isfinite(edges["live_ratio_measured"])
    edge_xy = _project_hk1980(edges["mid_lon"], edges["mid_lat"])
    edge_hw = edges["highway_primary"].astype(str).to_numpy()
    src_xy = edge_xy[measured_mask.to_numpy()]
    src_ratio = edges.loc[measured_mask, "live_ratio_measured"].to_numpy(dtype=float)
    src_hw = edge_hw[measured_mask.to_numpy()]
    idw_ratio, idw_ok = _idw_predict(edge_xy, edge_hw, src_xy, src_ratio, src_hw)

    edges["district"] = _district_for_edges(edges)
    global_med = float(
        np.nanmedian(edges.loc[measured_mask, "live_ratio_measured"])
        if measured_mask.any()
        else 1.0
    )
    dist_med = (
        edges.loc[measured_mask].groupby("district")["live_ratio_measured"].median().to_dict()
    )

    live_ratio = np.empty(len(edges), dtype=float)
    source = np.empty(len(edges), dtype=object)
    for i in range(len(edges)):
        if measured_mask.iloc[i]:
            live_ratio[i] = float(edges.iloc[i]["live_ratio_measured"])
            source[i] = "measured_median"
        elif idw_ok[i]:
            live_ratio[i] = float(np.clip(idw_ratio[i], RATIO_LO, RATIO_HI))
            source[i] = "interpolated"
        else:
            d = edges.iloc[i]["district"]
            live_ratio[i] = float(dist_med.get(d, global_med))
            source[i] = "fallback"
    live_ratio = _clip_ratio(live_ratio)
    edges["live_ratio"] = live_ratio
    edges["live_source"] = source
    osm = edges["speed_kph"].to_numpy(dtype=float)
    live_kph = np.maximum(osm * live_ratio, SPEED_FLOOR_KPH)
    length = edges["length"].to_numpy(dtype=float)
    edges["live_speed_kph"] = live_kph
    edges["live_travel_time"] = length / (live_kph / 3.6)
    return edges


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_speed_slots`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--hist-root", type=Path, default=HIST)
    args = ap.parse_args()
    root: Path = args.hist_root
    if not root.exists():
        raise SystemExit(f"missing {root} — run download_historical_speeds.py first")

    by_slot: dict[str, list[pd.DataFrame]] = defaultdict(list)
    n_files = 0
    for day_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        for xml in sorted(day_dir.glob("*.xml")):
            slot = xml.stem
            print(f"parse {day_dir.name}/{xml.name}", flush=True)
            try:
                df = detector_ratios_for_snapshot(xml)
            except Exception as e:
                print(f"  fail: {e}", flush=True)
                continue
            if df.empty:
                continue
            by_slot[slot].append(df)
            n_files += 1

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    index_rows = []
    for slot, frames in sorted(by_slot.items()):
        cat = pd.concat(frames, ignore_index=True)
        edge_med = cat.groupby("edge_id")["ratio"].median()
        edges = build_edges_from_median_ratios(edge_med)
        out = OUT_DIR / f"edges_{slot}.parquet"
        cols = [
            c
            for c in [
                "u",
                "v",
                "length",
                "speed_kph",
                "travel_time",
                "highway",
                "live_ratio",
                "live_speed_kph",
                "live_travel_time",
                "live_source",
            ]
            if c in edges.columns
        ]
        edges[cols].to_parquet(out, index=False)
        index_rows.append(
            {
                "slot_hhmm": slot,
                "slot_minutes": int(slot[:2]) * 60 + int(slot[2:]),
                "n_days_snapshots": len(frames),
                "n_measured_edges": int(edge_med.shape[0]),
                "median_live_ratio": float(edges["live_ratio"].median()),
                "path": str(out),
            }
        )
        print(
            f"slot {slot}: measured_edges={len(edge_med)} "
            f"median_ratio={edges['live_ratio'].median():.3f} → {out}",
            flush=True,
        )

    idx = pd.DataFrame(index_rows)
    idx.to_parquet(OUT_DIR / "index.parquet", index=False)
    idx.to_csv(OUT_DIR / "index.csv", index=False)
    meta = {
        "n_files_parsed": n_files,
        "n_slots": len(index_rows),
        "out_dir": str(OUT_DIR),
        "hist_root": str(root),
    }
    META.write_text(json.dumps(meta, indent=2))
    print(json.dumps(meta, indent=2), flush=True)


if __name__ == "__main__":
    main()
