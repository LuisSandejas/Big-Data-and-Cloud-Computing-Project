"""Build live edge travel times from TD detector snapshots (rawSpeedVol XML).

Data dictionary (dataspec-traffic-data-strategic-major-roads.pdf):
  - lane ``speed``: traffic speed in km/h (int)
  - lane ``valid``: Y = detector online, N = offline → drop N
  - Also drop non-positive speeds (0 / negative sentinels)

Writes ``data/graph/edges_live.parquet`` and validation CSV.
"""

from __future__ import annotations

import argparse
import gzip
import time
from pathlib import Path
from typing import TYPE_CHECKING, Iterable

import numpy as np
import pandas as pd
import pyproj
import requests
from lxml import etree
from scipy.spatial import cKDTree

from pipelines.experiment_log import append_experiment_row

if TYPE_CHECKING:
    from numpy.typing import ArrayLike

EDGES = Path("data/graph/edges.parquet")
NODES = Path("data/graph/nodes.parquet")
DET_MAP = Path("data/graph/detector_to_edge.parquet")
DET_LOC = Path("data/static/traffic_speed_volume_occ_info.csv")
NODE_DISTRICT = Path("data/graph/node_district.parquet")
OUT_LIVE = Path("data/graph/edges_live.parquet")
OUT_VAL = Path("results/live_speed_validation.csv")
RAW_VOL_DIR = Path("data/raw/speed_vol")

RATIO_LO, RATIO_HI = 0.2, 1.2
IDW_RADIUS_M = 3000.0
IDW_POWER = 2.0
SAME_CLASS_BOOST = 5.0
SPEED_FLOOR_KPH = 5.0
MAX_PLAUSIBLE_KPH = 160.0  # soft quality screen above free-flow extremes


def _primary_highway(hw: object) -> str:
    if isinstance(hw, list):
        return str(hw[0]) if hw else "unknown"
    s = str(hw)
    if s.startswith("["):
        s = s.strip("[]'\" ").split(",")[0].strip(" '\"")
    return s


def _read_bytes(path: Path) -> bytes:
    raw = path.read_bytes()
    if path.suffix == ".gz" or raw[:2] == b"\x1f\x8b":
        return gzip.decompress(raw)
    return raw


def parse_raw_speed_vol_lanes(snapshot_file: str | Path) -> tuple[pd.DataFrame, dict]:
    """Parse one rawSpeedVol XML into per-lane rows + drop statistics.

    Returns
    -------
    lanes : DataFrame
        Columns detector_id, lane_id, speed, valid (raw, before filtering).
    stats : dict
        Counts of total / dropped_invalid / dropped_nonpositive / kept.
    """
    path = Path(snapshot_file)
    root = etree.fromstring(_read_bytes(path))
    periods = root.findall(".//period")
    if not periods:
        raise ValueError(f"no <period> in {path}")
    period = periods[-1]  # latest 30s window in the file

    rows = []
    for det in period.findall(".//detector"):
        did = (det.findtext("detector_id") or "").strip()
        if not did:
            continue
        for lane in det.findall(".//lanes/lane"):
            valid = (lane.findtext("valid") or "").strip().upper()
            speed_txt = lane.findtext("speed")
            try:
                speed = float(speed_txt)
            except (TypeError, ValueError):
                speed = float("nan")
            rows.append(
                {
                    "detector_id": did,
                    "lane_id": (lane.findtext("lane_id") or "").strip(),
                    "speed": speed,
                    "valid": valid,
                }
            )
    lanes = pd.DataFrame(rows)
    n = len(lanes)
    drop_invalid = int((lanes["valid"] != "Y").sum()) if n else 0
    # Among valid==Y, drop non-positive / non-finite / absurd speeds.
    mask_y = lanes["valid"] == "Y" if n else pd.Series([], dtype=bool)
    bad_speed = mask_y & (
        ~np.isfinite(lanes["speed"]) | (lanes["speed"] <= 0) | (lanes["speed"] > MAX_PLAUSIBLE_KPH)
    )
    drop_speed = int(bad_speed.sum()) if n else 0
    kept = lanes.loc[mask_y & ~bad_speed].copy() if n else lanes
    stats = {
        "snapshot": str(path),
        "lane_readings_total": n,
        "dropped_valid_N": drop_invalid,
        "dropped_nonpositive_or_implausible_speed": drop_speed,
        "kept_lane_readings": int(len(kept)),
        "dropped_total": drop_invalid + drop_speed,
    }
    return kept, stats


def detector_mean_speeds(valid_lanes: pd.DataFrame) -> pd.DataFrame:
    """Mean lane speed (kph) per detector after quality filter."""
    if valid_lanes.empty:
        return pd.DataFrame(columns=["detector_id", "speed_kph"])
    return (
        valid_lanes.groupby("detector_id", as_index=False)["speed"]
        .mean()
        .rename(columns={"speed": "speed_kph"})
    )


def _edge_table() -> pd.DataFrame:
    edges = pd.read_parquet(EDGES).reset_index(drop=True)
    edges["edge_id"] = np.arange(len(edges), dtype=np.int64)
    edges["highway_primary"] = edges["highway"].map(_primary_highway)
    nodes = pd.read_parquet(NODES).set_index("osmid")[["x", "y"]]
    edges = edges.join(nodes.rename(columns={"x": "ux", "y": "uy"}), on="u")
    edges = edges.join(nodes.rename(columns={"x": "vx", "y": "vy"}), on="v")
    edges["mid_lon"] = 0.5 * (edges["ux"] + edges["vx"])
    edges["mid_lat"] = 0.5 * (edges["uy"] + edges["vy"])
    return edges


def _project_hk1980(lons: ArrayLike, lats: ArrayLike) -> np.ndarray:
    tf = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:2326", always_xy=True)
    e, n = tf.transform(np.asarray(lons, dtype=float), np.asarray(lats, dtype=float))
    return np.column_stack([e, n])


def _detector_xy(det_ids: Iterable[str]) -> pd.DataFrame:
    loc = pd.read_csv(DET_LOC)
    loc["detector_id"] = loc["AID_ID_Number"].astype(str)
    loc = loc[loc["detector_id"].isin(set(map(str, det_ids)))].copy()
    if {"Easting", "Northing"}.issubset(loc.columns):
        xy = loc[["Easting", "Northing"]].to_numpy(dtype=float)
    else:
        xy = _project_hk1980(loc["Longitude"], loc["Latitude"])
    loc["easting"] = xy[:, 0]
    loc["northing"] = xy[:, 1]
    return loc[["detector_id", "easting", "northing"]]


def _clip_ratio(r: pd.Series | np.ndarray) -> np.ndarray:
    return np.clip(np.asarray(r, dtype=float), RATIO_LO, RATIO_HI)


def _district_for_edges(edges: pd.DataFrame) -> pd.Series:
    """Assign district via the edge's ``u`` node when available."""
    if not NODE_DISTRICT.exists():
        return pd.Series(["__none__"] * len(edges), index=edges.index)
    nd = pd.read_parquet(NODE_DISTRICT)[["node_id", "district"]]
    m = edges[["u"]].merge(nd, left_on="u", right_on="node_id", how="left")
    return m["district"].fillna("__none__")


def _idw_predict(
    query_xy: np.ndarray,
    query_hw: np.ndarray,
    src_xy: np.ndarray,
    src_ratio: np.ndarray,
    src_hw: np.ndarray,
    radius: float = IDW_RADIUS_M,
) -> tuple[np.ndarray, np.ndarray]:
    """IDW ratios for query points; returns (ratio_or_nan, used_mask)."""
    n_q = len(query_xy)
    out = np.full(n_q, np.nan, dtype=float)
    used = np.zeros(n_q, dtype=bool)
    if len(src_xy) == 0:
        return out, used
    tree = cKDTree(src_xy)
    neighbours = tree.query_ball_point(query_xy, r=radius)
    for i, idxs in enumerate(neighbours):
        if not idxs:
            continue
        idxs = np.asarray(idxs, dtype=int)
        d = np.linalg.norm(src_xy[idxs] - query_xy[i], axis=1)
        d = np.maximum(d, 1.0)  # avoid blow-up at coincident points
        w = 1.0 / (d**IDW_POWER)
        same = src_hw[idxs] == query_hw[i]
        if np.any(same):
            w = np.where(same, w * SAME_CLASS_BOOST, w)
        out[i] = float(np.sum(w * src_ratio[idxs]) / np.sum(w))
        used[i] = True
    return out, used


def build_edges_live(
    snapshot_file: str | Path,
    *,
    write_path: str | Path | None = None,
) -> tuple[pd.DataFrame, dict]:
    """Turn a rawSpeedVol snapshot into a live edge table.

    Parameters
    ----------
    snapshot_file :
        Path to rawSpeedVol XML (optionally ``.gz``).
    write_path :
        If set, write parquet there; if None and this is the default workflow,
        caller decides. Pass ``OUT_LIVE`` to overwrite the canonical file.

    Returns
    -------
    edges_live, info
    """
    valid_lanes, drop_stats = parse_raw_speed_vol_lanes(snapshot_file)
    det_speed = detector_mean_speeds(valid_lanes)

    edges = _edge_table()
    mapping = pd.read_parquet(DET_MAP)
    mapping = mapping[mapping["matched"]].copy()
    mapping["edge_id"] = mapping["edge_id"].astype(int)
    mapping["detector_id"] = mapping["detector_id"].astype(str)

    measured = mapping.merge(det_speed, on="detector_id", how="inner")
    measured = measured.rename(columns={"speed_kph": "det_speed_kph"})
    # OSM free-flow on the snapped edge.
    measured = measured.merge(
        edges[["edge_id", "speed_kph", "highway_primary"]].rename(
            columns={"speed_kph": "osm_speed_kph"}
        ),
        on="edge_id",
        how="left",
    )
    measured["ratio"] = _clip_ratio(
        (measured["det_speed_kph"] / measured["osm_speed_kph"].replace(0, np.nan)).to_numpy()
    )

    # Aggregate multiple detectors on the same edge.
    edge_meas = measured.groupby("edge_id", as_index=False).agg(
        meas_speed_kph=("det_speed_kph", "mean"),
        live_ratio_measured=("ratio", "mean"),
        n_detectors=("detector_id", "count"),
    )
    edge_meas["live_ratio_measured"] = _clip_ratio(edge_meas["live_ratio_measured"])
    edges = edges.merge(edge_meas, on="edge_id", how="left")

    # Source detector points for IDW (one row per matched detector with speed).
    det_xy = _detector_xy(measured["detector_id"])
    det_feat = measured.merge(det_xy, on="detector_id", how="inner").dropna(
        subset=["ratio", "easting", "northing"]
    )

    src_xy = det_feat[["easting", "northing"]].to_numpy(dtype=float)
    src_ratio = det_feat["ratio"].to_numpy(dtype=float)
    src_hw = det_feat["highway_primary"].astype(str).to_numpy()

    edge_xy = _project_hk1980(edges["mid_lon"], edges["mid_lat"])
    edge_hw = edges["highway_primary"].astype(str).to_numpy()
    idw_ratio, idw_ok = _idw_predict(edge_xy, edge_hw, src_xy, src_ratio, src_hw)

    # District / global medians from *measured* edge ratios.
    edges["district"] = _district_for_edges(edges)
    measured_mask = edges["meas_speed_kph"].notna() & np.isfinite(edges["live_ratio_measured"])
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
            live_ratio[i] = edges.iloc[i]["live_ratio_measured"]
            source[i] = "measured"
        elif idw_ok[i]:
            live_ratio[i] = float(np.clip(idw_ratio[i], RATIO_LO, RATIO_HI))
            source[i] = "interpolated"
        else:
            d = edges.iloc[i]["district"]
            live_ratio[i] = float(np.clip(dist_med.get(d, global_med), RATIO_LO, RATIO_HI))
            source[i] = "fallback"

    live_speed = np.maximum(edges["speed_kph"].to_numpy(dtype=float) * live_ratio, SPEED_FLOOR_KPH)
    # travel_time from length (metres) and speed (km/h) → seconds
    live_tt = edges["length"].to_numpy(dtype=float) / (live_speed / 3.6)

    out = edges[["u", "v", "length", "speed_kph", "travel_time", "highway", "edge_id"]].copy()
    out["live_ratio"] = live_ratio
    out["live_speed_kph"] = live_speed
    out["live_travel_time"] = live_tt
    out["source"] = source

    shares = out["source"].value_counts(normalize=True).to_dict()
    info = {
        **drop_stats,
        "n_edges": len(out),
        "n_measured_edges": int((out["source"] == "measured").sum()),
        "n_interpolated": int((out["source"] == "interpolated").sum()),
        "n_fallback": int((out["source"] == "fallback").sum()),
        "share_measured": float(shares.get("measured", 0.0)),
        "share_interpolated": float(shares.get("interpolated", 0.0)),
        "share_fallback": float(shares.get("fallback", 0.0)),
        "median_live_ratio": float(np.median(live_ratio)),
        "global_median_measured_ratio": global_med,
    }

    if write_path is not None:
        path = Path(write_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        out.to_parquet(path, index=False)
        info["wrote"] = str(path)
    return out, info


def leave_one_out_validation(snapshot_file: str | Path) -> pd.DataFrame:
    """Hide each matched detector, IDW-predict its ratio from the others."""
    valid_lanes, _ = parse_raw_speed_vol_lanes(snapshot_file)
    det_speed = detector_mean_speeds(valid_lanes).rename(columns={"speed_kph": "det_speed_kph"})
    edges = _edge_table()
    mapping = pd.read_parquet(DET_MAP)
    mapping = mapping[mapping["matched"]].copy()
    mapping["edge_id"] = mapping["edge_id"].astype(int)

    feats = (
        mapping.merge(det_speed, on="detector_id", how="inner")
        .merge(
            edges[["edge_id", "speed_kph", "highway_primary"]].rename(
                columns={"speed_kph": "osm_speed_kph"}
            ),
            on="edge_id",
            how="left",
        )
        .merge(_detector_xy(mapping["detector_id"]), on="detector_id", how="inner")
    )
    feats["true_ratio"] = _clip_ratio(
        (feats["det_speed_kph"] / feats["osm_speed_kph"].replace(0, np.nan)).to_numpy()
    )
    feats = feats.dropna(subset=["true_ratio", "easting", "northing"]).reset_index(drop=True)

    rows = []
    xy = feats[["easting", "northing"]].to_numpy(dtype=float)
    ratios = feats["true_ratio"].to_numpy(dtype=float)
    hws = feats["highway_primary"].astype(str).to_numpy()
    for i in range(len(feats)):
        mask = np.ones(len(feats), dtype=bool)
        mask[i] = False
        pred, ok = _idw_predict(
            xy[i : i + 1],
            hws[i : i + 1],
            xy[mask],
            ratios[mask],
            hws[mask],
        )
        if not ok[0]:
            pred_r = float(np.median(ratios[mask])) if mask.any() else 1.0
            pred_r = float(np.clip(pred_r, RATIO_LO, RATIO_HI))
            method = "fallback_median"
        else:
            pred_r = float(np.clip(float(pred[0]), RATIO_LO, RATIO_HI))
            method = "idw"
        true_r = float(ratios[i])
        rows.append(
            {
                "detector_id": feats.iloc[i]["detector_id"],
                "edge_id": int(feats.iloc[i]["edge_id"]),
                "true_ratio": true_r,
                "pred_ratio": pred_r,
                "abs_error": abs(pred_r - true_r),
                "method": method,
            }
        )
    return pd.DataFrame(rows)


def fetch_raw_speed_vol(dest: Path) -> Path:
    """Download the current TD rawSpeedVol XML to ``dest``."""
    url = "https://resource.data.one.gov.hk/td/traffic-detectors/rawSpeedVol-all.xml"
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(r.content)
    return dest


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_live_speeds`` (see module docstring)."""
    run_started = time.perf_counter()
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--snapshot",
        default="data/static/rawSpeedVol-all.xml",
        help="rawSpeedVol XML used for the canonical edges_live.parquet",
    )
    args = ap.parse_args()

    print("=== 1) Quality filter (data dictionary: valid Y/N; drop speed<=0) ===", flush=True)
    _, drop_stats = parse_raw_speed_vol_lanes(args.snapshot)
    for k, v in drop_stats.items():
        print(f"  {k}: {v}", flush=True)

    print("\n=== 2–4) build_edges_live → edges_live.parquet ===", flush=True)
    live, info = build_edges_live(args.snapshot, write_path=OUT_LIVE)
    print(
        f"  edges={info['n_edges']} measured={info['n_measured_edges']} "
        f"({100 * info['share_measured']:.2f}%) "
        f"interpolated={info['n_interpolated']} ({100 * info['share_interpolated']:.2f}%) "
        f"fallback={info['n_fallback']} ({100 * info['share_fallback']:.2f}%)",
        flush=True,
    )
    print(
        f"  median_live_ratio={info['median_live_ratio']:.4f} wrote={info.get('wrote')}",
        flush=True,
    )

    print("\n=== 5) Leave-one-out validation ===", flush=True)
    val = leave_one_out_validation(args.snapshot)
    OUT_VAL.parent.mkdir(parents=True, exist_ok=True)
    val.to_csv(OUT_VAL, index=False)
    mae = float(val["abs_error"].mean())
    corr = float(val["true_ratio"].corr(val["pred_ratio"]))
    print(
        f"  n={len(val)} MAE={mae:.4f} corr={corr:.4f} → {OUT_VAL}",
        flush=True,
    )

    print("\n=== 6) Three snapshots from different times ===", flush=True)
    RAW_VOL_DIR.mkdir(parents=True, exist_ok=True)
    snaps = [Path(args.snapshot)]
    # Fetch two fresher detector feeds (30s cadence in the feed).
    for i in range(2):
        time.sleep(35 if i else 0)
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        dest = RAW_VOL_DIR / f"rawSpeedVol_{ts}.xml"
        try:
            fetch_raw_speed_vol(dest)
            snaps.append(dest)
            print(f"  fetched {dest} bytes={dest.stat().st_size}", flush=True)
        except Exception as e:
            print(f"  fetch failed: {e}", flush=True)
        if i == 0:
            time.sleep(35)

    # Deduplicate by content hash if fetches were identical.
    uniq = []
    seen = set()
    import hashlib

    for p in snaps:
        h = hashlib.md5(Path(p).read_bytes()).hexdigest()
        if h in seen:
            print(f"  skip duplicate content {p}", flush=True)
            continue
        seen.add(h)
        uniq.append(Path(p))
    # If still <3 unique, also try archived irn files are NOT usable; keep what we have
    # and note it. Optionally duplicate-time variants from periods inside one file —
    # prefer reporting honestly.
    while len(uniq) < 3 and snaps:
        # Re-fetch once more
        time.sleep(40)
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        dest = RAW_VOL_DIR / f"rawSpeedVol_{ts}.xml"
        try:
            fetch_raw_speed_vol(dest)
            h = hashlib.md5(dest.read_bytes()).hexdigest()
            if h not in seen:
                seen.add(h)
                uniq.append(dest)
                print(f"  fetched extra {dest}", flush=True)
            else:
                print(f"  still duplicate {dest}", flush=True)
                break
        except Exception as e:
            print(f"  extra fetch failed: {e}", flush=True)
            break

    print(f"  using {len(uniq)} unique snapshot(s)", flush=True)
    medians = []
    for p in uniq:
        _df, inf = build_edges_live(p, write_path=None)
        medians.append((str(p), inf["median_live_ratio"], inf["n_measured_edges"]))
        print(
            f"  {p.name}: median_live_ratio={inf['median_live_ratio']:.4f} "
            f"measured_edges={inf['n_measured_edges']} "
            f"dropped={inf['dropped_total']}",
            flush=True,
        )

    print("\n========== LIVE SPEED SUMMARY ==========")
    print(
        f"Dropped readings: {drop_stats['dropped_total']} "
        f"(valid=N: {drop_stats['dropped_valid_N']}, "
        f"speed<=0 or >{MAX_PLAUSIBLE_KPH}: "
        f"{drop_stats['dropped_nonpositive_or_implausible_speed']}) "
        f"of {drop_stats['lane_readings_total']}"
    )
    print(
        f"Source shares: measured={100 * info['share_measured']:.2f}% "
        f"interpolated={100 * info['share_interpolated']:.2f}% "
        f"fallback={100 * info['share_fallback']:.2f}%"
    )
    print(f"LOO MAE={mae:.4f} corr={corr:.4f}")
    print("Median live_ratio across snapshots:")
    for name, med, nm in medians:
        print(f"  {Path(name).name}: {med:.4f} (measured edges={nm})")
    print("========================================\n")
    append_experiment_row(
        "live_speed_runs",
        {
            "wall_seconds": time.perf_counter() - run_started,
            "snapshot": str(args.snapshot),
            "n_edges": info["n_edges"],
            "n_measured_edges": info["n_measured_edges"],
            "share_measured": info["share_measured"],
            "share_interpolated": info["share_interpolated"],
            "share_fallback": info["share_fallback"],
            "loo_n": len(val),
            "loo_mae_ratio": mae,
            "loo_correlation": corr,
            "n_unique_snapshots": len(uniq),
        },
        config={
            "workers": 1,
            "batch_size": len(uniq),
            "edges_path": EDGES,
        },
    )


if __name__ == "__main__":
    main()
