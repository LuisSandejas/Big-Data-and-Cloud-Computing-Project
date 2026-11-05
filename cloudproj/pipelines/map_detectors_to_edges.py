"""Snap TD detectors to nearest OSM edges; build one edge_speed_snapshot.

Writes:
  data/graph/detector_to_edge.parquet
  data/graph/edge_speed_snapshot.parquet
  data/static/speed_mapping_report.txt  (also written by caller / this script)
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import pyproj
from lxml import etree
from scipy.spatial import cKDTree

if TYPE_CHECKING:
    from numpy.typing import ArrayLike

DET_CSV = Path("data/static/traffic_speed_volume_occ_info.csv")
RAW_XML = Path("data/static/rawSpeedVol-all.xml")
EDGES = Path("data/graph/edges.parquet")
NODES = Path("data/graph/nodes.parquet")
OUT_MAP = Path("data/graph/detector_to_edge.parquet")
OUT_SNAP = Path("data/graph/edge_speed_snapshot.parquet")
REPORT = Path("data/static/speed_mapping_report.txt")

MAX_DIST_M = 50.0
# OSM highway preference (higher = better) when several edges are within 50 m.
HIGHWAY_RANK = {
    "motorway": 100,
    "motorway_link": 95,
    "trunk": 90,
    "trunk_link": 85,
    "primary": 80,
    "primary_link": 75,
    "secondary": 70,
    "secondary_link": 65,
    "tertiary": 60,
    "tertiary_link": 55,
    "unclassified": 40,
    "residential": 35,
    "living_street": 30,
    "service": 10,
}


def _primary_highway(hw: object) -> str:
    if isinstance(hw, list):
        return str(hw[0]) if hw else "unknown"
    s = str(hw)
    if s.startswith("["):
        # stringified list from parquet
        s = s.strip("[]'\" ").split(",")[0].strip(" '\"")
    return s


def highway_rank(hw: object) -> int:
    """Rank of an OSM highway class (higher = more major road)."""
    return HIGHWAY_RANK.get(_primary_highway(hw), 20)


def build_edge_midpoints(edges: pd.DataFrame, nodes: pd.DataFrame) -> pd.DataFrame:
    """Edge table with ``edge_id``, midpoint lon/lat and bearing."""
    node_xy = nodes.set_index("osmid")[["x", "y"]]
    e = edges.copy()
    e["edge_id"] = np.arange(len(e), dtype=np.int64)
    e = e.join(node_xy.rename(columns={"x": "ux", "y": "uy"}), on="u")
    e = e.join(node_xy.rename(columns={"x": "vx", "y": "vy"}), on="v")
    e = e.dropna(subset=["ux", "uy", "vx", "vy"])
    e["mid_lon"] = 0.5 * (e["ux"] + e["vx"])
    e["mid_lat"] = 0.5 * (e["uy"] + e["vy"])
    # Bearing of directed edge (degrees clockwise from north).
    dlon = np.radians(e["vx"] - e["ux"])
    lat1 = np.radians(e["uy"])
    lat2 = np.radians(e["vy"])
    x = np.sin(dlon) * np.cos(lat2)
    y = np.cos(lat1) * np.sin(lat2) - np.sin(lat1) * np.cos(lat2) * np.cos(dlon)
    e["bearing_deg"] = (np.degrees(np.arctan2(x, y)) + 360.0) % 360.0
    return e


def project_hk1980(lons: ArrayLike, lats: ArrayLike) -> np.ndarray:
    """WGS84 lon/lat -> HK1980 Grid easting/northing (metres)."""
    tf = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:2326", always_xy=True)
    e, n = tf.transform(np.asarray(lons, dtype=float), np.asarray(lats, dtype=float))
    return np.column_stack([e, n])


def parse_direction_bearing(direction: str) -> float | None:
    """Map TD Direction labels to a rough compass bearing."""
    if not isinstance(direction, str) or not direction.strip():
        return None
    d = direction.strip().lower()
    table = {
        "north": 0.0,
        "north east": 45.0,
        "east": 90.0,
        "south east": 135.0,
        "south": 180.0,
        "south west": 225.0,
        "west": 270.0,
        "north west": 315.0,
    }
    return table.get(d)


def angle_diff(a: float, b: float) -> float:
    """Smallest absolute difference between two bearings, in degrees."""
    return abs((a - b + 180.0) % 360.0 - 180.0)


def snap_detectors(det: pd.DataFrame, edges_m: pd.DataFrame) -> pd.DataFrame:
    """Match each TD detector to an edge within ``MAX_DIST_M``.

    Prefers higher road class, then direction agreement, then distance.
    """
    edge_xy = project_hk1980(edges_m["mid_lon"].values, edges_m["mid_lat"].values)
    tree = cKDTree(edge_xy)

    # Query candidates within 50 m (use Easting/Northing from CSV when present).
    if {"Easting", "Northing"}.issubset(det.columns):
        det_xy = det[["Easting", "Northing"]].to_numpy(dtype=float)
    else:
        det_xy = project_hk1980(det["Longitude"].values, det["Latitude"].values)

    # Slightly larger radius then filter — KD-tree Euclidean ≈ metres in HK1980.
    idxs_list = tree.query_ball_point(det_xy, r=MAX_DIST_M)

    rows = []
    for i, idxs in enumerate(idxs_list):
        aid = det.iloc[i]["AID_ID_Number"]
        if not idxs:
            rows.append(
                {
                    "detector_id": aid,
                    "edge_id": None,
                    "u": None,
                    "v": None,
                    "dist_m": None,
                    "highway": None,
                    "matched": False,
                }
            )
            continue
        cand = edges_m.iloc[idxs].copy()
        dxy = edge_xy[idxs] - det_xy[i]
        cand = cand.assign(dist_m=np.sqrt((dxy**2).sum(axis=1)))
        cand = cand[cand["dist_m"] <= MAX_DIST_M]
        if cand.empty:
            rows.append(
                {
                    "detector_id": aid,
                    "edge_id": None,
                    "u": None,
                    "v": None,
                    "dist_m": None,
                    "highway": None,
                    "matched": False,
                }
            )
            continue
        cand = cand.assign(hw_rank=cand["highway"].map(highway_rank))
        det_bearing = parse_direction_bearing(str(det.iloc[i].get("Direction", "")))
        if det_bearing is not None:
            cand = cand.assign(
                dir_penalty=cand["bearing_deg"].map(
                    lambda b: angle_diff(float(b), det_bearing)  # noqa: B023 (used immediately)
                )
            )
        else:
            cand = cand.assign(dir_penalty=0.0)
        # Prefer higher road class, then direction agreement, then distance.
        cand = cand.sort_values(
            by=["hw_rank", "dir_penalty", "dist_m"],
            ascending=[False, True, True],
        )
        best = cand.iloc[0]
        rows.append(
            {
                "detector_id": aid,
                "edge_id": int(best["edge_id"]),
                "u": int(best["u"]),
                "v": int(best["v"]),
                "dist_m": float(best["dist_m"]),
                "highway": _primary_highway(best["highway"]),
                "matched": True,
            }
        )
    return pd.DataFrame(rows)


def parse_detector_speeds(xml_path: Path) -> pd.DataFrame:
    """Mean valid lane speed (kph) per detector_id from rawSpeedVol XML."""
    root = etree.parse(str(xml_path)).getroot()
    # Use the latest period in the file.
    periods = root.findall(".//period")
    if not periods:
        raise RuntimeError(f"no <period> in {xml_path}")
    period = periods[-1]
    rows = []
    for det in period.findall(".//detector"):
        did = det.findtext("detector_id")
        speeds = []
        for lane in det.findall(".//lane"):
            if (lane.findtext("valid") or "").strip().upper() != "Y":
                continue
            try:
                speeds.append(float(lane.findtext("speed")))
            except (TypeError, ValueError):
                continue
        if did and speeds:
            rows.append({"detector_id": did, "speed_kph": float(np.mean(speeds))})
    return pd.DataFrame(rows)


def build_edge_speed_snapshot(mapping: pd.DataFrame, speeds: pd.DataFrame) -> pd.DataFrame:
    """Mean detector speed per matched edge."""
    m = mapping[mapping["matched"]].merge(speeds, on="detector_id", how="inner")
    if m.empty:
        return pd.DataFrame(columns=["edge_id", "u", "v", "speed_kph", "n_detectors"])
    g = m.groupby(["edge_id", "u", "v"], as_index=False).agg(
        speed_kph=("speed_kph", "mean"), n_detectors=("detector_id", "count")
    )
    return g


def write_report(
    *,
    det: pd.DataFrame,
    feed_ids: set[str],
    mapping: pd.DataFrame,
    snap: pd.DataFrame,
    n_edges: int,
    other_geom_notes: str,
    n_in_bbox: int,
    matched_in_bbox: int,
) -> str:
    """Write and return the detector-mapping coverage report."""
    csv_ids = set(det["AID_ID_Number"].astype(str))
    inter = csv_ids & feed_ids
    matched = int(mapping["matched"].sum())
    edges_with = snap["edge_id"].nunique() if len(snap) else 0
    coverage = 100.0 * edges_with / n_edges if n_edges else 0.0
    lines = [
        "Speed / detector → OSM mapping report",
        "=====================================",
        "",
        "1) traffic_speed_volume_occ_info.csv (detector locations)",
        f"   rows: {len(det)}",
        f"   columns: {list(det.columns)}",
        "   coordinates: YES (Latitude, Longitude, Easting, Northing)",
        "   detector ID column: AID_ID_Number (e.g. AID01101)",
        "   link to irn_id / segment_id: NONE (0 overlap with speed_segments_info.irn_id)",
        "",
        "2) rawSpeedVol-all.xml (detector feed)",
        f"   unique detector_id values: {len(feed_ids)}",
        f"   ID overlap with detector CSV: {len(inter)} / {len(csv_ids)} CSV "
        f"({len(inter) / len(csv_ids) * 100:.1f}%); feed⊆CSV={feed_ids <= csv_ids}",
        "   payload: per-detector lanes with speed / occupancy / volume (not irn segments)",
        "",
        "3) Other static files with irn_id + geometry",
        other_geom_notes,
        "",
        "4) Feasibility decision",
        "   Detectors HAVE coordinates and IDs match the rawSpeedVol feed.",
        "   => Implemented KD-tree snap to OSM edge midpoints (EPSG:2326), max 50 m,",
        "      preferring higher OSM highway class then direction agreement.",
        "",
        "5) Snap results",
        f"   detectors matched within {MAX_DIST_M:.0f} m: {matched} / {len(mapping)} "
        f"({100.0 * matched / len(mapping):.1f}%)",
        f"   detectors inside the OSM graph bbox: {n_in_bbox} / {len(mapping)}; "
        f"matched among those: {matched_in_bbox} / {n_in_bbox} "
        f"({100.0 * matched_in_bbox / max(n_in_bbox, 1):.1f}%)",
        f"   OSM edges with ≥1 detector: {edges_with} / {n_edges} ({coverage:.2f}%)",
        f"   wrote: {OUT_MAP}",
        f"   wrote: {OUT_SNAP}  (rows={len(snap)})",
        "",
        "Note: detectors with no drivable OSM edge midpoint within the snap radius",
        "stay unmatched. Edge coverage % is low because TD covers strategic corridors",
        "while OSM includes many service/residential edges. Fallback",
        "congestion-by-region was NOT needed.",
        "",
    ]
    text = "\n".join(lines)
    REPORT.write_text(text)
    return text


def main() -> None:
    """CLI entry point: ``python -m pipelines.map_detectors_to_edges`` (see module docstring)."""
    det = pd.read_csv(DET_CSV)
    edges = pd.read_parquet(EDGES)
    nodes = pd.read_parquet(NODES)
    edges_m = build_edge_midpoints(edges, nodes)

    mapping = snap_detectors(det, edges_m)
    OUT_MAP.parent.mkdir(parents=True, exist_ok=True)
    mapping.to_parquet(OUT_MAP, index=False)

    if not RAW_XML.exists():
        raise SystemExit(f"missing {RAW_XML}; fetch rawSpeedVol-all.xml first")
    speeds = parse_detector_speeds(RAW_XML)
    snap = build_edge_speed_snapshot(mapping, speeds)
    snap.to_parquet(OUT_SNAP, index=False)

    root = etree.parse(str(RAW_XML)).getroot()
    feed_ids = {el.text.strip() for el in root.iter("detector_id") if el.text}

    other = "\n".join(
        [
            "   - speed_segments_info.csv: has irn_id but NO coordinates",
            "   - CENTERLINE.gml (~482 MB, already local): road geometry but NO irn_id/"
            "segment_id (prior id_match_report)",
            "   - speed_now.xml / data/raw/speed/*.xml.gz: irn segment speeds, no geometry",
            "   - No other downloaded static file pairs irn_id with geometry",
            "   - Did not download RdNet_IRNP.gdb.zip / extra GML (likely >100 MB)",
        ]
    )
    minx, maxx = float(nodes["x"].min()), float(nodes["x"].max())
    miny, maxy = float(nodes["y"].min()), float(nodes["y"].max())
    in_bbox = det["Longitude"].between(minx, maxx) & det["Latitude"].between(miny, maxy)
    in_ids = set(det.loc[in_bbox, "AID_ID_Number"].astype(str))
    matched_in_bbox = int(
        mapping[mapping["detector_id"].isin(in_ids) & mapping["matched"]].shape[0]
    )
    report = write_report(
        det=det,
        feed_ids=feed_ids,
        mapping=mapping,
        snap=snap,
        n_edges=len(edges),
        other_geom_notes=other,
        n_in_bbox=int(in_bbox.sum()),
        matched_in_bbox=matched_in_bbox,
    )
    print(report)
    print(
        f"matched={int(mapping['matched'].sum())} "
        f"edge_speed_rows={len(snap)} "
        f"coverage_pct={100.0 * (snap['edge_id'].nunique() if len(snap) else 0) / len(edges):.2f}"
    )


if __name__ == "__main__":
    main()
