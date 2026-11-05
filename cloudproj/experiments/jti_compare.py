"""Compare TD Journey Time Indicators (2nd gen) against hub ETAs.

Fetches ``Journeytimev2.xml`` (every ~2 min). Snaps LOCATION_ID /
DESTINATION_ID to nearest hubs via ``data/static/jti_anchors.csv``, then
compares JTI minutes to:
  - free-flow hub_matrix travel time
  - live-speed Dijkstra on ``edges_live.parquet`` (when present)

Writes ``results/jti_eta_comparison.csv``.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import networkx as nx
import numpy as np
import pandas as pd
import requests
from lxml import etree
from scipy.spatial import cKDTree

from pipelines.experiment_log import append_experiment_row

JTI_URL = "https://resource.data.one.gov.hk/td/jss/Journeytimev2.xml"
ANCHORS = Path("data/static/jti_anchors.csv")
HUBS = Path("data/graph/hubs.parquet")
NODES = Path("data/graph/nodes.parquet")
MATRIX = Path("data/graph/hub_matrix.parquet")
EDGES = Path("data/graph/edges.parquet")
EDGES_LIVE = Path("data/graph/edges_live.parquet")
OUT = Path("results/jti_eta_comparison.csv")
NS = {"td": "http://data.one.gov.hk/td"}


def fetch_jti(path: Path | None = None) -> pd.DataFrame:
    """Parse TD Journey Time Indicators from ``path`` or download the live feed."""
    if path and Path(path).exists():
        raw = Path(path).read_bytes()
    else:
        r = requests.get(JTI_URL, timeout=30)
        r.raise_for_status()
        raw = r.content
        Path("data/static/Journeytimev2.xml").write_bytes(raw)
    root = etree.fromstring(raw)
    rows = []
    for j in root.findall(".//{http://data.one.gov.hk/td}jtis_journey_time"):

        def t(tag: str) -> str:
            el = j.find(f"{{http://data.one.gov.hk/td}}{tag}")  # noqa: B023 (called in this iteration)
            return (el.text or "").strip() if el is not None else ""

        rows.append(
            {
                "location_id": t("LOCATION_ID"),
                "destination_id": t("DESTINATION_ID"),
                "capture_date": t("CAPTURE_DATE"),
                "journey_type": t("JOURNEY_TYPE"),
                "journey_data": t("JOURNEY_DATA"),
                "colour_id": t("COLOUR_ID"),
            }
        )
    df = pd.DataFrame(rows)
    # type 1 = journey time in minutes; others may be codes / messages
    df = df[df["journey_type"] == "1"].copy()
    df["jti_minutes"] = pd.to_numeric(df["journey_data"], errors="coerce")
    return df.dropna(subset=["jti_minutes"])


def hub_table() -> pd.DataFrame:
    """Hubs table joined with hub node lon/lat."""
    hubs = pd.read_parquet(HUBS)
    nodes = pd.read_parquet(NODES).set_index("osmid")[["x", "y"]]
    return hubs.join(nodes, on="node_id")


def snap_anchors_to_hubs(hubs: pd.DataFrame) -> pd.DataFrame:
    """Attach the nearest hub (and snap distance) to each JTI anchor point."""
    anchors = pd.read_csv(ANCHORS, comment="#")
    xy = hubs[["x", "y"]].to_numpy(dtype=float)
    tree = cKDTree(xy)
    pts = anchors[["lon", "lat"]].to_numpy(dtype=float)
    dist_deg, idx = tree.query(pts, k=1)
    # rough metres: 1 deg ≈ 111 km at equator; HK ~102 km/deg lon
    dist_m = dist_deg * 111_000
    out = anchors.copy()
    out["hub_id"] = hubs.iloc[idx]["hub_id"].to_numpy()
    out["hub_district"] = hubs.iloc[idx]["district"].to_numpy()
    out["snap_m"] = dist_m
    return out


def live_graph() -> nx.DiGraph:
    """Routing digraph weighted by live travel time (static if no live table)."""
    path = EDGES_LIVE if EDGES_LIVE.exists() else EDGES
    edges = pd.read_parquet(path)
    weight = "live_travel_time" if "live_travel_time" in edges.columns else "travel_time"
    G = nx.DiGraph()
    for row in edges.itertuples(index=False):
        u, v, w = int(row.u), int(row.v), float(getattr(row, weight))
        if not np.isfinite(w) or w <= 0:
            continue
        if G.has_edge(u, v):
            G[u][v]["w"] = min(G[u][v]["w"], w)
        else:
            G.add_edge(u, v, w=w)
    return G


def dijkstra_minutes(G: nx.DiGraph, src_node: int, dst_node: int) -> float:
    """Shortest travel time in minutes, or NaN if there is no path."""
    try:
        sec = nx.shortest_path_length(G, src_node, dst_node, weight="w")
        return float(sec) / 60.0
    except (nx.NetworkXNoPath, nx.NodeNotFound):
        return float("nan")


def main() -> None:
    """CLI entry point: ``python -m experiments.jti_compare`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--jti-xml", default=None, help="Optional local Journeytimev2.xml")
    ap.add_argument("--max-snap-m", type=float, default=3500.0)
    args = ap.parse_args()

    jti = fetch_jti(args.jti_xml)
    hubs = hub_table()
    snapped = snap_anchors_to_hubs(hubs)
    by_id = snapped.set_index("id")
    matrix = pd.read_parquet(MATRIX)
    mat = {
        (int(r.src_hub), int(r.dst_hub)): float(r.seconds) / 60.0
        for r in matrix.itertuples(index=False)
    }
    hub_node = {int(r.hub_id): int(r.node_id) for r in hubs.itertuples(index=False)}

    print("building live/free-flow graph for path ETAs…", flush=True)
    G_live = live_graph()
    # Free-flow graph from base edges.
    edges = pd.read_parquet(EDGES)
    G_ff = nx.DiGraph()
    for row in edges.itertuples(index=False):
        u, v, w = int(row.u), int(row.v), float(row.travel_time)
        if G_ff.has_edge(u, v):
            G_ff[u][v]["w"] = min(G_ff[u][v]["w"], w)
        else:
            G_ff.add_edge(u, v, w=w)

    rows = []
    skipped = 0
    for r in jti.itertuples(index=False):
        if r.location_id not in by_id.index or r.destination_id not in by_id.index:
            skipped += 1
            continue
        o = by_id.loc[r.location_id]
        d = by_id.loc[r.destination_id]
        if float(o.snap_m) > args.max_snap_m or float(d.snap_m) > args.max_snap_m:
            skipped += 1
            continue
        src_h, dst_h = int(o.hub_id), int(d.hub_id)
        ff_hub = mat.get((src_h, dst_h), float("nan"))
        live_m = dijkstra_minutes(G_live, hub_node[src_h], hub_node[dst_h])
        ff_path = dijkstra_minutes(G_ff, hub_node[src_h], hub_node[dst_h])
        rows.append(
            {
                "location_id": r.location_id,
                "destination_id": r.destination_id,
                "capture_date": r.capture_date,
                "jti_minutes": float(r.jti_minutes),
                "src_hub": src_h,
                "dst_hub": dst_h,
                "src_district": o.hub_district,
                "dst_district": d.hub_district,
                "hub_matrix_min": ff_hub,
                "freeflow_path_min": ff_path,
                "live_path_min": live_m,
                "abs_err_hub": abs(ff_hub - float(r.jti_minutes))
                if np.isfinite(ff_hub)
                else float("nan"),
                "abs_err_live": abs(live_m - float(r.jti_minutes))
                if np.isfinite(live_m)
                else float("nan"),
            }
        )

    out = pd.DataFrame(rows)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(OUT, index=False)
    print(f"compared={len(out)} skipped={skipped} → {OUT}", flush=True)
    if not out.empty:
        append_experiment_row(
            "jti_compare_runs",
            {
                "n_pairs": len(out),
                "skipped": skipped,
                "mae_hub_minutes": float(out["abs_err_hub"].mean()),
                "mae_live_minutes": float(out["abs_err_live"].mean()),
                "mae_freeflow_minutes": float(
                    out["freeflow_path_min"].sub(out["jti_minutes"]).abs().mean()
                ),
            },
            config={
                "workers": 1,
                "batch_size": len(out),
                "edges_path": EDGES_LIVE if EDGES_LIVE.exists() else EDGES,
            },
        )
        print(
            f"MAE hub_matrix={out['abs_err_hub'].mean():.2f} min  "
            f"MAE live_path={out['abs_err_live'].mean():.2f} min  "
            f"MAE freeflow_path={out['freeflow_path_min'].sub(out['jti_minutes']).abs().mean():.2f} min",
            flush=True,
        )
        print(out.sort_values("abs_err_live").head(8).to_string(index=False), flush=True)


if __name__ == "__main__":
    main()
