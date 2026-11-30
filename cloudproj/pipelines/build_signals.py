"""Traffic signals from OpenStreetMap, matched to the routing graph.

Reads ``data/osm/hong-kong-latest.osm.pbf`` (``make graph`` downloads it;
``make signals`` downloads it when missing) and keeps nodes tagged
``highway=traffic_signals``: vehicle signals at junctions. Signal-controlled
pedestrian crossings (``highway=crossing`` + ``crossing=traffic_signals``) are
counted, and used only with ``--include-crossings``.

Each signal is matched to a graph node:
  1. same OSM id (the signal sits on a node the graph kept), else
  2. the nearest graph node within ``MAX_SNAP_M`` (the node was removed when
     the graph was simplified), else unmatched.

Writes ``data/graph/signals.parquet`` (osmid, lon, lat, kind, graph_node, match,
snap_m) and ``results/signals.meta.json`` (counts).

With ``--delay-s D --write-edges OUT``, also writes a copy of an edge table in
which every arc that *enters* a signal node costs ``D`` extra seconds
(``travel_time`` and, if present, ``live_travel_time``). Spark, NetworkX and
the hub-matrix builders can then use signal delays without code changes.
OSM often tags each approach of a large junction, so ``D`` is an *effective*
delay per signal node; calibrate it against real ETAs
(``experiments.eta_vs_tdas``) rather than reading it as a signal cycle.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

PBF = Path("data/osm/hong-kong-latest.osm.pbf")
NODES = Path("data/graph/nodes.parquet")
OUT = Path("data/graph/signals.parquet")
META = Path("results/signals.meta.json")
MAX_SNAP_M = 20.0
# Local metres per degree at Hong Kong's latitude (~22.3 N); fine for <= 20 m snaps.
M_PER_DEG_LAT = 110_540.0
M_PER_DEG_LON = 111_320.0 * float(np.cos(np.radians(22.3)))


def read_signals(pbf: Path) -> pd.DataFrame:
    """Signal nodes from an OSM PBF: osmid, lon, lat, kind (junction | crossing)."""
    import osmium

    class _Signals(osmium.SimpleHandler):
        def __init__(self) -> None:
            super().__init__()
            self.rows: list[tuple[int, float, float, str]] = []

        def node(self, n: osmium.osm.Node) -> None:
            tags = n.tags
            hw = tags.get("highway")
            if hw == "traffic_signals":
                kind = "junction"
            elif hw == "crossing" and (
                tags.get("crossing") == "traffic_signals" or tags.get("crossing:signals") == "yes"
            ):
                kind = "crossing"
            else:
                return
            if n.location.valid():
                self.rows.append((int(n.id), float(n.location.lon), float(n.location.lat), kind))

    h = _Signals()
    h.apply_file(str(pbf), locations=False)
    return pd.DataFrame(h.rows, columns=["osmid", "lon", "lat", "kind"])


def match_to_graph(
    signals: pd.DataFrame, nodes: pd.DataFrame, max_snap_m: float = MAX_SNAP_M
) -> pd.DataFrame:
    """Add graph_node, match (id | snap | none) and snap_m to ``signals``.

    ``nodes`` has columns osmid, x (lon), y (lat).
    """
    out = signals.copy()
    node_ids = nodes["osmid"].to_numpy(dtype=np.int64)
    same = out["osmid"].isin(set(node_ids.tolist()))
    xy = np.column_stack(
        [nodes["x"].to_numpy() * M_PER_DEG_LON, nodes["y"].to_numpy() * M_PER_DEG_LAT]
    )
    q = np.column_stack(
        [out["lon"].to_numpy() * M_PER_DEG_LON, out["lat"].to_numpy() * M_PER_DEG_LAT]
    )
    dist, idx = cKDTree(xy).query(q, k=1) if len(out) else (np.array([]), np.array([], dtype=int))
    snapped = ~same.to_numpy() & (dist <= max_snap_m)
    out["graph_node"] = np.where(
        same, out["osmid"], np.where(snapped, node_ids[idx] if len(out) else 0, -1)
    )
    out["match"] = np.where(same, "id", np.where(snapped, "snap", "none"))
    out["snap_m"] = np.where(same, 0.0, np.where(snapped, dist, np.nan)).round(2)
    return out


def signal_nodes(signals: pd.DataFrame, *, include_crossings: bool = False) -> set[int]:
    """Graph node ids that carry a matched signal."""
    s = signals[signals["match"] != "none"]
    if not include_crossings:
        s = s[s["kind"] == "junction"]
    return {int(v) for v in s["graph_node"]}


def add_signal_delay(
    edges: pd.DataFrame, nodes_with_signal: set[int], delay_s: float
) -> pd.DataFrame:
    """Copy of ``edges`` where arcs entering a signal node cost ``delay_s`` more."""
    out = edges.copy()
    enters = out["v"].astype("int64").isin(nodes_with_signal)
    for col in ("travel_time", "live_travel_time"):
        if col in out:
            out[col] = out[col] + np.where(enters, float(delay_s), 0.0)
    out["signal_delay_s"] = np.where(enters, float(delay_s), 0.0)
    return out


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_signals`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pbf", type=Path, default=PBF)
    ap.add_argument("--max-snap-m", type=float, default=MAX_SNAP_M)
    ap.add_argument("--include-crossings", action="store_true")
    ap.add_argument("--delay-s", type=float, default=None, help="effective delay per signal node")
    ap.add_argument("--edges", type=Path, default=Path("data/graph/edges.parquet"))
    ap.add_argument("--write-edges", type=Path, default=None, help="output edge table with delays")
    args = ap.parse_args()

    if not args.pbf.exists():
        raise SystemExit(f"missing {args.pbf}: run `make signals` (downloads it) or `make graph`")
    signals = match_to_graph(read_signals(args.pbf), pd.read_parquet(NODES), args.max_snap_m)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    signals.to_parquet(OUT, index=False)

    counts = signals.groupby(["kind", "match"]).size().unstack(fill_value=0)
    used = signal_nodes(signals, include_crossings=args.include_crossings)
    meta = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "pbf": str(args.pbf),
        "pbf_bytes": args.pbf.stat().st_size,
        "max_snap_m": args.max_snap_m,
        "counts": {k: {m: int(v) for m, v in row.items()} for k, row in counts.iterrows()},
        "include_crossings": bool(args.include_crossings),
        "graph_nodes_with_signal": len(used),
        "graph_nodes_total": int(len(pd.read_parquet(NODES, columns=["osmid"]))),
        "note": "OpenStreetMap highway=traffic_signals; coverage depends on OSM mappers.",
    }
    if args.write_edges is not None:
        if args.delay_s is None:
            raise SystemExit("--write-edges needs --delay-s")
        edges = add_signal_delay(pd.read_parquet(args.edges), used, args.delay_s)
        args.write_edges.parent.mkdir(parents=True, exist_ok=True)
        edges.to_parquet(args.write_edges, index=False)
        meta["delay_edges"] = {
            "source": str(args.edges),
            "out": str(args.write_edges),
            "delay_s": args.delay_s,
            "arcs_with_delay": int((edges["signal_delay_s"] > 0).sum()),
        }
    META.parent.mkdir(parents=True, exist_ok=True)
    META.write_text(json.dumps(meta, indent=2))
    print(json.dumps(meta, indent=2), flush=True)
    print(f"wrote {META}", flush=True)
    print(f"wrote {OUT} ({len(signals):,} signals)", flush=True)


if __name__ == "__main__":
    main()
