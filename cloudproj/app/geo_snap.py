"""Snap WGS84 coordinates to the OSM routing graph.

Districts remain the *zone* unit (surge, taxi colour rules). Pickups, dropoffs
and drivers can sit on specific ``(lon, lat)`` → nearest node of the routing graph.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import networkx as nx
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree

if TYPE_CHECKING:
    import random

NODES = Path("data/graph/nodes.parquet")
NODE_DISTRICT = Path("data/graph/node_district.parquet")
NODE_HUB = Path("data/graph/node_hub.parquet")
NODE_GRID = Path("data/graph/node_grid.parquet")
EDGES = Path("data/graph/edges.parquet")
EDGES_LIVE = Path("data/graph/edges_live.parquet")


@dataclass
class SnapResult:
    node_id: int
    lon: float
    lat: float
    district: str
    hub_id: int
    snap_m: float
    cell_id: str | None = None


class NodeIndex:
    """KD-tree over graph nodes (lon/lat as Euclidean proxy — fine at city scale)."""

    def __init__(self) -> None:
        nd = pd.read_parquet(NODE_DISTRICT)
        nh = pd.read_parquet(NODE_HUB)[["node_id", "hub_id"]]
        self.df = nd.merge(nh, on="node_id", how="inner")
        if NODE_GRID.exists():
            ng = pd.read_parquet(NODE_GRID)[["node_id", "cell_id"]]
            self.df = self.df.merge(ng, on="node_id", how="left")
        else:
            self.df["cell_id"] = None
        self.df = self.df.reset_index(drop=True)
        self.xy = self.df[["x", "y"]].to_numpy(dtype=float)
        self.tree = cKDTree(self.xy)
        self.by_district: dict[str, np.ndarray] = {
            d: g.index.to_numpy() for d, g in self.df.groupby("district")
        }
        self.by_cell: dict[str, np.ndarray] = {}
        if self.df["cell_id"].notna().any():
            self.by_cell = {
                str(c): g.index.to_numpy()
                for c, g in self.df.dropna(subset=["cell_id"]).groupby("cell_id")
            }
        self.node_to_row = {int(r.node_id): i for i, r in self.df.iterrows()}

    def _row_to_snap(self, row: pd.Series, snap_m: float = 0.0) -> SnapResult:
        cell = row["cell_id"]
        return SnapResult(
            node_id=int(row.node_id),
            lon=float(row.x),
            lat=float(row.y),
            district=str(row.district),
            hub_id=int(row.hub_id),
            snap_m=float(snap_m),
            cell_id=None if pd.isna(cell) else str(cell),
        )

    def snap(self, lon: float, lat: float) -> SnapResult:
        """Nearest graph node to ``(lon, lat)``; ``snap_m`` is an approximate distance."""
        dist_deg, idx = self.tree.query([lon, lat], k=1)
        row = self.df.iloc[int(idx)]
        return self._row_to_snap(row, snap_m=float(dist_deg) * 111_000.0)

    def sample_in_district(self, district: str, rng: random.Random) -> SnapResult:
        """Random graph node in ``district``; raises ``KeyError`` if it has none."""
        idxs = self.by_district.get(district)
        if idxs is None or len(idxs) == 0:
            raise KeyError(f"no nodes in district {district}")
        i = int(rng.choice(idxs))
        return self._row_to_snap(self.df.iloc[i])

    def sample_in_cell(self, cell_id: str, rng: random.Random) -> SnapResult:
        """Random graph node in grid cell ``cell_id``; raises ``KeyError`` if empty."""
        idxs = self.by_cell.get(str(cell_id))
        if idxs is None or len(idxs) == 0:
            raise KeyError(f"no nodes in cell {cell_id}")
        i = int(rng.choice(idxs))
        return self._row_to_snap(self.df.iloc[i])

    def lookup_node(self, node_id: int) -> SnapResult | None:
        """Snap result for ``node_id``, or ``None`` if it is not indexed."""
        i = self.node_to_row.get(int(node_id))
        if i is None:
            return None
        return self._row_to_snap(self.df.iloc[i])


def load_route_graph(*, live: bool = True, edges_path: Path | str | None = None) -> nx.DiGraph:
    """Load a weighted digraph. ``edges_path`` overrides live/free-flow default."""
    if edges_path is not None:
        path = Path(edges_path)
    else:
        path = EDGES_LIVE if live and EDGES_LIVE.exists() else EDGES
    edges = pd.read_parquet(path)
    weight = "live_travel_time" if "live_travel_time" in edges.columns else "travel_time"
    G = nx.DiGraph()
    for row in edges.itertuples(index=False):
        u, v = int(row.u), int(row.v)
        w = float(getattr(row, weight))
        if not np.isfinite(w) or w <= 0:
            continue
        if G.has_edge(u, v):
            G[u][v]["w"] = min(G[u][v]["w"], w)
        else:
            G.add_edge(u, v, w=w)
    return G


def shortest_path_coords(
    G: nx.DiGraph,
    nodes_xy: dict[int, tuple[float, float]],
    src: int,
    dst: int,
) -> tuple[list[list[float]], float]:
    """Return (folium [[lat,lon],…], travel_seconds)."""
    try:
        path = nx.shortest_path(G, src, dst, weight="w")
        seconds = nx.shortest_path_length(G, src, dst, weight="w")
    except (nx.NetworkXNoPath, nx.NodeNotFound):
        return [], float("nan")
    coords = []
    for nid in path:
        if nid not in nodes_xy:
            continue
        lon, lat = nodes_xy[nid]
        coords.append([lat, lon])
    return coords, float(seconds)


def nodes_xy_map() -> dict[int, tuple[float, float]]:
    """``{osmid: (lon, lat)}`` for every node in ``nodes.parquet``."""
    n = pd.read_parquet(NODES)
    return {int(r.osmid): (float(r.x), float(r.y)) for r in n.itertuples(index=False)}
