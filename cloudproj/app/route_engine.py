"""Shortest paths on the road graph with SciPy: one node numbering, light per-slot weights.

The dashboard routes on the free-flow graph and on whichever 15-minute speed slot
matches the clock. A NetworkX graph per slot cost ~135 MB, and Streamlit cached one
per slot visited (95 slots), enough to exhaust a small cloud VM. Here each edge table
becomes a CSR matrix over one shared node numbering (a few MB), and a single Dijkstra
run returns both the travel time and the path.

Edge rules match ``geo_snap.load_route_graph`` and ``bf_spark.edges_from_parquet``:
``live_travel_time`` if present else ``travel_time``; arcs with a missing, NaN or
non-positive weight are dropped; parallel arcs keep the cheapest.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import dijkstra

ROOT = Path(__file__).resolve().parents[1]
NODES = ROOT / "data/graph/nodes.parquet"


class RoadGraph:
    """Node table for the road network plus per-edge-file weight matrices."""

    def __init__(self, nodes_path: Path | str = NODES) -> None:
        nodes = pd.read_parquet(nodes_path, columns=["osmid", "x", "y"])
        self.osmid = nodes["osmid"].to_numpy(dtype=np.int64)
        self.lon = nodes["x"].to_numpy(dtype=float)
        self.lat = nodes["y"].to_numpy(dtype=float)
        self._pos = pd.Index(self.osmid)
        self.n = len(self.osmid)

    def weights(self, edges_path: Path | str) -> csr_matrix:
        """Directed weight matrix (seconds) for one edge table."""
        cols = pd.read_parquet(edges_path, columns=None).columns
        weight = "live_travel_time" if "live_travel_time" in cols else "travel_time"
        e = pd.read_parquet(edges_path, columns=["u", "v", weight])
        u = self._pos.get_indexer(e["u"].to_numpy(dtype=np.int64))
        v = self._pos.get_indexer(e["v"].to_numpy(dtype=np.int64))
        w = e[weight].to_numpy(dtype=float)
        keep = (u >= 0) & (v >= 0) & np.isfinite(w) & (w > 0)
        cheapest = (
            pd.DataFrame({"u": u[keep], "v": v[keep], "w": w[keep]})
            .groupby(["u", "v"], sort=False)["w"]
            .min()
        )
        uu = cheapest.index.get_level_values(0).to_numpy()
        vv = cheapest.index.get_level_values(1).to_numpy()
        return csr_matrix((cheapest.to_numpy(), (uu, vv)), shape=(self.n, self.n))

    def route(
        self, graph: csr_matrix, src_osmid: int, dst_osmid: int
    ) -> tuple[list[list[float]], float]:
        """Fastest path as ``([[lat, lon], ...], seconds)``; ``([], nan)`` if unreachable."""
        s = self._pos.get_indexer([int(src_osmid)])[0]
        t = self._pos.get_indexer([int(dst_osmid)])[0]
        if s < 0 or t < 0:
            return [], float("nan")
        dist, pred = dijkstra(graph, directed=True, indices=s, return_predecessors=True)
        if not np.isfinite(dist[t]):
            return [], float("nan")
        path = [t]
        while path[-1] != s:
            path.append(pred[path[-1]])
        path.reverse()
        return [[float(self.lat[i]), float(self.lon[i])] for i in path], float(dist[t])
