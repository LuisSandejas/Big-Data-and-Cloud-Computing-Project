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

from collections.abc import Iterable
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import dijkstra

ROOT = Path(__file__).resolve().parents[1]
NODES = ROOT / "data/graph/nodes.parquet"


@dataclass(frozen=True)
class Route:
    """A routed path: ``[[lat, lon], ...]``, travel seconds, and graph node ids."""

    coords: list[list[float]]
    seconds: float
    node_ids: list[int]


class RoadGraph:
    """Node table for the road network plus per-edge-file weight matrices."""

    def __init__(self, nodes_path: Path | str = NODES) -> None:
        nodes = pd.read_parquet(nodes_path, columns=["osmid", "x", "y"])
        self.osmid = nodes["osmid"].to_numpy(dtype=np.int64)
        self.lon = nodes["x"].to_numpy(dtype=float)
        self.lat = nodes["y"].to_numpy(dtype=float)
        self._pos = pd.Index(self.osmid)
        self.n = len(self.osmid)

    def weights(
        self,
        edges_path: Path | str,
        *,
        signal_nodes: Iterable[int] | None = None,
        signal_delay_s: float = 0.0,
    ) -> csr_matrix:
        """Directed weight matrix (seconds) for one edge table.

        With ``signal_delay_s > 0``, every arc entering one of ``signal_nodes``
        (graph OSM ids, see ``pipelines.build_signals``) costs that much more.
        """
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
        w = cheapest.to_numpy()
        if signal_delay_s and signal_nodes is not None:
            w = w + float(signal_delay_s) * self.signal_mask(signal_nodes)[vv]
        return csr_matrix((w, (uu, vv)), shape=(self.n, self.n))

    def signal_mask(self, signal_nodes: Iterable[int]) -> np.ndarray:
        """Boolean array over graph positions: True where the node has a signal."""
        idx = self._pos.get_indexer(np.fromiter((int(x) for x in signal_nodes), dtype=np.int64))
        mask = np.zeros(self.n, dtype=bool)
        mask[idx[idx >= 0]] = True
        return mask

    def route(
        self, graph: csr_matrix, src_osmid: int, dst_osmid: int
    ) -> tuple[list[list[float]], float]:
        """Fastest path as ``([[lat, lon], ...], seconds)``; ``([], nan)`` if unreachable."""
        r = self.route_detail(graph, src_osmid, dst_osmid)
        return r.coords, r.seconds

    def route_detail(self, graph: csr_matrix, src_osmid: int, dst_osmid: int) -> Route:
        """Fastest path with its node ids; empty ``Route`` (seconds NaN) if unreachable."""
        s = self._pos.get_indexer([int(src_osmid)])[0]
        t = self._pos.get_indexer([int(dst_osmid)])[0]
        if s < 0 or t < 0:
            return Route([], float("nan"), [])
        dist, pred = dijkstra(graph, directed=True, indices=s, return_predecessors=True)
        if not np.isfinite(dist[t]):
            return Route([], float("nan"), [])
        path = [t]
        while path[-1] != s:
            path.append(pred[path[-1]])
        path.reverse()
        return Route(
            [[float(self.lat[i]), float(self.lon[i])] for i in path],
            float(dist[t]),
            [int(self.osmid[i]) for i in path],
        )


def signals_on_route(route: Route, signal_nodes: AbstractSet[int]) -> int:
    """Signal nodes the route enters (the origin node itself is not counted)."""
    return sum(1 for n in route.node_ids[1:] if n in signal_nodes)
