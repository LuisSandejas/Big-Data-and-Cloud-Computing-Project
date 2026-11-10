"""SciPy routing engine matches the NetworkX routing it replaces (needs data)."""

from __future__ import annotations

import random

import networkx as nx
import pytest

from app.geo_snap import load_route_graph
from app.route_engine import RoadGraph

EDGES = ["data/graph/edges.parquet", "data/graph/speed_slots/edges_0830.parquet"]


@pytest.mark.needs_data("data/graph/nodes.parquet", *EDGES)
@pytest.mark.parametrize("edges", EDGES)
def test_same_travel_times_as_networkx(edges: str) -> None:
    rg = RoadGraph()
    weights = rg.weights(edges)
    G = load_route_graph(edges_path=edges)
    rng = random.Random(4651)
    nodes = list(G.nodes())
    for _ in range(25):
        a, b = rng.choice(nodes), rng.choice(nodes)
        coords, seconds = rg.route(weights, a, b)
        try:
            expected = nx.shortest_path_length(G, a, b, weight="w")
        except nx.NetworkXNoPath:
            assert coords == []
            continue
        assert seconds == pytest.approx(expected, abs=1e-6)
        assert len(coords) >= 1


@pytest.mark.needs_data("data/graph/nodes.parquet", EDGES[0])
def test_unknown_node_is_unreachable() -> None:
    rg = RoadGraph()
    coords, seconds = rg.route(rg.weights(EDGES[0]), -1, int(rg.osmid[0]))
    assert coords == [] and seconds != seconds  # NaN
