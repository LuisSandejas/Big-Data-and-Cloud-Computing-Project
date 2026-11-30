"""Traffic-signal matching, delay edges, routing with delays, and the TDAS comparison."""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from app.route_engine import RoadGraph, signals_on_route
from experiments.eta_vs_tdas import summarize
from pipelines.build_signals import add_signal_delay, match_to_graph, signal_nodes

# ~1e-4 deg of latitude is ~11 m in Hong Kong.
NODES = pd.DataFrame(
    {
        "osmid": [1, 2, 3, 4],
        "x": [114.0, 114.001, 114.002, 114.001],
        "y": [22.3, 22.3, 22.3, 22.301],
    }
)


def test_match_by_id_then_snap_then_none() -> None:
    signals = pd.DataFrame(
        {
            "osmid": [2, 99, 98],
            "lon": [114.001, 114.002, 114.5],
            "lat": [22.3, 22.3001, 22.3],  # 99 is ~11 m from node 3; 98 is far away
            "kind": ["junction", "junction", "junction"],
        }
    )
    m = match_to_graph(signals, NODES, max_snap_m=20.0)
    assert m["match"].tolist() == ["id", "snap", "none"]
    assert m["graph_node"].tolist()[:2] == [2, 3]
    assert 0 < m["snap_m"].iloc[1] <= 20 and np.isnan(m["snap_m"].iloc[2])
    assert signal_nodes(m) == {2, 3}


def test_crossings_only_when_asked() -> None:
    m = pd.DataFrame(
        {"graph_node": [1, 2], "match": ["id", "id"], "kind": ["junction", "crossing"]}
    )
    assert signal_nodes(m) == {1}
    assert signal_nodes(m, include_crossings=True) == {1, 2}


def test_delay_added_to_arcs_entering_a_signal() -> None:
    edges = pd.DataFrame(
        {"u": [1, 2], "v": [2, 3], "travel_time": [10.0, 10.0], "live_travel_time": [12.0, 12.0]}
    )
    out = add_signal_delay(edges, {2}, 15.0)
    assert out["travel_time"].tolist() == [25.0, 10.0]
    assert out["live_travel_time"].tolist() == [27.0, 12.0]
    assert out["signal_delay_s"].tolist() == [15.0, 0.0]


@pytest.fixture
def toy_graph(tmp_path: Path) -> tuple[RoadGraph, Path]:
    """1 -> 2 -> 3 direct (20 s) through signal node 2; 1 -> 4 -> 3 detour (30 s)."""
    NODES.to_parquet(tmp_path / "nodes.parquet")
    edges = pd.DataFrame(
        {"u": [1, 2, 1, 4], "v": [2, 3, 4, 3], "travel_time": [10.0, 10.0, 15.0, 15.0]}
    )
    edges.to_parquet(tmp_path / "edges.parquet")
    return RoadGraph(tmp_path / "nodes.parquet"), tmp_path / "edges.parquet"


def test_route_takes_signal_until_the_delay_makes_the_detour_faster(toy_graph) -> None:
    rg, edges = toy_graph
    no_delay = rg.route_detail(rg.weights(edges), 1, 3)
    assert no_delay.node_ids == [1, 2, 3] and no_delay.seconds == 20.0
    assert signals_on_route(no_delay, {2}) == 1
    small = rg.route_detail(rg.weights(edges, signal_nodes={2}, signal_delay_s=5), 1, 3)
    assert small.node_ids == [1, 2, 3] and small.seconds == 25.0
    big = rg.route_detail(rg.weights(edges, signal_nodes={2}, signal_delay_s=15), 1, 3)
    assert big.node_ids == [1, 4, 3] and big.seconds == 30.0
    assert signals_on_route(big, {2}) == 0


def test_zero_delay_leaves_weights_unchanged(toy_graph) -> None:
    rg, edges = toy_graph
    a = rg.weights(edges).toarray()
    b = rg.weights(edges, signal_nodes={2}, signal_delay_s=0).toarray()
    assert (a == b).all()


def test_summarize_picks_delay_on_one_half_and_scores_the_other() -> None:
    rng = np.random.default_rng(0)
    tdas = rng.uniform(10, 30, 20)
    df = pd.DataFrame(
        {
            "tdas_min": tdas,
            "ours_min_d0": tdas - 3,
            "ours_min_d10": tdas + 0.1,
            "ours_min_d20": tdas + 3,
        }
    )
    s = summarize(df, [0, 10, 20])
    assert s.loc[s["mae_min"].idxmin(), "delay_s"] == 10
    assert s.loc[s["delay_s"] == 0, "bias_min"].item() == pytest.approx(-3)
    held = eval(s["heldout"].iloc[0])  # noqa: S307 (our own repr of a list of dicts)
    assert {h["chosen_delay_s"] for h in held} == {10}
    assert all(h["test_mae_min"] < h["test_mae_no_delay_min"] for h in held)


@pytest.mark.needs_data(
    "data/graph/signals.parquet", "data/graph/nodes.parquet", "data/graph/node_district.parquet"
)
def test_script_end_to_end_with_stand_in_tdas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import experiments.eta_vs_tdas as mod
    from app.tdas_eta import TDASEta

    monkeypatch.setattr(
        mod,
        "fetch_tdas_eta",
        lambda *a, **k: TDASEta(available=True, eta_minutes=15.0, distance_km=8.0),
    )
    monkeypatch.setattr(mod, "OUT_PAIRS", tmp_path / "pairs.csv")
    monkeypatch.setattr(mod, "OUT_SUMMARY", tmp_path / "summary.csv")
    monkeypatch.setattr(
        sys, "argv", ["eta_vs_tdas", "--n-pairs", "4", "--sleep", "0", "--delays", "0", "20"]
    )
    mod.main()
    pairs, summary = pd.read_csv(tmp_path / "pairs.csv"), pd.read_csv(tmp_path / "summary.csv")
    assert len(pairs) == 4 and set(summary["delay_s"]) == {0, 20}
    assert (pairs["ours_min_d20"] >= pairs["ours_min_d0"]).all()


def test_summarize_skips_pairs_without_a_route() -> None:
    df = pd.DataFrame(
        {
            "tdas_min": [10.0, 12.0, 14.0],
            "ours_min_d0": [9.0, None, 13.0],
            "ours_min_d10": [10.0, None, 14.0],
        }
    )
    s = summarize(df, [0, 10])
    assert s["n"].tolist() == [2, 2]
    assert s.loc[s["delay_s"] == 10, "mae_min"].item() == 0
