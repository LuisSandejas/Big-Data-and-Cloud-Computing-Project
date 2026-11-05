"""Taxi zone rules, surge math and result-file integrity. No Kafka required."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from pipelines.surge_stream import compute_surge, ema
from pipelines.taxi_zones import can_serve


@pytest.mark.parametrize(
    ("taxi_class", "origin", "dest", "allowed"),
    [
        ("red", "Wan Chai", "Yau Tsim Mong", True),
        ("green", "Wan Chai", "Yau Tsim Mong", False),
        ("green", "Sha Tin", "Sai Kung", True),
        ("blue", "Sha Tin", "Kwun Tong", False),
        ("urban", "Kwun Tong", "Eastern", True),  # alias -> red
    ],
)
def test_zones(taxi_class: str, origin: str, dest: str, allowed: bool) -> None:
    assert bool(can_serve(taxi_class, origin, dest)) is allowed


def test_surge() -> None:
    assert compute_surge(0, 10) == 1.0
    assert compute_surge(20, 10, k=0.5, cap=3.0) == 1.5  # ratio=2 -> 1+0.5*1
    assert compute_surge(100, 1, k=0.5, cap=3.0) == 3.0  # capped


def test_ema() -> None:
    s = ema(None, 2.0, 0.4)
    assert s == 2.0
    assert abs(ema(s, 1.0, 0.4) - 1.6) < 1e-9  # 0.4*1 + 0.6*2


def test_seed_not_on_demo_path() -> None:
    """The hand-made seed table must live under fixtures/, not as a demo CSV."""
    assert not Path("results/surge_all18_seed.csv").exists(), "move seed to results/fixtures/"
    assert Path("results/fixtures/surge_all18_seed_TEST_ONLY.csv").exists(), "test fixture missing"


@pytest.mark.needs_data("data/graph/node_surge.parquet")
def test_node_visual_estimate_means() -> None:
    """Within-district node visual_estimate means must match district surge.

    Individual nodes may sit above/below the district mean (texture); the mean
    is rescaled. Values are visual estimates, not authoritative surge.
    """
    nodes = pd.read_parquet("data/graph/node_surge.parquet")
    if "district_surge" not in nodes.columns:
        pytest.skip("no district_surge column (rerun make viz)")
    col = "visual_estimate" if "visual_estimate" in nodes.columns else "smoothed_surge"
    for d, g in nodes.groupby("district"):
        target = float(g["district_surge"].iloc[0])
        mean = float(g[col].mean())
        assert abs(mean - target) < 1e-3, f"district {d}: mean {col}={mean:.6f} != {target:.6f}"
