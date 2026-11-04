"""Week-2 / Phase-0 unit checks (zones + surge math + integrity). No Kafka required."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from pipelines.surge_stream import compute_surge, ema
from pipelines.taxi_zones import can_serve


def test_zones() -> None:
    assert can_serve("red", "Wan Chai", "Yau Tsim Mong")
    assert not can_serve("green", "Wan Chai", "Yau Tsim Mong")
    assert can_serve("green", "Sha Tin", "Sai Kung")
    assert not can_serve("blue", "Sha Tin", "Kwun Tong")
    assert can_serve("urban", "Kwun Tong", "Eastern")  # alias → red
    print("zones OK")


def test_surge() -> None:
    assert compute_surge(0, 10) == 1.0
    assert compute_surge(20, 10, k=0.5, cap=3.0) == 1.5  # ratio=2 → 1+0.5*1
    assert compute_surge(100, 1, k=0.5, cap=3.0) == 3.0  # capped
    s = ema(None, 2.0, 0.4)
    assert s == 2.0
    s2 = ema(s, 1.0, 0.4)  # 0.4*1 + 0.6*2 = 1.6
    assert abs(s2 - 1.6) < 1e-9
    print("surge math OK")


def test_seed_not_on_demo_path() -> None:
    """Seeded NT/Lantau table must not live under results/ as a demo CSV."""
    banned = Path("results/surge_all18_seed.csv")
    assert not banned.exists(), f"move seed to fixtures: {banned}"
    fixture = Path("results/fixtures/surge_all18_seed_TEST_ONLY.csv")
    assert fixture.exists(), "test fixture missing"
    print("seed fixture OK")


def test_node_visual_estimate_means() -> None:
    """Within-district node visual_estimate means must match district surge.

    Individual nodes may sit above/below the district mean (texture); the mean
    is rescaled. Values are visual estimates — not authoritative surge.
    """
    node_p = Path("data/graph/node_surge.parquet")
    if not node_p.exists():
        print("node surge skip (file missing)")
        return
    nodes = pd.read_parquet(node_p)
    if "district_surge" not in nodes.columns:
        print("node surge skip (no district_surge col — rebuild build_point_hex_surge)")
        return
    col = "visual_estimate" if "visual_estimate" in nodes.columns else "smoothed_surge"
    for d, g in nodes.groupby("district"):
        target = float(g["district_surge"].iloc[0])
        mean = float(g[col].mean())
        assert abs(mean - target) < 1e-3, (
            f"district {d}: mean {col}={mean:.6f} != district_surge={target:.6f}"
        )
    print(f"node visual-estimate means OK ({col}, n_districts={nodes['district'].nunique()})")


if __name__ == "__main__":
    test_zones()
    test_surge()
    test_seed_not_on_demo_path()
    test_node_visual_estimate_means()
    print("ALL PASS")
