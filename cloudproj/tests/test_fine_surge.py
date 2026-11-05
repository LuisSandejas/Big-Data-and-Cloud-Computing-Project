"""Within-district visual estimates mean-rescale to district surge."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from pipelines.fine_surge import assert_district_means_match, within_district_visual_estimates

DISTRICT_SURGE = pd.Series({"Wan Chai": 1.35, "Yau Tsim Mong": 1.82, "Sha Tin": 1.12})


@pytest.fixture
def points() -> pd.DataFrame:
    """Seeded synthetic node coordinates around three district centres."""
    rng = np.random.default_rng(4651)
    rows = []
    for d, n, cx, cy in [
        ("Wan Chai", 40, 1000.0, 2000.0),
        ("Yau Tsim Mong", 55, 3000.0, 4000.0),
        ("Sha Tin", 30, 8000.0, 9000.0),
    ]:
        for _ in range(n):
            rows.append(
                {
                    "district": d,
                    "easting": cx + float(rng.normal(0, 200)),
                    "northing": cy + float(rng.normal(0, 200)),
                }
            )
    return pd.DataFrame(rows)


def test_within_district_means_match(points: pd.DataFrame) -> None:
    vals = within_district_visual_estimates(points, DISTRICT_SURGE)
    assert_district_means_match(
        vals, points["district"].astype(str).to_numpy(), DISTRICT_SURGE, atol=1e-6
    )
    # Texture exists: not all equal within a district (unless n=1).
    for d in DISTRICT_SURGE.index:
        mask = points["district"].to_numpy() == d
        assert vals[mask].std() > 0 or mask.sum() == 1


@pytest.mark.needs_data("data/graph/node_surge.parquet")
def test_node_parquet_means_match_district_surge() -> None:
    nodes = pd.read_parquet("data/graph/node_surge.parquet")
    if "district_surge" not in nodes.columns:
        pytest.skip("node_surge.parquet has no district_surge column (rerun make viz)")
    col = "visual_estimate" if "visual_estimate" in nodes.columns else "smoothed_surge"
    for d, g in nodes.groupby("district"):
        target = float(g["district_surge"].iloc[0])
        mean = float(g[col].mean())
        assert abs(mean - target) < 1e-3, f"{d}: {mean} != {target}"
