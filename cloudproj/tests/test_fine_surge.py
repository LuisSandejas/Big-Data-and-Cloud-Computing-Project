"""C7: within-district visual estimates mean-rescale to district surge."""

from __future__ import annotations

import numpy as np
import pandas as pd

from pipelines.fine_surge import assert_district_means_match, within_district_visual_estimates


def test_within_district_means_match() -> None:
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
    points = pd.DataFrame(rows)
    dist_surge = pd.Series(
        {"Wan Chai": 1.35, "Yau Tsim Mong": 1.82, "Sha Tin": 1.12}
    )
    vals = within_district_visual_estimates(points, dist_surge)
    assert_district_means_match(
        vals, points["district"].astype(str).to_numpy(), dist_surge, atol=1e-6
    )
    # Texture exists: not all equal within a district (unless n=1).
    for d in dist_surge.index:
        mask = points["district"].to_numpy() == d
        assert vals[mask].std() > 0 or mask.sum() == 1
    print("within-district visual estimate means OK")


def test_node_parquet_means_if_present() -> None:
    from pathlib import Path

    p = Path("data/graph/node_surge.parquet")
    if not p.exists():
        print("node_surge skip")
        return
    nodes = pd.read_parquet(p)
    if "district_surge" not in nodes.columns:
        print("node_surge skip (no district_surge)")
        return
    col = "visual_estimate" if "visual_estimate" in nodes.columns else "smoothed_surge"
    for d, g in nodes.groupby("district"):
        target = float(g["district_surge"].iloc[0])
        mean = float(g[col].mean())
        assert abs(mean - target) < 1e-3, f"{d}: {mean} != {target}"
    print(f"node parquet district means OK ({col})")


if __name__ == "__main__":
    test_within_district_means_match()
    test_node_parquet_means_if_present()
    print("ALL PASS")
