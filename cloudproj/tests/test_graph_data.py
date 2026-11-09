"""Generated road graphs have usable travel times (needs the data snapshot)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

EDGE_FILES = ["data/graph/edges.parquet", "data/graph/edges_live.parquet"]


def _all_edge_files() -> list[str]:
    slots = sorted(str(p) for p in Path("data/graph/speed_slots").glob("edges_*.parquet"))
    return EDGE_FILES + slots


@pytest.mark.needs_data(*EDGE_FILES)
def test_edge_weights_are_positive_and_finite() -> None:
    """Spark and NetworkX loaders both drop non-positive / NaN weights; check none exist."""
    bad = {}
    for f in _all_edge_files():
        e = pd.read_parquet(f, columns=None)
        for col in ("travel_time", "live_travel_time"):
            if col in e:
                w = e[col].to_numpy(dtype=float)
                n_bad = int((~np.isfinite(w) | (w <= 0)).sum())
                if n_bad:
                    bad[f"{Path(f).name}:{col}"] = n_bad
    assert not bad, f"edges with non-positive or non-finite travel time: {bad}"
