"""The dashboard script runs end to end without raising (needs the data snapshot)."""

from __future__ import annotations

import pytest
from streamlit.testing.v1 import AppTest

pytestmark = pytest.mark.needs_data(
    "data/graph/nodes.parquet",
    "data/graph/edges.parquet",
    "data/graph/hubs.parquet",
    "data/graph/hub_matrix.parquet",
    "data/graph/node_district.parquet",
    "data/graph/node_hub.parquet",
)


def test_dashboard_renders_without_exception() -> None:
    at = AppTest.from_file("../app/dashboard.py", default_timeout=180).run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("min" in m.value for m in at.markdown), "trip ETA readout missing"


def test_dashboard_rush_hour_clock() -> None:
    at = AppTest.from_file("../app/dashboard.py", default_timeout=180).run()
    at.slider(key="sim_clock").set_value(__import__("datetime").time(8, 30)).run()
    assert not at.exception, [e.value for e in at.exception]
