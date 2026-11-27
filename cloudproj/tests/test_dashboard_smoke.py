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


def _run_with_tdas(monkeypatch: pytest.MonkeyPatch, result: object) -> AppTest:
    import streamlit as st

    import app.tdas_eta

    monkeypatch.setattr(app.tdas_eta, "fetch_tdas_eta", lambda *a, **k: result)
    st.cache_data.clear()  # get_official_eta is cached across runs in this process
    return AppTest.from_file("../app/dashboard.py", default_timeout=180).run()


def test_official_tdas_eta_is_shown_when_available(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.tdas_eta import TDASEta

    ok = TDASEta(available=True, eta_minutes=23.0, distance_km=11.8, average_speed_kph=31.0)
    at = _run_with_tdas(monkeypatch, ok)
    assert not at.exception, [e.value for e in at.exception]
    text = " ".join(m.value for m in at.markdown)
    assert "23.0<small>min</small>" in text
    assert "Official TD current ETA" in text and "31 km/h" in text


def test_model_eta_fallback_when_tdas_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    from app.tdas_eta import TDASEta

    at = _run_with_tdas(monkeypatch, TDASEta(available=False, error="HTTP 403"))
    assert not at.exception, [e.value for e in at.exception]
    text = " ".join(m.value for m in at.markdown)
    assert "Model ETA" in text and "Official TDAS unavailable (HTTP 403)" in text


@pytest.mark.needs_data("data/graph/signals.parquet")
def test_traffic_light_delay_adds_time(monkeypatch: pytest.MonkeyPatch) -> None:
    import re

    from app.tdas_eta import TDASEta

    at = _run_with_tdas(monkeypatch, TDASEta(available=False, error="HTTP 403"))
    at.number_input(key="signal_delay_s").set_value(20).run()
    assert not at.exception, [e.value for e in at.exception]
    text = " ".join(m.value for m in at.markdown)
    assert "plus 20 s per traffic light" in text
    m = re.search(r"Traffic lights on route</span><span>(\d+) &middot; \+([\d.]+) min", text)
    assert m, "traffic-light row missing"
    assert abs(int(m.group(1)) * 20 / 60 - float(m.group(2))) < 0.051
