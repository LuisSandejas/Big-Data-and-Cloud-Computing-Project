"""Streaming figures in ``experiments.make_plots`` (load test and recovery)."""

from __future__ import annotations

import json

import pandas as pd
import pytest

import experiments.make_plots as plots


@pytest.fixture
def results(tmp_path, monkeypatch: pytest.MonkeyPatch):
    fig = tmp_path / "figures"
    fig.mkdir()
    monkeypatch.setattr(plots, "RESULTS", tmp_path)
    monkeypatch.setattr(plots, "FIG", fig)
    return tmp_path


def _grid_rows() -> pd.DataFrame:
    rows = []
    for accel, trig, part, master, lat in [
        (240, 10, 1, "local[2]", 23.5),
        (960, 10, 1, "local[2]", 17.6),
        (3840, 10, 1, "local[2]", 16.0),
        (960, 2, 1, "local[2]", 5.5),
        (960, 30, 1, "local[2]", 48.0),
        (960, 10, 4, "local[2]", 18.0),
    ]:
        for rep, jitter in ((1, -0.5), (2, 0.5)):
            rows.append(
                {
                    "status": "ok",
                    "acceleration": accel,
                    "trigger_seconds": trig,
                    "partitions": part,
                    "spark_master": master,
                    "repeat": rep,
                    "latency_p50_s": lat + jitter,
                    "batch_ms_p95": 850.0,
                    "actual_events_per_s": accel * 80 / 60,
                    "watermark_seconds": 1800,
                }
            )
    rows.append({**rows[0], "status": "stream_did_not_start", "latency_p50_s": None})
    return pd.DataFrame(rows)


def test_grid_summary_averages_repeats_and_adds_the_model(results) -> None:
    _grid_rows().to_csv(results / "streaming_grid.csv", index=False)

    g = plots._grid_summary()
    row = g[(g.acceleration == 960) & (g.trigger_seconds == 10) & (g.partitions == 1)].iloc[0]

    assert row["n"] == 2
    assert row["latency"] == pytest.approx(17.6)
    assert (row["latency_lo"], row["latency_hi"]) == pytest.approx((17.1, 18.1))
    assert row["model"] == pytest.approx(1800 / 960 + 15)


def test_streaming_latency_figures_are_written(results) -> None:
    _grid_rows().to_csv(results / "streaming_grid.csv", index=False)

    plots.plot_streaming_latency()

    trigger = (results / "figures" / "streaming_latency_vs_trigger.svg").read_text()
    load = (results / "figures" / "streaming_latency_vs_load.svg").read_text()
    assert "vs trigger interval (960x)" in trigger
    assert ">30 s<" in trigger
    assert "vs load (trigger 10 s)" in load
    assert "3840x" in load
    assert (results / "figures" / "streaming_batch_time.svg").exists()


def test_streaming_figures_are_skipped_without_results(results) -> None:
    plots.plot_streaming_latency()
    plots.plot_streaming_recovery()
    assert list((results / "figures").iterdir()) == []


def test_recovery_timeline_marks_the_crash_and_leaves_the_outage_blank(results) -> None:
    t = [10, 20, 30, 40, 85, 95, 105]
    pd.DataFrame(
        {"t_s": t, "latency_p50_s": [17, 17, 17, 17, 55, 24, 17], "latency_max_s": [20] * 7}
    ).to_csv(results / "fault_recovery.csv", index=False)
    (results / "fault_recovery.meta.json").write_text(
        json.dumps({"kill_t_s": 45.0, "restart_t_s": 75.0, "downtime_s": 30})
    )

    plots.plot_streaming_recovery()

    svg = (results / "figures" / "streaming_recovery_timeline.svg").read_text()
    assert "(30 s down)" in svg
    assert ">crash<" in svg and ">restart<" in svg
    assert svg.count("<polyline") == 4  # two lines, each broken at the outage
