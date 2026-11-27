"""Bellman-Ford batch figure in ``experiments.make_plots`` (test fixture rows)."""

from __future__ import annotations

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


def test_bf_batch_figure_has_one_bar_per_row(results) -> None:
    pd.DataFrame(
        {
            "instance_type": ["t3.large", "t3.large", "local-arm64"],
            "cores": [1, 2, 4],
            "batch_size": [1, 10, 100],
            "seconds_per_source": [400.0, 102.3, 17.1],
            "graph_nodes": [96243, 96243, 96243],
        }
    ).to_csv(results / "bf_batch_benchmark.csv", index=False)
    plots.plot_bf_batch()
    svg = (results / "figures" / "bf_batch_per_source.svg").read_text()
    assert svg.count('height="14"') == 3  # one bar per row
    assert "t3.large, 2 cores, batch 10" in svg and "local-arm64, 4 cores, batch 100" in svg
    assert "96,243" in svg


def test_bf_batch_figure_skipped_without_results(results) -> None:
    plots.plot_bf_batch()
    assert not (results / "figures" / "bf_batch_per_source.svg").exists()
