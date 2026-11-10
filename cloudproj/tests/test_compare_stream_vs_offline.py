"""Stream vs offline comparison (``experiments.compare_stream_vs_offline``)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from experiments.compare_stream_vs_offline import compare_outputs, load_stream
from pipelines.run_sim_surge_offline import score_windows
from pipelines.surge_io import as_utc

HK = timezone(timedelta(hours=8))
START = datetime(2026, 11, 3, 8, 0, tzinfo=HK)
WINDOW_S = 600


@pytest.fixture
def offline() -> pd.DataFrame:
    """Three districts over six 10-minute windows, scored by the offline path."""
    requests, idles = [], []
    for w in range(6):
        t = START + timedelta(seconds=w * WINDOW_S + 30)
        for i, d in enumerate(["Central", "Mong Kok", "Sha Tin"]):
            requests += [(t, d)] * (w + i)
            idles += [(t, d, f"{d}-{n}") for n in range(2 + i)]
    return score_windows(requests, idles, window_s=WINDOW_S, k=0.5, cap=3.0, alpha=0.4)


def as_stream(offline: pd.DataFrame, *, drop_last_windows: int = 2) -> pd.DataFrame:
    """The rows Spark would write: naive local timestamps, last windows not emitted."""
    df = offline.copy()
    starts = pd.to_datetime(df["window_start"])
    keep = starts < starts.max() - timedelta(seconds=WINDOW_S * (drop_last_windows - 1))
    df = df[keep].copy()
    df["window_start"] = [
        t.tz_convert(HK).tz_localize(None).isoformat() for t in pd.to_datetime(df["window_start"])
    ]
    return df.drop(columns=["synthetic"]).assign(batch_id=1)


def test_as_utc_handles_naive_and_offset_timestamps() -> None:
    naive = as_utc(pd.Series(["2026-11-03T08:00:00"]), HK)
    aware = as_utc(pd.Series(["2026-11-03T08:00:00+08:00"]), HK)
    assert naive.iloc[0] == aware.iloc[0] == pd.Timestamp("2026-11-03T00:00:00Z")


def test_identical_outputs_match_and_trailing_windows_are_not_mismatches(
    offline: pd.DataFrame,
) -> None:
    row = compare_outputs(as_stream(offline), offline, local_tz=HK, tolerance=1e-9)

    assert row["match"]
    assert row["matched_rows"] == 12
    assert row["only_offline"] == 0
    assert row["only_offline_after_stream_end"] == 6
    assert row["only_stream"] == 0
    assert row["smoothed_surge_max_abs_diff"] == 0.0


def test_a_missing_window_in_the_middle_is_a_mismatch(offline: pd.DataFrame) -> None:
    stream = as_stream(offline)
    stream = stream.drop(index=stream.index[0])

    row = compare_outputs(stream, offline, local_tz=HK, tolerance=1e-9)

    assert not row["match"]
    assert row["only_offline"] == 1


def test_different_request_counts_are_a_mismatch(offline: pd.DataFrame) -> None:
    stream = as_stream(offline)
    stream.loc[stream.index[3], "n_requests"] += 1

    row = compare_outputs(stream, offline, local_tz=HK, tolerance=10.0)

    assert not row["match"]
    assert row["n_requests_rows_differing"] == 1


def test_a_different_idle_count_is_a_mismatch(offline: pd.DataFrame) -> None:
    stream = as_stream(offline)
    stream.loc[stream.index[0], "n_idle"] -= 1

    row = compare_outputs(stream, offline, local_tz=HK, tolerance=10.0)

    assert not row["match"]
    assert row["n_idle_rows_differing"] == 1
    assert row["n_idle_max_rel_diff"] == pytest.approx(0.5)


def test_smoothed_surge_is_judged_by_the_tolerance(offline: pd.DataFrame) -> None:
    stream = as_stream(offline)
    stream.loc[stream.index[0], "smoothed_surge"] += 1e-12

    assert compare_outputs(stream, offline, local_tz=HK, tolerance=1e-9)["match"]

    stream.loc[stream.index[0], "smoothed_surge"] += 0.005
    assert not compare_outputs(stream, offline, local_tz=HK, tolerance=1e-9)["match"]


def test_replayed_windows_are_counted_and_compared_once(offline: pd.DataFrame) -> None:
    stream = as_stream(offline)
    replayed = pd.concat([stream.head(3).assign(batch_id=0), stream], ignore_index=True)

    row = compare_outputs(replayed, offline, local_tz=HK, tolerance=1e-9)

    assert row["match"]
    assert row["duplicate_stream_rows"] == 3


def test_empty_stream_output_is_an_error(offline: pd.DataFrame) -> None:
    with pytest.raises(ValueError):
        compare_outputs(as_stream(offline).iloc[0:0], offline, local_tz=HK, tolerance=1e-9)


def test_load_stream_reads_every_batch_file(tmp_path, offline: pd.DataFrame) -> None:
    stream = as_stream(offline)
    stream.iloc[:5].to_parquet(tmp_path / "surge_batch_00000.parquet")
    stream.iloc[5:].to_parquet(tmp_path / "surge_batch_00001.parquet")

    assert len(load_stream(tmp_path)) == len(stream)
    with pytest.raises(FileNotFoundError):
        load_stream(tmp_path / "missing")
