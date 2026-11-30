"""Streaming EMA: time order within a batch, persistence across restarts and replays."""

from __future__ import annotations

import os
import random
import signal
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from pipelines.surge_stream import (
    EmaState,
    ema,
    ema_state_path,
    smooth_rows,
    wait_for_stop_signal,
)

ALPHA = 0.4
START = datetime(2026, 11, 3, 0, 0)


def _rows(n_windows: int = 30, districts: tuple[str, ...] = ("Wan Chai", "Sha Tin")) -> list[dict]:
    rng = random.Random(4651)
    return [
        {
            "district": d,
            "window_start": START + timedelta(minutes=10 * w),
            "surge": round(1.0 + rng.random() * 2.0, 3),
        }
        for w in range(n_windows)
        for d in districts
    ]


def _sequential(rows: list[dict]) -> dict[tuple[str, datetime], float]:
    """Reference: EMA per district in window order."""
    state: dict[str, float] = {}
    out = {}
    for r in sorted(rows, key=lambda r: r["window_start"]):
        state[r["district"]] = ema(state.get(r["district"]), r["surge"], ALPHA)
        out[(r["district"], r["window_start"])] = state[r["district"]]
    return out


def test_out_of_order_batch_is_smoothed_in_time_order() -> None:
    rows = _rows()
    shuffled = rows[:]
    random.Random(1).shuffle(shuffled)
    got = {(r["district"], r["window_start"]): sm for r, _, sm in smooth_rows(shuffled, {}, ALPHA)}
    assert got == _sequential(rows)


def test_rows_without_district_are_skipped() -> None:
    out = smooth_rows([{"district": None, "window_start": START, "surge": 2.0}], {}, ALPHA)
    assert out == []


def _run_batches(batches: list[list[dict]], path: Path, start_id: int = 0) -> list[float]:
    store = EmaState(path)
    smoothed = []
    for i, batch in enumerate(batches, start=start_id):
        state = store.begin(i)
        before = dict(state)
        smoothed += [sm for _, _, sm in smooth_rows(batch, state, ALPHA)]
        store.commit(i, before, state)
    return smoothed


def test_restart_continues_smoothing(tmp_path: Path) -> None:
    rows = sorted(_rows(), key=lambda r: r["window_start"])
    batches = [rows[i : i + 6] for i in range(0, len(rows), 6)]
    uninterrupted = _run_batches(batches, tmp_path / "a" / "ema_state.json")
    # Crash after batch 3, restart with a fresh process (new EmaState from disk).
    path = tmp_path / "b" / "ema_state.json"
    first = _run_batches(batches[:4], path)
    second = _run_batches(batches[4:], path, start_id=4)
    assert first + second == uninterrupted


def test_replayed_batch_is_not_smoothed_twice(tmp_path: Path) -> None:
    rows = sorted(_rows(), key=lambda r: r["window_start"])
    batches = [rows[i : i + 6] for i in range(0, len(rows), 6)]
    expected = _run_batches(batches, tmp_path / "a" / "ema_state.json")
    # Batch 2 completes, then Spark replays it after a crash before its commit.
    path = tmp_path / "b" / "ema_state.json"
    _run_batches(batches[:3], path)
    replay = _run_batches(batches[2:], path, start_id=2)
    assert replay == expected[12:]


def test_state_path_local_and_uri() -> None:
    assert ema_state_path("data/streaming/surge_ckpt") == Path(
        "data/streaming/surge_ckpt/ema_state.json"
    )
    uri = ema_state_path("s3://bucket/ckpt/surge")
    assert uri.parent == Path("data/streaming") and "://" not in str(uri)


class _FakeQuery:
    """Stands in for a StreamingQuery: ends after ``ends_after`` polls, or never."""

    def __init__(self, ends_after: int | None = None, on_poll=None) -> None:
        self.polls, self.ends_after, self.on_poll = 0, ends_after, on_poll

    def awaitTermination(self, timeout: float) -> bool:  # noqa: N802 (Spark's name)
        self.polls += 1
        if self.on_poll:
            self.on_poll(self.polls)
        return self.ends_after is not None and self.polls >= self.ends_after


@pytest.fixture
def keep_signal_handlers():
    saved = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
    yield
    for s, h in saved.items():
        signal.signal(s, h)


def test_wait_for_stop_signal_returns_false_when_query_ends(keep_signal_handlers) -> None:
    q = _FakeQuery(ends_after=3)
    assert wait_for_stop_signal(q, poll_s=0) is False and q.polls == 3


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_wait_for_stop_signal_stops_on_signal(keep_signal_handlers, sig) -> None:
    q = _FakeQuery(on_poll=lambda n: os.kill(os.getpid(), sig) if n == 2 else None)
    assert wait_for_stop_signal(q, poll_s=0) is True and q.polls == 2
