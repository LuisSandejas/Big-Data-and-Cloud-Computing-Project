"""Streaming surge math ≡ offline pandas recomputation on a saved event log.

Replays ``results/fixtures/surge_event_log.parquet`` through:
  1) windowed pandas scoring (``score_windows`` / offline path)
  2) a sequential micro-batch state machine mirroring ``surge_stream`` EMA

Asserts identical district surge per window and reproduced EMA.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from pipelines.run_sim_surge_offline import score_windows
from pipelines.surge_stream import compute_surge, ema

FIXTURE = Path("results/fixtures/surge_event_log.parquet")
HK = timezone(timedelta(hours=8))


def build_event_log() -> pd.DataFrame:
    """Deterministic synthetic event log (TEST ONLY, not production demand).

    Same generator that produced ``results/fixtures/surge_event_log.parquet``.
    """
    start = datetime(2026, 11, 3, 17, 0, tzinfo=HK)
    rows = []
    districts = ["Wan Chai", "Yau Tsim Mong", "Kwun Tong"]
    for w in range(12):  # 12 x 5-min windows
        t0 = start + timedelta(minutes=5 * w)
        for di, d in enumerate(districts):
            n_req = 4 + (w + di) % 5
            n_idle_ticks = 6 + (3 - di) + (w % 3)
            for i in range(n_req):
                rows.append(
                    {
                        "event_type": "request",
                        "event_time": (t0 + timedelta(seconds=10 * i)).isoformat(),
                        "district": d,
                        "driver_id": None,
                    }
                )
            for i in range(n_idle_ticks):
                rows.append(
                    {
                        "event_type": "idle",
                        "event_time": (t0 + timedelta(seconds=7 * i)).isoformat(),
                        "district": d,
                        "driver_id": f"{d[:3]}-{i % 4}",
                    }
                )
    return pd.DataFrame(rows)


@pytest.fixture(scope="module")
def event_log() -> pd.DataFrame:
    """The committed fixture, or the same log rebuilt in memory if it is absent."""
    if FIXTURE.exists():
        return pd.read_parquet(FIXTURE)
    return build_event_log()


def _log_to_lists(pdf: pd.DataFrame) -> tuple[list, list]:
    requests = []
    idles = []
    for r in pdf.itertuples(index=False):
        t = datetime.fromisoformat(str(r.event_time))
        if r.event_type == "request":
            requests.append((t, str(r.district)))
        else:
            idles.append((t, str(r.district), str(r.driver_id)))
    return requests, idles


def streaming_replay(
    requests: list,
    idles: list,
    *,
    window_s: int = 300,
    k: float = 0.5,
    cap: float = 3.0,
    alpha: float = 0.4,
) -> pd.DataFrame:
    """Sequential window replay — same math as structured streaming + EMA state."""
    if not requests and not idles:
        return pd.DataFrame()
    t0 = min([t for t, *_ in requests] + [t for t, *_ in idles])
    t1 = max([t for t, *_ in requests] + [t for t, *_ in idles])
    win_start = t0.replace(second=0, microsecond=0)
    epoch = win_start.replace(hour=0, minute=0, second=0, microsecond=0)
    offset = int((win_start - epoch).total_seconds()) % window_s
    win_start = win_start - timedelta(seconds=offset)
    state: dict[str, float] = {}
    rows = []
    while win_start <= t1:
        win_end = win_start + timedelta(seconds=window_s)
        req_c: dict[str, int] = defaultdict(int)
        idle_ids: dict[str, set[str]] = defaultdict(set)
        for et, d in requests:
            if win_start <= et < win_end:
                req_c[d] += 1
        for et, d, did in idles:
            if win_start <= et < win_end:
                idle_ids[d].add(did)
        for d in sorted(set(req_c) | set(idle_ids)):
            n_req = req_c.get(d, 0)
            n_idle = len(idle_ids.get(d, ()))
            raw = compute_surge(n_req, n_idle, k=k, cap=cap)
            sm = ema(state.get(d), raw, alpha)
            state[d] = sm
            rows.append(
                {
                    "district": d,
                    "window_start": win_start.isoformat(),
                    "n_requests": n_req,
                    "n_idle": n_idle,
                    "surge": raw,
                    "smoothed_surge": sm,
                }
            )
        win_start = win_end
    return pd.DataFrame(rows)


def test_committed_fixture_matches_generator() -> None:
    if not FIXTURE.exists():
        pytest.skip(f"{FIXTURE} not present")
    pd.testing.assert_frame_equal(pd.read_parquet(FIXTURE), build_event_log())


def test_streaming_matches_offline(event_log: pd.DataFrame) -> None:
    requests, idles = _log_to_lists(event_log)
    offline = score_windows(requests, idles, window_s=300, k=0.5, cap=3.0, alpha=0.4)
    stream = streaming_replay(requests, idles, window_s=300, k=0.5, cap=3.0, alpha=0.4)
    assert len(offline) == len(stream), f"len offline={len(offline)} stream={len(stream)}"
    m = offline.merge(
        stream,
        on=["district", "window_start"],
        suffixes=("_off", "_str"),
        how="inner",
    )
    assert len(m) == len(offline)
    assert (m["smoothed_surge_off"] - m["smoothed_surge_str"]).abs().max() < 1e-9
    assert (m["surge_off"] - m["surge_str"]).abs().max() < 1e-9
    # EMA reproduction: recompute from raw surge sequence per district
    for d, g in offline.sort_values("window_start").groupby("district"):
        prev = None
        for raw in g["surge"]:
            prev = ema(prev, float(raw), 0.4)
        last = float(g["smoothed_surge"].iloc[-1])
        assert abs(prev - last) < 1e-9, f"EMA mismatch {d}: {prev} vs {last}"
