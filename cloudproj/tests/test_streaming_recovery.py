"""Streaming recovery experiment (``experiments.streaming_recovery``).

The last test runs a whole crash-and-restart trial with stand-in stream and
simulator processes; a real run needs Kafka, Spark and the map data.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

import experiments.streaming_recovery as rec

T0 = datetime(2026, 11, 10, 9, 0, 0, tzinfo=timezone.utc)


def _outputs(batches: list[tuple[int, float, list[float]]]) -> pd.DataFrame:
    """Stream rows: (batch id, seconds after T0 it was published, window latencies)."""
    rows = []
    for batch_id, t, latencies in batches:
        published = T0 + timedelta(seconds=t)
        for i, lat in enumerate(latencies):
            produced = (published - timedelta(seconds=lat)).astimezone().replace(tzinfo=None)
            rows.append(
                {
                    "district": f"D{i}",
                    "batch_id": batch_id,
                    "published_at": published.isoformat(),
                    "last_produced_at": produced.isoformat(),
                }
            )
    return pd.DataFrame(rows)


def test_batch_timeline_has_one_row_per_batch_in_time_order() -> None:
    timeline = rec.batch_timeline(_outputs([(1, 20.0, [16.0, 18.0, 30.0]), (0, 10.0, [17.0])]), T0)

    assert list(timeline["batch_id"]) == [0, 1]
    assert list(timeline["t_s"]) == [10.0, 20.0]
    assert timeline.loc[1, "latency_p50_s"] == pytest.approx(18.0)
    assert timeline.loc[1, "latency_max_s"] == pytest.approx(30.0)
    assert timeline.loc[1, "n_windows"] == 3


def test_batch_timeline_without_rows() -> None:
    assert rec.batch_timeline(pd.DataFrame(), T0).empty


def _timeline(points: list[tuple[float, float, float]]) -> pd.DataFrame:
    return pd.DataFrame(points, columns=["t_s", "latency_p50_s", "latency_max_s"])


def test_control_trial_reports_the_normal_publish_gap() -> None:
    row = rec.recovery_metrics(
        _timeline([(10, 17, 18), (20, 17, 18), (31, 17, 18)]), kill_t_s=None, restart_t_s=None
    )
    assert row["max_publish_gap_s"] == 11.0
    assert row["outage_s"] is None


def test_crash_trial_measures_outage_and_time_back_to_normal() -> None:
    timeline = _timeline(
        [
            (10, 17, 18),
            (20, 18, 19),
            (30, 17, 18),  # last publish before the crash at t=35
            (75, 60, 70),  # first batch after the restart at t=65: the backlog
            (85, 25, 30),
            (95, 17.5, 19),  # back to normal
        ]
    )

    row = rec.recovery_metrics(timeline, kill_t_s=35, restart_t_s=65)

    assert row["outage_s"] == 45.0
    assert row["first_publish_after_restart_s"] == 10.0
    assert row["latency_p50_before_s"] == 17.0
    assert row["latency_normal_s"] == pytest.approx(17.9)
    assert row["latency_max_after_restart_s"] == 70.0
    assert row["time_to_normal_s"] == 60.0
    assert row["max_publish_gap_s"] == 45.0


def test_crash_trial_with_no_publish_after_the_restart() -> None:
    row = rec.recovery_metrics(_timeline([(10, 17, 18)]), kill_t_s=15, restart_t_s=20)
    assert row["outage_s"] is None
    assert row["time_to_normal_s"] is None


def _offsets(ckpt, batch: int, planned: datetime, requests: int, drivers: int) -> None:
    """An ``offsets/<batch>`` file in Spark's format (version, metadata, one line per source)."""
    (ckpt / "offsets").mkdir(parents=True, exist_ok=True)
    meta = {"batchWatermarkMs": 0, "batchTimestampMs": int(planned.timestamp() * 1000), "conf": {}}
    (ckpt / "offsets" / str(batch)).write_text(
        "v1\n"
        + json.dumps(meta)
        + "\n"
        + json.dumps({"grid-x-requests": {"0": requests}})
        + "\n"
        + json.dumps({"grid-x-drivers": {"0": drivers}})
    )


def _commit(ckpt, batch: int, at: datetime) -> None:
    (ckpt / "commits").mkdir(parents=True, exist_ok=True)
    f = ckpt / "commits" / str(batch)
    f.write_text('v1\n{"nextBatchWatermarkMs":0}')
    os.utime(f, (at.timestamp(), at.timestamp()))


def test_backlog_is_the_first_batch_planned_after_the_restart(tmp_path) -> None:
    ckpt = tmp_path / "ckpt"
    _offsets(ckpt, 6, T0, 400, 50000)
    _commit(ckpt, 6, T0 + timedelta(seconds=0.4))
    _offsets(ckpt, 7, T0 + timedelta(seconds=40), 852, 110880)  # after the restart at +35 s
    _commit(ckpt, 7, T0 + timedelta(seconds=42.25))
    _offsets(ckpt, 8, T0 + timedelta(seconds=45), 860, 112000)

    out = rec.backlog_from_checkpoint(ckpt, T0 + timedelta(seconds=35))

    assert out == {"backlog_rows": (852 + 110880) - (400 + 50000), "backlog_batch_ms": 2250}
    assert rec.open_batch(ckpt) == 8  # planned, not committed yet


def test_backlog_without_a_checkpoint(tmp_path) -> None:
    assert rec.backlog_from_checkpoint(tmp_path / "none", T0)["backlog_rows"] is None
    assert rec.open_batch(tmp_path / "none") is None


def test_wait_for_open_batch_returns_once_a_batch_is_in_flight(tmp_path) -> None:
    ckpt = tmp_path / "ckpt"
    _offsets(ckpt, 3, T0, 1, 1)
    _commit(ckpt, 3, T0)
    assert rec.wait_for_open_batch(ckpt, timeout_s=0.2) is None
    _offsets(ckpt, 4, T0, 2, 2)
    assert rec.wait_for_open_batch(ckpt, timeout_s=0.2) == 4


def test_fault_log_row_follows_the_team_template() -> None:
    row = {
        "run_id": "abc",
        "kill_after_s": 60.0,
        "downtime_s": 30.0,
        "batch_in_flight_at_kill": 7,
        "outage_s": 52.5,
        "restart_s": 4.2,
        "backlog_rows": 52000,
        "time_to_normal_s": 70.0,
        "duplicate_messages": 18,
        "match_offline": True,
        "status": "ok",
    }

    out = rec.fault_log_row(row, control_gap_s=10.5)

    assert list(out) == [
        "timestamp_utc",
        "experiment",
        "fault_action",
        "clean_wall_s",
        "fault_wall_s",
        "penalty_s",
        "result_ok",
        "notes",
    ]
    assert out["fault_action"] == "SIGKILL stream after 60s (batch 7 in flight), restart after 30s"
    between = rec.fault_log_row({**row, "batch_in_flight_at_kill": None}, None)
    assert "(between batches)" in between["fault_action"]
    assert out["penalty_s"] == 42.0
    assert out["result_ok"] is True
    assert rec.fault_log_row({**row, "match_offline": False}, None)["result_ok"] is False


def test_fault_log_rows_from_csv_match_a_live_run(tmp_path) -> None:
    base = {"timestamp_utc": "2026-11-12T04:00:00+00:00", "kill_after_s": 60.0}
    pd.DataFrame(
        [
            {**base, "run_id": "c", "trial": "control", "max_publish_gap_s": 10.5},
            {
                **base,
                "run_id": "k",
                "trial": "crash",
                "downtime_s": 30.0,
                "batch_in_flight_at_kill": 7,
                "outage_s": 52.5,
                "restart_s": 4.2,
                "backlog_rows": 52000,
                "time_to_normal_s": 70.0,
                "duplicate_messages": 0,
                "match_offline": True,
                "status": "ok",
            },
        ]
    ).to_csv(tmp_path / "streaming_recovery.csv", index=False)

    (out,) = rec.fault_log_rows_from_csv(tmp_path / "streaming_recovery.csv")

    assert out["timestamp_utc"] == "2026-11-12T04:00:00+00:00"
    assert out["fault_action"] == "SIGKILL stream after 60s (batch 7 in flight), restart after 30s"
    assert out["clean_wall_s"] == 10.5 and out["penalty_s"] == 42.0 and out["result_ok"] is True
    assert "backlog 52000 rows" in out["notes"] and "run k" in out["notes"]

    log = tmp_path / "fault_tolerance_log.csv"
    pd.DataFrame([out]).to_csv(log, index=False)
    assert rec.fault_log_rows_from_csv(tmp_path / "streaming_recovery.csv", log) == []


FAKE_PYTHON = '''#!{python}
"""Stands in for the stream (first start, then a restart) and the simulator."""
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

args = sys.argv[1:]


def checkpoint(batch_id, total):
    ckpt = Path(args[args.index("--checkpoint") + 1])
    (ckpt / "offsets").mkdir(parents=True, exist_ok=True)
    (ckpt / "commits").mkdir(exist_ok=True)
    meta = json.dumps({{"batchTimestampMs": int(time.time() * 1000)}})
    src = json.dumps({{"grid-x-drivers": {{"0": total}}}})
    (ckpt / "offsets" / str(batch_id)).write_text(f"v1\\n{{meta}}\\n{{src}}")
    time.sleep(0.05)
    (ckpt / "commits" / str(batch_id)).write_text("v1")


def write_batch(out, batch_id, rows, lat):
    checkpoint(batch_id, 100 if batch_id == 0 else 5100)
    now = datetime.now(timezone.utc)
    produced = (now - timedelta(seconds=lat)).astimezone().replace(tzinfo=None)
    pd.DataFrame(
        {{"district": ["Central"], "window_start": ["2026-11-03T00:00:00"],
          "n_requests": [1], "n_idle": [2], "surge": [1.0], "smoothed_surge": [1.0],
          "batch_id": [batch_id], "published_at": [now.isoformat()],
          "last_produced_at": [produced.isoformat()]}}
    ).to_parquet(out / f"surge_batch_{{batch_id:05d}}.parquet")
    with open("results/streaming_progress.csv", "a") as fh:
        fh.write(f"{{now.isoformat()}},{{rows}},{{lat * 100}}\\n")


if "pipelines.surge_stream" in args:
    out = Path(args[args.index("--parquet-dir") + 1])
    out.mkdir(exist_ok=True)
    Path("results").mkdir(exist_ok=True)
    restart = Path("started_once").exists()
    if not restart:
        Path("started_once").write_text("")
        Path("results/streaming_progress.csv").write_text(
            "timestamp_utc,num_input_rows,batch_duration_ms\\n"
        )
    print("Surge stream started master=local[2]", flush=True)
    time.sleep(0.3)
    if restart:
        write_batch(out, 1, 5000, 2.0)
    else:
        write_batch(out, 0, 100, 2.0)
    try:
        time.sleep(120)
    except KeyboardInterrupt:
        sys.exit(0)
elif "pipelines.simulator" in args:
    print("Simulating 1h", flush=True)
    time.sleep(6)
    print("DONE sim_end=x requests=3 matched≈1 zone_blocked_ticks=0 "
          "driver_events=600 open_left=0", flush=True)
'''


def test_run_trial_crashes_restarts_and_checks_the_output(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake = tmp_path / "fake_python"
    fake.write_text(FAKE_PYTHON.format(python=sys.executable))
    fake.chmod(0o755)
    monkeypatch.setattr(sys, "executable", str(fake))
    calls: list[str] = []
    monkeypatch.setattr(rec, "ensure_topics", lambda *_a, **_k: calls.append("ensure"))
    monkeypatch.setattr(rec, "reset_topics", lambda *_a, **_k: calls.append("reset"))
    monkeypatch.setattr(rec, "count_messages", lambda _b, _t: (3, 2))
    hk = datetime.now().astimezone().tzinfo
    offline = pd.DataFrame(
        {
            "district": ["Central"],
            "window_start": [datetime(2026, 11, 3, tzinfo=hk).isoformat()],
            "n_requests": [1],
            "n_idle": [2],
            "surge": [1.0],
            "smoothed_surge": [1.0],
        }
    )
    monkeypatch.setattr(rec, "offline_scores", lambda _cfg: (offline, 0.1))
    base = {
        "kafka": {
            "bootstrap_servers": "localhost:9092",
            "topic_requests": "ride-requests",
            "topic_drivers": "driver-locations",
            "topic_surge": "surge-prices",
        },
        "simulation": {
            "start_time": "2026-11-03T00:00:00+08:00",
            "acceleration": 480,
            "random_seed": 4651,
        },
        "surge": {"trigger_seconds": 10},
    }

    row, timeline = rec.run_trial(
        base,
        downtime_s=1.0,
        acceleration=960,
        trigger_s=10,
        wall_minutes=0.1,
        kill_after_s=2.0,
        work_root=tmp_path / "work",
        startup_timeout_s=30,
        drain_s=0,
        keep_topics=False,
    )

    assert row["status"] == "ok"
    assert row["trial"] == "crash"
    assert row["restart_s"] >= 0
    assert row["kill_t_s"] == pytest.approx(2.0, abs=1.5)
    assert row["restart_t_s"] - row["kill_t_s"] == pytest.approx(1.0, abs=1.0)
    assert list(timeline["batch_id"]) == [0, 1]
    assert row["outage_s"] > 0
    assert row["time_to_normal_s"] is not None
    assert row["backlog_rows"] == 5000
    assert row["backlog_batch_ms"] is not None
    assert row["batch_in_flight_at_kill"] is None
    assert row["duplicate_messages"] == 1
    assert row["match_offline"] is True
    assert row["stream_exit_code"] == 0
    assert calls == ["ensure", "reset"]
