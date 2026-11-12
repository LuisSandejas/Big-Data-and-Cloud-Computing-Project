"""Streaming load-test runner (``experiments.run_streaming_grid``).

These tests cover the run configs, the summaries and the process handling.
A real run needs Kafka, Spark and the map data; see the module docstring.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from experiments.run_streaming_grid import (
    LoggedProcess,
    grid_settings,
    parse_simulator_done,
    read_outputs,
    run_config,
    summarise_latency,
    summarise_progress,
)

BASE = {
    "kafka": {
        "bootstrap_servers": "localhost:9092",
        "topic_requests": "ride-requests",
        "topic_drivers": "driver-locations",
        "topic_surge": "surge-prices",
    },
    "simulation": {"start_time": "2026-11-03T00:00:00+08:00", "acceleration": 480},
    "surge": {"trigger_seconds": 10, "window_seconds": 600},
}
SETTING = {"acceleration": 960, "trigger_seconds": 5, "partitions": 4, "spark_master": "local[4]"}


def test_grid_settings_is_every_combination() -> None:
    settings = grid_settings([240, 960], [5, 10], [1], ["local[2]"])

    assert len(settings) == 4
    assert {(s["acceleration"], s["trigger_seconds"]) for s in settings} == {
        (240, 5),
        (240, 10),
        (960, 5),
        (960, 10),
    }


def test_run_config_applies_the_setting_without_touching_the_base() -> None:
    cfg = run_config(BASE, SETTING, tag="abc123", wall_minutes=3)

    assert cfg["kafka"]["topic_requests"] == "grid-abc123-requests"
    assert cfg["kafka"]["topic_drivers"] == "grid-abc123-drivers"
    assert cfg["kafka"]["topic_surge"] == "grid-abc123-surge"
    assert cfg["kafka"]["partitions"] == 4
    assert cfg["simulation"]["acceleration"] == 960
    # 3 wall minutes at 960x = 48 simulated hours.
    assert cfg["simulation"]["duration_hours"] == pytest.approx(48)
    assert cfg["surge"]["trigger_seconds"] == 5
    assert cfg["surge"]["spark_master"] == "local[4]"
    assert cfg["surge"]["window_seconds"] == 600
    assert BASE["kafka"]["topic_requests"] == "ride-requests"
    assert BASE["simulation"]["acceleration"] == 480


def test_run_config_can_move_the_start_time() -> None:
    cfg = run_config(BASE, SETTING, tag="t", wall_minutes=1, start_time="2026-11-03T17:00:00+08:00")
    assert cfg["simulation"]["start_time"] == "2026-11-03T17:00:00+08:00"


def test_parse_simulator_done_line() -> None:
    log = (
        "Simulating 24.0h ...\n"
        "DONE sim_end=2026-11-04T00:00:00+08:00 requests=1250 matched≈1100 "
        "zone_blocked_ticks=3 driver_events=144000 open_left=12\n"
    )
    assert parse_simulator_done(log) == {"requests_sent": 1250, "driver_events_sent": 144000}
    assert parse_simulator_done("Simulating 24.0h ...\n") is None


def _progress(rows: list[tuple]) -> pd.DataFrame:
    cols = [
        "batch_id",
        "num_input_rows",
        "input_rows_per_second",
        "processed_rows_per_second",
        "batch_duration_ms",
        "consumer_lag",
    ]
    return pd.DataFrame(rows, columns=cols)


def test_summarise_progress_uses_each_busy_batch_once() -> None:
    progress = _progress(
        [
            (0, 5000, 0.0, 2000.0, 2500, 400),
            (0, 5000, 0.0, 2000.0, 2500, 0),  # the same batch seen again 5 s later
            (1, 800, 80.0, 1000.0, 800, 0),
            (2, 0, 0.0, 0.0, 50, 0),  # empty batch: not counted
        ]
    )

    summary = summarise_progress(progress, trigger_seconds=10)

    assert summary["n_batches_sampled"] == 2
    assert summary["processed_rows_per_s_mean"] == pytest.approx(1500.0)
    assert summary["processed_rows_per_s_max"] == 2000.0
    assert summary["batch_ms_max"] == 2500
    assert summary["max_consumer_lag"] == 400
    assert summary["keeps_up"] is True


def test_summarise_progress_flags_batches_longer_than_the_trigger() -> None:
    progress = _progress(
        [(0, 9000, 900.0, 600.0, 15000, 3000), (1, 9000, 900.0, 600.0, 15000, 6000)]
    )

    assert summarise_progress(progress, trigger_seconds=10)["keeps_up"] is False


def test_summarise_progress_without_data() -> None:
    assert summarise_progress(pd.DataFrame(), trigger_seconds=10)["n_batches_sampled"] == 0
    idle = _progress([(0, 0, 0.0, 0.0, 30, None)])
    assert summarise_progress(idle, trigger_seconds=10)["keeps_up"] is None


def test_summarise_latency_reads_naive_local_produced_times() -> None:
    produced = datetime(2026, 11, 10, 9, 0, 0, tzinfo=timezone.utc)
    local_naive = produced.astimezone().replace(tzinfo=None)  # as Spark writes it
    outputs = pd.DataFrame(
        {
            "last_produced_at": [local_naive.isoformat()] * 3,
            "published_at": [
                (produced + timedelta(seconds=s)).isoformat() for s in (2.0, 4.0, 12.0)
            ],
        }
    )

    summary = summarise_latency(outputs)

    assert summary["n_windows"] == 3
    assert summary["latency_p50_s"] == pytest.approx(4.0)
    assert summary["latency_max_s"] == pytest.approx(12.0)


def test_summarise_latency_without_timestamps() -> None:
    assert summarise_latency(pd.DataFrame())["n_windows"] == 0
    assert summarise_latency(pd.DataFrame({"district": ["Central"]}))["latency_p50_s"] is None


def test_read_outputs_skips_a_file_cut_short(tmp_path) -> None:
    pd.DataFrame({"district": ["Central"]}).to_parquet(tmp_path / "surge_batch_00000.parquet")
    (tmp_path / "surge_batch_00001.parquet").write_bytes(b"PAR1 truncated")

    assert list(read_outputs(tmp_path)["district"]) == ["Central"]
    assert read_outputs(tmp_path / "missing").empty


def test_logged_process_watches_markers_and_stops(tmp_path) -> None:
    script = "import time; print('Surge stream started', flush=True); time.sleep(60)"
    log = tmp_path / "child.log"
    proc = LoggedProcess(
        [sys.executable, "-c", script], cwd=tmp_path, log=log, markers=["Surge stream started"]
    )

    assert proc.wait_for("Surge stream started", timeout=30)
    assert "Surge stream started" in proc.seen
    proc.stop(timeout=10)
    assert proc.proc.poll() is not None
    assert "Surge stream started" in log.read_text()


def test_logged_process_reports_a_marker_that_never_appears(tmp_path) -> None:
    proc = LoggedProcess(
        [sys.executable, "-c", "print('starting')"],
        cwd=tmp_path,
        log=tmp_path / "child.log",
        markers=["Surge stream started"],
    )

    assert not proc.wait_for("Surge stream started", timeout=30)
    assert proc.stop() == 0


FAKE_PYTHON = '''#!{python}
"""Stands in for the stream and the simulator, which need Kafka and Spark."""
import sys
import time
from pathlib import Path

import pandas as pd

args = sys.argv[1:]
if "pipelines.surge_stream" in args:
    out = Path(args[args.index("--parquet-dir") + 1])
    out.mkdir(parents=True)
    Path("results").mkdir()
    Path("results/streaming_progress.csv").write_text(
        "batch_id,num_input_rows,input_rows_per_second,processed_rows_per_second,"
        "batch_duration_ms,consumer_lag\\n0,600,300.0,1500.0,400,0\\n"
    )
    pd.DataFrame(
        {{"district": ["Central"], "last_produced_at": ["{produced}"],
          "published_at": ["{published}"]}}
    ).to_parquet(out / "surge_batch_00000.parquet")
    print("Surge stream started master=local[2]", flush=True)
    try:
        time.sleep(120)
    except KeyboardInterrupt:
        sys.exit(0)
elif "pipelines.simulator" in args:
    print("Simulating 0.1h", flush=True)
    time.sleep(0.5)
    print("DONE sim_end=x requests=3 matched≈1 zone_blocked_ticks=0 "
          "driver_events=600 open_left=0", flush=True)
'''


def test_run_one_orchestrates_stream_and_simulator(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import experiments.run_streaming_grid as grid

    produced = datetime(2026, 11, 10, 1, 0, 0, tzinfo=timezone.utc)
    fake = tmp_path / "fake_python"
    fake.write_text(
        FAKE_PYTHON.format(
            python=sys.executable,
            produced=produced.astimezone().replace(tzinfo=None).isoformat(),
            published=(produced + timedelta(seconds=3)).isoformat(),
        )
    )
    fake.chmod(0o755)
    calls: list[tuple] = []
    monkeypatch.setattr(sys, "executable", str(fake))
    monkeypatch.setattr(
        grid, "ensure_topics", lambda _b, t, *, partitions: calls.append(("ensure", t, partitions))
    )
    monkeypatch.setattr(grid, "reset_topics", lambda _b, t: calls.append(("reset", t)))
    base = {
        **BASE,
        "simulation": {
            **BASE["simulation"],
            "fleet_size": 200,
            "fleet_scale": 0.5,
            "tick_seconds": 60,
        },
    }

    row = grid.run_one(
        base,
        {**SETTING, "partitions": 2},
        work_root=tmp_path / "work",
        wall_minutes=0.01,
        start_time=None,
        startup_timeout_s=30,
        drain_s=0,
        keep_topics=False,
    )

    assert row["status"] == "ok"
    assert row["stream_exit_code"] == 0
    assert row["spark_startup_s"] >= 0
    assert row["target_events_per_s"] == pytest.approx(100 * 960 / 60)
    assert row["requests_sent"] == 3
    assert row["driver_events_sent"] == 600
    assert row["sim_speed_ratio"] > 0
    assert row["n_batches_sampled"] == 1
    assert row["processed_rows_per_s_mean"] == 1500.0
    assert row["latency_p50_s"] == pytest.approx(3.0)
    topics = [f"grid-{row['run_id']}-{t}" for t in ("requests", "drivers", "surge")]
    assert calls == [("ensure", topics, 2), ("reset", topics)]


def test_cpu_seconds_reads_linux_and_macos_ps_times() -> None:
    from experiments.run_streaming_grid import cpu_seconds

    assert cpu_seconds("00:01:05") == 65.0
    assert cpu_seconds("1-00:00:02") == 86402.0
    assert cpu_seconds("0:01.50") == pytest.approx(1.5)
    assert cpu_seconds("1:02:03.25") == pytest.approx(3723.25)


def test_tree_usage_adds_up_a_process_and_its_descendants() -> None:
    from experiments.run_streaming_grid import tree_usage

    ps = """
      1     0 00:10:00  4000
    100     1 00:00:10  51200
    101   100 00:01:00 1048576
    102   101 00:00:05  1024
    200     1 00:05:00  9999
    bad lines are ignored
    """
    cpu, rss_mb = tree_usage(ps, 100)
    assert cpu == 75.0
    assert rss_mb == pytest.approx((51200 + 1048576 + 1024) / 1024)
    assert tree_usage(ps, 999) is None


def test_resource_sampler_measures_a_busy_process(tmp_path) -> None:
    import subprocess
    import time

    from experiments.run_streaming_grid import ResourceSampler

    busy = subprocess.Popen([sys.executable, "-c", "while True: pass"])
    try:
        sampler = ResourceSampler(busy.pid, interval_s=1.0).start()
        time.sleep(4.5)
        usage = sampler.stop()
    finally:
        busy.kill()
        busy.wait()
    assert usage["cpu_pct_mean"] > 30  # one spinning core, measured over ~1 s windows
    assert usage["rss_mb_max"] > 0


def test_kill_takes_down_the_process_and_its_children(tmp_path) -> None:
    import os
    import time

    script = (
        "import subprocess, sys, time; "
        "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
        "print(c.pid, flush=True); print('Surge stream started', flush=True); time.sleep(60)"
    )
    proc = LoggedProcess(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        log=tmp_path / "child.log",
        markers=["Surge stream started"],
        own_group=True,
    )
    assert proc.wait_for("Surge stream started", timeout=30)
    child = int((tmp_path / "child.log").read_text().split()[0])

    assert proc.kill() == -9
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            os.kill(child, 0)
        except ProcessLookupError:
            break
        time.sleep(0.2)
    else:
        pytest.fail("the child process survived the kill")
