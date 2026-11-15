"""Live Kafka + Spark load test: throughput and latency per streaming setting.

For each combination of simulator acceleration, trigger interval, Kafka
partitions and Spark master, one run:

1. creates fresh, uniquely named topics with the requested partitions;
2. starts ``pipelines.surge_stream`` and waits until the query is running, so
   Spark's start-up time is not counted as latency;
3. runs ``pipelines.simulator`` live (concurrently with the stream) for
   ``--wall-minutes`` of wall time, i.e. ``wall_minutes x acceleration``
   simulated minutes, so every setting is measured over the same wall time;
4. lets the stream drain, stops it, deletes the topics and summarises:

- simulator: target vs actual send rate (it falls behind silently when a tick
  takes longer than ``tick_seconds / acceleration``);
- Spark: processed rows/s and batch durations from the 5-second progress
  snapshots, and whether p95 batch duration fits in the trigger interval;
- end-to-end latency ``published_at - last_produced_at`` per district-window
  (p50/p95). A window is only emitted once the watermark passes it, so the
  latency includes about ``watermark_seconds / acceleration`` of waiting;
- CPU (100% = one core) and resident memory of the stream (Python driver and
  Spark JVM), sampled with ``ps`` while the simulator runs.

``--repeats N`` runs every setting N times (rows carry ``repeat``), so results
can be reported as mean and spread.

Appends one SYNTHETIC row per run to ``results/streaming_grid.csv``. Logs,
checkpoints and per-batch output stay in a temporary work directory.
Needs Kafka (``docker compose up -d``) and Java 17.

  .venv/bin/python -m experiments.run_streaming_grid \\
      --acceleration 240 960 3840 --trigger 10 --partitions 1 --spark-master "local[2]"
"""

from __future__ import annotations

import argparse
import copy
import itertools
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from pipelines.config import kafka_partitions, load_config, spark_master
from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.simulator import ensure_topics, reset_topics
from pipelines.surge_io import as_utc

CLOUDPROJ = Path(__file__).resolve().parents[1]
RESULTS = Path("results/streaming_grid.csv")
STREAM_STARTED = "Surge stream started"
SIM_PRODUCING = "Simulating "
SIM_DONE = "DONE sim_end="


def grid_settings(
    accelerations: list[float],
    triggers: list[int],
    partitions: list[int],
    masters: list[str],
) -> list[dict[str, Any]]:
    """Every combination of the given values, one dict per run."""
    return [
        {"acceleration": a, "trigger_seconds": t, "partitions": p, "spark_master": m}
        for a, t, p, m in itertools.product(accelerations, triggers, partitions, masters)
    ]


def run_config(
    base: dict[str, Any],
    setting: dict[str, Any],
    *,
    tag: str,
    wall_minutes: float,
    start_time: str | None = None,
) -> dict[str, Any]:
    """``base`` with one run's setting, its own topics and a fixed wall duration."""
    cfg = copy.deepcopy(base)
    kafka, sim, surge = cfg["kafka"], cfg["simulation"], cfg.setdefault("surge", {})
    kafka.update(
        topic_requests=f"grid-{tag}-requests",
        topic_drivers=f"grid-{tag}-drivers",
        topic_surge=f"grid-{tag}-surge",
        partitions=int(setting["partitions"]),
    )
    sim["acceleration"] = float(setting["acceleration"])
    sim["duration_hours"] = wall_minutes * sim["acceleration"] / 60.0
    if start_time:
        sim["start_time"] = start_time
    surge["trigger_seconds"] = int(setting["trigger_seconds"])
    surge["spark_master"] = str(setting["spark_master"])
    return cfg


def parse_simulator_done(text: str) -> dict[str, int] | None:
    """Request and driver-event totals from the simulator's final ``DONE`` line."""
    m = re.search(r"DONE sim_end=\S+ requests=(\d+) .*?driver_events=(\d+)", text)
    if not m:
        return None
    return {"requests_sent": int(m.group(1)), "driver_events_sent": int(m.group(2))}


def summarise_progress(progress: pd.DataFrame, trigger_seconds: int) -> dict[str, Any]:
    """Throughput, batch duration and lag from one run's progress snapshots.

    Snapshots are taken every 5 s and show the latest batch, so short triggers
    are sampled rather than complete. Only batches that read rows count.
    """
    empty = {
        "n_batches_sampled": 0,
        "processed_rows_per_s_mean": None,
        "processed_rows_per_s_max": None,
        "input_rows_per_s_mean": None,
        "batch_ms_p50": None,
        "batch_ms_p95": None,
        "batch_ms_max": None,
        "max_consumer_lag": None,
        "keeps_up": None,
    }
    if progress.empty or "batch_id" not in progress.columns:
        return empty
    batches = progress.dropna(subset=["batch_id"]).drop_duplicates("batch_id", keep="last")
    busy = batches[pd.to_numeric(batches["num_input_rows"], errors="coerce").fillna(0) > 0]
    if busy.empty:
        return empty
    processed = pd.to_numeric(busy["processed_rows_per_second"], errors="coerce")
    arriving = pd.to_numeric(busy["input_rows_per_second"], errors="coerce")
    batch_ms = pd.to_numeric(busy["batch_duration_ms"], errors="coerce")
    lag = pd.to_numeric(progress["consumer_lag"], errors="coerce")
    p95 = float(batch_ms.quantile(0.95))
    return {
        "n_batches_sampled": len(busy),
        "processed_rows_per_s_mean": float(processed.mean()),
        "processed_rows_per_s_max": float(processed.max()),
        "input_rows_per_s_mean": float(arriving.mean()),
        "batch_ms_p50": float(batch_ms.quantile(0.50)),
        "batch_ms_p95": p95,
        "batch_ms_max": float(batch_ms.max()),
        "max_consumer_lag": float(lag.max()) if lag.notna().any() else None,
        "keeps_up": p95 <= trigger_seconds * 1000.0,
    }


def summarise_latency(outputs: pd.DataFrame) -> dict[str, Any]:
    """p50/p95/max of ``published_at - last_produced_at`` over district-windows."""
    empty = {"n_windows": 0, "latency_p50_s": None, "latency_p95_s": None, "latency_max_s": None}
    if outputs.empty or not {"published_at", "last_produced_at"} <= set(outputs.columns):
        return empty
    rows = outputs.dropna(subset=["published_at", "last_produced_at"])
    if rows.empty:
        return empty
    latency = (as_utc(rows["published_at"]) - as_utc(rows["last_produced_at"])).dt.total_seconds()
    latency = latency[latency >= 0]
    if latency.empty:
        return empty
    return {
        "n_windows": len(latency),
        "latency_p50_s": float(latency.quantile(0.50)),
        "latency_p95_s": float(latency.quantile(0.95)),
        "latency_max_s": float(latency.max()),
    }


class LoggedProcess:
    """Child process whose output is copied to a log file and watched for markers."""

    def __init__(
        self,
        cmd: list[str],
        *,
        cwd: Path,
        log: Path,
        markers: list[str],
        own_group: bool = False,
    ) -> None:
        env = {**os.environ, "PYTHONPATH": str(CLOUDPROJ), "SPARK_LOCAL_IP": "127.0.0.1"}
        # own_group: the process and everything it starts (e.g. the Spark JVM)
        # form one process group, so kill() can take them all down at once.
        self.own_group = own_group
        self.proc = subprocess.Popen(
            cmd,
            cwd=cwd,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            start_new_session=own_group,
        )
        self.log = log
        self.seen: dict[str, float] = {}
        self._events = {m: threading.Event() for m in markers}
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()

    def _read(self) -> None:
        assert self.proc.stdout is not None
        with self.log.open("a") as fh:
            for line in self.proc.stdout:
                fh.write(line)
                fh.flush()
                for marker, event in self._events.items():
                    if not event.is_set() and marker in line:
                        self.seen[marker] = time.perf_counter()
                        event.set()

    def wait_for(self, marker: str, timeout: float) -> bool:
        """Wait until ``marker`` appears in the output or the process exits."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._events[marker].wait(1.0):
                return True
            if self.proc.poll() is not None:
                return self._events[marker].wait(2.0)
        return False

    def finish(self, timeout: float) -> int:
        """Wait for the process to exit by itself; stop it if it takes too long."""
        try:
            self.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            return self.stop()
        self._reader.join(timeout=5)
        return self.proc.returncode

    def kill(self) -> int:
        """Crash the process (SIGKILL, no clean-up); with own_group, its children too."""
        if self.proc.poll() is None:
            if self.own_group:
                os.killpg(self.proc.pid, signal.SIGKILL)
            else:
                self.proc.kill()
        self._reader.join(timeout=5)
        return self.proc.wait()

    def stop(self, timeout: float = 60.0) -> int:
        """Ask the process to stop (Ctrl+C), then terminate it if it does not."""
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGINT)
            try:
                self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                self.proc.terminate()
                try:
                    self.proc.wait(10)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
        self._reader.join(timeout=5)
        return self.proc.wait()


PS_CMD = ["ps", "-A", "-o", "pid=,ppid=,time=,rss="]


def cpu_seconds(text: str) -> float:
    """``ps`` CPU time (``[dd-]hh:mm:ss`` on Linux, ``m:ss.ss`` on macOS) in seconds."""
    days, _, rest = text.strip().rpartition("-")
    total = 0.0
    for part in rest.split(":"):
        total = total * 60 + float(part)
    return total + (int(days) * 86400 if days else 0)


def tree_usage(ps_text: str, root: int) -> tuple[float, float] | None:
    """Total CPU seconds and resident MB of ``root`` and its descendants.

    ``ps_text`` is the output of ``ps -A -o pid=,ppid=,time=,rss=`` (rss in KB).
    Returns None when ``root`` is no longer running.
    """
    procs: dict[int, tuple[float, float]] = {}
    children: dict[int, list[int]] = defaultdict(list)
    for line in ps_text.splitlines():
        parts = line.split()
        if len(parts) < 4:
            continue
        try:
            pid, ppid = int(parts[0]), int(parts[1])
            procs[pid] = (cpu_seconds(parts[2]), float(parts[3]))
        except ValueError:
            continue
        children[ppid].append(pid)
    if root not in procs:
        return None
    cpu = rss_kb = 0.0
    stack, seen = [root], set()
    while stack:
        pid = stack.pop()
        if pid in seen or pid not in procs:
            continue
        seen.add(pid)
        cpu += procs[pid][0]
        rss_kb += procs[pid][1]
        stack.extend(children.get(pid, []))
    return cpu, rss_kb / 1024.0


class ResourceSampler:
    """CPU % (100 = one core) and memory of a process tree, sampled with ``ps``.

    CPU % comes from the change in total CPU time between samples, so it is the
    real average over each interval on both macOS and Linux.
    """

    def __init__(self, root_pid: int, interval_s: float = 2.0) -> None:
        self.root_pid = root_pid
        self.interval_s = interval_s
        self.cpu_pct: list[float] = []
        self.rss_mb: list[float] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> ResourceSampler:
        self._thread.start()
        return self

    def _sample(self) -> tuple[float, float] | None:
        try:
            out = subprocess.run(PS_CMD, capture_output=True, text=True, timeout=10).stdout
        except (OSError, subprocess.SubprocessError):
            return None
        return tree_usage(out, self.root_pid)

    def _run(self) -> None:
        prev = self._sample()
        prev_t = time.perf_counter()
        while not self._stop.wait(self.interval_s):
            cur = self._sample()
            now = time.perf_counter()
            if cur is None:
                break
            self.rss_mb.append(cur[1])
            if prev is not None and now > prev_t:
                self.cpu_pct.append(max(0.0, (cur[0] - prev[0]) / (now - prev_t) * 100.0))
            prev, prev_t = cur, now

    def stop(self) -> dict[str, float | None]:
        """Stop sampling and summarise (None when nothing was sampled)."""
        self._stop.set()
        self._thread.join(timeout=self.interval_s + 15)
        return {
            "cpu_pct_mean": round(sum(self.cpu_pct) / len(self.cpu_pct), 1)
            if self.cpu_pct
            else None,
            "cpu_pct_max": round(max(self.cpu_pct), 1) if self.cpu_pct else None,
            "rss_mb_max": round(max(self.rss_mb), 1) if self.rss_mb else None,
        }


def read_outputs(out_dir: Path) -> pd.DataFrame:
    """The stream's batch files; one cut short by stopping the stream is skipped."""
    frames = []
    for f in sorted(out_dir.glob("surge_batch_*.parquet")):
        try:
            frames.append(pd.read_parquet(f))
        except Exception as e:
            print(f"skipping unreadable {f.name}: {e}", flush=True)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def run_one(
    base: dict[str, Any],
    setting: dict[str, Any],
    *,
    work_root: Path,
    wall_minutes: float,
    start_time: str | None,
    startup_timeout_s: float,
    drain_s: float | None,
    keep_topics: bool,
) -> dict[str, Any]:
    """Run one setting end to end and return its results row (without metadata)."""
    tag = uuid.uuid4().hex[:8]
    work = work_root / f"run-{tag}"
    work.mkdir(parents=True)
    cfg = run_config(base, setting, tag=tag, wall_minutes=wall_minutes, start_time=start_time)
    cfg_path = work / "config.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False))
    kafka, sim = cfg["kafka"], cfg["simulation"]
    topics = [kafka["topic_requests"], kafka["topic_drivers"], kafka["topic_surge"]]
    trigger_s = int(setting["trigger_seconds"])
    target_wall_s = wall_minutes * 60.0
    fleet = max(1, round(int(sim["fleet_size"]) * float(sim.get("fleet_scale", 1.0))))

    row: dict[str, Any] = {
        "run_id": tag,
        **setting,
        "wall_minutes": wall_minutes,
        "sim_hours": sim["duration_hours"],
        "sim_start": sim["start_time"],
        # One location event per driver per tick; requests add well under 1%.
        "target_events_per_s": fleet * float(setting["acceleration"]) / sim["tick_seconds"],
        "status": "ok",
    }
    print(f"\n== run {tag}: {setting} ({work})", flush=True)
    ensure_topics(kafka["bootstrap_servers"], topics, partitions=kafka_partitions(cfg))

    # The stream runs inside the work dir, so its telemetry
    # (results/streaming_progress.csv) lands there, not in the repo.
    stream_cmd = [
        sys.executable, "-u", "-m", "pipelines.surge_stream", "--config", str(cfg_path),
        "--from-beginning", "--duration-seconds", "0",
        "--checkpoint", str(work / "ckpt"), "--parquet-dir", str(work / "out"),
    ]  # fmt: skip
    t0 = time.perf_counter()
    stream = LoggedProcess(
        stream_cmd, cwd=work, log=work / "surge_stream.log", markers=[STREAM_STARTED]
    )
    try:
        if not stream.wait_for(STREAM_STARTED, startup_timeout_s):
            row["status"] = "stream_did_not_start"
            return row
        row["spark_startup_s"] = round(stream.seen[STREAM_STARTED] - t0, 2)

        sim_cmd = [sys.executable, "-u", "-m", "pipelines.simulator", "--config", str(cfg_path)]
        simulator = LoggedProcess(
            sim_cmd, cwd=CLOUDPROJ, log=work / "simulator.log", markers=[SIM_PRODUCING, SIM_DONE]
        )
        sampler = ResourceSampler(stream.proc.pid).start()
        finished = simulator.wait_for(SIM_DONE, target_wall_s * 10 + 600)
        row.update(sampler.stop())
        sim_rc = simulator.finish(timeout=30) if finished else simulator.stop()
        if not finished or sim_rc != 0:
            row["status"] = f"simulator_failed(rc={sim_rc})"
        if SIM_PRODUCING in simulator.seen and SIM_DONE in simulator.seen:
            actual_wall_s = simulator.seen[SIM_DONE] - simulator.seen[SIM_PRODUCING]
            row["sim_actual_wall_s"] = round(actual_wall_s, 2)
            row["sim_speed_ratio"] = round(target_wall_s / max(actual_wall_s, 1e-9), 3)
            totals = parse_simulator_done((work / "simulator.log").read_text()) or {}
            row.update(totals)
            if totals:
                sent = totals["requests_sent"] + totals["driver_events_sent"]
                row["actual_events_per_s"] = round(sent / max(actual_wall_s, 1e-9), 1)

        time.sleep(drain_s if drain_s is not None else max(30.0, 3.0 * trigger_s))
    finally:
        row["stream_exit_code"] = stream.stop()
        if not keep_topics:
            try:
                reset_topics(kafka["bootstrap_servers"], topics)
            except Exception as e:  # cleanup only; the results are already on disk
                print(f"topic cleanup failed: {e}", flush=True)

    progress_csv = work / "results" / "streaming_progress.csv"
    progress = pd.read_csv(progress_csv) if progress_csv.exists() else pd.DataFrame()
    row.update(summarise_progress(progress, trigger_s))
    row.update(summarise_latency(read_outputs(work / "out")))
    shown = (
        "status",
        "sim_speed_ratio",
        "processed_rows_per_s_mean",
        "batch_ms_p95",
        "cpu_pct_mean",
    )
    print({k: row.get(k) for k in (*shown, "latency_p50_s", "latency_p95_s")}, flush=True)
    return row


def main() -> None:
    """CLI entry point: ``python -m experiments.run_streaming_grid`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument("--acceleration", type=float, nargs="+", help="Simulator speed-ups")
    ap.add_argument("--trigger", type=int, nargs="+", help="Trigger intervals in seconds")
    ap.add_argument("--partitions", type=int, nargs="+", help="Kafka partitions per topic")
    ap.add_argument("--spark-master", nargs="+", help='Spark masters, e.g. "local[2]"')
    ap.add_argument("--wall-minutes", type=float, default=3.0, help="Wall time per run")
    ap.add_argument("--repeats", type=int, default=1, help="Runs per setting (default 1)")
    ap.add_argument("--start-time", help="Simulated start (default: the config's)")
    ap.add_argument("--startup-timeout", type=float, default=300.0)
    ap.add_argument("--drain-seconds", type=float, help="Default: max(30, 3 x trigger)")
    ap.add_argument("--workdir", type=Path, help="Default: a new temporary directory")
    ap.add_argument("--keep-topics", action="store_true")
    ap.add_argument("--out", type=Path, default=RESULTS)
    args = ap.parse_args()

    base = load_config(args.config)
    sim = base["simulation"]
    settings = grid_settings(
        args.acceleration or [float(sim["acceleration"])],
        args.trigger or [int(base.get("surge", {}).get("trigger_seconds", 10))],
        args.partitions or [kafka_partitions(base)],
        args.spark_master or [spark_master(base)],
    )
    work_root = (args.workdir or Path(tempfile.mkdtemp(prefix="streaming-grid-"))).resolve()
    work_root.mkdir(parents=True, exist_ok=True)
    runs = [(s, r) for r in range(1, args.repeats + 1) for s in settings]
    est = len(runs) * (args.wall_minutes + 1.5)
    print(
        f"{len(runs)} run(s), about {est:.0f} min; work dir {work_root}; "
        f"results → {args.out} (finish ≈ {datetime.now() + timedelta(minutes=est):%H:%M})",
        flush=True,
    )

    # Repeat the whole grid rather than each setting back to back, so slow drift
    # on the machine (heat, background load) spreads over all settings.
    for setting, repeat in runs:
        row = run_one(
            base,
            setting,
            work_root=work_root,
            wall_minutes=args.wall_minutes,
            start_time=args.start_time,
            startup_timeout_s=args.startup_timeout,
            drain_s=args.drain_seconds,
            keep_topics=args.keep_topics,
        )
        append_csv_row(
            args.out,
            {
                **run_metadata(seed=sim.get("random_seed"), run_id=row["run_id"]),
                "label": "SYNTHETIC",
                "config": args.config,
                "window_seconds": base.get("surge", {}).get("window_seconds"),
                "watermark_seconds": base.get("surge", {}).get("watermark_seconds"),
                "repeat": repeat,
                **row,
            },
        )
    print(f"appended {len(runs)} row(s) to {args.out}", flush=True)


if __name__ == "__main__":
    main()
