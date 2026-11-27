"""Streaming recovery: crash the surge stream mid-run and time its recovery.

Each trial runs the simulator live against ``pipelines.surge_stream`` (as in
``run_streaming_grid``). After ``--kill-after`` seconds of production the
stream and its Spark JVM are killed with SIGKILL (a crash, not a clean stop);
the simulator keeps producing, so a backlog builds up in Kafka. After
``--downtime`` seconds the stream restarts from the same checkpoint. A control
trial runs without a crash.

Per trial (one row in ``results/streaming_recovery.csv``):

- ``restart_s``: process start to query running (Spark start-up);
- ``outage_s``: longest time without a new surge publish, i.e. how stale prices
  get (the control trial gives the normal gap);
- ``backlog_rows`` / ``backlog_batch_ms``: the first batch after the restart,
  which reads everything produced while the stream was down (from the
  checkpoint's offset log);
- ``batch_in_flight_at_kill``: the batch Spark was working on when it was
  killed, if any. Spark replays it after the restart, so a crash mid-batch
  tests the at-least-once path. ``--mid-batch-downtime`` adds trials that wait
  for a batch to be in flight before killing;
- ``time_to_normal_s``: crash until the first batch whose median latency is
  back to normal (``latency_normal_s``: the 95th percentile of the per-batch
  median latency before the crash);
- correctness: the run's output against the offline scorer on the same config
  (``compare_stream_vs_offline``), and duplicate messages on the surge topic
  (``foreachBatch`` is at-least-once, so a replayed batch republishes).

Also appends a summary row to ``results/fault_tolerance_log.csv`` (the template
in ``docs/FAULT_TOLERANCE.md``) and writes the latest crash trial's per-batch
latency timeline to ``results/fault_recovery.csv`` (read by the dashboard).
SYNTHETIC data. Needs Kafka (``docker compose up -d``), Java 17 and the map data.

  .venv/bin/python -m experiments.streaming_recovery --downtime 0 30 60
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from experiments.compare_stream_vs_offline import compare_outputs, offline_scores
from experiments.run_streaming_grid import (
    CLOUDPROJ,
    SIM_DONE,
    SIM_PRODUCING,
    STREAM_STARTED,
    LoggedProcess,
    read_outputs,
    run_config,
)
from pipelines.config import kafka_partitions, load_config, spark_master
from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.simulator import ensure_topics, reset_topics
from pipelines.surge_io import as_utc

RESULTS = Path("results")


def batch_timeline(outputs: pd.DataFrame, t0: datetime) -> pd.DataFrame:
    """One row per published batch: seconds since ``t0`` and its latency p50/max.

    Latency is ``published_at - last_produced_at`` per district-window, as in
    the load test. A batch replayed after a crash appears once (same file).
    """
    cols = ["t_s", "batch_id", "latency_p50_s", "latency_max_s", "n_windows"]
    if outputs.empty or "published_at" not in outputs.columns:
        return pd.DataFrame(columns=cols)
    df = outputs.dropna(subset=["published_at", "last_produced_at"]).copy()
    df["published"] = as_utc(df["published_at"])
    df["latency_s"] = (df["published"] - as_utc(df["last_produced_at"])).dt.total_seconds()
    g = df.groupby("batch_id").agg(
        published=("published", "max"),
        latency_p50_s=("latency_s", "median"),
        latency_max_s=("latency_s", "max"),
        n_windows=("latency_s", "size"),
    )
    g["t_s"] = (g["published"] - pd.Timestamp(t0)).dt.total_seconds()
    g = g.reset_index().sort_values("t_s")
    return g[cols].round(3).reset_index(drop=True)


def recovery_metrics(
    timeline: pd.DataFrame,
    *,
    kill_t_s: float | None,
    restart_t_s: float | None,
) -> dict[str, Any]:
    """Outage and time back to normal from a batch timeline (times in seconds).

    ``kill_t_s`` / ``restart_t_s`` are on the same clock as ``timeline.t_s``;
    both None for the control trial.
    """
    row: dict[str, Any] = {
        "n_batches_published": len(timeline),
        "max_publish_gap_s": None,
        "outage_s": None,
        "first_publish_after_restart_s": None,
        "latency_p50_before_s": None,
        "latency_normal_s": None,
        "latency_max_after_restart_s": None,
        "time_to_normal_s": None,
    }
    if timeline.empty:
        return row
    t = timeline["t_s"].to_numpy()
    if len(t) > 1:
        row["max_publish_gap_s"] = round(float((t[1:] - t[:-1]).max()), 2)
    if kill_t_s is None:
        return row

    before = timeline[timeline["t_s"] <= kill_t_s]
    after = timeline[timeline["t_s"] > kill_t_s]
    if not before.empty:
        row["latency_p50_before_s"] = round(float(before["latency_p50_s"].median()), 2)
        row["latency_normal_s"] = round(float(before["latency_p50_s"].quantile(0.95)), 2)
    if after.empty:
        return row
    last_before = float(before["t_s"].max()) if not before.empty else kill_t_s
    row["outage_s"] = round(float(after["t_s"].iloc[0]) - last_before, 2)
    if restart_t_s is not None:
        row["first_publish_after_restart_s"] = round(float(after["t_s"].iloc[0]) - restart_t_s, 2)
    row["latency_max_after_restart_s"] = round(float(after["latency_max_s"].iloc[0]), 2)
    normal = row["latency_normal_s"]
    if normal is not None:
        ok = after[after["latency_p50_s"] <= normal]
        if not ok.empty:
            row["time_to_normal_s"] = round(float(ok["t_s"].iloc[0]) - kill_t_s, 2)
    return row


def checkpoint_batches(ckpt: Path) -> dict[int, dict[str, Any]]:
    """Batches recorded in a Spark checkpoint: when each was planned, the total
    end offset over all Kafka partitions it read to, and when it was committed.

    ``offsets/<n>`` is written when batch n is planned (line 2 holds
    ``batchTimestampMs``, then one JSON line of offsets per source) and
    ``commits/<n>`` when it has finished.
    """
    batches: dict[int, dict[str, Any]] = {}
    offsets_dir = ckpt / "offsets"
    if not offsets_dir.is_dir():
        return batches
    for f in offsets_dir.iterdir():
        if not f.name.isdigit():
            continue
        try:
            lines = f.read_text().splitlines()
            planned_ms = json.loads(lines[1]).get("batchTimestampMs")
            total = sum(
                sum(int(v) for v in parts.values())
                for line in lines[2:]
                if line.strip().startswith("{")
                for parts in json.loads(line).values()
            )
        except (OSError, IndexError, ValueError):
            continue  # being written right now
        commit = ckpt / "commits" / f.name
        batches[int(f.name)] = {
            "planned_ms": planned_ms,
            "end_offset": total,
            "committed_ms": commit.stat().st_mtime * 1000 if commit.exists() else None,
        }
    return batches


def open_batch(ckpt: Path) -> int | None:
    """A batch that has been planned but not committed (in flight), if any."""
    pending = [n for n, b in checkpoint_batches(ckpt).items() if b["committed_ms"] is None]
    return max(pending) if pending else None


def wait_for_open_batch(ckpt: Path, timeout_s: float) -> int | None:
    """Poll the checkpoint until a batch is in flight (or the timeout passes)."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        n = open_batch(ckpt)
        if n is not None:
            return n
        time.sleep(0.05)
    return None


def backlog_from_checkpoint(ckpt: Path, since: datetime) -> dict[str, Any]:
    """The first batch planned after ``since`` (the restart): how many Kafka
    records it read and how long it took, from the checkpoint (exact, unlike the
    5-second progress snapshots, which can miss a short batch)."""
    out: dict[str, Any] = {"backlog_rows": None, "backlog_batch_ms": None}
    batches = checkpoint_batches(ckpt)
    since_ms = since.timestamp() * 1000
    after = sorted(
        n for n, b in batches.items() if b["planned_ms"] is not None and b["planned_ms"] >= since_ms
    )
    if not after or after[0] - 1 not in batches:
        return out
    first, prev = batches[after[0]], batches[after[0] - 1]
    out["backlog_rows"] = first["end_offset"] - prev["end_offset"]
    if first["committed_ms"] is not None:
        out["backlog_batch_ms"] = round(first["committed_ms"] - first["planned_ms"])
    return out


def count_messages(bootstrap: str, topic: str) -> tuple[int, int]:
    """Messages on the surge topic and how many distinct (district, window) they cover."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"recovery-count-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    try:
        meta = consumer.list_topics(topic, timeout=10).topics[topic]
        parts = [TopicPartition(topic, p, 0) for p in meta.partitions]
        ends = {p.partition: consumer.get_watermark_offsets(p, timeout=10)[1] for p in parts}
        consumer.assign(parts)
        n, keys = 0, set()
        remaining = {p for p, end in ends.items() if end > 0}
        deadline = time.monotonic() + 120
        while remaining and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            n += 1
            row = json.loads(msg.value())
            keys.add((row.get("district"), row.get("window_start")))
            if msg.offset() + 1 >= ends[msg.partition()]:
                remaining.discard(msg.partition())
        return n, len(keys)
    finally:
        consumer.close()


def run_trial(
    base: dict[str, Any],
    *,
    downtime_s: float | None,
    acceleration: float,
    trigger_s: int,
    wall_minutes: float,
    kill_after_s: float,
    work_root: Path,
    mid_batch: bool = False,
    startup_timeout_s: float,
    drain_s: float,
    keep_topics: bool,
) -> tuple[dict[str, Any], pd.DataFrame]:
    """One trial: crash after ``kill_after_s`` and restart after ``downtime_s``
    (``downtime_s=None``: control trial without a crash). With ``mid_batch`` the
    kill waits until a batch is in flight. Returns the row and the batch timeline."""
    tag = uuid.uuid4().hex[:8]
    work = work_root / f"recovery-{tag}"
    work.mkdir(parents=True)
    setting = {
        "acceleration": acceleration,
        "trigger_seconds": trigger_s,
        "partitions": kafka_partitions(base),
        "spark_master": spark_master(base),
    }
    cfg = run_config(base, setting, tag=tag, wall_minutes=wall_minutes)
    cfg_path = work / "config.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False))
    kafka = cfg["kafka"]
    bootstrap = kafka["bootstrap_servers"]
    topics = [kafka["topic_requests"], kafka["topic_drivers"], kafka["topic_surge"]]
    crash = downtime_s is not None
    row: dict[str, Any] = {
        "run_id": tag,
        "trial": ("crash_mid_batch" if mid_batch else "crash") if crash else "control",
        **setting,
        "wall_minutes": wall_minutes,
        "kill_after_s": kill_after_s if crash else None,
        "downtime_s": downtime_s,
        "status": "ok",
    }
    print(f"\n== {row['trial']} trial {tag}: downtime={downtime_s} ({work})", flush=True)
    ensure_topics(bootstrap, topics, partitions=kafka_partitions(cfg))

    stream_cmd = [
        sys.executable, "-u", "-m", "pipelines.surge_stream", "--config", str(cfg_path),
        "--from-beginning", "--duration-seconds", "0",
        "--checkpoint", str(work / "ckpt"), "--parquet-dir", str(work / "out"),
    ]  # fmt: skip

    def start_stream(n: int) -> LoggedProcess:
        return LoggedProcess(
            stream_cmd,
            cwd=work,
            log=work / f"surge_stream_{n}.log",
            markers=[STREAM_STARTED],
            own_group=True,
        )

    produce_start = kill_wall = restart_wall = None
    stream = start_stream(1)
    try:
        if not stream.wait_for(STREAM_STARTED, startup_timeout_s):
            row["status"] = "stream_did_not_start"
            return row, pd.DataFrame()
        sim_cmd = [sys.executable, "-u", "-m", "pipelines.simulator", "--config", str(cfg_path)]
        simulator = LoggedProcess(
            sim_cmd, cwd=CLOUDPROJ, log=work / "simulator.log", markers=[SIM_PRODUCING, SIM_DONE]
        )
        if not simulator.wait_for(SIM_PRODUCING, 600):
            row["status"] = "simulator_did_not_start"
            simulator.stop()
            return row, pd.DataFrame()
        produce_start = datetime.now(timezone.utc)

        if crash:
            if simulator.wait_for(SIM_DONE, kill_after_s):
                row["status"] = "simulator_finished_before_crash"
            else:
                if mid_batch:
                    wait_for_open_batch(work / "ckpt", 2 * trigger_s + 30)
                kill_wall = datetime.now(timezone.utc)
                stream.kill()
                row["batch_in_flight_at_kill"] = open_batch(work / "ckpt")
                print(f"killed the stream (SIGKILL); restarting in {downtime_s:g}s", flush=True)
                time.sleep(downtime_s)
                restart_wall = datetime.now(timezone.utc)
                t_launch = time.perf_counter()
                stream = start_stream(2)
                if stream.wait_for(STREAM_STARTED, startup_timeout_s):
                    row["restart_s"] = round(stream.seen[STREAM_STARTED] - t_launch, 2)
                else:
                    row["status"] = "restart_failed"

        finished = simulator.wait_for(SIM_DONE, wall_minutes * 60 * 10 + 600)
        sim_rc = simulator.finish(timeout=30) if finished else simulator.stop()
        if not finished or sim_rc != 0:
            row["status"] = f"simulator_failed(rc={sim_rc})"
        time.sleep(drain_s)
    finally:
        row["stream_exit_code"] = stream.stop()

    try:
        n_msgs, n_keys = count_messages(bootstrap, kafka["topic_surge"])
        row.update(surge_messages=n_msgs, surge_windows=n_keys, duplicate_messages=n_msgs - n_keys)
    except Exception as e:  # counting is informative only
        print(f"could not count surge messages: {e}", flush=True)
    if not keep_topics:
        try:
            reset_topics(bootstrap, topics)
        except Exception as e:
            print(f"topic cleanup failed: {e}", flush=True)

    outputs = read_outputs(work / "out")
    timeline = batch_timeline(outputs, produce_start) if produce_start else pd.DataFrame()

    def since_start(t: datetime | None) -> float | None:
        return (t - produce_start).total_seconds() if t and produce_start else None

    row["kill_t_s"] = since_start(kill_wall)
    row["restart_t_s"] = since_start(restart_wall)
    row.update(recovery_metrics(timeline, kill_t_s=row["kill_t_s"], restart_t_s=row["restart_t_s"]))
    if restart_wall:
        row.update(backlog_from_checkpoint(work / "ckpt", restart_wall))
        killed = row.get("batch_in_flight_at_kill")
        if killed is not None:
            replayed = checkpoint_batches(work / "ckpt").get(killed, {})
            row["batch_in_flight_committed_after_restart"] = (
                replayed.get("committed_ms") is not None
            )

    if not outputs.empty:
        offline, _ = offline_scores(cfg)
        local_tz = datetime.now().astimezone().tzinfo
        check = compare_outputs(outputs, offline, local_tz=local_tz, tolerance=1e-9)
        row.update(
            match_offline=check["match"],
            matched_rows=check["matched_rows"],
            only_offline=check["only_offline"],
            only_stream=check["only_stream"],
            n_requests_rows_differing=check["n_requests_rows_differing"],
            n_idle_rows_differing=check["n_idle_rows_differing"],
            smoothed_surge_max_abs_diff=check["smoothed_surge_max_abs_diff"],
        )
    shown = ("status", "restart_s", "outage_s", "backlog_rows", "time_to_normal_s")
    print({k: row.get(k) for k in (*shown, "match_offline", "duplicate_messages")}, flush=True)
    return row, timeline


def fault_log_row(row: dict[str, Any], control_gap_s: float | None) -> dict[str, Any]:
    """The trial in the ``fault_tolerance_log.csv`` template (docs/FAULT_TOLERANCE.md)."""
    outage = row.get("outage_s")
    penalty = (
        round(outage - control_gap_s, 2)
        if outage is not None and control_gap_s is not None
        else None
    )
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "experiment": "streaming_driver_kill",
        "fault_action": (
            f"SIGKILL stream after {row['kill_after_s']:g}s"
            + (
                f" (batch {row['batch_in_flight_at_kill']} in flight)"
                if row.get("batch_in_flight_at_kill") is not None
                else " (between batches)"
            )
            + f", restart after {row['downtime_s']:g}s"
        ),
        "clean_wall_s": control_gap_s,
        "fault_wall_s": outage,
        "penalty_s": penalty,
        "result_ok": bool(row.get("match_offline")) and row.get("status") == "ok",
        "notes": (
            f"max gap between surge publishes; restart {row.get('restart_s')}s, "
            f"backlog {row.get('backlog_rows')} rows, back to normal latency after "
            f"{row.get('time_to_normal_s')}s, {row.get('duplicate_messages')} duplicate "
            f"surge messages; run {row['run_id']}; SYNTHETIC"
        ),
    }


def fault_log_rows_from_csv(path: Path, already_logged: Path | None = None) -> list[dict[str, Any]]:
    """``fault_tolerance_log.csv`` rows for the crash trials already in ``path``
    (a ``streaming_recovery.csv``), without rerunning them.

    Same rows as a live run writes, except that ``timestamp_utc`` is the
    trial's own timestamp. The control gap is the latest control trial
    recorded before each crash trial. Trials whose run id is already in
    ``already_logged`` (a ``fault_tolerance_log.csv``) are skipped, so running
    this twice does not duplicate rows.
    """
    logged = ""
    if already_logged is not None and already_logged.exists():
        logged = " ".join(pd.read_csv(already_logged)["notes"].dropna().astype(str))
    df = pd.read_csv(path)
    df = df.astype(object).where(df.notna(), None)
    out, control_gap = [], None
    for rec in df.to_dict(orient="records"):
        if rec.get("trial") == "control":
            control_gap = rec.get("max_publish_gap_s")
            continue
        for key in ("batch_in_flight_at_kill", "backlog_rows", "duplicate_messages"):
            if rec.get(key) is not None:  # read back from CSV as floats
                rec[key] = int(rec[key])
        if f"run {rec['run_id']};" in logged:
            continue
        row = fault_log_row(rec, control_gap)
        row["timestamp_utc"] = rec["timestamp_utc"]
        row["notes"] += f"; derived from {path.name}"
        out.append(row)
    return out


def main() -> None:
    """CLI entry point: ``python -m experiments.streaming_recovery`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument(
        "--downtime", type=float, nargs="+", default=[0, 30, 60], help="Seconds down per trial"
    )
    ap.add_argument(
        "--mid-batch-downtime",
        type=float,
        nargs="*",
        default=[30],
        help="Extra trials killed while a batch is in flight (default: one, 30 s down)",
    )
    ap.add_argument("--no-control", action="store_true", help="Skip the trial without a crash")
    ap.add_argument("--acceleration", type=float, default=960.0)
    ap.add_argument("--trigger", type=int, default=10, help="Trigger interval in seconds")
    ap.add_argument("--wall-minutes", type=float, default=4.0, help="Production time per trial")
    ap.add_argument("--kill-after", type=float, default=60.0, help="Seconds of production")
    ap.add_argument("--startup-timeout", type=float, default=300.0)
    ap.add_argument("--drain-seconds", type=float, default=60.0)
    ap.add_argument("--workdir", type=Path, help="Default: a new temporary directory")
    ap.add_argument("--keep-topics", action="store_true")
    ap.add_argument("--out", type=Path, default=RESULTS / "streaming_recovery.csv")
    ap.add_argument("--fault-log", type=Path, default=RESULTS / "fault_tolerance_log.csv")
    ap.add_argument("--timeline", type=Path, default=RESULTS / "fault_recovery.csv")
    ap.add_argument(
        "--fault-log-from-csv",
        action="store_true",
        help="Only append fault-log rows for the trials already in --out (no new trials)",
    )
    args = ap.parse_args()

    if args.fault_log_from_csv:
        for row in fault_log_rows_from_csv(args.out, already_logged=args.fault_log):
            append_csv_row(args.fault_log, row)
            print(row["fault_action"], "->", args.fault_log, flush=True)
        return
    if args.kill_after + max(args.downtime + args.mid_batch_downtime) >= args.wall_minutes * 60:
        ap.error("--kill-after plus the longest --downtime must be shorter than --wall-minutes")
    base = load_config(args.config)
    seed = base["simulation"].get("random_seed")
    trials: list[tuple[float | None, bool]] = (
        ([] if args.no_control else [(None, False)])
        + [(d, False) for d in args.downtime]
        + [(d, True) for d in args.mid_batch_downtime]
    )
    work_root = (args.workdir or Path(tempfile.mkdtemp(prefix="streaming-recovery-"))).resolve()
    work_root.mkdir(parents=True, exist_ok=True)
    est = len(trials) * (args.wall_minutes + 2.5)
    print(
        f"{len(trials)} trial(s), about {est:.0f} min; work dir {work_root} "
        f"(finish ≈ {datetime.now() + timedelta(minutes=est):%H:%M})",
        flush=True,
    )

    control_gap: float | None = None
    for downtime, mid_batch in trials:
        row, timeline = run_trial(
            base,
            downtime_s=downtime,
            acceleration=args.acceleration,
            trigger_s=args.trigger,
            wall_minutes=args.wall_minutes,
            kill_after_s=args.kill_after,
            work_root=work_root,
            startup_timeout_s=args.startup_timeout,
            drain_s=args.drain_seconds,
            keep_topics=args.keep_topics,
            mid_batch=mid_batch,
        )
        meta = run_metadata(seed=seed, run_id=row["run_id"])
        append_csv_row(
            args.out,
            {
                **meta,
                "label": "SYNTHETIC",
                "config": args.config,
                "window_seconds": base.get("surge", {}).get("window_seconds"),
                "watermark_seconds": base.get("surge", {}).get("watermark_seconds"),
                **row,
            },
        )
        if downtime is None:
            control_gap = row.get("max_publish_gap_s")
            continue
        append_csv_row(args.fault_log, fault_log_row(row, control_gap))
        if not timeline.empty:
            args.timeline.parent.mkdir(parents=True, exist_ok=True)
            timeline[["t_s", "latency_p50_s", "latency_max_s"]].to_csv(args.timeline, index=False)
            meta_path = args.timeline.with_suffix(".meta.json")
            meta_path.write_text(
                json.dumps(
                    {
                        **meta,
                        "label": "SYNTHETIC",
                        "config": args.config,
                        "kill_t_s": row.get("kill_t_s"),
                        "restart_t_s": row.get("restart_t_s"),
                        "downtime_s": downtime,
                        "note": "per-batch latency of the latest crash trial; t_s from "
                        "the start of event production",
                    },
                    indent=2,
                )
            )
    print(f"results → {args.out}, {args.fault_log}, {args.timeline}", flush=True)


if __name__ == "__main__":
    main()
