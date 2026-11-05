"""End-to-end check: Kafka -> Spark Structured Streaming surge vs the offline scorer.

Produces a fixed SYNTHETIC event log (5 districts x 24 five-minute windows) into
fresh Kafka topics, runs ``pipelines.surge_stream`` on it, and compares every
district-window (counts, surge, smoothed surge) with
``run_sim_surge_offline.score_windows`` on the same events.

Modes:
  single   one streaming run over the whole log
  restart  stop after the first hour, then restart on the same checkpoint
           (fault-recovery check for the persisted EMA state)

Needs Kafka (``docker compose up -d``) and Java 17. Appends one row per run to
``results/streaming_e2e_check.csv``.

  .venv/bin/python -m experiments.streaming_e2e_check --mode single
  .venv/bin/python -m experiments.streaming_e2e_check --mode restart
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import yaml

from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.run_sim_surge_offline import score_windows

HK = timezone(timedelta(hours=8))
START = datetime(2026, 11, 3, 17, 0, tzinfo=HK)
DISTRICTS = ["Wan Chai", "Yau Tsim Mong", "Kwun Tong", "Sha Tin", "Eastern"]
SURGE = {
    "window_seconds": 300,
    "watermark_seconds": 600,
    "trigger_seconds": 5,
    "k": 0.5,
    "cap": 3.0,
    "ema_alpha": 0.4,
}
FLUSH = "ZZ_flush"  # watermark-advancing event, excluded from the comparison
RESULTS = Path("results/streaming_e2e_check.csv")
CLOUDPROJ = Path(__file__).resolve().parents[1]

Event = tuple[str, datetime, str, str | None]


def synthetic_events() -> list[Event]:
    """Deterministic (kind, event_time, district, driver_id) log, SYNTHETIC."""
    events: list[Event] = []
    for w in range(24):
        t0 = START + timedelta(minutes=5 * w)
        for di, d in enumerate(DISTRICTS):
            for i in range(2 + (3 * w + 5 * di) % 11):
                events.append(("req", t0 + timedelta(seconds=13 * i + 1), d, None))
            for i in range(3 + (w + di) % 6):
                events.append(("idle", t0 + timedelta(seconds=11 * i + 2), d, f"{d[:3]}-{i}"))
    return events


def _produce(bootstrap: str, topics: dict[str, str], events: list[Event]) -> None:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": bootstrap})
    now = datetime.now(timezone.utc).isoformat()
    for kind, t, d, did in events:
        if kind == "req":
            topic = topics["topic_requests"]
            payload: dict[str, Any] = {
                "request_id": uuid.uuid4().hex,
                "origin_district": d,
                "origin_hub": 0,
                "dest_district": d,
                "dest_hub": 0,
            }
        else:
            topic = topics["topic_drivers"]
            payload = {
                "driver_id": did,
                "district": d,
                "hub": 0,
                "state": "idle",
                "taxi_class": "red",
            }
        payload.update({"event_time": t.isoformat(), "produced_at": now})
        producer.produce(topic, value=json.dumps(payload).encode("utf-8"))
    producer.flush(30)


def _run_stream(cfg_path: Path, ckpt: Path, out: Path, seconds: int, log: Path) -> int:
    cmd = [
        sys.executable, "-m", "pipelines.surge_stream", "--config", str(cfg_path),
        "--from-beginning", "--duration-seconds", str(seconds),
        "--checkpoint", str(ckpt), "--parquet-dir", str(out),
    ]  # fmt: skip
    # Run inside the work dir so the job's own telemetry (results/streaming_*.csv)
    # lands there, not in the repo's results/.
    env = {**os.environ, "PYTHONPATH": str(CLOUDPROJ)}
    with log.open("a") as fh:
        return subprocess.run(
            cmd, stdout=fh, stderr=subprocess.STDOUT, cwd=cfg_path.parent, env=env
        ).returncode


def compare(stream: pd.DataFrame, events: list[Event]) -> dict[str, Any]:
    """Match stream output with the offline scorer, per (district, window)."""
    reqs = [(t, d) for k, t, d, _ in events if k == "req"]
    idles = [(t, d, did) for k, t, d, did in events if k == "idle"]
    off = score_windows(
        reqs,
        idles,
        window_s=SURGE["window_seconds"],
        k=SURGE["k"],
        cap=SURGE["cap"],
        alpha=SURGE["ema_alpha"],
    )
    stream = stream[stream["district"] != FLUSH]
    duplicates = int(stream.duplicated(["district", "window_start"]).sum())
    stream = stream.drop_duplicates(["district", "window_start"], keep="last")
    # Spark writes naive session-local timestamps; compare instants in UTC.
    local_tz = datetime.now().astimezone().tzinfo
    off_key = pd.to_datetime(off["window_start"], utc=True)
    str_key = pd.to_datetime(stream["window_start"]).dt.tz_localize(local_tz).dt.tz_convert("UTC")
    off = off.assign(key=off_key)
    stream = stream.assign(key=str_key)
    m = off.merge(
        stream, on=["district", "key"], suffixes=("_off", "_str"), how="outer", indicator=True
    )
    both = m[m["_merge"] == "both"]
    row: dict[str, Any] = {
        "offline_rows": len(off),
        "stream_rows": len(stream),
        "duplicate_stream_rows": duplicates,
        "only_offline": int((m["_merge"] == "left_only").sum()),
        "only_stream": int((m["_merge"] == "right_only").sum()),
    }
    for col in ["n_requests", "n_idle", "surge", "smoothed_surge"]:
        diff = (both[f"{col}_off"].astype(float) - both[f"{col}_str"].astype(float)).abs()
        row[f"{col}_max_abs_diff"] = float(diff.max()) if len(diff) else None
        row[f"{col}_rows_differing"] = int((diff > 1e-9).sum())
    row["match"] = (
        row["only_offline"] == 0
        and row["only_stream"] == 0
        and all(
            row[f"{c}_rows_differing"] == 0
            for c in ["n_requests", "n_idle", "surge", "smoothed_surge"]
        )
    )
    return row


def run_check(
    mode: str, *, bootstrap: str = "localhost:9092", workdir: Path | None = None
) -> dict[str, Any]:
    """Run one end-to-end check and return the comparison row."""
    from confluent_kafka.admin import AdminClient, NewTopic

    work = Path(workdir or tempfile.mkdtemp(prefix="surge-e2e-")).resolve()
    work.mkdir(parents=True, exist_ok=True)
    tag = uuid.uuid4().hex[:8]
    topics = {
        "topic_requests": f"e2e-req-{tag}",
        "topic_drivers": f"e2e-drv-{tag}",
        "topic_surge": f"e2e-surge-{tag}",
    }
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for fut in admin.create_topics([NewTopic(t, 1, 1) for t in topics.values()]).values():
        fut.result()
    cfg_path = work / "cfg.yaml"
    cfg_path.write_text(
        yaml.safe_dump({"kafka": {"bootstrap_servers": bootstrap, **topics}, "surge": SURGE})
    )
    ckpt, out, log = work / "ckpt", work / "out", work / "surge_stream.log"

    events = synthetic_events()
    end_flush: Event = ("req", START + timedelta(hours=6), FLUSH, None)
    t_wall = time.perf_counter()
    if mode == "single":
        _produce(bootstrap, topics, events + [end_flush])
        rcs = [_run_stream(cfg_path, ckpt, out, 150, log)]
    elif mode == "restart":
        split = START + timedelta(hours=1)
        # Advance the watermark exactly to the split so the first hour closes
        # but nothing produced after the restart counts as late.
        mid_flush: Event = (
            "req",
            split + timedelta(seconds=SURGE["watermark_seconds"]),
            FLUSH,
            None,
        )
        _produce(bootstrap, topics, [e for e in events if e[1] < split] + [mid_flush])
        rcs = [_run_stream(cfg_path, ckpt, out, 120, log)]
        _produce(bootstrap, topics, [e for e in events if e[1] >= split] + [end_flush])
        rcs.append(_run_stream(cfg_path, ckpt, out, 120, log))
    else:
        raise ValueError(f"mode must be single or restart, got {mode!r}")

    files = sorted(out.glob("surge_batch_*.parquet"))
    stream = (
        pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        if files
        else pd.DataFrame(
            columns=["district", "window_start", "n_requests", "n_idle", "surge", "smoothed_surge"]
        )
    )
    row = {"mode": mode, "stream_exit_codes": " ".join(map(str, rcs)), "n_batches": len(files)}
    row.update(compare(stream, events))
    row["wall_seconds"] = round(time.perf_counter() - t_wall, 1)
    row["note"] = "SYNTHETIC events; Kafka + Spark Structured Streaming vs offline score_windows"
    row["workdir"] = str(work)
    return row


def main() -> None:
    """CLI entry point: ``python -m experiments.streaming_e2e_check`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--mode", choices=("single", "restart"), default="single")
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--workdir", type=Path, default=None)
    ap.add_argument("--no-log", action="store_true", help="do not append to results/")
    args = ap.parse_args()
    row = run_check(args.mode, bootstrap=args.bootstrap, workdir=args.workdir)
    for k, v in row.items():
        print(f"{k}: {v}")
    if not args.no_log:
        logged = {k: v for k, v in row.items() if k != "workdir"}  # machine-specific
        append_csv_row(RESULTS, {**run_metadata(seed=None), **logged})
        print(f"appended to {RESULTS}")
    sys.exit(0 if row["match"] else 1)


if __name__ == "__main__":
    main()
