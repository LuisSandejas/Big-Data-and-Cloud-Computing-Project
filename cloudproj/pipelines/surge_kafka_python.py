"""Lightweight Kafka surge micro-batch (fallback when Spark networking flakes).

Same math as ``surge_stream.compute_surge`` + EMA. Prefer ``surge_stream.py``
(Spark Structured Streaming) for the course story; use this for local demos.
"""

from __future__ import annotations

import argparse
import json
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import yaml
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from pipelines.surge_stream import compute_surge, ema


def load_config(path: str) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)


def ensure_topic(bootstrap: str, topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config_week2_demo.yaml")
    ap.add_argument("--seconds", type=float, default=45.0)
    ap.add_argument("--from-beginning", action="store_true")
    ap.add_argument("--out", default="results/surge_python_demo.csv")
    args = ap.parse_args()
    cfg = load_config(args.config)
    kcfg = cfg["kafka"]
    scfg = cfg.get("surge", {})
    bootstrap = kcfg["bootstrap_servers"]
    topic_req = kcfg["topic_requests"]
    topic_drv = kcfg["topic_drivers"]
    topic_out = kcfg.get("topic_surge", "surge-prices")
    window_s = int(scfg.get("window_seconds", 300))
    k = float(scfg.get("k", 0.5))
    cap = float(scfg.get("cap", 3.0))
    alpha = float(scfg.get("ema_alpha", 0.4))

    ensure_topic(bootstrap, topic_out)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"surge-py-{int(time.time())}",
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topic_req, topic_drv])
    producer = Producer({"bootstrap.servers": bootstrap})

    # Accumulate events, then fold into windows at end (demo replay).
    reqs: list[tuple[datetime, str, str | None]] = []
    idles: list[tuple[datetime, str, str, str | None]] = []
    deadline = time.perf_counter() + args.seconds
    print(f"consuming {args.seconds:.0f}s from {topic_req}+{topic_drv}…", flush=True)
    while time.perf_counter() < deadline:
        msg = consumer.poll(0.5)
        if msg is None or msg.error():
            continue
        payload = json.loads(msg.value().decode("utf-8"))
        et = datetime.fromisoformat(payload["event_time"])
        produced_at = payload.get("produced_at")
        if msg.topic() == topic_req:
            reqs.append((et, payload["origin_district"], produced_at))
        else:
            if payload.get("state") == "idle":
                idles.append(
                    (et, payload["district"], payload["driver_id"], produced_at)
                )
    consumer.close()
    print(f"got requests={len(reqs)} idle_events={len(idles)}", flush=True)

    if not reqs and not idles:
        print("no events; nothing to score", flush=True)
        return

    t0 = min([t for t, *_ in reqs] + [t for t, *_ in idles])
    t1 = max([t for t, *_ in reqs] + [t for t, *_ in idles])
    rows = []
    state: dict[str, float] = {}
    win_start = t0.replace(second=0, microsecond=0)
    while win_start < t1:
        win_end = win_start + timedelta(seconds=window_s)
        req_c: dict[str, int] = defaultdict(int)
        idle_ids: dict[str, set[str]] = defaultdict(set)
        produced_by_district: dict[str, list[str]] = defaultdict(list)
        for et, d, produced_at in reqs:
            if win_start <= et < win_end:
                req_c[d] += 1
                if produced_at:
                    produced_by_district[d].append(produced_at)
        for et, d, did, produced_at in idles:
            if win_start <= et < win_end:
                idle_ids[d].add(did)
                if produced_at:
                    produced_by_district[d].append(produced_at)
        districts = sorted(set(req_c) | set(idle_ids))
        for d in districts:
            n_req = req_c.get(d, 0)
            n_idle = len(idle_ids.get(d, ()))
            raw = compute_surge(n_req, n_idle, k=k, cap=cap)
            sm = ema(state.get(d), raw, alpha)
            state[d] = sm
            row = {
                "district": d,
                "window_start": win_start.isoformat(),
                "window_end": win_end.isoformat(),
                "n_requests": n_req,
                "n_idle": n_idle,
                "surge": raw,
                "smoothed_surge": sm,
                "last_produced_at": (
                    max(produced_by_district[d]) if produced_by_district[d] else None
                ),
                "published_at": datetime.now(timezone.utc).isoformat(),
            }
            rows.append(row)
            producer.produce(
                topic_out,
                key=d.encode(),
                value=json.dumps(row, separators=(",", ":")).encode(),
            )
        win_start = win_end
    producer.flush(5)

    pdf = pd.DataFrame(rows)
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    pdf.to_csv(args.out, index=False)
    print(f"wrote {args.out} rows={len(pdf)}", flush=True)
    if not pdf.empty:
        peak = (
            pdf.groupby("district")["smoothed_surge"]
            .max()
            .sort_values(ascending=False)
        )
        print("peak smoothed_surge by district:", flush=True)
        print(peak.to_string(), flush=True)


if __name__ == "__main__":
    main()
