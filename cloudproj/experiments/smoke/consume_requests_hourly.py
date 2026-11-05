"""Test consumer: print ride-requests counts by origin district × simulated hour.

Usage (while simulator.py runs, or after with auto.offset.reset=earliest):

  .venv/bin/python -m experiments.smoke.consume_requests_hourly \
      --config config.yaml --seconds 120
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime

from confluent_kafka import Consumer, KafkaException

from pipelines.config import load_config


def main() -> None:
    """CLI entry point: ``python -m experiments.smoke.consume_requests_hourly`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument(
        "--seconds",
        type=float,
        default=180.0,
        help="Wall-clock seconds to listen before printing the table",
    )
    ap.add_argument("--group", default="req-hourly-check")
    ap.add_argument(
        "--from-beginning",
        action="store_true",
        help="Read from earliest offset (default: latest)",
    )
    args = ap.parse_args()
    cfg = load_config(args.config)
    topic = cfg["kafka"]["topic_requests"]
    bootstrap = cfg["kafka"]["bootstrap_servers"]

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": args.group,
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([topic])
    print(
        f"Listening on {topic} for {args.seconds:.0f}s wall time (group={args.group})…",
        flush=True,
    )

    # counts[hour][district] = n
    counts: dict[int, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    n_msg = 0
    import time

    deadline = time.perf_counter() + args.seconds
    try:
        while time.perf_counter() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            payload = json.loads(msg.value().decode("utf-8"))
            et = datetime.fromisoformat(payload["event_time"])
            district = payload["origin_district"]
            counts[et.hour][district] += 1
            n_msg += 1
    finally:
        consumer.close()

    districts = sorted({d for h in counts.values() for d in h})
    print(f"\nReceived {n_msg} ride-requests\n")
    if not districts:
        print("(no messages)")
        return

    header = f"{'hour':>4}" + "".join(f"{d[:10]:>12}" for d in districts) + f"{'TOTAL':>10}"
    print(header)
    print("-" * len(header))
    hourly_totals = []
    for hour in range(24):
        row_counts = [counts[hour].get(d, 0) for d in districts]
        total = sum(row_counts)
        hourly_totals.append(total)
        cells = "".join(f"{c:>12}" for c in row_counts)
        print(f"{hour:4d}{cells}{total:10d}")
    print("-" * len(header))
    col_totals = [sum(counts[h].get(d, 0) for h in range(24)) for d in districts]
    print(f"{'ALL':>4}" + "".join(f"{c:>12}" for c in col_totals) + f"{sum(col_totals):10d}")
    # Highlight peaks for a quick visual check of the bimodal profile.
    if any(hourly_totals):
        peak_hours = sorted(range(24), key=lambda h: hourly_totals[h], reverse=True)[:3]
        print(
            "\nTop hours by request volume: "
            + ", ".join(f"{h}:00 ({hourly_totals[h]})" for h in peak_hours),
            flush=True,
        )


if __name__ == "__main__":
    main()
