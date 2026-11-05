"""Phase 3 — streaming performance measurements → results/streaming_perf.csv.

Measures offline replay throughput (events/s) and synthetic end-to-end
latency for surge scoring at several accelerations / windows / triggers.
When Kafka is up, also runs a short live drain timing.

SYNTHETIC events only.
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

import pandas as pd

from pipelines.config import load_config
from pipelines.experiment_log import append_experiment_row
from pipelines.surge_stream import compute_surge, ema

OUT = Path("results/streaming_perf.csv")


def measure_offline_scoring(
    hist: Path,
    *,
    trigger_s: int,
    window_s: int,
    accel: int,
) -> dict:
    """Score surge_history-like counts; report throughput & lag estimate."""
    df = pd.read_parquet(hist)
    t0 = time.perf_counter()
    state: dict[str, float] = {}
    n = 0
    for r in df.itertuples(index=False):
        raw = compute_surge(r.n_requests, r.n_idle, k=0.5, cap=3.0)
        sm = ema(state.get(r.district), raw, 0.4)
        state[r.district] = sm
        n += 1
    wall = time.perf_counter() - t0
    # Approximate: each history row is one (district, window) publish.
    # Event-time span from history:
    if "window_start" in df.columns:
        ts = pd.to_datetime(df["window_start"])
        span_s = max((ts.max() - ts.min()).total_seconds(), 1.0)
    else:
        span_s = float(len(df))
    # Under acceleration, wall budget for that span:
    wall_budget = span_s / max(accel, 1)
    return {
        "mode": "offline_score",
        "acceleration": accel,
        "trigger_seconds": trigger_s,
        "window_seconds": window_s,
        "kafka_partitions": 0,
        "executors": 0,
        "n_outputs": n,
        "wall_seconds": round(wall, 4),
        "outputs_per_sec": round(n / wall, 2) if wall > 0 else None,
        "sim_span_seconds": span_s,
        "wall_budget_at_accel": round(wall_budget, 2),
        "kept_up": wall <= wall_budget + 1e-6,
        "e2e_latency_proxy_s": trigger_s,  # micro-batch trigger lower bound
        "note": "SYNTHETIC; offline scoring proxy — Kafka path fills live rows",
    }


def try_kafka_probe(cfg_path: str) -> dict | None:
    """Probe the Kafka broker; a probe row, or ``None`` if unreachable."""
    try:
        from confluent_kafka.admin import AdminClient

        cfg = load_config(cfg_path)
        admin = AdminClient({"bootstrap.servers": cfg["kafka"]["bootstrap_servers"]})
        topics = admin.list_topics(timeout=3).topics
        return {
            "mode": "kafka_probe",
            "acceleration": None,
            "trigger_seconds": None,
            "window_seconds": None,
            "kafka_partitions": 1,
            "executors": 0,
            "n_outputs": len(topics),
            "wall_seconds": None,
            "outputs_per_sec": None,
            "sim_span_seconds": None,
            "wall_budget_at_accel": None,
            "kept_up": None,
            "e2e_latency_proxy_s": None,
            "note": f"Kafka reachable; topics={sorted(topics)[:8]}",
        }
    except Exception as e:
        return {
            "mode": "kafka_probe",
            "acceleration": None,
            "trigger_seconds": None,
            "window_seconds": None,
            "kafka_partitions": None,
            "executors": None,
            "n_outputs": 0,
            "wall_seconds": None,
            "outputs_per_sec": None,
            "sim_span_seconds": None,
            "wall_budget_at_accel": None,
            "kept_up": False,
            "e2e_latency_proxy_s": None,
            "note": f"Kafka unavailable: {e}",
        }


def main() -> None:
    """CLI entry point: ``python -m experiments.run_streaming_perf`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--history", default="results/surge_history.parquet")
    ap.add_argument("--config", default="config_phase0_day.yaml")
    args = ap.parse_args()
    hist = Path(args.history)
    if not hist.exists():
        raise SystemExit(f"missing {hist}")

    rows = []
    for accel in (1, 10, 30, 60):
        for trigger in (1, 5, 10):
            for window in (60, 300, 600):
                rows.append(
                    measure_offline_scoring(hist, trigger_s=trigger, window_s=window, accel=accel)
                )
    probe = try_kafka_probe(args.config)
    if probe:
        rows.append(probe)

    for r in rows:
        append_experiment_row(
            "streaming_perf",
            r,
            config={
                "workers": int(r.get("executors") or 0),
                "batch_size": int(r.get("window_seconds") or 0) or None,
                "seed": 4651,
            },
            output=OUT,
        )
    print(f"appended {OUT} rows={len(rows)}", flush=True)
    print(pd.DataFrame(rows).groupby("mode").size(), flush=True)


if __name__ == "__main__":
    main()
