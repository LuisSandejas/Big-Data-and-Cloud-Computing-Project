"""Simulator throughput across workload sizes (it is the workload generator for Kafka).

For each scale factor s, fleet and demand are both multiplied by s (relative to
the calibrated config) and a 3-hour morning window is simulated offline with
the same seed. Reports events generated per wall-clock second, where events =
ride requests + driver-state updates (one per driver per tick), i.e. what the
Kafka simulator would publish. Setup (loading graph inputs) is timed separately.

Appends one row per scale to ``results/sim_workload_bench.csv``.

  .venv/bin/python -m experiments.sim_workload_bench --scales 1 5 20 50
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import io
import platform
import time
from pathlib import Path

from pipelines.config import load_config
from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.run_sim_surge_offline import run_sim_collect
from pipelines.simulator import load_sim_inputs

OUT = Path("results/sim_workload_bench.csv")


def bench_one(base: dict, scale: float, hours: float) -> dict:
    """Simulate ``hours`` at ``scale`` x fleet and demand; return timing + volumes."""
    cfg = copy.deepcopy(base)
    sim = cfg["simulation"]
    sim["fleet_scale"] = float(sim.get("fleet_scale", 1.0)) * scale
    sim["demand_scale"] = float(sim["demand_scale"]) * scale
    sim["duration_hours"] = hours
    sim["start_time"] = "2026-11-03T07:00:00+08:00"
    t0 = time.perf_counter()
    with contextlib.redirect_stdout(io.StringIO()):
        load_sim_inputs(cfg)
    setup_s = time.perf_counter() - t0
    with contextlib.redirect_stdout(io.StringIO()):
        _req, _idles, stats = run_sim_collect(cfg, max_speed=True)
    total_s = float(stats["wall_seconds"])
    events = int(stats["n_requests"]) + int(stats["n_driver_ticks"])
    return {
        "scale": scale,
        "fleet": int(round(int(sim["fleet_size"]) * float(sim["fleet_scale"]))),
        "sim_hours": hours,
        "n_requests": int(stats["n_requests"]),
        "n_driver_updates": int(stats["n_driver_ticks"]),
        "events": events,
        "loop_wall_seconds": round(total_s, 3),
        "setup_seconds": round(setup_s, 3),
        "events_per_second": round(events / total_s, 1) if total_s > 0 else None,
        "sim_seconds_per_wall_second": round(hours * 3600 / total_s, 1) if total_s > 0 else None,
        "machine": f"{platform.system()} {platform.machine()} py{platform.python_version()}",
        "note": "SYNTHETIC workload; offline loop (no Kafka I/O)",
    }


def main() -> None:
    """CLI entry point: ``python -m experiments.sim_workload_bench`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument("--scales", type=float, nargs="+", default=[1, 5, 20, 50])
    ap.add_argument("--hours", type=float, default=3.0)
    ap.add_argument("--fresh", action="store_true", help="rewrite the CSV instead of appending")
    args = ap.parse_args()
    base = load_config(args.config)
    if args.fresh and OUT.exists():
        OUT.unlink()
    for s in args.scales:
        row = bench_one(base, s, args.hours)
        print(
            f"scale x{s:g}: fleet={row['fleet']} requests={row['n_requests']} "
            f"events={row['events']:,} loop={row['loop_wall_seconds']}s "
            f"-> {row['events_per_second']:,} events/s",
            flush=True,
        )
        append_csv_row(
            OUT, {**run_metadata(workers=1, seed=int(base["simulation"]["random_seed"])), **row}
        )
    print(f"appended {OUT}", flush=True)


if __name__ == "__main__":
    main()
