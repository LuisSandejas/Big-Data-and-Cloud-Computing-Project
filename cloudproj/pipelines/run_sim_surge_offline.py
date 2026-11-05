"""Phase-0 offline: full-HK synthetic day → district surge_history.parquet.

Uses the same demand/driver model as ``simulator.py`` and the same
``compute_surge`` + EMA as ``surge_stream.py``, without Kafka/Spark.

When Docker/Kafka is available, prefer:
  simulator.py → surge_stream.py → consolidate_surge_history.py

This path exists so integrity runs are still reproducible if Kafka is down.
Every row is labelled SIMULATED.
"""

from __future__ import annotations

import argparse
import json
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from pipelines.config import load_config
from pipelines.experiment_log import append_experiment_row
from pipelines.simulator import (
    assign_idle_drivers,
    emit_request,
    expected_requests,
    load_sim_inputs,
    sample_request_count,
    update_drivers,
)
from pipelines.surge_stream import compute_surge, ema
from pipelines.taxi_zones import can_serve


class _DummyProducer:
    def produce(self, *a, **k):
        return None

    def poll(self, *a, **k):
        return 0

    def flush(self, *a, **k):
        return 0


def run_sim_collect(cfg: dict, *, max_speed: bool = True) -> tuple[list, list, dict]:
    """Run simulator loop; return (requests, idle_events, stats). No Kafka."""
    sim = cfg["simulation"]
    state = load_sim_inputs(cfg)

    start = datetime.fromisoformat(sim["start_time"])
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone(timedelta(hours=8)))
    duration = timedelta(hours=float(sim["duration_hours"]))
    end = start + duration
    tick = int(sim["tick_seconds"])
    accel = float(sim["acceleration"])
    wall_per_tick = 0.0 if max_speed else tick / accel

    producer = _DummyProducer()
    topic_req = "offline-requests"

    requests: list[tuple[datetime, str]] = []
    idles: list[tuple[datetime, str, str]] = []
    open_requests: list[dict] = []
    sim_t = start
    n_req = n_drv = n_matched = n_zone_blocked = 0
    print(
        f"OFFLINE sim {sim['duration_hours']}h seed={sim['random_seed']} "
        f"fleet={len(state.drivers)} tick={tick}s max_speed={max_speed} "
        f"(SYNTHETIC demand/drivers)",
        flush=True,
    )
    print(f"fleet mix: {dict(Counter(d.taxi_class for d in state.drivers))}", flush=True)

    t_wall0 = time.perf_counter()
    last_log = t_wall0
    while sim_t < end:
        tick_start = time.perf_counter()
        lam = expected_requests(state, sim_t, tick)
        n = sample_request_count(state, lam)

        for _ in range(n):
            req = emit_request(state, producer, topic_req, sim_t)
            open_requests.append(req)
            requests.append((sim_t, req["origin_district"]))
            n_req += 1

        if len(open_requests) > 500:
            open_requests = open_requests[-500:]

        update_drivers(state, sim_t)
        before_open = len(open_requests)
        idle_now = [d for d in state.drivers if d.state == "idle"]
        for req in list(open_requests):
            eligible = [
                d
                for d in idle_now
                if can_serve(d.taxi_class, req["origin_district"], req.get("dest_district"))
            ]
            if idle_now and not eligible:
                n_zone_blocked += 1
        assign_idle_drivers(state, open_requests, sim_t)
        n_matched += max(0, before_open - len(open_requests))

        for driver in state.drivers:
            n_drv += 1
            if driver.state == "idle":
                idles.append((sim_t, driver.district, driver.driver_id))

        now = time.perf_counter()
        if now - last_log > 5.0:
            print(
                f"sim={sim_t.isoformat()} req_total={n_req} open={len(open_requests)} "
                f"idle_events={len(idles)}",
                flush=True,
            )
            last_log = now

        sim_t += timedelta(seconds=tick)
        if wall_per_tick > 0:
            sleep_for = wall_per_tick - (time.perf_counter() - tick_start)
            if sleep_for > 0:
                time.sleep(sleep_for)

    stats = {
        "n_requests": n_req,
        "n_driver_ticks": n_drv,
        "n_idle_events": len(idles),
        "n_matched_approx": n_matched,
        "n_zone_blocked_ticks": n_zone_blocked,
        "open_left": len(open_requests),
        "wall_seconds": time.perf_counter() - t_wall0,
        "sim_start": start.isoformat(),
        "sim_end": end.isoformat(),
        "label": "SYNTHETIC",
    }
    print(f"DONE offline sim stats={stats}", flush=True)
    return requests, idles, stats


def score_windows(
    requests: list,
    idles: list,
    *,
    window_s: int,
    k: float,
    cap: float,
    alpha: float,
) -> pd.DataFrame:
    """Tumbling-window district surge from request and idle-driver events.

    Same ``compute_surge`` + EMA as ``surge_stream``; rows are labelled synthetic.
    """
    if not requests and not idles:
        return pd.DataFrame()
    t0 = min([t for t, *_ in requests] + [t for t, *_ in idles])
    rows = []
    state: dict[str, float] = {}
    win_start = t0.replace(second=0, microsecond=0)
    # Align to window boundary from start of day for stability.
    epoch = win_start.replace(hour=0, minute=0, second=0, microsecond=0)
    offset = int((win_start - epoch).total_seconds()) % window_s
    win_start = win_start - timedelta(seconds=offset)

    # Bucket events by window index in one pass (was a rescan of every event
    # for every window). Windows without events produce no rows either way.
    width = timedelta(seconds=window_s)
    req_by_win: dict[int, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    idle_by_win: dict[int, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for et, d in requests:
        req_by_win[(et - win_start) // width][d] += 1
    for et, d, did in idles:
        idle_by_win[(et - win_start) // width][d].add(did)

    for w in sorted(set(req_by_win) | set(idle_by_win)):
        w_start = win_start + w * width
        w_end = w_start + width
        req_c = req_by_win.get(w, {})
        idle_ids = idle_by_win.get(w, {})
        for d in sorted(set(req_c) | set(idle_ids)):
            n_req = req_c.get(d, 0)
            n_idle = len(idle_ids.get(d, ()))
            raw = compute_surge(n_req, n_idle, k=k, cap=cap)
            sm = ema(state.get(d), raw, alpha)
            state[d] = sm
            rows.append(
                {
                    "district": d,
                    "window_start": w_start.isoformat(),
                    "window_end": w_end.isoformat(),
                    "n_requests": int(n_req),
                    "n_idle": int(n_idle),
                    "raw_ratio": float(n_req) / max(n_idle, 1),
                    "surge": raw,
                    "smoothed_surge": sm,
                    "synthetic": True,
                }
            )
    return pd.DataFrame(rows)


def main() -> None:
    """CLI entry point: ``python -m pipelines.run_sim_surge_offline`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument("--out", default="results/surge_history.parquet")
    ap.add_argument("--paced", action="store_true", help="Respect acceleration wall clock")
    args = ap.parse_args()
    cfg = load_config(args.config)
    scfg = cfg.get("surge", {})
    sim = cfg["simulation"]

    requests, idles, stats = run_sim_collect(cfg, max_speed=not args.paced)
    pdf = score_windows(
        requests,
        idles,
        window_s=int(scfg.get("window_seconds", 300)),
        k=float(scfg.get("k", 0.5)),
        cap=float(scfg.get("cap", 3.0)),
        alpha=float(scfg.get("ema_alpha", 0.4)),
    )
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    pdf.to_parquet(out, index=False)

    meta = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "engine": "run_sim_surge_offline",
        "note": (
            "SYNTHETIC demand/drivers; surge math identical to surge_stream.compute_surge+EMA. "
            "Kafka/Spark path preferred when Docker available; this run used offline because "
            "streaming deps may be unavailable."
        ),
        "config": args.config,
        "random_seed": sim.get("random_seed"),
        "surge_params": {
            "window_seconds": scfg.get("window_seconds"),
            "k": scfg.get("k"),
            "cap": scfg.get("cap"),
            "ema_alpha": scfg.get("ema_alpha"),
        },
        "sim_stats": stats,
        "n_rows": int(len(pdf)),
        "n_districts": int(pdf["district"].nunique()) if len(pdf) else 0,
        "districts": sorted(pdf["district"].unique().tolist()) if len(pdf) else [],
    }
    meta_path = out.with_suffix(".meta.json")
    meta_path.write_text(json.dumps(meta, indent=2))
    append_experiment_row(
        "offline_surge_runs",
        {
            **stats,
            "n_rows": int(len(pdf)),
            "n_districts": int(pdf["district"].nunique()) if len(pdf) else 0,
            "window_seconds": int(scfg.get("window_seconds", 300)),
            "paced": bool(args.paced),
        },
        config={
            "workers": 1,
            "batch_size": int(scfg.get("window_seconds", 300)),
            "seed": int(sim.get("random_seed", 4651)),
        },
    )

    # Also write peak summary CSV for quick inspection / plots.
    if len(pdf):
        peak = (
            pdf.groupby("district")
            .agg(
                peak_smoothed=("smoothed_surge", "max"),
                mean_smoothed=("smoothed_surge", "mean"),
                total_requests=("n_requests", "sum"),
                mean_idle=("n_idle", "mean"),
            )
            .reset_index()
            .sort_values("peak_smoothed", ascending=False)
        )
        # Next to --out (results/surge_district_peaks.csv for the default --out).
        peak_path = out.parent / "surge_district_peaks.csv"
        peak.to_csv(peak_path, index=False)
        print(f"wrote {peak_path}", flush=True)
        print(peak.to_string(index=False), flush=True)

    print(
        f"wrote {out} rows={len(pdf)} districts={meta['n_districts']} meta={meta_path}",
        flush=True,
    )


if __name__ == "__main__":
    main()
