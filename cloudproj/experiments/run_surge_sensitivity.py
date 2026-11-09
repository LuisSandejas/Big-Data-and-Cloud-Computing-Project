"""Sensitivity grid over fleet_scale × demand_scale → results/surge_sensitivity.csv.

For each (fleet_scale, demand_scale) in {0.5, 1, 2}:
  peak surge, share of windows with surge > 1.2, unmatched rate, mean wait.

Uses offline sim (same math as streaming). Fixed seed. No fabricated metrics.
"""

from __future__ import annotations

import argparse
import copy
from pathlib import Path

from pipelines.config import load_config
from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.run_sim_surge_offline import run_sim_collect, score_windows

OUT = Path("results/surge_sensitivity.csv")
SCALES = [0.5, 1.0, 2.0]


def run_one(base_cfg: dict, fleet_scale: float, demand_scale: float) -> dict:
    """Run one fleet/demand scale cell of the offline sim and summarise surge."""
    cfg = copy.deepcopy(base_cfg)
    cfg["simulation"]["fleet_scale"] = float(fleet_scale)
    cfg["simulation"]["demand_scale"] = float(demand_scale)
    # Shorter day for sensitivity wall time (3h evening) unless overridden.
    if not cfg["simulation"].get("sensitivity_full_day"):
        cfg["simulation"]["duration_hours"] = float(
            cfg["simulation"].get("sensitivity_duration_hours", 3)
        )
        cfg["simulation"]["start_time"] = cfg["simulation"].get(
            "sensitivity_start_time", "2026-11-03T17:00:00+08:00"
        )

    requests, idles, stats = run_sim_collect(cfg, max_speed=True)
    scfg = cfg.get("surge", {})
    pdf = score_windows(
        requests,
        idles,
        window_s=int(scfg.get("window_seconds", 300)),
        k=float(scfg.get("k", 0.5)),
        cap=float(scfg.get("cap", 3.0)),
        alpha=float(scfg.get("ema_alpha", 0.4)),
    )
    n_win = max(len(pdf), 1)
    peak = float(pdf["smoothed_surge"].max()) if len(pdf) else 1.0
    share_hot = float((pdf["smoothed_surge"] > 1.2).mean()) if len(pdf) else 0.0
    n_req = int(stats.get("n_requests") or 0)
    n_matched = int(stats.get("n_matched_approx") or 0)
    unmatched_rate = 1.0 - (n_matched / n_req) if n_req else 0.0
    # Wait proxy from unmatched residual at end.
    open_left = (
        int(stats.get("open_left") or 0) if "open_left" in stats else max(0, n_req - n_matched)
    )
    mean_wait_s = (
        float(open_left) * float(cfg["simulation"].get("tick_seconds", 60)) / max(n_req, 1)
    )

    return {
        "fleet_scale": fleet_scale,
        "demand_scale": demand_scale,
        "peak_surge": peak,
        "share_windows_surge_gt_1_2": share_hot,
        "unmatched_rate": unmatched_rate,
        "mean_wait_seconds_proxy": mean_wait_s,
        "n_requests": n_req,
        "n_matched_approx": n_matched,
        "n_surge_rows": int(len(pdf)),
        "n_windows": int(pdf["window_start"].nunique())
        if len(pdf) and "window_start" in pdf.columns
        else n_win,
        "random_seed": cfg["simulation"].get("random_seed"),
        "duration_hours": cfg["simulation"]["duration_hours"],
    }


def main() -> None:
    """CLI entry point: ``python -m experiments.run_surge_sensitivity`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument("--full-day", action="store_true")
    ap.add_argument(
        "--fresh",
        action="store_true",
        help="rewrite the results CSV from this run instead of appending",
    )
    args = ap.parse_args()
    base = load_config(args.config)
    if args.full_day:
        base["simulation"]["sensitivity_full_day"] = True

    rows = []
    for fs in SCALES:
        for ds in SCALES:
            print(f"sensitivity fleet_scale={fs} demand_scale={ds} …", flush=True)
            row = run_one(base, fs, ds)
            row = {
                **run_metadata(
                    workers=1,
                    batch_size=int(base.get("surge", {}).get("window_seconds", 300)),
                    seed=int(row.get("random_seed") or 4651),
                ),
                **row,
            }
            rows.append(row)
            print(rows[-1], flush=True)

    if args.fresh and OUT.exists():
        OUT.unlink()  # rewrite from this run; previous rows stay in git history
    for row in rows:
        append_csv_row(OUT, row)
    print(f"appended {OUT} rows={len(rows)}", flush=True)


if __name__ == "__main__":
    main()
