"""Search fleet_scale × demand_scale × window to hit documented surge targets.

Targets (also in config.yaml under ``surge_calibration``):
  - Off-peak mean smoothed surge ≈ 1.0
  - In the 5 busiest districts at rush hour, raw ratio ≥ 1 in 15–30% of windows
  - Share of *all* windows with smoothed surge > 1.2 between 5% and 15%
  - Report driver utilisation (on-trip share) at peak

Optional additive prior ``(requests+a)/(idle+b)`` only if small-count noise
remains; report before/after. Writes ``results/surge_calibration.csv`` and
updates config suggestion. Does **not** overwrite ``surge_sensitivity.csv``.
"""

from __future__ import annotations

import argparse
import copy
import json
from pathlib import Path

import pandas as pd

from pipelines.config import load_config
from pipelines.experiment_log import append_csv_row, run_metadata
from pipelines.run_sim_surge_offline import run_sim_collect, score_windows
from pipelines.surge_stream import ema

OUT = Path("results/surge_calibration.csv")
OUT_BEST = Path("results/surge_calibration_best.json")

# Finer grid around 0.5–1.0 as requested.
FLEET_SCALES = [0.5, 0.6, 0.7, 0.8, 0.9, 1.0]
DEMAND_SCALES = [0.5, 0.6, 0.7, 0.8, 0.9, 1.0]
WINDOWS = [300, 600, 900]  # 5 / 10 / 15 min
RUSH_HOURS = {8, 9, 17, 18, 19}
OFFPEAK_HOURS = {1, 2, 3, 4, 10, 11, 14}


def score_windows_prior(
    requests: list,
    idles: list,
    *,
    window_s: int,
    k: float,
    cap: float,
    alpha: float,
    a: float = 0.0,
    b: float = 0.0,
) -> pd.DataFrame:
    """Like score_windows but ratio = (n_req+a)/(n_idle+b)."""
    from collections import defaultdict
    from datetime import timedelta

    if not requests and not idles:
        return pd.DataFrame()
    t0 = min([t for t, *_ in requests] + [t for t, *_ in idles])
    t1 = max([t for t, *_ in requests] + [t for t, *_ in idles])
    rows = []
    state: dict[str, float] = {}
    win_start = t0.replace(second=0, microsecond=0)
    epoch = win_start.replace(hour=0, minute=0, second=0, microsecond=0)
    offset = int((win_start - epoch).total_seconds()) % window_s
    win_start = win_start - timedelta(seconds=offset)
    while win_start <= t1:
        win_end = win_start + timedelta(seconds=window_s)
        req_c: dict[str, int] = defaultdict(int)
        idle_ids: dict[str, set[str]] = defaultdict(set)
        for et, d in requests:
            if win_start <= et < win_end:
                req_c[d] += 1
        for et, d, did in idles:
            if win_start <= et < win_end:
                idle_ids[d].add(did)
        for d in sorted(set(req_c) | set(idle_ids)):
            n_req = req_c.get(d, 0)
            n_idle = len(idle_ids.get(d, ()))
            ratio = (n_req + a) / max(n_idle + b, 1e-9)
            # Mirror compute_surge but with prior ratio.
            raw = 1.0 + k * max(0.0, ratio - 1.0)
            raw = float(min(cap, max(1.0, raw)))
            sm = ema(state.get(d), raw, alpha)
            state[d] = sm
            rows.append(
                {
                    "district": d,
                    "window_start": win_start.isoformat(),
                    "n_requests": int(n_req),
                    "n_idle": int(n_idle),
                    "raw_ratio": float(n_req) / max(n_idle, 1),
                    "raw_ratio_prior": float(ratio),
                    "surge": raw,
                    "smoothed_surge": sm,
                }
            )
        win_start = win_end
    return pd.DataFrame(rows)


def metrics(pdf: pd.DataFrame, *, ratio_col: str = "raw_ratio") -> dict:
    """Calibration metrics (off-peak mean, rush ratio share, hot share) for one run."""
    if pdf.empty:
        return {"empty": True}
    df = pdf.copy()
    df["window_start"] = pd.to_datetime(df["window_start"])
    df["hour"] = df["window_start"].dt.hour
    off = df.loc[df["hour"].isin(OFFPEAK_HOURS)]
    rush = df.loc[df["hour"].isin(RUSH_HOURS)]
    busy = (
        rush.groupby("district")["n_requests"].sum().nlargest(5).index.tolist() if len(rush) else []
    )
    busy_rush = rush.loc[rush["district"].isin(busy)] if busy else rush.iloc[0:0]
    share_ratio_ge1 = float((busy_rush[ratio_col] >= 1.0).mean()) if len(busy_rush) else 0.0
    share_hot = float((df["smoothed_surge"] > 1.2).mean())
    offpeak_mean = float(off["smoothed_surge"].mean()) if len(off) else float("nan")
    return {
        "offpeak_mean_surge": offpeak_mean,
        "busy5_rush_share_ratio_ge1": share_ratio_ge1,
        "share_windows_surge_gt_1_2": share_hot,
        "peak_surge": float(df["smoothed_surge"].max()),
        "n_windows": int(df["window_start"].nunique()),
        "busy_districts": busy,
    }


def in_target(m: dict) -> bool:
    """True if metrics ``m`` fall inside all calibration target bands."""
    if m.get("empty"):
        return False
    ok_off = abs(m["offpeak_mean_surge"] - 1.0) <= 0.08
    ok_busy = 0.15 <= m["busy5_rush_share_ratio_ge1"] <= 0.30
    ok_hot = 0.05 <= m["share_windows_surge_gt_1_2"] <= 0.15
    return ok_off and ok_busy and ok_hot


def utilisation_at_peak(requests: list, idles: list, cfg: dict) -> tuple[float, str]:
    """On-trip share in the highest-request clock hour.

    Each simulation tick emits one idle event per idle driver. Therefore
    ``1 - idle_events / (fleet × ticks)`` is the on-trip share for that hour.
    """
    from collections import Counter

    if not requests:
        return 0.0, ""
    req_by_hour = Counter(t.replace(minute=0, second=0, microsecond=0) for t, _ in requests)
    peak_start, _ = req_by_hour.most_common(1)[0]
    peak_end = peak_start + pd.Timedelta(hours=1)
    idle_count = sum(1 for t, *_ in idles if peak_start <= t < peak_end)
    sim = cfg["simulation"]
    fleet = max(
        1,
        int(round(int(sim["fleet_size"]) * float(sim.get("fleet_scale", 1.0)))),
    )
    ticks = max(1, int(3600 / int(sim.get("tick_seconds", 60))))
    util = 1.0 - idle_count / float(fleet * ticks)
    return float(max(0.0, min(1.0, util))), peak_start.isoformat()


def run_grid(
    base: dict,
    *,
    duration_hours: float,
    prior_a: float,
    prior_b: float,
    fleet_scales: list[float] | None = None,
    demand_scales: list[float] | None = None,
) -> pd.DataFrame:
    """Run the offline sim over the fleet x demand scale grid; one row per cell."""
    rows = []
    for fs in fleet_scales or FLEET_SCALES:
        for ds in demand_scales or DEMAND_SCALES:
            cfg = copy.deepcopy(base)
            cfg["simulation"]["fleet_scale"] = fs
            cfg["simulation"]["demand_scale"] = ds
            cfg["simulation"]["duration_hours"] = duration_hours
            # Keep full day for calibration when duration=24; else evening+morning proxy.
            if duration_hours < 24:
                cfg["simulation"]["start_time"] = "2026-11-03T07:00:00+08:00"
            print(f"sim fleet_scale={fs} demand_scale={ds} …", flush=True)
            requests, idles, stats = run_sim_collect(cfg, max_speed=True)
            metadata = run_metadata(
                workers=1,
                seed=int(cfg["simulation"].get("random_seed", 4651)),
            )
            util, peak_hour = utilisation_at_peak(requests, idles, cfg)
            scfg = cfg.get("surge", {})
            k = float(scfg.get("k", 0.5))
            cap = float(scfg.get("cap", 3.0))
            alpha = float(scfg.get("ema_alpha", 0.4))
            for win in WINDOWS:
                pdf0 = score_windows(requests, idles, window_s=win, k=k, cap=cap, alpha=alpha)
                m0 = metrics(pdf0, ratio_col="raw_ratio")
                row = {
                    **metadata,
                    "batch_size": win,
                    "fleet_scale": fs,
                    "demand_scale": ds,
                    "window_seconds": win,
                    "prior_a": 0.0,
                    "prior_b": 0.0,
                    "driver_util_ontrip_share": util,
                    "utilisation_peak_hour": peak_hour,
                    "n_requests": int(stats.get("n_requests") or 0),
                    "hit_target": in_target(m0),
                    **{f"before_{k}": v for k, v in m0.items() if k != "busy_districts"},
                    "busy_districts": ",".join(m0.get("busy_districts") or []),
                }
                if prior_a > 0 or prior_b > 0:
                    pdf1 = score_windows_prior(
                        requests,
                        idles,
                        window_s=win,
                        k=k,
                        cap=cap,
                        alpha=alpha,
                        a=prior_a,
                        b=prior_b,
                    )
                    m1 = metrics(pdf1, ratio_col="raw_ratio_prior")
                    row.update(
                        {
                            "prior_a": prior_a,
                            "prior_b": prior_b,
                            **{f"after_{k}": v for k, v in m1.items() if k != "busy_districts"},
                            "hit_target_after_prior": in_target(m1),
                        }
                    )
                rows.append(row)
                print(
                    f"  win={win}s hot={m0.get('share_windows_surge_gt_1_2')} "
                    f"busy_ge1={m0.get('busy5_rush_share_ratio_ge1')} "
                    f"off={m0.get('offpeak_mean_surge')} hit={row['hit_target']}",
                    flush=True,
                )
    return pd.DataFrame(rows)


def main() -> None:
    """CLI entry point: ``python -m experiments.calibrate_surge`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config_phase0_day.yaml")
    ap.add_argument("--duration-hours", type=float, default=12.0)
    ap.add_argument("--prior-a", type=float, default=0.0)
    ap.add_argument("--prior-b", type=float, default=0.0)
    ap.add_argument("--fleet-scales", type=float, nargs="+", default=FLEET_SCALES)
    ap.add_argument("--demand-scales", type=float, nargs="+", default=DEMAND_SCALES)
    ap.add_argument(
        "--try-prior-if-noisy",
        action="store_true",
        help="If no grid point hits targets, retry best candidate with a=1,b=1",
    )
    ap.add_argument(
        "--fresh",
        action="store_true",
        help="rewrite the results CSV from this run instead of appending",
    )
    args = ap.parse_args()
    base = load_config(args.config)
    pdf = run_grid(
        base,
        duration_hours=args.duration_hours,
        prior_a=args.prior_a,
        prior_b=args.prior_b,
        fleet_scales=args.fleet_scales,
        demand_scales=args.demand_scales,
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)

    hits = pdf.loc[pdf["hit_target"] == True]  # noqa: E712
    if hits.empty and args.try_prior_if_noisy:
        print("No hit without prior — retrying with a=1,b=1 on full grid…", flush=True)
        pdf2 = run_grid(
            base,
            duration_hours=args.duration_hours,
            prior_a=1.0,
            prior_b=1.0,
            fleet_scales=args.fleet_scales,
            demand_scales=args.demand_scales,
        )
        pdf = pd.concat([pdf, pdf2], ignore_index=True)
        hits = pdf.loc[
            (pdf.get("hit_target_after_prior") == True) | (pdf["hit_target"] == True)  # noqa: E712
        ]

    if hits.empty:
        # Pick closest: minimise distance to mid-targets.
        def score(r: pd.Series) -> float:
            return (
                abs(float(r["before_offpeak_mean_surge"]) - 1.0)
                + abs(float(r["before_busy5_rush_share_ratio_ge1"]) - 0.225) * 2
                + abs(float(r["before_share_windows_surge_gt_1_2"]) - 0.10) * 2
            )

        pdf = pdf.assign(_s=pdf.apply(score, axis=1)).sort_values("_s")
        best = pdf.iloc[0].drop(labels=["_s"], errors="ignore").to_dict()
        note = "closest (no exact hit)"
    else:
        best = hits.iloc[0].to_dict()
        note = "exact hit"

    best_out = {
        "note": note,
        "fleet_scale": float(best["fleet_scale"]),
        "demand_scale": float(best["demand_scale"]),
        "window_seconds": int(best["window_seconds"]),
        "prior_a": float(best.get("prior_a") or 0),
        "prior_b": float(best.get("prior_b") or 0),
        "metrics": {
            k: best[k] for k in best if str(k).startswith("before_") or str(k).startswith("after_")
        },
        "driver_util_ontrip_share": float(best.get("driver_util_ontrip_share") or 0),
    }
    OUT_BEST.write_text(json.dumps(best_out, indent=2, default=str))
    if args.fresh and OUT.exists():
        OUT.unlink()  # rewrite from this run; previous rows stay in git history
    for row in pdf.to_dict(orient="records"):
        append_csv_row(OUT, row)
    print(f"appended {OUT} rows={len(pdf)} best → {OUT_BEST}", flush=True)
    print(json.dumps(best_out, indent=2, default=str), flush=True)


if __name__ == "__main__":
    main()
