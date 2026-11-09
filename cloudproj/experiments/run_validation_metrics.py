"""Phase 2 — validation metrics → results/*.csv (no fabricated numbers).

a) JTI: reuses / extends jti_compare across dayparts
b) Live-speed LOO + hub approximation vs exact (≥200 pairs)
c) Surge sensitivity: window / k / EMA / oscillation

Usage:
  .venv/bin/python -m experiments.run_validation_metrics
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from pipelines.experiment_log import append_experiment_row

RESULTS = Path("results")
RESULTS.mkdir(parents=True, exist_ok=True)


def run_hub_approx(n_pairs: int = 200, seed: int = 4651) -> dict:
    """Hub-matrix ETA vs exact Dijkstra on free-flow graph."""
    import random

    import networkx as nx

    from pipelines.build_hub_matrix import load_nx_graph

    rng = random.Random(seed)
    node_hub = pd.read_parquet("data/graph/node_hub.parquet")
    matrix = pd.read_parquet("data/graph/hub_matrix.parquet")
    scc = set(int(x) for x in node_hub["node_id"])
    G = load_nx_graph(scc)
    node_to_hub = dict(zip(node_hub["node_id"].astype(int), node_hub["hub_id"].astype(int)))
    mat = {
        (int(r.src_hub), int(r.dst_hub)): float(r.seconds) for r in matrix.itertuples(index=False)
    }
    nodes = list(scc)
    rows = []
    attempts = 0
    while len(rows) < n_pairs and attempts < 20_000:
        attempts += 1
        a, b = rng.sample(nodes, 2)
        if a not in node_to_hub or b not in node_to_hub:
            continue
        ha, hb = node_to_hub[a], node_to_hub[b]
        if (ha, hb) not in mat:
            continue
        try:
            exact = nx.shortest_path_length(G, a, b, weight="travel_time")
        except nx.NetworkXNoPath:
            continue
        approx = mat[(ha, hb)]
        err = abs(approx - exact)
        rows.append(
            {
                "src": a,
                "dst": b,
                "hub_src": ha,
                "hub_dst": hb,
                "exact_seconds": exact,
                "hub_approx_seconds": approx,
                "abs_error_seconds": err,
                "abs_error_pct": (err / exact * 100.0) if exact > 1e-9 else 0.0,
            }
        )
    pdf = pd.DataFrame(rows)
    out = RESULTS / "hub_approx_error.csv"
    pdf.to_csv(out, index=False)
    summary = {
        "n_pairs": len(pdf),
        "mae_seconds": float(pdf["abs_error_seconds"].mean()) if len(pdf) else None,
        "mape_pct": float(pdf["abs_error_pct"].mean()) if len(pdf) else None,
        "median_abs_seconds": float(pdf["abs_error_seconds"].median()) if len(pdf) else None,
        "seed": seed,
        "out": str(out),
    }
    pd.DataFrame([summary]).to_csv(RESULTS / "hub_approx_error_summary.csv", index=False)
    print(f"hub approx: {summary}", flush=True)
    return summary


def run_jti_dayparts() -> dict:
    """Run jti_compare if script available; summarise existing CSV by TOD bucket."""
    jti_path = RESULTS / "jti_eta_comparison.csv"
    if not jti_path.exists():
        try:
            from experiments import jti_compare

            jti_compare.main()
        except Exception as e:
            return {"status": "failed", "error": str(e)}
    if not jti_path.exists():
        return {"status": "missing", "error": "no jti csv"}

    df = pd.read_csv(jti_path)
    cols = set(df.columns)
    summary_rows = []
    # capture_date → hour bucket when multiple TOD archives exist.
    if "capture_date" in cols:
        df["_hour"] = pd.to_datetime(df["capture_date"], errors="coerce").dt.hour
        groups = list(df.groupby("_hour"))
    else:
        groups = [("all", df)]

    jti_col = "jti_minutes" if "jti_minutes" in cols else None
    pred_map = [
        ("hub", "hub_matrix_min", "abs_err_hub"),
        ("live", "live_path_min", "abs_err_live"),
        ("freeflow", "freeflow_path_min", "abs_err_ff"),
    ]
    for hour, g in groups:
        if hasattr(g, "empty") and g.empty:
            continue
        daypart = f"hour_{int(hour)}" if hour != "all" and pd.notna(hour) else "archived_snapshot"
        # Skip self-hub pairs (0 path vs positive JTI) for correlation fairness.
        g2 = g.copy()
        if "src_hub" in g2.columns and "dst_hub" in g2.columns:
            g2 = g2.loc[g2["src_hub"] != g2["dst_hub"]]
        row = {"daypart": daypart, "n": int(len(g2)), "n_raw": int(len(g))}
        for kind, pred, abs_col in pred_map:
            if abs_col in g2.columns:
                err = g2[abs_col].dropna()
                if len(err):
                    row[f"mae_{kind}_min"] = float(err.mean())
            if jti_col and pred in g2.columns:
                sub = g2[[jti_col, pred]].dropna()
                sub = sub.loc[sub[jti_col] > 0]
                if len(sub):
                    err = (sub[pred] - sub[jti_col]).abs()
                    bias = (sub[pred] - sub[jti_col]).mean()
                    row[f"n_{kind}"] = int(len(sub))
                    row[f"mae_{kind}_min"] = float(err.mean())
                    row[f"mape_{kind}_pct"] = float((err / sub[jti_col]).mean() * 100.0)
                    row[f"bias_{kind}_min"] = float(bias)
                    if len(sub) >= 3:
                        row[f"corr_{kind}"] = float(sub[jti_col].corr(sub[pred]))
        summary_rows.append(row)
    out = RESULTS / "jti_metrics_summary.csv"
    pd.DataFrame(summary_rows).to_csv(out, index=False)
    print(f"JTI summary → {out} row={row}", flush=True)
    # Honest note: single archived JTI pull unless multi-TOD archives exist.
    meta = {
        "note": (
            "JTI metrics from results/jti_eta_comparison.csv. "
            "Multi daypart (≥3 TOD) requires archived JTI+speed pairs; "
            "if only one snapshot exists this is reported as one daypart."
        ),
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "n_dayparts": len(summary_rows),
    }
    (RESULTS / "jti_metrics_summary.meta.json").write_text(json.dumps(meta, indent=2))
    return {"status": "done", "n_dayparts": len(summary_rows), "out": str(out)}


def run_loo_summary() -> dict:
    """Summarise the detector leave-one-out validation CSV."""
    path = RESULTS / "live_speed_validation.csv"
    if not path.exists():
        return {"status": "missing", "error": str(path)}
    df = pd.read_csv(path)
    # Common column names from build_live_speeds leave-one-out.
    err_col = next(
        (c for c in ("abs_error", "abs_error_kph", "abs_err_kph", "error_abs") if c in df.columns),
        None,
    )
    summary = {
        "n": int(len(df)),
        "source": str(path),
        "unit": "abs_error on live_ratio (dimensionless), not kph",
    }
    if err_col:
        summary["mae_abs_ratio"] = float(df[err_col].mean())
        summary["median_abs_ratio"] = float(df[err_col].median())
        summary["p95_abs_ratio"] = float(df[err_col].quantile(0.95))
        summary["error_column"] = err_col
    out = RESULTS / "live_speed_loo_summary.csv"
    pd.DataFrame([summary]).to_csv(out, index=False)
    print(f"LOO summary → {out} {summary}", flush=True)
    return summary


def run_surge_sensitivity(config_path: str = "config_phase0_day.yaml") -> dict:
    """Grid over window / k / cap / EMA; oscillation = std of step changes.

    Windows are scored from the raw simulated events (one seeded simulated day
    with the calibrated config), so each window length is a real re-aggregation.
    Re-binning ``surge_history`` cannot produce windows shorter than its own.
    """
    from pipelines.config import load_config
    from pipelines.run_sim_surge_offline import run_sim_collect, score_windows
    from pipelines.surge_stream import compute_surge, ema

    cfg = load_config(config_path)
    requests, idles, _stats = run_sim_collect(cfg, max_speed=True)
    default_window = int(cfg.get("surge", {}).get("window_seconds", 300))
    windows = sorted({300, 600, 900, default_window})
    ks = [0.3, 0.5, 0.8]
    alphas = [0.0, 0.4, 0.8]  # 0 = EMA off
    caps = [2.0, 3.0]

    rows = []
    for window_s in windows:
        # Per-window counts; surge is re-scored below for each k / cap / alpha.
        counts = score_windows(requests, idles, window_s=window_s, k=0.5, cap=3.0, alpha=1.0)
        counts = counts.sort_values(["district", "window_start"])
        for k in ks:
            for cap in caps:
                for alpha in alphas:
                    state: dict[str, float] = {}
                    by_d: dict[str, list[float]] = {}
                    for r in counts.itertuples(index=False):
                        raw_s = compute_surge(r.n_requests, r.n_idle, k=k, cap=cap)
                        if alpha <= 0:
                            sm = raw_s
                        else:
                            sm = ema(state.get(r.district), raw_s, alpha)
                            state[r.district] = sm
                        by_d.setdefault(r.district, []).append(sm)
                    step_stds = [float(np.std(np.diff(v))) for v in by_d.values() if len(v) >= 2]
                    rows.append(
                        {
                            "window_seconds": window_s,
                            "k": k,
                            "cap": cap,
                            "ema_alpha": alpha,
                            "ema_on": alpha > 0,
                            "n_points": int(len(counts)),
                            "peak_smoothed": max((max(v) for v in by_d.values()), default=1.0),
                            "oscillation_std_step": float(np.mean(step_stds)) if step_stds else 0.0,
                        }
                    )
    pdf = pd.DataFrame(rows)
    # Keep this window/k/EMA grid separate from the fleet×demand experiment in
    # run_surge_sensitivity.py; the schemas are intentionally different.
    out = RESULTS / "surge_ema_param_grid.csv"
    pdf.to_csv(out, index=False)
    print(f"surge sensitivity rows={len(pdf)} → {out}", flush=True)
    # EMA on vs off at the configured window / k / cap.
    cmp = pdf[(pdf.window_seconds == default_window) & (pdf.k == 0.5) & (pdf.cap == 3.0)]
    cmp.to_csv(RESULTS / "surge_ema_ablation.csv", index=False)
    return {"status": "done", "n_rows": len(pdf), "out": str(out), "window_seconds": default_window}


def main() -> None:
    """CLI entry point: ``python -m experiments.run_validation_metrics`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--skip-hub", action="store_true")
    args = ap.parse_args()
    t0 = time.perf_counter()
    out = {
        "produced_at_utc": datetime.now(timezone.utc).isoformat(),
        "jti": run_jti_dayparts(),
        "loo": run_loo_summary(),
        "surge_sensitivity": run_surge_sensitivity(),
    }
    if not args.skip_hub:
        out["hub_approx"] = run_hub_approx(200)
    out["wall_seconds"] = time.perf_counter() - t0
    append_experiment_row(
        "validation_runs",
        {
            "wall_seconds": out["wall_seconds"],
            "jti_status": out["jti"].get("status"),
            "jti_dayparts": out["jti"].get("n_dayparts"),
            "loo_n": out["loo"].get("n"),
            "surge_rows": out["surge_sensitivity"].get("n_rows"),
            "hub_pairs": out.get("hub_approx", {}).get("n_pairs"),
            "hub_mae_seconds": out.get("hub_approx", {}).get("mae_seconds"),
        },
        config={
            "workers": 1,
            "batch_size": 200 if not args.skip_hub else None,
            "edges_path": "data/graph/edges.parquet",
            "seed": 4651,
        },
    )
    (RESULTS / "validation_status.json").write_text(json.dumps(out, indent=2, default=str))
    print(json.dumps(out, indent=2, default=str), flush=True)


if __name__ == "__main__":
    main()
