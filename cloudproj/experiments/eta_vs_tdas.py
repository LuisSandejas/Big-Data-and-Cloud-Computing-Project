"""Our ETAs vs the official Transport Department ETA, with and without traffic-light delays.

Ground truth: the TD TDAS point-to-point ETA (``app.tdas_eta``; current traffic,
updated every 5 min). It answers HTTP 403 from some networks (e.g. home ISPs)
and works from AWS EC2; the script stops early with a clear message if every
first request is refused.

For ``--n-pairs`` random origin/destination pairs (graph nodes in Hong Kong,
straight-line distance between ``--min-km`` and ``--max-km``, fixed seed) it
records the TDAS ETA and our shortest-path ETA on the 15-minute speed slot for
the current Hong Kong time of day, once per effective signal delay in
``--delays`` (seconds per traffic-signal node, see ``pipelines.build_signals``).

Outputs (appended, one ``run_id`` per run):
  results/eta_vs_tdas.csv          one row per pair
  results/eta_vs_tdas_summary.csv  one row per delay: n, MAE, median |error|,
                                   bias (ours - TDAS), MAPE, Pearson r, plus a
                                   2-fold check: delay chosen on even pairs,
                                   error reported on odd pairs (and vice versa)

Caveat: TDAS is today's live traffic; our speeds are the median over the archived days for the
same time of day. Run at several times of day for a fuller picture.

  .venv/bin/python -m experiments.eta_vs_tdas --n-pairs 40
"""

from __future__ import annotations

import argparse
import math
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from app.geo_snap import NodeIndex
from app.route_engine import RoadGraph, signals_on_route
from app.speed_snapshots import choose_edges_for_clock, freeflow_edges_path
from app.tdas_eta import fetch_tdas_eta
from pipelines.build_signals import OUT as SIGNALS
from pipelines.build_signals import signal_nodes
from pipelines.experiment_log import append_csv_row, run_metadata

HK = timezone(timedelta(hours=8))
OUT_PAIRS = Path("results/eta_vs_tdas.csv")
OUT_SUMMARY = Path("results/eta_vs_tdas_summary.csv")


def haversine_km(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    """Great-circle distance in km."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


def sample_pairs(
    nodes: pd.DataFrame, n: int, seed: int, min_km: float, max_km: float
) -> list[tuple[int, int]]:
    """Row-index pairs of ``nodes`` (columns x, y) with distance in [min_km, max_km]."""
    rng = random.Random(seed)
    xs, ys = nodes["x"].to_numpy(), nodes["y"].to_numpy()
    pairs: list[tuple[int, int]] = []
    attempts = 0
    while len(pairs) < n and attempts < n * 1000:
        attempts += 1
        i, j = rng.randrange(len(nodes)), rng.randrange(len(nodes))
        if i != j and min_km <= haversine_km(xs[i], ys[i], xs[j], ys[j]) <= max_km:
            pairs.append((i, j))
    return pairs


def _metrics(err: pd.Series, ours: pd.Series, ref: pd.Series) -> dict[str, float]:
    return {
        "n": int(len(err)),
        "mae_min": float(err.abs().mean()),
        "median_abs_min": float(err.abs().median()),
        "bias_min": float(err.mean()),
        "mape_pct": float((err.abs() / ref).mean() * 100),
        # Undefined for fewer than 3 pairs or a constant series.
        "pearson_r": float(np.corrcoef(ours, ref)[0, 1])
        if len(err) > 2 and ours.std() > 0 and ref.std() > 0
        else float("nan"),
    }


def summarize(pairs: pd.DataFrame, delays: list[float]) -> pd.DataFrame:
    """Per-delay error metrics vs TDAS, plus a 2-fold held-out choice of delay."""
    cols = [f"ours_min_d{d:g}" for d in delays]
    # Pairs with a TDAS answer and a route at every delay.
    ok = pairs.dropna(subset=["tdas_min", *cols]).reset_index(drop=True)
    rows = []
    for d in delays:
        col = f"ours_min_d{d:g}"
        rows.append({"delay_s": d, **_metrics(ok[col] - ok["tdas_min"], ok[col], ok["tdas_min"])})
    summary = pd.DataFrame(rows)
    if len(ok) >= 4:
        halves = {"even": ok.index % 2 == 0, "odd": ok.index % 2 == 1}
        held = []
        for fit, test in (("even", "odd"), ("odd", "even")):
            f, t = ok[halves[fit]], ok[halves[test]]
            best = min(delays, key=lambda d: (f[f"ours_min_d{d:g}"] - f["tdas_min"]).abs().mean())
            held.append(
                {
                    "fit_half": fit,
                    "chosen_delay_s": best,
                    "test_mae_min": float((t[f"ours_min_d{best:g}"] - t["tdas_min"]).abs().mean()),
                    "test_mae_no_delay_min": float(
                        (t[f"ours_min_d{delays[0]:g}"] - t["tdas_min"]).abs().mean()
                    ),
                }
            )
        summary["heldout"] = str(held)
    return summary


def main() -> None:
    """CLI entry point: ``python -m experiments.eta_vs_tdas`` (see module docstring)."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--n-pairs", type=int, default=40)
    ap.add_argument("--seed", type=int, default=4651)
    ap.add_argument("--delays", type=float, nargs="+", default=[0, 5, 10, 15, 20, 30, 45])
    ap.add_argument("--min-km", type=float, default=2.0)
    ap.add_argument("--max-km", type=float, default=15.0)
    ap.add_argument("--sleep", type=float, default=1.0, help="pause between TDAS requests (s)")
    args = ap.parse_args()
    # 0 s first: it is the no-delay baseline in the summary.
    args.delays = [0.0, *dict.fromkeys(d for d in args.delays if d != 0)]

    if not SIGNALS.exists():
        raise SystemExit(f"missing {SIGNALS}: run `make signals` first")
    sig = signal_nodes(pd.read_parquet(SIGNALS))
    index = NodeIndex()
    road = RoadGraph()
    now = datetime.now(HK)
    speed = choose_edges_for_clock(now.time())
    edges = speed.path if speed.has_matching_slot and speed.path else freeflow_edges_path()
    weights = {d: road.weights(edges, signal_nodes=sig, signal_delay_s=d) for d in args.delays}
    run_id = uuid.uuid4().hex
    meta = run_metadata(workers=1, seed=args.seed, run_id=run_id)
    print(
        f"{now:%Y-%m-%d %H:%M} HKT, speeds: {speed.label}, signals: {len(sig):,} nodes", flush=True
    )

    pairs = sample_pairs(index.df, args.n_pairs, args.seed, args.min_km, args.max_km)
    rows, refused = [], 0
    for k, (i, j) in enumerate(pairs):
        o, d = index.df.iloc[i], index.df.iloc[j]
        tdas = fetch_tdas_eta(float(o.y), float(o.x), float(d.y), float(d.x))
        if not tdas.available:
            refused += 1
            if k + 1 == refused and refused >= 3:
                raise SystemExit(
                    f"TDAS refused the first {refused} requests ({tdas.error}). It answers "
                    "from AWS EC2; run this script there."
                )
        row = {
            **meta,
            "pair": k,
            "hk_time": now.strftime("%H:%M"),
            "speed_source": speed.label,
            "o_node": int(o.node_id),
            "d_node": int(d.node_id),
            "o_district": o.district,
            "d_district": d.district,
            "crow_km": round(haversine_km(o.x, o.y, d.x, d.y), 3),
            "tdas_min": tdas.eta_minutes,
            "tdas_km": tdas.distance_km,
            "tdas_error": tdas.error,
        }
        for dly, w in weights.items():
            r = road.route_detail(w, int(o.node_id), int(d.node_id))
            row[f"ours_min_d{dly:g}"] = r.seconds / 60.0 if r.node_ids else None
            row[f"signals_d{dly:g}"] = signals_on_route(r, sig) if r.node_ids else None
        rows.append(row)
        ours0 = row["ours_min_d0"]
        print(
            f"[{k + 1}/{len(pairs)}] TDAS {tdas.eta_minutes} min, "
            f"ours(d=0) {'no route' if ours0 is None else f'{ours0:.1f} min'}",
            flush=True,
        )
        time.sleep(args.sleep)

    # Written only after a complete run, so a refused run leaves results/ untouched.
    for row in rows:
        append_csv_row(OUT_PAIRS, row)
    summary = summarize(pd.DataFrame(rows), args.delays)
    for r in summary.to_dict(orient="records"):
        append_csv_row(
            OUT_SUMMARY,
            {**meta, "hk_time": now.strftime("%H:%M"), "speed_source": speed.label, **r},
        )
    print(summary.drop(columns=["heldout"], errors="ignore").round(2).to_string(index=False))
    if "heldout" in summary:
        print("held-out check:", summary["heldout"].iloc[0])
    print(f"appended {OUT_PAIRS} and {OUT_SUMMARY} (run_id {run_id})", flush=True)


if __name__ == "__main__":
    main()
