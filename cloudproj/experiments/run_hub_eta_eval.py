"""Hub ETA error vs trip distance (no last-mile correction).

A last-mile access/egress correction was tried and removed: it made the error
vs exact Dijkstra larger, because the hub detour is not the shortest path.
This script only reports hub-matrix error by distance bin on 500 random pairs.
"""

from __future__ import annotations

import argparse
import random
from pathlib import Path

import networkx as nx
import pandas as pd

from pipelines.build_hub_matrix import load_nx_graph
from pipelines.experiment_log import append_experiment_row

OUT_BINS = Path("results/hub_eta_distance_bins.csv")


def main() -> None:
    """CLI entry point: ``python -m experiments.run_hub_eta_eval`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-pairs", type=int, default=500)
    ap.add_argument("--seed", type=int, default=4651)
    args = ap.parse_args()

    node_hub = pd.read_parquet("data/graph/node_hub.parquet")
    matrix = pd.read_parquet("data/graph/hub_matrix.parquet")
    scc = set(int(x) for x in node_hub["node_id"])
    G = load_nx_graph(scc)
    node_to_hub = dict(zip(node_hub["node_id"].astype(int), node_hub["hub_id"].astype(int)))
    mat = {
        (int(r.src_hub), int(r.dst_hub)): float(r.seconds) for r in matrix.itertuples(index=False)
    }

    rng = random.Random(args.seed)
    nodes = list(scc)
    rows = []
    attempts = 0
    while len(rows) < args.n_pairs and attempts < 50_000:
        attempts += 1
        a, b = rng.sample(nodes, 2)
        ha, hb = node_to_hub.get(a), node_to_hub.get(b)
        if ha is None or hb is None or (ha, hb) not in mat:
            continue
        try:
            exact = nx.shortest_path_length(G, a, b, weight="travel_time")
        except nx.NetworkXNoPath:
            continue
        hub_only = mat[(ha, hb)]
        rows.append(
            {
                "src": a,
                "dst": b,
                "hub_src": ha,
                "hub_dst": hb,
                "exact_seconds": exact,
                "hub_only_seconds": hub_only,
                "abs_err_hub": abs(hub_only - exact),
                "exact_km_proxy": exact / 120.0,
            }
        )
    pdf = pd.DataFrame(rows)
    bins = [0, 2, 5, 10, 20, 50, 1e9]
    labels = ["0-2km", "2-5km", "5-10km", "10-20km", "20-50km", "50km+"]
    pdf["dist_bin"] = pd.cut(pdf["exact_km_proxy"], bins=bins, labels=labels, right=False)

    bin_rows = []
    for lab, g in pdf.groupby("dist_bin", observed=False):
        if len(g) == 0:
            continue
        bin_rows.append(
            {
                "dist_bin": str(lab),
                "n": int(len(g)),
                "mae_hub_seconds": float(g["abs_err_hub"].mean()),
                "median_err_hub": float(g["abs_err_hub"].median()),
            }
        )
    bins_df = pd.DataFrame(bin_rows)
    OUT_BINS.parent.mkdir(parents=True, exist_ok=True)
    bins_df.to_csv(OUT_BINS, index=False)
    append_experiment_row(
        "hub_eta_runs",
        {
            "n_pairs": len(pdf),
            "mae_hub_seconds": float(pdf["abs_err_hub"].mean()),
            "attempts": attempts,
            "output": str(OUT_BINS),
        },
        config={
            "workers": 1,
            "batch_size": args.n_pairs,
            "edges_path": "data/graph/edges.parquet",
            "seed": args.seed,
        },
    )
    print(
        {
            "n_pairs": len(pdf),
            "mae_hub_seconds": float(pdf["abs_err_hub"].mean()),
            "note": "last-mile correction rejected (raised MAE); see README",
        },
        flush=True,
    )
    print(bins_df.to_string(index=False), flush=True)


if __name__ == "__main__":
    main()
