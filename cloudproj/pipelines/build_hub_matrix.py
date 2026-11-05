"""District assignment, k-means hubs, batch BF hub matrix, accuracy check.

Requires: data/static/census_dcd/dcd_layer0.geojson (18 DCD polygons),
TPEDM CSVs under data/static/tpedm/, OSM graph under data/graph/.
"""

from __future__ import annotations

import csv
import pathlib
import random
import time

import geopandas as gpd
import networkx as nx
import numpy as np
import pandas as pd
from scipy.cluster.vq import kmeans2
from shapely.geometry import Point

from pipelines.bf_spark import (
    bellman_ford_batch,
    configure_bf_v2_spark,
    edges_from_parquet,
)

EDGES_PATH = "data/graph/edges.parquet"
NODES_PATH = "data/graph/nodes.parquet"
DCD_GEOJSON = "data/static/census_dcd/dcd_layer0.geojson"
TPEDM_CSV = (
    "data/static/tpedm/2021-based_TPEDM_CSV/2021-based TPEDM_CSV/2021-based TPEDM (Data)_CSV.csv"
)
CENSUS_CSV = "data/static/census_dcd/DC_21C/DC_21C.CSV"

OUT_NODE_DISTRICT = pathlib.Path("data/graph/node_district.parquet")
OUT_HUBS = pathlib.Path("data/graph/hubs.parquet")
OUT_NODE_HUB = pathlib.Path("data/graph/node_hub.parquet")
OUT_HUB_MATRIX = pathlib.Path("data/graph/hub_matrix.parquet")
OUT_ACC = pathlib.Path("results/hub_matrix_accuracy.csv")

RNG = random.Random(4651)
MAX_HUBS_PER_DISTRICT = 3


def print_downloaded_columns() -> None:
    """Print the shape and columns of the census and TPEDM inputs."""
    print("=== Inspect columns (downloaded static files) ===", flush=True)
    census = pd.read_csv(CENSUS_CSV)
    print(f"DC_21C.CSV shape={census.shape}")
    print(f"DC_21C.CSV columns ({len(census.columns)}): {list(census.columns)[:12]} ...")
    # English header is row 0 in this file; show district name fields used conceptually.
    print(
        "  key name fields: 區議會分區 / 區議會分區（英文名稱) / 區議會分區（中文名稱) / 總人口",
        flush=True,
    )

    tpedm = pd.read_csv(TPEDM_CSV, encoding="big5")
    print(f"TPEDM CSV shape={tpedm.shape}")
    print(f"TPEDM CSV columns: {list(tpedm.columns)}", flush=True)
    print(tpedm.head(3).to_string(), flush=True)

    gdf = gpd.read_file(DCD_GEOJSON)
    print(f"DCD GeoJSON CRS={gdf.crs} features={len(gdf)}")
    print(
        f"DCD GeoJSON property columns (sample): "
        f"{['dc', 'dc_eng', 'dc_chi', 't_pop', 't_wp', 'geometry']}",
        flush=True,
    )
    print(gdf[["dc", "dc_eng", "dc_chi", "t_pop"]].to_string(index=False), flush=True)


def load_nx_graph(node_ids: set[int] | None = None) -> nx.DiGraph:
    """Static-weight digraph, optionally restricted to ``node_ids``."""
    edges = pd.read_parquet(EDGES_PATH)
    G = nx.DiGraph()
    for row in edges.itertuples(index=False):
        u, v, w = int(row.u), int(row.v), float(row.travel_time)
        if node_ids is not None and (u not in node_ids or v not in node_ids):
            continue
        if G.has_edge(u, v):
            G[u][v]["travel_time"] = min(G[u][v]["travel_time"], w)
        else:
            G.add_edge(u, v, travel_time=w)
    return G


def assign_districts() -> tuple[pd.DataFrame, gpd.GeoDataFrame, set[int]]:
    """Assign graph nodes to DCD districts and keep the largest strongly connected component.

    Returns ``(node_district, districts_gdf, scc_node_ids)`` and writes node_district.parquet.
    """
    nodes = pd.read_parquet(NODES_PATH)
    districts = gpd.read_file(DCD_GEOJSON)[["dc", "dc_eng", "dc_chi", "geometry"]].copy()
    if districts.crs is None:
        districts = districts.set_crs(4326)
    else:
        districts = districts.to_crs(4326)

    gdf_nodes = gpd.GeoDataFrame(
        nodes,
        geometry=[Point(xy) for xy in zip(nodes["x"], nodes["y"])],
        crs="EPSG:4326",
    )
    joined = gpd.sjoin(gdf_nodes, districts, how="inner", predicate="within").drop(
        columns=["index_right"], errors="ignore"
    )
    # One district per node (should already be unique; if overlap, keep first).
    joined = joined.drop_duplicates(subset=["osmid"], keep="first")

    outside = len(nodes) - len(joined)
    print(
        f"Point-in-polygon: kept {len(joined)} / {len(nodes)} nodes "
        f"(dropped {outside} outside all districts)",
        flush=True,
    )

    # Largest strongly connected component on the subgraph of kept nodes.
    keep_ids = set(int(x) for x in joined["osmid"])
    G = load_nx_graph(keep_ids)
    sccs = list(nx.strongly_connected_components(G))
    largest = max(sccs, key=len)
    print(
        f"SCC: {len(sccs)} components; largest size={len(largest)} "
        f"(of {G.number_of_nodes()} district-assigned nodes in graph)",
        flush=True,
    )
    joined = joined[joined["osmid"].isin(largest)].copy()
    joined["district"] = joined["dc_eng"].astype(str)
    joined["district_code"] = joined["dc"].astype(str)

    counts = (
        joined.groupby("district", as_index=False)
        .size()
        .rename(columns={"size": "n_nodes"})
        .sort_values("n_nodes", ascending=False)
    )
    print("Nodes per district (after SCC filter):", flush=True)
    print(counts.to_string(index=False), flush=True)

    out = joined[["osmid", "x", "y", "district", "district_code", "dc_chi"]].rename(
        columns={"osmid": "node_id"}
    )
    OUT_NODE_DISTRICT.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(OUT_NODE_DISTRICT, index=False)
    print(f"Wrote {OUT_NODE_DISTRICT} rows={len(out)}", flush=True)
    return out, districts, set(int(x) for x in out["node_id"])


def choose_hubs(node_district: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Pick up to ``MAX_HUBS_PER_DISTRICT`` k-means hubs per district.

    Returns ``(hubs, node_hub)`` and writes hubs.parquet and node_hub.parquet.
    """
    hub_rows = []
    assign_rows = []
    hub_id = 0
    for district, grp in node_district.groupby("district"):
        coords = grp[["x", "y"]].to_numpy(dtype=float)
        node_ids = grp["node_id"].to_numpy()
        n = len(grp)
        k = min(MAX_HUBS_PER_DISTRICT, n)
        if k <= 0:
            continue
        if k == 1:
            # Single hub: district centroid's nearest node.
            centre = coords.mean(axis=0)
            d2 = ((coords - centre) ** 2).sum(axis=1)
            idx = int(np.argmin(d2))
            labels = np.zeros(n, dtype=int)
            centres = centre.reshape(1, 2)
            nearest = [idx]
        else:
            # k-means; minit='points' avoids empty clusters more often.
            try:
                centres, labels = kmeans2(coords, k, minit="points", seed=4651)
            except Exception:
                centres, labels = kmeans2(coords, k, minit="random", seed=4651)
            # Map each cluster centre to nearest member node.
            nearest = []
            for c in range(k):
                members = np.where(labels == c)[0]
                if len(members) == 0:
                    # Reassign empty cluster: pick globally nearest unused node.
                    d2 = ((coords - centres[c]) ** 2).sum(axis=1)
                    nearest.append(int(np.argmin(d2)))
                else:
                    d2 = ((coords[members] - centres[c]) ** 2).sum(axis=1)
                    nearest.append(int(members[int(np.argmin(d2))]))

        cluster_to_hub = {}
        for c, ni in enumerate(nearest):
            hid = hub_id
            hub_id += 1
            cluster_to_hub[c] = hid
            hub_rows.append(
                {
                    "hub_id": hid,
                    "node_id": int(node_ids[ni]),
                    "district": district,
                    "cluster": c,
                }
            )
        # Assign every node to its cluster's hub (empty labels → nearest hub node).
        for i, lab in enumerate(labels):
            lab = int(lab)
            if lab not in cluster_to_hub:
                # rare: map to nearest hub node among this district's hubs
                # Use the hub of the nearest cluster centre node.
                d2 = ((coords[i] - coords[nearest]) ** 2).sum(axis=1)
                lab = int(np.argmin(d2))
            assign_rows.append(
                {
                    "node_id": int(node_ids[i]),
                    "district": district,
                    "hub_id": cluster_to_hub[lab],
                    "hub_node_id": int(node_ids[nearest[lab]]),
                }
            )

    hubs = pd.DataFrame(hub_rows)
    node_hub = pd.DataFrame(assign_rows)
    hubs.to_parquet(OUT_HUBS, index=False)
    node_hub.to_parquet(OUT_NODE_HUB, index=False)
    print(
        f"Wrote {OUT_HUBS} hubs={len(hubs)}; {OUT_NODE_HUB} rows={len(node_hub)}",
        flush=True,
    )
    print(
        "Hubs per district:\n"
        + hubs.groupby("district").size().sort_values(ascending=False).to_string(),
        flush=True,
    )
    return hubs, node_hub


def run_hub_matrix_nx(hubs: pd.DataFrame, scc_nodes: set[int]) -> tuple[pd.DataFrame, dict]:
    """Fast local hub×hub matrix via NetworkX Dijkstra (reliable on laptop).

    Spark BF is still the course demo path (``run_hub_matrix_spark``); on the
    full-HK graph (~100k nodes × 54 hubs) local Spark often dies mid-lineage.
    """
    print(
        f"Running NetworkX Dijkstra hub matrix from {len(hubs)} hubs on {len(scc_nodes)} nodes…",
        flush=True,
    )
    G = load_nx_graph(scc_nodes)
    hub_rows = list(hubs.itertuples(index=False))
    hub_nodes = {int(r.hub_id): int(r.node_id) for r in hub_rows}
    t0 = time.perf_counter()
    rows = []
    for i, r in enumerate(hub_rows):
        src_hub = int(r.hub_id)
        src_node = int(r.node_id)
        if src_node not in G:
            print(f"  skip missing hub node {src_node}", flush=True)
            continue
        dist = nx.single_source_dijkstra_path_length(G, src_node, weight="travel_time")
        for dst_hub, dst_node in hub_nodes.items():
            d = dist.get(dst_node)
            if d is None:
                continue
            rows.append({"src_hub": src_hub, "dst_hub": int(dst_hub), "seconds": float(d)})
        if (i + 1) % 6 == 0 or (i + 1) == len(hub_rows):
            print(f"  hubs done {i + 1}/{len(hub_rows)}", flush=True)
    pdf = pd.DataFrame(rows)
    wall = time.perf_counter() - t0
    stats_out = {
        "rounds": 0,
        "total_seconds": wall,
        "wall_seconds": wall,
        "n_hubs": len(hubs),
        "matrix_rows": len(pdf),
        "engine": "networkx_dijkstra",
    }
    pdf.to_parquet(OUT_HUB_MATRIX, index=False)
    print(
        f"Hub NX done: wall_s={wall:.3f} matrix_rows={len(pdf)} → {OUT_HUB_MATRIX}",
        flush=True,
    )
    return pdf, stats_out


def run_hub_matrix_spark(hubs: pd.DataFrame, scc_nodes: set[int]) -> tuple[pd.DataFrame, dict]:
    """Hub x hub travel times with Spark frontier_v2 batch BF."""
    sources = [int(x) for x in hubs["node_id"].tolist()]
    # Fresh Spark session.
    spark = configure_bf_v2_spark(
        master="local[4]",
        app_name="hub-matrix",
        checkpoint_dir="/tmp/ckpt-hub-matrix",
        shuffle_partitions=4,
        driver_memory="12g",
    )
    try:
        edges = edges_from_parquet(spark, EDGES_PATH).cache()
        edges.count()
        print(
            f"Running batch BF frontier_v2 from {len(sources)} hubs...",
            flush=True,
        )
        t0 = time.perf_counter()
        dist_df, stats = bellman_ford_batch(
            spark, edges, sources, mode="frontier_v2", converge_every=5
        )
        # Restrict to hub destinations.
        hub_dest = spark.createDataFrame(
            [(int(r.node_id), int(r.hub_id)) for r in hubs.itertuples(index=False)],
            ["v", "dst_hub"],
        )
        hub_src = spark.createDataFrame(
            [(int(r.node_id), int(r.hub_id)) for r in hubs.itertuples(index=False)],
            ["src_id", "src_hub"],
        )
        matrix = (
            dist_df.join(hub_src, "src_id", "inner")
            .join(hub_dest, "v", "inner")
            .select(
                "src_hub",
                "dst_hub",
                dist_df["d"].alias("seconds"),
            )
        )
        pdf = matrix.toPandas()
        wall = time.perf_counter() - t0
        stats_out = {
            "rounds": int(stats["rounds"]),
            "total_seconds": float(stats["total_seconds"]),
            "wall_seconds": wall,
            "n_hubs": len(sources),
            "matrix_rows": len(pdf),
            "engine": "spark_bf_frontier_v2",
        }
        print(
            f"Hub BF done: rounds={stats_out['rounds']} "
            f"algo_s={stats_out['total_seconds']:.3f} "
            f"wall_s={wall:.3f} matrix_rows={len(pdf)}",
            flush=True,
        )
        pdf.to_parquet(OUT_HUB_MATRIX, index=False)
        print(f"Wrote {OUT_HUB_MATRIX}", flush=True)
        return pdf, stats_out
    finally:
        spark.stop()


def run_hub_matrix(
    hubs: pd.DataFrame, scc_nodes: set[int], *, engine: str = "nx"
) -> tuple[pd.DataFrame, dict]:
    """Hub x hub travel times with the chosen engine (``nx`` or ``spark``)."""
    if engine == "spark":
        return run_hub_matrix_spark(hubs, scc_nodes)
    return run_hub_matrix_nx(hubs, scc_nodes)


def accuracy_check(
    hubs: pd.DataFrame,
    node_hub: pd.DataFrame,
    hub_matrix: pd.DataFrame,
    scc_nodes: set[int],
) -> dict:
    """Hub-approximation error vs exact Dijkstra on sampled node pairs."""
    G = load_nx_graph(scc_nodes)
    node_to_hub = dict(zip(node_hub["node_id"].astype(int), node_hub["hub_id"].astype(int)))
    # Matrix lookup
    mat = {
        (int(r.src_hub), int(r.dst_hub)): float(r.seconds)
        for r in hub_matrix.itertuples(index=False)
    }

    nodes = list(scc_nodes)
    pairs: list[tuple[int, int]] = []
    attempts = 0
    while len(pairs) < 200 and attempts < 5000:
        attempts += 1
        a, b = RNG.sample(nodes, 2)
        if a not in node_to_hub or b not in node_to_hub:
            continue
        if not nx.has_path(G, a, b):
            continue
        ha, hb = node_to_hub[a], node_to_hub[b]
        if (ha, hb) not in mat:
            continue
        pairs.append((a, b))

    rows = []
    abs_err = []
    pct_err = []
    for a, b in pairs:
        exact = nx.shortest_path_length(G, a, b, weight="travel_time")
        approx = mat[(node_to_hub[a], node_to_hub[b])]
        err = abs(approx - exact)
        abs_err.append(err)
        pct = (err / exact * 100.0) if exact > 1e-9 else 0.0
        pct_err.append(pct)
        rows.append(
            {
                "src": a,
                "dst": b,
                "hub_src": node_to_hub[a],
                "hub_dst": node_to_hub[b],
                "exact_seconds": exact,
                "approx_seconds": approx,
                "abs_error_seconds": err,
                "abs_error_pct": pct,
            }
        )

    OUT_ACC.parent.mkdir(parents=True, exist_ok=True)
    with OUT_ACC.open("w", newline="") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "src",
                "dst",
                "hub_src",
                "hub_dst",
                "exact_seconds",
                "approx_seconds",
                "abs_error_seconds",
                "abs_error_pct",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)

    summary = {
        "n_pairs": len(rows),
        "mae_seconds": float(np.mean(abs_err)) if abs_err else float("nan"),
        "mae_pct": float(np.mean(pct_err)) if pct_err else float("nan"),
        "median_abs_seconds": float(np.median(abs_err)) if abs_err else float("nan"),
        "median_abs_pct": float(np.median(pct_err)) if pct_err else float("nan"),
    }
    print(
        f"Accuracy: pairs={summary['n_pairs']} "
        f"MAE={summary['mae_seconds']:.3f}s ({summary['mae_pct']:.2f}%) "
        f"median_abs={summary['median_abs_seconds']:.3f}s "
        f"({summary['median_abs_pct']:.2f}%)",
        flush=True,
    )
    print(f"Wrote {OUT_ACC}", flush=True)
    return summary


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_hub_matrix`` (see module docstring)."""
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--engine",
        choices=("nx", "spark"),
        default="nx",
        help="nx=NetworkX Dijkstra (default, reliable); spark=course BF demo",
    )
    ap.add_argument(
        "--skip-assign",
        action="store_true",
        help="Reuse existing node_district/hubs parquet",
    )
    args = ap.parse_args()

    print_downloaded_columns()
    if args.skip_assign and OUT_HUBS.exists() and OUT_NODE_DISTRICT.exists():
        node_district = pd.read_parquet(OUT_NODE_DISTRICT)
        hubs = pd.read_parquet(OUT_HUBS)
        node_hub = pd.read_parquet(OUT_NODE_HUB)
        scc_nodes = set(int(x) for x in node_district["node_id"])
        print(
            f"Reusing hubs={len(hubs)} nodes={len(scc_nodes)}",
            flush=True,
        )
    else:
        node_district, _districts, scc_nodes = assign_districts()
        hubs, node_hub = choose_hubs(node_district)

    # Surprises worth logging.
    all_dcd = gpd.read_file(DCD_GEOJSON)["dc_eng"].astype(str).tolist()
    present = set(node_district["district"])
    missing = [d for d in all_dcd if d not in present]
    if missing:
        print(
            f"SURPRISE: districts with zero nodes after SCC filter: {missing}",
            flush=True,
        )
    tiny = node_district.groupby("district").size().loc[lambda s: s < 50]
    if len(tiny):
        print(
            f"SURPRISE: districts with <50 graph nodes: {tiny.to_dict()}",
            flush=True,
        )

    hub_matrix, bf_stats = run_hub_matrix(hubs, scc_nodes, engine=args.engine)
    acc = accuracy_check(hubs, node_hub, hub_matrix, scc_nodes)

    print("\n========== HUB MATRIX SUMMARY ==========")
    print(f"SCC nodes: {len(scc_nodes)}")
    print(f"Hubs: {len(hubs)}")
    print(f"engine={bf_stats.get('engine', args.engine)}")
    print(
        f"BF rounds={bf_stats['rounds']} wall_s={bf_stats['wall_seconds']:.3f} "
        f"algo_s={bf_stats['total_seconds']:.3f}"
    )
    print(
        f"Accuracy MAE={acc['mae_seconds']:.3f}s ({acc['mae_pct']:.2f}%) on {acc['n_pairs']} pairs"
    )
    print("========================================\n")


if __name__ == "__main__":
    main()
