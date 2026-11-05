"""Uber-style fine surge: per-node points + H3 hexagons (visualization only).

Within-district texture + mean rescale to district simulated surge.
Writes ``visual_estimate`` (never labelled as surge in the dashboard).
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import h3
import numpy as np
import pandas as pd
import pyproj
from shapely.geometry import Polygon, box, mapping
from shapely.ops import transform

from pipelines.fine_surge import within_district_visual_estimates
from pipelines.surge_io import district_peak_surge

NODE_DISTRICT = Path("data/graph/node_district.parquet")
NODE_HUB = Path("data/graph/node_hub.parquet")
OUT_NODE = Path("data/graph/node_surge.parquet")
OUT_HEX = Path("data/graph/hex_surge.parquet")
OUT_HEX_GEO = Path("data/graph/hex_surge.geojson")
OUT_100_CELLS = Path("data/graph/grid_100m_cells.parquet")
OUT_100_GEO = Path("data/graph/grid_100m_cells.geojson")
OUT_100_SURGE = Path("data/graph/grid_100m_surge.parquet")


def build_100m(
    nd: pd.DataFrame, dist_surge: pd.Series, to_wgs: pyproj.Transformer, cell: float = 100.0
) -> None:
    """Write 100 m grid cells (parquet + GeoJSON) with district-surge visual estimates."""
    nd = nd.copy()
    nd["ix"] = np.floor(nd["easting"] / cell).astype(np.int32)
    nd["iy"] = np.floor(nd["northing"] / cell).astype(np.int32)

    rows, features = [], []
    for (ix, iy), grp in nd.groupby(["ix", "iy"]):
        e0, n0 = ix * cell, iy * cell
        cx, cy = e0 + cell / 2.0, n0 + cell / 2.0
        d2 = (grp["easting"] - cx) ** 2 + (grp["northing"] - cy) ** 2
        rep = grp.loc[d2.idxmin()]
        district = grp["district"].value_counts().index[0]
        lon, lat = to_wgs.transform(cx, cy)
        cell_id = f"{ix}_{iy}"
        rows.append(
            {
                "cell_id": cell_id,
                "lon": float(lon),
                "lat": float(lat),
                "easting": float(cx),
                "northing": float(cy),
                "district": str(district),
                "n_nodes": int(len(grp)),
                "node_id": int(rep["node_id"]),
            }
        )
        poly_hk = box(e0, n0, e0 + cell, n0 + cell)
        poly_wgs = transform(lambda x, y: to_wgs.transform(x, y), poly_hk)
        features.append(
            {
                "type": "Feature",
                "properties": {
                    "cell_id": cell_id,
                    "district": str(district),
                    "n_nodes": int(len(grp)),
                },
                "geometry": mapping(poly_wgs),
            }
        )
    cells = pd.DataFrame(rows)
    vals = within_district_visual_estimates(cells, dist_surge)
    cells["visual_estimate"] = vals
    cells["smoothed_surge"] = vals  # back-compat for old readers
    cells["district_surge"] = cells["district"].map(dist_surge).astype(float)
    cells["layer"] = "visual_estimate_within_district"
    cells.to_parquet(OUT_100_CELLS, index=False)
    cells.to_parquet(OUT_100_SURGE, index=False)
    OUT_100_GEO.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    print(
        f"100m cells={len(cells)} visual[{vals.min():.2f},{vals.max():.2f}] → {OUT_100_SURGE}",
        flush=True,
    )


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_point_hex_surge`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--h3-res", type=int, default=10)
    args = ap.parse_args()
    res = int(args.h3_res)

    nd = pd.read_parquet(NODE_DISTRICT)
    if NODE_HUB.exists():
        nd = nd.merge(pd.read_parquet(NODE_HUB)[["node_id", "hub_id"]], on="node_id", how="left")
    to_hk = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:2326", always_xy=True)
    to_wgs = pyproj.Transformer.from_crs("EPSG:2326", "EPSG:4326", always_xy=True)
    e, n = to_hk.transform(nd["x"].to_numpy(), nd["y"].to_numpy())
    nd = nd.assign(easting=e, northing=n)

    dist_surge, src = district_peak_surge(allow_test_fixture=False)
    print(
        f"district surge [{dist_surge.min():.2f}, {dist_surge.max():.2f}] "
        f"n={len(dist_surge)} src={src}",
        flush=True,
    )

    vals = within_district_visual_estimates(nd, dist_surge)
    hex_ids = [h3.geo_to_h3(float(lat), float(lon), res) for lat, lon in zip(nd["y"], nd["x"])]
    node_out = nd[["node_id", "x", "y", "district"]].copy()
    node_out = node_out.rename(columns={"x": "lon", "y": "lat"})
    node_out["visual_estimate"] = vals
    node_out["smoothed_surge"] = vals
    node_out["district_surge"] = node_out["district"].map(dist_surge).astype(float)
    node_out["h3"] = hex_ids
    node_out["layer"] = "visual_estimate_within_district"
    node_out["source_district_surge"] = src
    if "hub_id" in nd.columns:
        node_out["hub_id"] = nd["hub_id"].to_numpy()
    OUT_NODE.parent.mkdir(parents=True, exist_ok=True)
    node_out.to_parquet(OUT_NODE, index=False)
    print(
        f"node visual_estimate points={len(node_out)} "
        f"[{vals.min():.2f},{vals.max():.2f}] → {OUT_NODE}",
        flush=True,
    )

    hex_rows, features = [], []
    for hid, grp in node_out.groupby("h3"):
        est = float(grp["visual_estimate"].mean())
        district = grp["district"].value_counts().index[0]
        lat, lon = h3.h3_to_geo(hid)
        boundary = h3.h3_to_geo_boundary(hid, geo_json=True)
        poly = Polygon(boundary)
        hex_rows.append(
            {
                "h3": hid,
                "lon": float(lon),
                "lat": float(lat),
                "district": str(district),
                "n_nodes": int(len(grp)),
                "visual_estimate": est,
                "smoothed_surge": est,
                "layer": "visual_estimate_within_district",
            }
        )
        features.append(
            {
                "type": "Feature",
                "properties": {
                    "h3": hid,
                    "district": str(district),
                    "n_nodes": int(len(grp)),
                    "visual_estimate": round(est, 3),
                    "smoothed_surge": round(est, 3),
                },
                "geometry": mapping(poly),
            }
        )
    hex_df = pd.DataFrame(hex_rows)
    hex_df.to_parquet(OUT_HEX, index=False)
    OUT_HEX_GEO.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    print(
        f"H3 res={res} hexes={len(hex_df)} "
        f"visual[{hex_df.visual_estimate.min():.2f},{hex_df.visual_estimate.max():.2f}]",
        flush=True,
    )
    build_100m(nd, dist_surge, to_wgs, cell=100.0)


if __name__ == "__main__":
    main()
