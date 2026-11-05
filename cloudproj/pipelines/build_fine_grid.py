"""Build a fine spatial grid over the Island+Kowloon routing nodes.

Default cell size: 250 m in EPSG:2326 (HK 1980 Grid).
Writes:
  data/graph/grid_cells.parquet   — cell_id, ix, iy, lon, lat, district, n_nodes, node_id
  data/graph/node_grid.parquet    — node_id → cell_id
  data/graph/grid_cells.geojson   — polygons for Folium choropleth
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyproj
from shapely.geometry import box, mapping
from shapely.ops import transform

NODE_DISTRICT = Path("data/graph/node_district.parquet")
OUT_CELLS = Path("data/graph/grid_cells.parquet")
OUT_NODE_GRID = Path("data/graph/node_grid.parquet")
OUT_GEOJSON = Path("data/graph/grid_cells.geojson")


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_fine_grid`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--cell-m", type=float, default=250.0, help="Grid cell size in metres")
    args = ap.parse_args()
    cell = float(args.cell_m)

    nd = pd.read_parquet(NODE_DISTRICT)
    to_hk = pyproj.Transformer.from_crs("EPSG:4326", "EPSG:2326", always_xy=True)
    to_wgs = pyproj.Transformer.from_crs("EPSG:2326", "EPSG:4326", always_xy=True)

    e, n = to_hk.transform(nd["x"].to_numpy(), nd["y"].to_numpy())
    nd = nd.assign(easting=e, northing=n)
    nd["ix"] = np.floor(nd["easting"] / cell).astype(np.int32)
    nd["iy"] = np.floor(nd["northing"] / cell).astype(np.int32)
    nd["cell_id"] = nd["ix"].astype(str) + "_" + nd["iy"].astype(str)

    # Representative node = closest to cell centre.
    rows = []
    features = []
    for (ix, iy), grp in nd.groupby(["ix", "iy"]):
        e0, n0 = ix * cell, iy * cell
        cx, cy = e0 + cell / 2.0, n0 + cell / 2.0
        d2 = (grp["easting"] - cx) ** 2 + (grp["northing"] - cy) ** 2
        rep = grp.loc[d2.idxmin()]
        # Majority district in the cell.
        district = grp["district"].value_counts().index[0]
        lon, lat = to_wgs.transform(cx, cy)
        cell_id = f"{ix}_{iy}"
        rows.append(
            {
                "cell_id": cell_id,
                "ix": int(ix),
                "iy": int(iy),
                "lon": float(lon),
                "lat": float(lat),
                "district": str(district),
                "n_nodes": int(len(grp)),
                "node_id": int(rep["node_id"]),
                "easting": float(cx),
                "northing": float(cy),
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
    node_grid = nd[["node_id", "cell_id", "district"]].copy()

    OUT_CELLS.parent.mkdir(parents=True, exist_ok=True)
    cells.to_parquet(OUT_CELLS, index=False)
    node_grid.to_parquet(OUT_NODE_GRID, index=False)
    OUT_GEOJSON.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    print(
        f"cell={cell:.0f}m cells={len(cells)} nodes={len(node_grid)} "
        f"→ {OUT_CELLS}, {OUT_NODE_GRID}, {OUT_GEOJSON}",
        flush=True,
    )
    print(
        f"nodes/cell: median={cells['n_nodes'].median():.0f} "
        f"mean={cells['n_nodes'].mean():.1f} max={cells['n_nodes'].max()}",
        flush=True,
    )


if __name__ == "__main__":
    main()
