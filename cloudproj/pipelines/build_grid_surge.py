"""Downscale district surge onto 250 m grid cells (visualization only).

Method: IDW in EPSG:2326 metres from district centroids, blended with the
cell's home-district surge. Optional weight from *simulated* request density
(n_requests in surge_history), never random texture.

Writes ``data/graph/grid_surge.parquet``. Interpolated values are clipped to
the max district peak so map layers cannot invent surge above simulated peaks.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from pipelines.surge_io import district_peak_surge, request_density_by_district

CELLS = Path("data/graph/grid_cells.parquet")
OUT = Path("data/graph/grid_surge.parquet")


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_grid_surge`` (see module docstring)."""
    cells = pd.read_parquet(CELLS)
    dist_surge, src = district_peak_surge(allow_test_fixture=False)
    print(
        f"district surge peak [{dist_surge.min():.2f}, {dist_surge.max():.2f}] "
        f"n={len(dist_surge)} src={src}",
        flush=True,
    )
    max_peak = float(dist_surge.max())
    req_dens = request_density_by_district(allow_test_fixture=False)

    if {"easting", "northing"}.issubset(cells.columns):
        cents = (
            cells.groupby("district", as_index=False)[["easting", "northing"]]
            .mean()
            .set_index("district")
        )
        pxy = cells[["easting", "northing"]].to_numpy(dtype=float)
        cxy = cents.reindex(dist_surge.index).dropna()
    else:
        cents = (
            cells.groupby("district", as_index=False)[["lon", "lat"]].mean().set_index("district")
        )
        pxy = cells[["lon", "lat"]].to_numpy(dtype=float)
        cxy = cents.reindex(dist_surge.index).dropna()

    districts = [d for d in cxy.index if d in dist_surge.index]
    cxy = cxy.loc[districts]
    sval = dist_surge.loc[districts].to_numpy(dtype=float)
    cxy_arr = cxy.to_numpy(dtype=float)

    d = np.sqrt(((pxy[:, None, :] - cxy_arr[None, :, :]) ** 2).sum(axis=2))
    d = np.maximum(d, 80.0)
    w = 1.0 / (d**2)
    w = w / w.sum(axis=1, keepdims=True)
    idw = w @ sval

    home = cells["district"].map(dist_surge).astype(float)
    global_med = float(dist_surge.median())
    home = home.fillna(global_med).to_numpy()

    if req_dens is not None and len(req_dens):
        rd = cells["district"].map(req_dens).astype(float)
        rd = rd.fillna(float(req_dens.median())).to_numpy()
        dens_z = (rd - rd.mean()) / (rd.std() + 1e-9)
        blend = 0.55 * home + 0.40 * idw + 0.05 * home * (1.0 + 0.08 * dens_z)
        dens_note = "simulated_request_density"
    else:
        # No random texture: home + IDW only.
        blend = 0.55 * home + 0.45 * idw
        dens_note = "none"

    blend = np.clip(np.nan_to_num(blend, nan=global_med), 1.0, max_peak)

    out = cells[["cell_id", "district", "lon", "lat", "n_nodes", "node_id"]].copy()
    out["smoothed_surge"] = blend
    out["district_surge"] = home
    out["layer"] = "interpolated_for_visualization"
    out["source_district_surge"] = src
    out["density_prior"] = dens_note
    OUT.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(OUT, index=False)
    print(
        f"wrote {OUT} cells={len(out)} "
        f"surge[{out['smoothed_surge'].min():.2f}, {out['smoothed_surge'].max():.2f}] "
        f"mean={out['smoothed_surge'].mean():.2f} clipped_to_max={max_peak:.2f}",
        flush=True,
    )


if __name__ == "__main__":
    main()
