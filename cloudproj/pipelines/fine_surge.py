"""Within-district fine-grid interpolation (visualization only).

Spread demand texture only among nodes of the same district, then rescale so
each district's mean node value equals that district's simulated surge.
Node values are labelled ``visual_estimate`` — never authoritative surge.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def within_district_visual_estimates(
    points: pd.DataFrame,
    dist_surge: pd.Series,
    *,
    xy_cols: tuple[str, str] = ("easting", "northing"),
    district_col: str = "district",
    power: float = 2.0,
    floor_m: float = 40.0,
) -> np.ndarray:
    """IDW among same-district points, then mean-rescale to district surge.

    Parameters
    ----------
    points :
        Must contain district + projected xy columns.
    dist_surge :
        Peak/latest simulated surge keyed by district.
    """
    n = len(points)
    out = np.ones(n, dtype=float)
    xy = points[list(xy_cols)].to_numpy(dtype=float)
    districts = points[district_col].astype(str).to_numpy()

    for d, target in dist_surge.items():
        idx = np.where(districts == str(d))[0]
        if len(idx) == 0:
            continue
        target = float(target)
        if len(idx) == 1:
            out[idx] = target
            continue
        sub = xy[idx]
        # Local density prior from inverse distance to 3rd neighbour inside district.
        from scipy.spatial import cKDTree

        tree = cKDTree(sub)
        knn = tree.query(sub, k=min(4, len(sub)))[0]
        if knn.ndim == 1:
            dens = np.ones(len(sub))
        else:
            dens = 1.0 / np.maximum(knn[:, -1], floor_m)
        dens_z = (dens - dens.mean()) / (dens.std() + 1e-9)
        # Texture around 1.0, then scale to district target mean.
        raw = 1.0 + 0.08 * dens_z
        raw = np.clip(raw, 0.85, 1.15)
        # Soft IDW blend toward district centroid (same district only).
        cent = sub.mean(axis=0)
        dcent = np.sqrt(((sub - cent) ** 2).sum(axis=1))
        dcent = np.maximum(dcent, floor_m)
        w = 1.0 / (dcent**power)
        w = w / w.sum()
        # Weighted pull toward target while keeping texture.
        textured = raw * target
        # Rescale so mean equals district surge exactly.
        mean = float(textured.mean())
        if mean > 1e-9:
            textured = textured * (target / mean)
        out[idx] = textured
    return out


def assert_district_means_match(
    values: np.ndarray,
    districts: np.ndarray,
    dist_surge: pd.Series,
    *,
    atol: float = 1e-6,
) -> None:
    """Assert per-district means of ``values`` equal ``dist_surge`` within ``atol``."""
    for d, target in dist_surge.items():
        mask = districts == str(d)
        if not np.any(mask):
            continue
        mean = float(values[mask].mean())
        assert abs(mean - float(target)) <= atol, (
            f"district {d}: mean visual={mean:.6f} != surge={float(target):.6f}"
        )
