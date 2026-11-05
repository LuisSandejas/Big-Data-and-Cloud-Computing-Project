"""Preset origin/destination pairs snap to their documented origin district."""

from __future__ import annotations

import pytest

from app.geo_snap import NodeIndex
from app.presets import PRESET_ORIGIN_DISTRICT, PRESETS, apply_preset_coords

pytestmark = pytest.mark.needs_data(
    "data/graph/node_district.parquet", "data/graph/node_hub.parquet"
)


@pytest.fixture(scope="module")
def node_index() -> NodeIndex:
    return NodeIndex()


def test_central_quarry_bay_origin_district(node_index: NodeIndex) -> None:
    name = "Central → Quarry Bay"
    coords = apply_preset_coords(name)
    o = node_index.snap(coords["o_lon"], coords["o_lat"])
    assert o.district == PRESET_ORIGIN_DISTRICT[name], (
        f"snapped origin district={o.district!r} snap_m={o.snap_m:.1f} "
        f"coords lon={coords['o_lon']} lat={coords['o_lat']}"
    )
    assert o.snap_m < 300.0, f"snap too far: {o.snap_m:.1f} m"


@pytest.mark.parametrize(("name", "expected"), sorted(PRESET_ORIGIN_DISTRICT.items()))
def test_preset_origin_district(node_index: NodeIndex, name: str, expected: str) -> None:
    o_lon, o_lat, _, _ = PRESETS[name]
    assert node_index.snap(o_lon, o_lat).district == expected
