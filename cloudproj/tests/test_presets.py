"""Preset OD snaps to the documented origin district."""

from __future__ import annotations

from app.geo_snap import NodeIndex
from app.presets import PRESET_ORIGIN_DISTRICT, PRESETS, apply_preset_coords


def test_central_quarry_bay_origin_district() -> None:
    name = "Central → Quarry Bay"
    coords = apply_preset_coords(name)
    idx = NodeIndex()
    o = idx.snap(coords["o_lon"], coords["o_lat"])
    expected = PRESET_ORIGIN_DISTRICT[name]
    assert o.district == expected, (
        f"{name}: snapped origin district={o.district!r} snap_m={o.snap_m:.1f} "
        f"(expected {expected!r}). coords lon={coords['o_lon']} lat={coords['o_lat']}"
    )
    assert o.snap_m < 300.0, f"snap too far: {o.snap_m:.1f} m"
    print(f"OK {name} → {o.district} snap={o.snap_m:.1f}m")


def test_all_preset_origins() -> None:
    idx = NodeIndex()
    for name, expected in PRESET_ORIGIN_DISTRICT.items():
        o_lon, o_lat, _, _ = PRESETS[name]
        o = idx.snap(o_lon, o_lat)
        assert o.district == expected, f"{name}: got {o.district}, want {expected}"
        print(f"OK {name} → {o.district}")


if __name__ == "__main__":
    test_central_quarry_bay_origin_district()
    test_all_preset_origins()
    print("ALL PASS")
