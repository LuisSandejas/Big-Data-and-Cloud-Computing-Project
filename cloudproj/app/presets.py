"""Trip presets — lon/lat tuples and helpers for dashboard + tests."""

from __future__ import annotations

# (origin_lon, origin_lat, dest_lon, dest_lat)
PRESETS: dict[str, tuple[float, float, float, float]] = {
    "Central → Quarry Bay": (114.1580, 22.2820, 114.2140, 22.2870),
    "Admiralty → Tsim Sha Tsui": (114.1655, 22.2783, 114.1722, 22.2975),
    "Causeway Bay → Mong Kok": (114.1850, 22.2805, 114.1695, 22.3190),
    "Sham Shui Po → Kwun Tong": (114.1620, 22.3310, 114.2260, 22.3120),
    "Wan Chai → Kowloon City": (114.1730, 22.2780, 114.1880, 22.3280),
}

PRESET_ORIGIN_DISTRICT = {
    "Central → Quarry Bay": "Central and Western",
    "Admiralty → Tsim Sha Tsui": "Central and Western",
    "Causeway Bay → Mong Kok": "Wan Chai",
    "Sham Shui Po → Kwun Tong": "Sham Shui Po",
    "Wan Chai → Kowloon City": "Wan Chai",
}


def apply_preset_coords(name: str) -> dict[str, float]:
    """Return session-state keys for a named preset (resets custom OD)."""
    if name not in PRESETS:
        raise KeyError(name)
    o_lon, o_lat, d_lon, d_lat = PRESETS[name]
    return {
        "o_lon": float(o_lon),
        "o_lat": float(o_lat),
        "d_lon": float(d_lon),
        "d_lat": float(d_lat),
        "od_source": f"preset:{name}",
    }
