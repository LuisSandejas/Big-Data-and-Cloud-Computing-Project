"""Hong Kong taxi colour / zone eligibility (simulated ride-hailing rules).

Urban (red) taxis operate across Island / Kowloon / most NT, but not south
Lantau / Tung Chung Road. New Territories (green) taxis cannot take urban
fares. Lantau (blue) taxis stay on Lantau + Chek Lap Kok.

Current OSM subgraph is Island+Kowloon only, so green/blue are mostly
ineligible today — that is intentional until the NT/Lantau graph lands.
"""

from __future__ import annotations

from typing import Any, Iterable

# District Council names used in district_pop_emp / hubs.
URBAN_DISTRICTS = frozenset(
    {
        "Central and Western",
        "Wan Chai",
        "Eastern",
        "Southern",
        "Yau Tsim Mong",
        "Sham Shui Po",
        "Kowloon City",
        "Wong Tai Sin",
        "Kwun Tong",
    }
)

# NT districts that green taxis may serve (and red may also serve).
NT_DISTRICTS = frozenset(
    {
        "Kwai Tsing",
        "Tsuen Wan",
        "Tuen Mun",
        "Yuen Long",
        "North",
        "Tai Po",
        "Sha Tin",
        "Sai Kung",
        "Islands",  # except Lantau-restricted roads — coarse for now
    }
)

LANTAU_DISTRICTS = frozenset(
    {
        "Islands",  # Lantau + Chek Lap Kok proxy at district grain
    }
)

# Canonical class names in events / config.
CLASS_RED = "red"  # urban
CLASS_GREEN = "green"  # NT
CLASS_BLUE = "blue"  # Lantau

ALL_CLASSES = (CLASS_RED, CLASS_GREEN, CLASS_BLUE)


def normalize_class(taxi_class: str) -> str:
    """Canonical taxi class name (``urban``/``nt``/``lantau`` aliases accepted)."""
    c = (taxi_class or "").strip().lower()
    aliases = {
        "urban": CLASS_RED,
        "red": CLASS_RED,
        "nt": CLASS_GREEN,
        "green": CLASS_GREEN,
        "lantau": CLASS_BLUE,
        "blue": CLASS_BLUE,
    }
    return aliases.get(c, c)


def can_serve(taxi_class: str, origin_district: str, dest_district: str | None = None) -> bool:
    """Return True if this taxi class may accept a trip with the given OD districts."""
    c = normalize_class(taxi_class)
    o = (origin_district or "").strip()
    d = (dest_district or o).strip()

    if c == CLASS_RED:
        # Urban taxis: block pure south-Lantau style trips when Islands is both ends.
        # Coarse rule until road-level Tung Chung / south Lantau flags exist.
        if o in LANTAU_DISTRICTS and d in LANTAU_DISTRICTS:
            return False
        return True

    if c == CLASS_GREEN:
        # NT taxis: cannot serve urban areas (either end).
        if o in URBAN_DISTRICTS or d in URBAN_DISTRICTS:
            return False
        return o in NT_DISTRICTS and d in NT_DISTRICTS

    if c == CLASS_BLUE:
        return o in LANTAU_DISTRICTS and d in LANTAU_DISTRICTS

    return False


def eligible_drivers(
    drivers: Iterable[Any], origin_district: str, dest_district: str | None = None
) -> list[Any]:
    """Filter an iterable of driver-like objects (``.taxi_class``) by zone rules."""
    return [
        drv
        for drv in drivers
        if can_serve(getattr(drv, "taxi_class", CLASS_RED), origin_district, dest_district)
    ]
