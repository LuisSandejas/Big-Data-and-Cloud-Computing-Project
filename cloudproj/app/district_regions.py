"""HK district → region ordering for charts (Island / Kowloon / NT)."""

from __future__ import annotations

REGION_ORDER = (
    "Hong Kong Island",
    "Kowloon",
    "New Territories",
)

DISTRICT_REGION: dict[str, str] = {
    "Central and Western": "Hong Kong Island",
    "Wan Chai": "Hong Kong Island",
    "Eastern": "Hong Kong Island",
    "Southern": "Hong Kong Island",
    "Yau Tsim Mong": "Kowloon",
    "Sham Shui Po": "Kowloon",
    "Kowloon City": "Kowloon",
    "Wong Tai Sin": "Kowloon",
    "Kwun Tong": "Kowloon",
    "Kwai Tsing": "New Territories",
    "Tsuen Wan": "New Territories",
    "Tuen Mun": "New Territories",
    "Yuen Long": "New Territories",
    "North": "New Territories",
    "Tai Po": "New Territories",
    "Sha Tin": "New Territories",
    "Sai Kung": "New Territories",
    "Islands": "New Territories",
}


def districts_by_region(districts: list[str]) -> list[str]:
    """Stable region order with alphabetical within region; unknown last."""

    def key(d: str):
        reg = DISTRICT_REGION.get(d, "ZZZ")
        ri = REGION_ORDER.index(reg) if reg in REGION_ORDER else 99
        return (ri, d)

    return sorted(districts, key=key)


def region_separator_indices(ordered: list[str]) -> list[int]:
    """Indices where a new region begins (for visual separators)."""
    out = []
    prev = None
    for i, d in enumerate(ordered):
        reg = DISTRICT_REGION.get(d)
        if reg != prev and i > 0:
            out.append(i)
        prev = reg
    return out
