"""Gazetteer fuzzy search + optional Nominatim (rate-limited, cached)."""

from __future__ import annotations

import json
import re
import time
import unicodedata
from pathlib import Path

import pandas as pd
from rapidfuzz import fuzz, process

GAZETTEER = Path("data/graph/gazetteer.parquet")
NOMINATIM_CACHE = Path("data/graph/nominatim_cache.json")
USER_AGENT = "COMP4651-HK-Mobility-Intelligence/1.0 (university course project)"

_HK_BBOX = (113.8, 22.15, 114.5, 22.6)  # lon_min, lat_min, lon_max, lat_max
_last_nominatim = 0.0
_ENGLISH_STOP_WORDS = {"and", "at", "for", "hong", "in", "kong", "of", "the"}


def load_gazetteer() -> pd.DataFrame:
    """Local OSM gazetteer, or an empty frame if it has not been built."""
    if not GAZETTEER.exists():
        return pd.DataFrame()
    return pd.read_parquet(GAZETTEER)


def _normalise_search_text(value: object) -> str:
    """Retain CJK text but remove weak English tokens from fuzzy matching."""
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    tokens = re.findall(r"[^\W_]+", text, flags=re.UNICODE)
    return " ".join(t for t in tokens if t not in _ENGLISH_STOP_WORDS)


def fuzzy_search(q: str, gaz: pd.DataFrame, *, limit: int = 12) -> list[dict]:
    """Rank gazetteer rows against query ``q`` (English or Chinese names).

    Returns up to ``limit`` result dicts; empty for queries under 2 characters.
    """
    q = (q or "").strip()
    if len(q) < 2 or gaz.empty:
        return []
    english_query = bool(re.search(r"[a-zA-Z]", q))
    preferred = "name_en" if english_query else "name_zh"
    names = (
        gaz[preferred].where(gaz[preferred].notna(), gaz["name"])
        if preferred in gaz.columns and "name" in gaz.columns
        else gaz["display_name"]
    )
    choices = {
        int(idx): normalised
        for idx, name in names.items()
        if (normalised := _normalise_search_text(name))
    }
    hits = process.extract(
        _normalise_search_text(q),
        choices,
        # WRatio can rank an unrelated result highly based on weak shared words.
        # Token-sort matching rewards coverage of the complete place name.
        scorer=fuzz.token_sort_ratio,
        limit=limit,
        score_cutoff=40,
    )
    out = []
    for _, score, idx in hits:
        r = gaz.iloc[int(idx)]
        out.append(
            {
                "label": f"{r.display_name} ({r.type})",
                "display_name": str(r.display_name),
                "lat": float(r.lat),
                "lon": float(r.lon),
                "type": str(r.type),
                "score": float(score),
                "source": "gazetteer",
            }
        )
    return out


def _load_cache() -> dict:
    if NOMINATIM_CACHE.exists():
        return json.loads(NOMINATIM_CACHE.read_text())
    return {}


def _save_cache(cache: dict) -> None:
    NOMINATIM_CACHE.parent.mkdir(parents=True, exist_ok=True)
    NOMINATIM_CACHE.write_text(json.dumps(cache, ensure_ascii=False, indent=2))


def nominatim_search(q: str, *, limit: int = 5) -> list[dict]:
    """One-shot Nominatim search (max 1 req/s). Not for typeahead."""
    global _last_nominatim
    q = (q or "").strip()
    if len(q) < 3:
        return []
    cache = _load_cache()
    key = q.lower()
    if key in cache:
        return cache[key]

    elapsed = time.time() - _last_nominatim
    if elapsed < 1.0:
        time.sleep(1.0 - elapsed)
    import requests

    r = requests.get(
        "https://nominatim.openstreetmap.org/search",
        params={
            "q": q,
            "format": "json",
            "limit": limit,
            "countrycodes": "hk",
            "viewbox": f"{_HK_BBOX[0]},{_HK_BBOX[3]},{_HK_BBOX[2]},{_HK_BBOX[1]}",
            "bounded": 1,
        },
        headers={"User-Agent": USER_AGENT},
        timeout=20,
    )
    _last_nominatim = time.time()
    r.raise_for_status()
    rows = []
    for item in r.json():
        rows.append(
            {
                "label": f"{item.get('display_name')} (nominatim)",
                "display_name": item.get("display_name"),
                "lat": float(item["lat"]),
                "lon": float(item["lon"]),
                "type": item.get("type") or "nominatim",
                "score": 100.0,
                "source": "nominatim",
            }
        )
    cache[key] = rows
    _save_cache(cache)
    return rows


def in_hk(lon: float, lat: float) -> bool:
    """True if ``(lon, lat)`` lies inside the Hong Kong bounding box."""
    return _HK_BBOX[0] <= lon <= _HK_BBOX[2] and _HK_BBOX[1] <= lat <= _HK_BBOX[3]
