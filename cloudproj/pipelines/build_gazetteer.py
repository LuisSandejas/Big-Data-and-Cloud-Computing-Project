"""Build ``data/graph/gazetteer.parquet`` from OSM names for typeahead search.

Sources from ``data/osm/hong-kong-latest.osm.pbf``:
  name / name:en / name:zh, amenity, shop, railway=station|halt|subway_entrance,
  addr:street + addr:housenumber. Stores lat, lon, type, display_name.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import osmium
import pandas as pd

PBF = Path("data/osm/hong-kong-latest.osm.pbf")
OUT = Path("data/graph/gazetteer.parquet")

INTERESTING_AMENITY = {
    "restaurant",
    "cafe",
    "fast_food",
    "bank",
    "hospital",
    "clinic",
    "school",
    "university",
    "library",
    "theatre",
    "cinema",
    "marketplace",
    "place_of_worship",
    "police",
    "fire_station",
    "townhall",
    "community_centre",
    "parking",
}
INTERESTING_SHOP = {
    "supermarket",
    "mall",
    "convenience",
    "department_store",
    "bakery",
}
RAIL = {"station", "halt", "subway_entrance", "tram_stop"}


class GazetteerHandler(osmium.SimpleHandler):
    def __init__(self) -> None:
        super().__init__()
        self.rows: list[dict] = []

    def _add(self, tags: dict, lon: float, lat: float) -> None:
        name = (tags.get("name") or "").strip()
        name_en = (tags.get("name:en") or "").strip()
        name_zh = (tags.get("name:zh") or tags.get("name:zh-Hant") or "").strip()
        street = (tags.get("addr:street") or "").strip()
        housenumber = (tags.get("addr:housenumber") or "").strip()
        amenity = (tags.get("amenity") or "").strip()
        shop = (tags.get("shop") or "").strip()
        railway = (tags.get("railway") or "").strip()
        public_transport = (tags.get("public_transport") or "").strip()

        keep = False
        typ = "place"
        if railway in RAIL or public_transport == "station":
            keep, typ = True, f"rail:{railway or public_transport}"
        elif amenity in INTERESTING_AMENITY:
            keep, typ = True, f"amenity:{amenity}"
        elif shop in INTERESTING_SHOP:
            keep, typ = True, f"shop:{shop}"
        elif name or name_en or name_zh:
            # Named nodes/ways (roads, POIs)
            if tags.get("highway") and (name or name_en):
                keep, typ = True, f"highway:{tags.get('highway')}"
            elif street and housenumber:
                keep, typ = True, "address"
            elif name or name_en or name_zh:
                # Only keep if has a useful name and some classifying tag
                if amenity or shop or tags.get("tourism") or tags.get("office"):
                    keep, typ = True, "poi"
                    if tags.get("tourism"):
                        typ = f"tourism:{tags.get('tourism')}"

        if street and housenumber:
            keep = True
            if typ == "place":
                typ = "address"

        if not keep:
            return
        if not (name or name_en or name_zh or (street and housenumber)):
            return

        parts = []
        if name_en:
            parts.append(name_en)
        elif name:
            parts.append(name)
        if name_zh and name_zh not in parts:
            parts.append(name_zh)
        if street and housenumber:
            parts.append(f"{housenumber} {street}")
        display = " / ".join(parts) if parts else (name or name_en or name_zh)

        self.rows.append(
            {
                "name": name or None,
                "name_en": name_en or None,
                "name_zh": name_zh or None,
                "street": street or None,
                "housenumber": housenumber or None,
                "display_name": display,
                "lat": float(lat),
                "lon": float(lon),
                "type": typ,
                "amenity": amenity or None,
                "shop": shop or None,
                "railway": railway or None,
            }
        )

    def node(self, n: osmium.osm.Node) -> None:
        """Index a node if its tags describe a named place."""
        if not n.location.valid():
            return
        self._add(dict(n.tags), n.location.lon, n.location.lat)

    def way(self, w: osmium.osm.Way) -> None:
        """Ways are skipped: nodes cover the POIs and stations."""
        # Ways without geometry in SimpleHandler unless locations available —
        # skip ways; nodes cover POIs/stations. Named highways often as ways;
        # use nodes with highway tag rarely. Optional: area centroids later.
        return


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_gazetteer`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--pbf", type=Path, default=PBF)
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    if not args.pbf.exists():
        raise SystemExit(f"missing OSM PBF: {args.pbf}")

    h = GazetteerHandler()
    print(f"Scanning {args.pbf} …", flush=True)
    h.apply_file(str(args.pbf), locations=True, idx="flex_mem")
    df = pd.DataFrame(h.rows)
    if df.empty:
        raise SystemExit("no gazetteer rows extracted")
    # Dedup near-identical display names at same rounded coord.
    df["lat_r"] = df["lat"].round(5)
    df["lon_r"] = df["lon"].round(5)
    df = df.drop_duplicates(subset=["display_name", "lat_r", "lon_r"], keep="first")
    df = df.drop(columns=["lat_r", "lon_r"]).reset_index(drop=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(args.out, index=False)
    print(
        f"wrote {args.out} rows={len(df)} types={df['type'].value_counts().head(10).to_dict()}",
        flush=True,
    )


if __name__ == "__main__":
    main()
