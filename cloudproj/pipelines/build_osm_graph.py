"""Build drive graph for **all of Hong Kong** and save Parquet.

Pipeline:
  1. Geofabrik ``asia/china/hong-kong-latest.osm.pbf`` (full HKSAR)
  2. Convert PBF → OSM XML via ``osmium`` Python bindings
  3. OSMnx ``graph_from_xml`` → Parquet nodes/edges

Falls back to a full-HK Overpass bbox download if Geofabrik is unavailable.
"""

from __future__ import annotations

import pathlib
import subprocess

import networkx as nx
import osmium
import osmnx as ox

OUT = pathlib.Path("data/graph")
OSM_DIR = pathlib.Path("data/osm")
OSM_PBF = OSM_DIR / "hong-kong-latest.osm.pbf"
OSM_XML = OSM_DIR / "hong-kong-latest.osm"
OSM_XML_OVERPASS = OSM_DIR / "hk_drive_full.osm"

OUT.mkdir(parents=True, exist_ok=True)
OSM_DIR.mkdir(parents=True, exist_ok=True)

# Full HKSAR approx bbox (west, south, east, north) — Overpass fallback only
BBOX = (113.82, 22.15, 114.45, 22.57)
SOUTH, WEST, NORTH, EAST = BBOX[1], BBOX[0], BBOX[3], BBOX[2]
GEOFABRIK = "https://download.geofabrik.de/asia/china/hong-kong-latest.osm.pbf"


class _Copy(osmium.SimpleHandler):
    def __init__(self, writer: osmium.SimpleWriter):
        super().__init__()
        self.writer = writer

    def node(self, n: osmium.osm.Node) -> None:
        self.writer.add_node(n)

    def way(self, w: osmium.osm.Way) -> None:
        self.writer.add_way(w)

    def relation(self, r: osmium.osm.Relation) -> None:
        self.writer.add_relation(r)


def download_pbf() -> pathlib.Path:
    """Download the Geofabrik Hong Kong PBF to ``data/osm/``."""
    print("Downloading Geofabrik Hong Kong PBF →", OSM_PBF, flush=True)
    subprocess.run(
        [
            "curl",
            "-fL",
            "-A",
            "COMP4651-student/1.0",
            "--max-time",
            "600",
            "-o",
            str(OSM_PBF),
            GEOFABRIK,
        ],
        check=True,
    )
    size = OSM_PBF.stat().st_size
    if size < 1_000_000:
        raise RuntimeError(f"PBF too small ({size} bytes)")
    print(f"  PBF size={size / 1e6:.1f} MB", flush=True)
    return OSM_PBF


def pbf_to_xml(pbf: pathlib.Path, xml: pathlib.Path) -> pathlib.Path:
    """Convert the PBF to OSM XML for OSMnx (reuses an existing large XML)."""
    if xml.exists() and xml.stat().st_size > 50_000_000:
        print(f"Reusing existing XML {xml} ({xml.stat().st_size / 1e6:.0f} MB)", flush=True)
        return xml
    print(f"Converting {pbf.name} → {xml.name} …", flush=True)
    writer = osmium.SimpleWriter(str(xml))
    _Copy(writer).apply_file(str(pbf), locations=True)
    writer.close()
    print(f"  wrote {xml} ({xml.stat().st_size / 1e6:.0f} MB)", flush=True)
    return xml


def download_overpass_xml() -> pathlib.Path:
    """Fallback: download full-HK drivable ways from Overpass as OSM XML."""
    query = (
        f"[out:xml][timeout:300];"
        f'(way["highway"~"^(motorway|trunk|primary|secondary|tertiary|'
        f'residential|unclassified|living_street|service)$"]'
        f"({SOUTH},{WEST},{NORTH},{EAST});>;);out body;"
    )
    print("Downloading full-HK OSM via Overpass →", OSM_XML_OVERPASS, flush=True)
    subprocess.run(
        [
            "curl",
            "-fsSL",
            "-A",
            "COMP4651-student/1.0",
            "--max-time",
            "600",
            "-o",
            str(OSM_XML_OVERPASS),
            "--data-urlencode",
            f"data={query}",
            "https://overpass-api.de/api/interpreter",
        ],
        check=True,
    )
    return OSM_XML_OVERPASS


def main() -> None:
    """CLI entry point: ``python -m pipelines.build_osm_graph`` (see module docstring)."""
    xml_path: pathlib.Path | None = None
    try:
        if not OSM_PBF.exists() or OSM_PBF.stat().st_size < 1_000_000:
            download_pbf()
        xml_path = pbf_to_xml(OSM_PBF, OSM_XML)
    except Exception as exc:  # noqa: BLE001
        print("Geofabrik path failed:", exc, flush=True)
        xml_path = download_overpass_xml()

    print("Building drive graph from", xml_path, flush=True)
    # OSMnx retains highway=* ways suitable for driving by default.
    G = ox.graph_from_xml(xml_path, bidirectional=False, simplify=True)

    if not nx.is_weakly_connected(G):
        largest = max(nx.weakly_connected_components(G), key=len)
        print(
            f"Pruning to largest WCC: {len(largest)} / {G.number_of_nodes()} nodes",
            flush=True,
        )
        G = G.subgraph(largest).copy()

    G = ox.add_edge_speeds(G)
    # Impute any remaining null length / speed (rare service links, ferries, etc.).
    for _, _, _, data in G.edges(keys=True, data=True):
        if data.get("length") is None or data["length"] != data["length"]:
            data["length"] = 20.0  # metres fallback
        if data.get("speed_kph") is None or data["speed_kph"] != data["speed_kph"]:
            data["speed_kph"] = 30.0
        data["length"] = float(data["length"])
        data["speed_kph"] = float(data["speed_kph"])
    G = ox.add_edge_travel_times(G)
    nodes, edges = ox.graph_to_gdfs(G)
    print(len(nodes), "nodes", len(edges), "edges", flush=True)
    print(
        f"bbox lon=[{nodes['x'].min():.4f},{nodes['x'].max():.4f}] "
        f"lat=[{nodes['y'].min():.4f},{nodes['y'].max():.4f}]",
        flush=True,
    )

    e = edges.reset_index()[["u", "v", "length", "speed_kph", "travel_time", "highway"]]
    e["highway"] = e["highway"].astype(str)

    # Keep drive-class highways only (Geofabrik dump also has footways/paths).
    DRIVE = {
        "motorway",
        "trunk",
        "primary",
        "secondary",
        "tertiary",
        "unclassified",
        "residential",
        "living_street",
        "service",
        "motorway_link",
        "trunk_link",
        "primary_link",
        "secondary_link",
        "tertiary_link",
        "road",
        "bus_guideway",
    }

    def _is_drive(h: str) -> bool:
        s = str(h).lower()
        return s in DRIVE or any(t in s for t in DRIVE)

    before = len(e)
    e = e[e["highway"].map(_is_drive)].copy()
    used = set(e["u"].astype(int)) | set(e["v"].astype(int))
    n = nodes.reset_index()[["osmid", "x", "y"]]
    n = n[n["osmid"].isin(used)].copy()
    print(f"drive filter: edges {before} → {len(e)}; nodes → {len(n)}", flush=True)

    # Largest connected component on the filtered drive graph.
    Gg = nx.Graph()
    Gg.add_nodes_from(n["osmid"].astype(int))
    Gg.add_edges_from(zip(e["u"].astype(int), e["v"].astype(int)))
    largest = max(nx.connected_components(Gg), key=len)
    n = n[n["osmid"].isin(largest)].copy()
    e = e[e["u"].isin(largest) & e["v"].isin(largest)].copy()
    print(f"drive WCC: {len(n)} nodes, {len(e)} edges", flush=True)

    legacy_e = OUT / "edges_island_kowloon.parquet"
    legacy_n = OUT / "nodes_island_kowloon.parquet"
    if (OUT / "edges.parquet").exists() and not legacy_e.exists():
        (OUT / "edges.parquet").replace(legacy_e)
        (OUT / "nodes.parquet").replace(legacy_n)
        print("backed up prior Island+Kowloon graph → *_island_kowloon.parquet", flush=True)

    e.to_parquet(OUT / "edges.parquet", index=False)
    n.to_parquet(OUT / "nodes.parquet", index=False)
    print(
        "wrote",
        OUT / "edges.parquet",
        "and",
        OUT / "nodes.parquet",
        f"bbox lon=[{n['x'].min():.4f},{n['x'].max():.4f}] "
        f"lat=[{n['y'].min():.4f},{n['y'].max():.4f}]",
        flush=True,
    )


if __name__ == "__main__":
    main()
