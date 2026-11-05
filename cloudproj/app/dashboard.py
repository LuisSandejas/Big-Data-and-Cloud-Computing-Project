"""HK Mobility Intelligence — Streamlit + Folium + ECharts dashboard.

All plots read from ``results/`` (and graph artefacts). No fabricated metrics.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pandas as pd
import streamlit as st

from app.dashboard_system import (
    render_data_assumptions_tab,
    render_experiments_tab,
    render_system_tab,
)
from app.dashboard_viz import (
    chart_demand_surge_over_time,
    chart_district_heatmap,
    chart_eta_boxplots,
    chart_sensitivity_heatmap,
    chart_supply_vs_demand,
)
from app.geo_snap import NodeIndex, load_route_graph, nodes_xy_map, shortest_path_coords
from app.location_search import fuzzy_search, in_hk, load_gazetteer, nominatim_search
from app.presets import PRESETS, apply_preset_coords
from app.speed_snapshots import choose_edges_for_clock, freeflow_edges_path
from app.tdas_eta import TDASEta, fetch_tdas_eta

if TYPE_CHECKING:
    import networkx as nx

ROOT = Path(__file__).resolve().parents[1]
GEOJSON = ROOT / "data/static/census_dcd/dcd_layer0.geojson"
GRID_100_GEO = ROOT / "data/graph/grid_100m_cells.geojson"
GRID_100_SURGE = ROOT / "data/graph/grid_100m_surge.parquet"
NODE_SURGE = ROOT / "data/graph/node_surge.parquet"
HUBS = ROOT / "data/graph/hubs.parquet"
NODES = ROOT / "data/graph/nodes.parquet"
MATRIX = ROOT / "data/graph/hub_matrix.parquet"
SURGE_HISTORY = ROOT / "results/surge_history.parquet"
JTI_CSV = ROOT / "results/jti_eta_comparison.csv"
PEAKS_CSV = ROOT / "results/surge_district_peaks.csv"
HUB_APPROX = ROOT / "results/hub_approx_error.csv"
NODE_DISTRICT = ROOT / "data/graph/node_district.parquet"
META_JSON = ROOT / "results/surge_history.meta.json"
REFRESH_LOG = ROOT / "results/hub_matrix_refresh_log.csv"
SENSITIVITY = ROOT / "results/surge_sensitivity.csv"
HUB_ETA_BINS = ROOT / "results/hub_eta_distance_bins.csv"
CALIB_BEST = ROOT / "results/surge_calibration_best.json"

URBAN_BOUNDS = [[22.24, 114.12], [22.36, 114.28]]
HK_BOUNDS = [[22.15, 113.82], [22.57, 114.45]]
HK_TZ = timezone(timedelta(hours=8))
SNAP_WARN_M = 300.0
MAP_VMIN, MAP_VMAX = 1.0, 2.0

TILES = {
    "CartoDB Positron": {
        "url": "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}",
        "attr": "Tiles &copy; Esri — light canvas (Carto Positron CDN needs API key)",
    },
    "OSM streets": {
        "url": "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
        "attr": '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>',
    },
    "Esri streets": {
        "url": "https://server.arcgisonline.com/ArcGIS/rest/services/World_Street_Map/MapServer/tile/{z}/{y}/{x}",
        "attr": "Tiles &copy; Esri",
    },
}
OVERLAY_OPTS = ["District choropleth", "Fine grid (visualization)", "None"]


def inject_css() -> None:
    """Inject the dashboard's custom CSS into the Streamlit page."""
    st.markdown(
        """
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=IBM+Plex+Mono:wght@500;600&display=swap');
html, body, .stApp, [data-testid="stAppViewContainer"], .block-container { color: #15202b !important; }
.stApp { background: #f5f7fa !important; }
.block-container { padding-top: 0.85rem !important; padding-bottom: 2rem !important; max-width: 1440px; }
p, label, li, h1, h2, h3, h4, .stMarkdown, .stMarkdown p,
[data-testid="stWidgetLabel"], [data-testid="stWidgetLabel"] p, [data-testid="stCaption"] p,
.stRadio label span:not([data-testid="stIconMaterial"]),
.stCheckbox label span:not([data-testid="stIconMaterial"]),
div[data-testid="stMetric"] label, div[data-testid="stMetric"] [data-testid="stMetricLabel"],
div[data-testid="stMetric"] [data-testid="stMetricValue"], button[data-baseweb="tab"],
section[data-testid="stSidebar"] p, section[data-testid="stSidebar"] label,
section[data-testid="stSidebar"] [data-testid="stWidgetLabel"] {
  color: #15202b !important;
  font-family: "DM Sans", system-ui, sans-serif !important;
}
[data-testid="stIconMaterial"], span[data-testid="stIconMaterial"],
.material-symbols-rounded, .material-symbols-outlined {
  font-family: "Material Symbols Rounded", "Material Symbols Outlined", "Material Icons", sans-serif !important;
  font-style: normal !important; font-weight: normal !important;
}
section[data-testid="stSidebar"] {
  background: #ffffff !important; border-right: 1px solid #e5e7eb;
  min-width: 280px !important; width: 280px !important;
}
div[data-testid="stMetric"] {
  background: #fff; border: 1px solid #e5e7eb; border-radius: 12px;
  padding: 0.75rem 0.65rem; box-shadow: 0 1px 2px rgba(15,23,42,0.04);
}
div[data-testid="stMetric"] [data-testid="stMetricValue"] {
  color: #0f172a !important; font-family: "IBM Plex Mono", monospace !important;
  font-size: 1.15rem !important; font-weight: 600 !important;
}
.mi-top {
  display:flex; align-items:flex-start; justify-content:space-between; gap:1rem;
  background:#fff; border:1px solid #e5e7eb; border-radius:12px;
  padding:0.75rem 1rem; margin-bottom:0.55rem;
}
.mi-brand { margin:0; font-size:1.15rem; font-weight:700; color:#0f172a !important; }
.mi-meta { display:flex; flex-wrap:wrap; gap:0.4rem; align-items:center; }
.mi-chip {
  display:inline-flex; align-items:center; background:#f8fafc; border:1px solid #e2e8f0;
  border-radius:999px; padding:0.2rem 0.65rem; font-size:0.72rem; font-weight:600; color:#334155 !important;
}
.mi-chip.ok { background:#ecfdf5; border-color:#a7f3d0; color:#047857 !important; }
.mi-chip.warn { background:#fff7ed; border-color:#fed7aa; color:#c2410c !important; }
.mi-badge {
  margin:0 0 0.75rem; padding:0.45rem 0.8rem; background:#f8fafc; border:1px solid #e2e8f0;
  border-radius:10px; font-size:0.78rem; color:#334155 !important;
}
.mi-badge strong { color:#0f172a !important; }
.sidebar-h {
  font-size:0.7rem !important; font-weight:700 !important; letter-spacing:0.06em;
  text-transform:uppercase; color:#64748b !important; margin:0.75rem 0 0.35rem !important;
}
</style>
        """,
        unsafe_allow_html=True,
    )


@st.cache_data
def load_hubs() -> pd.DataFrame:
    """Hubs table joined with each hub node's lon/lat (cached)."""
    hubs = pd.read_parquet(HUBS)
    nodes = pd.read_parquet(NODES).set_index("osmid")[["x", "y"]]
    return hubs.join(nodes, on="node_id")


@st.cache_data
def load_matrix() -> dict[tuple[int, int], float]:
    """Hub matrix as ``{(src_hub, dst_hub): seconds}`` (cached)."""
    m = pd.read_parquet(MATRIX)
    return {(int(r.src_hub), int(r.dst_hub)): float(r.seconds) for r in m.itertuples(index=False)}


@st.cache_resource
def get_node_index(_v: int = 9) -> NodeIndex:
    """Cached ``NodeIndex``; bump ``_v`` to invalidate the Streamlit cache."""
    return NodeIndex()


@st.cache_resource
def get_route_graph_for_path(
    edges_key: str, _v: int = 9
) -> tuple[nx.DiGraph, dict[int, tuple[float, float]]]:
    """Cached routing graph for ``edges_key`` plus the node lon/lat map."""
    return load_route_graph(edges_path=edges_key), nodes_xy_map()


@st.cache_resource
def get_ff_graph(_v: int = 9) -> tuple[nx.DiGraph, dict[int, tuple[float, float]]]:
    """Cached free-flow routing graph plus the node lon/lat map."""
    return load_route_graph(edges_path=str(freeflow_edges_path())), nodes_xy_map()


@st.cache_data(ttl=300, show_spinner=False)
def get_official_eta(
    origin_lat: float,
    origin_lon: float,
    destination_lat: float,
    destination_lon: float,
) -> TDASEta:
    """Cache the official five-minute feed by rounded arbitrary OD coordinates."""
    return fetch_tdas_eta(
        round(origin_lat, 5),
        round(origin_lon, 5),
        round(destination_lat, 5),
        round(destination_lon, 5),
    )


@st.cache_data
def load_grid_100() -> pd.DataFrame:
    """100 m grid visual-estimate table, or empty if not built yet."""
    return pd.read_parquet(GRID_100_SURGE) if GRID_100_SURGE.exists() else pd.DataFrame()


@st.cache_data
def load_node_surge() -> pd.DataFrame:
    """Per-node visual-estimate table, or empty if not built yet."""
    return pd.read_parquet(NODE_SURGE) if NODE_SURGE.exists() else pd.DataFrame()


@st.cache_data
def load_surge_history_full() -> pd.DataFrame:
    """Simulated district surge history, or empty if missing."""
    if not SURGE_HISTORY.exists():
        return pd.DataFrame()
    return pd.read_parquet(SURGE_HISTORY)


@st.cache_data
def load_gazetteer_df() -> pd.DataFrame:
    """Cached place-name gazetteer for the search box."""
    return load_gazetteer()


@st.cache_data
def load_eta_by_origin_district() -> pd.DataFrame:
    """Hub-approximation error rows tagged with their origin district."""
    if not HUB_APPROX.exists() or not NODE_DISTRICT.exists():
        return pd.DataFrame()
    ha = pd.read_csv(HUB_APPROX)
    nd = pd.read_parquet(NODE_DISTRICT)[["node_id", "district"]].rename(
        columns={"node_id": "src", "district": "origin_district"}
    )
    return ha.merge(nd, on="src", how="inner")


def sim_day_bounds(history: pd.DataFrame) -> tuple[datetime, datetime]:
    """First and last surge window in ``history`` (a default day if empty)."""
    if history.empty or "window_start" not in history.columns:
        start = datetime(2026, 11, 3, 0, 0, tzinfo=HK_TZ)
        return start, start + timedelta(hours=23, minutes=55)
    ts = pd.to_datetime(history["window_start"])
    return ts.min().to_pydatetime(), ts.max().to_pydatetime()


def district_at_clock(history: pd.DataFrame, clock: datetime) -> pd.DataFrame:
    """District surge rows for the latest window at or before ``clock``.

    Falls back to the district peaks CSV when no history is loaded.
    """
    if history.empty:
        if PEAKS_CSV.exists():
            peaks = pd.read_csv(PEAKS_CSV).rename(columns={"peak_smoothed": "smoothed_surge"})
            return peaks[["district", "smoothed_surge"]]
        return pd.DataFrame()
    df = history.copy()
    df["window_start"] = pd.to_datetime(df["window_start"])
    before = df.loc[df["window_start"] <= clock]
    target = before["window_start"].max() if not before.empty else df["window_start"].min()
    return df.loc[df["window_start"] == target].copy()


def path_length_km(coords: list[list[float]]) -> float:
    """Approximate length in km of a ``[[lat, lon], ...]`` polyline."""
    if len(coords) < 2:
        return 0.0
    import numpy as np

    lat = np.array([c[0] for c in coords])
    lon = np.array([c[1] for c in coords])
    dy = (lat[1:] - lat[:-1]) * 111_000
    dx = (lon[1:] - lon[:-1]) * 111_000 * np.cos(np.deg2rad(lat[:-1]))
    return float(np.sqrt(dx * dx + dy * dy).sum() / 1000.0)


def _add_bottom_left_legend(
    m: Any, *, title: str, vmin: float, vmax: float, colors: list[str]
) -> None:
    import branca

    stops = "".join(f'<span style="flex:1;height:12px;background:{c}"></span>' for c in colors)
    html = f"""
    <div style="position:fixed;bottom:28px;left:28px;z-index:9999;background:#fff;
      border:1px solid #e2e8f0;border-radius:10px;padding:10px 12px;
      box-shadow:0 2px 8px rgba(15,23,42,0.12);font:600 11px DM Sans,system-ui,sans-serif;
      color:#0f172a;min-width:160px;">
      <div style="margin-bottom:6px">{title}</div>
      <div style="display:flex;border-radius:4px;overflow:hidden;border:1px solid #e2e8f0;">{stops}</div>
      <div style="display:flex;justify-content:space-between;margin-top:4px;font-weight:500;color:#64748b;">
        <span>{vmin:.2f}</span><span>{vmax:.2f}</span>
      </div>
    </div>"""
    m.get_root().html.add_child(branca.element.Element(html))


def add_fine_grid_layer(m: Any, surge_df: pd.DataFrame, folium: Any, cm: Any) -> None:
    """Add the 100 m visual-estimate choropleth to Folium map ``m``."""
    if not GRID_100_GEO.exists() or surge_df.empty:
        return
    val_col = "visual_estimate" if "visual_estimate" in surge_df.columns else "smoothed_surge"
    surge_map = surge_df.set_index("cell_id")[val_col].to_dict()
    geo = json.loads(GRID_100_GEO.read_text())
    for feat in geo["features"]:
        key = feat["properties"].get("cell_id")
        feat["properties"]["visual_estimate"] = round(float(surge_map.get(key, 1.0)), 3)
    colormap = cm.LinearColormap(
        ["#fff7ed", "#fdba74", "#ea580c", "#9a3412"], vmin=MAP_VMIN, vmax=MAP_VMAX
    )

    def style_fn(feature: dict) -> dict:
        val = feature["properties"].get("visual_estimate", 1.0)
        return {
            "fillColor": colormap(val),
            "color": "#94a3b8",
            "weight": 0.2,
            "fillOpacity": 0.35,
        }

    folium.GeoJson(
        geo,
        style_function=style_fn,
        name="Fine grid (visualization)",
        tooltip=folium.GeoJsonTooltip(
            fields=["cell_id", "district", "visual_estimate"],
            aliases=["cell", "district", "visual estimate"],
        ),
    ).add_to(m)
    _add_bottom_left_legend(
        m,
        title="Visual estimate",
        vmin=MAP_VMIN,
        vmax=MAP_VMAX,
        colors=["#fff7ed", "#fdba74", "#ea580c", "#9a3412"],
    )


def _set_od(lon: float, lat: float, which: str) -> None:
    if which == "origin":
        st.session_state.o_lon = float(lon)
        st.session_state.o_lat = float(lat)
    else:
        st.session_state.d_lon = float(lon)
        st.session_state.d_lat = float(lat)


def _apply_pending_od() -> None:
    """Apply map-click coordinates before keyed coordinate widgets exist.

    A Folium click is returned near the end of a Streamlit run, after the
    ``o_lon``/``o_lat`` widgets have been instantiated. Streamlit correctly
    rejects mutating those widget keys at that point, so the click is staged
    for the beginning of the next rerun.
    """
    pending = st.session_state.pop("pending_od", None)
    if not pending:
        return
    _set_od(float(pending["lon"]), float(pending["lat"]), str(pending["which"]))
    st.session_state.od_source = str(pending.get("source", "map_click"))


def _ensure_od_defaults() -> None:
    if "o_lat" not in st.session_state:
        coords = apply_preset_coords("Central → Quarry Bay")
        for k, v in coords.items():
            st.session_state[k] = v


def _search_box(label: str, key: str, gaz: pd.DataFrame, index: NodeIndex) -> None:
    """Typeahead via streamlit-searchbox if available, else selectbox fallback."""
    try:
        from streamlit_searchbox import st_searchbox

        def _search(searchterm: str):
            options = []
            for hit in fuzzy_search(searchterm, gaz):
                snap = index.snap(float(hit["lon"]), float(hit["lat"]))
                options.append(
                    f"{hit['display_name']} — {snap.district} · "
                    f"{hit['lat']:.5f}, {hit['lon']:.5f} ({hit['type']})"
                )
            return options

        choice = st_searchbox(
            _search,
            key=f"{key}_sb_v2",
            label=f"{label} (typeahead)",
            placeholder="Start typing…",
            clear_on_submit=False,
        )
        if choice:
            coordinate_match = re.search(r" · (-?\d+\.\d+), (-?\d+\.\d+) \([^)]+\)$", choice)
            if coordinate_match:
                lat = float(coordinate_match.group(1))
                lon = float(coordinate_match.group(2))
                selected_name = choice.split(" — ", 1)[0]
                selected_district = index.snap(lon, lat).district
                _set_od(lon, lat, "origin" if key == "orig" else "destination")
                st.session_state.od_source = "search:gazetteer"
                st.caption(
                    f"Selected **{selected_name}** · {selected_district} · {lat:.5f}, {lon:.5f}"
                )
        return
    except Exception:
        pass

    q_key = f"{key}_q"
    st.text_input(f"Search {label}", key=q_key, placeholder="Type a place name…")
    q = st.session_state.get(q_key, "")
    hits = fuzzy_search(q, gaz) if q else []
    if hits:
        labels = [h["label"] for h in hits]
        pick = st.selectbox(f"{label} matches", ["—"] + labels, key=f"{key}_pick")
        if pick and pick != "—":
            match = next(h for h in hits if h["label"] == pick)
            _set_od(match["lon"], match["lat"], "origin" if key == "orig" else "destination")
            st.session_state.od_source = f"search:{match['source']}"


def main() -> None:
    """Render the Streamlit dashboard (``streamlit run app/dashboard.py``)."""
    st.set_page_config(
        page_title="HK Mobility Intelligence",
        page_icon="🚕",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    inject_css()
    _apply_pending_od()
    _ensure_od_defaults()

    history = load_surge_history_full()
    day0, day1 = sim_day_bounds(history)
    grid_100 = load_grid_100()
    hubs = load_hubs()
    matrix = load_matrix()
    index = get_node_index(9)
    G_ff, xy = get_ff_graph(9)
    gaz = load_gazetteer_df()

    with st.sidebar:
        st.markdown('<p class="sidebar-h">Simulated clock</p>', unsafe_allow_html=True)
        # One time slider over datetime.time, step 5 min, HH:mm
        default_t = time(day1.hour, (day1.minute // 5) * 5)
        if "sim_clock" not in st.session_state:
            st.session_state.sim_clock = default_t
        clock_t: time = st.slider(
            "Time of day",
            min_value=time(0, 0),
            max_value=time(23, 55),
            value=st.session_state.sim_clock,
            step=timedelta(minutes=5),
            format="HH:mm",
            key="sim_clock",
        )
        clock = day0.replace(hour=clock_t.hour, minute=clock_t.minute, second=0, microsecond=0)
        st.caption(
            f"Simulated date {clock.strftime('%Y-%m-%d')} · **{clock_t.strftime('%H:%M')}** HKT"
        )

        st.markdown('<p class="sidebar-h">Origin / destination</p>', unsafe_allow_html=True)
        _search_box("origin", "orig", gaz, index)
        _search_box("destination", "dest", gaz, index)
        b1, b2 = st.columns(2)
        if b1.button("Swap", use_container_width=True, help="Swap origin and destination"):
            st.session_state.o_lat, st.session_state.d_lat = (
                float(st.session_state.d_lat),
                float(st.session_state.o_lat),
            )
            st.session_state.o_lon, st.session_state.d_lon = (
                float(st.session_state.d_lon),
                float(st.session_state.o_lon),
            )
            st.session_state.od_source = "swap"
            st.rerun()
        with b2:
            online_q = st.text_input(
                "Nominatim query",
                key="nominatim_q",
                label_visibility="collapsed",
                placeholder="Search online…",
            )
        if st.button("Search online", use_container_width=True):
            try:
                hits = nominatim_search(online_q)
                st.session_state.nominatim_hits = hits
            except Exception as e:
                st.error(f"Nominatim failed: {e}")
        if st.session_state.get("nominatim_hits"):
            labs = [h["label"] for h in st.session_state.nominatim_hits]
            which = st.radio("Apply online hit to", ["origin", "destination"], horizontal=True)
            pick = st.selectbox("Online results", ["—"] + labs)
            if pick != "—":
                hit = next(h for h in st.session_state.nominatim_hits if h["label"] == pick)
                _set_od(hit["lon"], hit["lat"], which)
                st.session_state.od_source = "nominatim"
                st.rerun()

        with st.expander("District presets", expanded=False):
            preset = st.selectbox("Trip preset", list(PRESETS.keys()), key="preset_name")
            if st.button("Load preset", use_container_width=True, type="primary"):
                coords = apply_preset_coords(preset)
                # Hard-reset OD keys so custom / search state cannot stick.
                for k in (
                    "o_lat",
                    "o_lon",
                    "d_lat",
                    "d_lon",
                    "od_source",
                    "orig_q",
                    "dest_q",
                    "orig_pick",
                    "dest_pick",
                    "orig_sb",
                    "dest_sb",
                    "orig_sb_v2",
                    "dest_sb_v2",
                    "nominatim_hits",
                    "last_map_click",
                ):
                    if k in st.session_state:
                        del st.session_state[k]
                for k, v in coords.items():
                    st.session_state[k] = v
                st.rerun()

        with st.expander("Custom coordinates", expanded=False):
            st.number_input("Origin latitude", key="o_lat", format="%.6f")
            st.number_input("Origin longitude", key="o_lon", format="%.6f")
            st.number_input("Destination latitude", key="d_lat", format="%.6f")
            st.number_input("Destination longitude", key="d_lon", format="%.6f")

        st.markdown('<p class="sidebar-h">Map layers</p>', unsafe_allow_html=True)
        surge_mode = st.radio("Demand overlay", OVERLAY_OPTS, index=0)
        click_mode = st.radio("Map click sets", ["Pickup", "Drop-off"], horizontal=True)
        show_hubs = st.checkbox("Hub locations", value=False)
        show_path = st.checkbox("Active route", value=True)
        basemap = st.selectbox("Basemap", list(TILES.keys()), index=0)
        zoom_mode = st.radio("Zoom", ["Fit route", "Urban harbour", "Full HK"], index=0)

    district_surge = district_at_clock(history, clock)
    clock_txt = clock_t.strftime("%H:%M")
    speed_choice = choose_edges_for_clock(clock_t)

    st.markdown(
        f"""
<div class="mi-top">
  <p class="mi-brand">HK Mobility Intelligence</p>
  <div class="mi-meta">
    <span class="mi-chip ok">● Simulated ops</span>
    <span class="mi-chip">Clock {clock_txt}</span>
    <span class="mi-chip {"ok" if speed_choice.has_matching_slot else "warn"}">{speed_choice.label[:56]}</span>
  </div>
</div>
<div class="mi-badge"><strong>Real:</strong> roads, speeds, districts, fleet totals · <strong>Simulated:</strong> requests, drivers, surge</div>
        """,
        unsafe_allow_html=True,
    )

    o_lat = float(st.session_state.o_lat)
    o_lon = float(st.session_state.o_lon)
    d_lat = float(st.session_state.d_lat)
    d_lon = float(st.session_state.d_lon)

    for which, lon, lat in (("origin", o_lon, o_lat), ("destination", d_lon, d_lat)):
        if not in_hk(lon, lat):
            st.warning(f"{which.capitalize()} is outside Hong Kong bounds.")

    o_snap = index.snap(o_lon, o_lat)
    d_snap = index.snap(d_lon, d_lat)
    if o_snap.snap_m > SNAP_WARN_M:
        st.warning(f"Origin snap {o_snap.snap_m:.0f} m (> {SNAP_WARN_M:.0f} m).")
    if d_snap.snap_m > SNAP_WARN_M:
        st.warning(f"Destination snap {d_snap.snap_m:.0f} m (> {SNAP_WARN_M:.0f} m).")

    if speed_choice.has_matching_slot and speed_choice.path is not None:
        G_live, _ = get_route_graph_for_path(str(Path(speed_choice.path).resolve()), 9)
        path_coords, path_seconds = shortest_path_coords(G_live, xy, o_snap.node_id, d_snap.node_id)
        eta_min = path_seconds / 60.0 if path_coords else None
        _, ff_seconds = shortest_path_coords(G_ff, xy, o_snap.node_id, d_snap.node_id)
        ff_min = ff_seconds / 60.0 if ff_seconds else None
        slower = None
        if eta_min and ff_min and ff_min > 0.2:
            slower = (eta_min / ff_min - 1.0) * 100.0
    else:
        # No matching-time speeds → free-flow path only; hide vs-free-flow delta.
        path_coords, path_seconds = shortest_path_coords(G_ff, xy, o_snap.node_id, d_snap.node_id)
        eta_min = path_seconds / 60.0 if path_coords else None
        ff_min = eta_min
        slower = None
        st.info("no matching-time speeds — showing free-flow ETA; vs-free-flow hidden.")

    km = path_length_km(path_coords) if path_coords else None
    official_eta = get_official_eta(o_lat, o_lon, d_lat, d_lon)
    if official_eta.available and official_eta.eta_minutes is not None:
        displayed_eta_min = official_eta.eta_minutes
        eta_label = "Official current ETA"
        eta_help = (
            "Current point-to-point traffic ETA from Hong Kong Transport Department "
            "TDAS. The mapped path and distance still come from this project's own "
            "shortest-path algorithm."
        )
        displayed_slower = (
            (displayed_eta_min / ff_min - 1.0) * 100.0 if ff_min and ff_min > 0.2 else None
        )
    else:
        displayed_eta_min = eta_min
        eta_label = "Model ETA (fallback)"
        eta_help = (
            "Official TDAS is unavailable. This fallback uses the project's OSM "
            "shortest path and selected archived speed slot; it is not an official "
            "or navigation-grade ETA."
        )
        displayed_slower = slower

    dist_s = raw_ratio = None
    if not district_surge.empty:
        row = district_surge.loc[district_surge["district"] == o_snap.district]
        if not row.empty:
            dist_s = float(row.iloc[0]["smoothed_surge"])
            if "raw_ratio" in row.columns:
                raw_ratio = float(row.iloc[0]["raw_ratio"])

    # 4 KPI cards
    k1, k2, k3, k4 = st.columns([1, 1, 1.35, 1], gap="medium")
    k1.metric(
        eta_label,
        f"{displayed_eta_min:.1f} min" if displayed_eta_min else "—",
        help=eta_help,
    )
    if official_eta.available or speed_choice.has_matching_slot:
        k2.metric(
            "vs OSM free-flow",
            f"{displayed_slower:+.0f}%" if displayed_slower is not None else "—",
        )
    else:
        k2.metric("vs OSM free-flow", "—", help="Hidden: no matching-time speeds")
    surge_label = f"{dist_s:.2f}×" if dist_s is not None else "—"
    k3.metric(
        "District surge",
        surge_label,
        delta=f"raw ratio {raw_ratio:.2f}" if raw_ratio is not None else None,
        delta_color="off",
    )
    k4.metric("Distance", f"{km:.2f} km" if km else "—")
    eta_validation = ""
    if JTI_CSV.exists():
        _jti = pd.read_csv(JTI_CSV)
        if "abs_err_live" in _jti.columns and len(_jti):
            eta_validation = (
                f" · sparse JTI validation MAE {_jti['abs_err_live'].mean():.2f} min "
                f"(n={len(_jti)})"
            )
    if official_eta.available:
        official_detail = "HK TDAS current traffic (updated every 5 min)"
        if official_eta.average_speed_kph is not None:
            official_detail += f" · reported average {official_eta.average_speed_kph:.0f} km/h"
        route_distance = f"{km:.2f} km" if km is not None else "unavailable distance"
        st.caption(
            f"ETA: {official_detail}. Route line and {route_distance}: this "
            f"project's OSM shortest path using {speed_choice.label}. "
            "The simulated clock does not apply to the official current ETA."
        )
    else:
        st.caption(
            f"Official HK TDAS ETA unavailable ({official_eta.error}); showing a clearly "
            f"labelled model fallback from {speed_choice.label}{eta_validation}. "
            "Research estimate, not turn-by-turn navigation."
        )

    with st.expander("Advanced — snap / hub", expanded=False):
        hub_eta = matrix.get((o_snap.hub_id, d_snap.hub_id))
        hub_eta_min = hub_eta / 60.0 if hub_eta is not None else None
        st.markdown(
            f"Origin **{o_snap.district}** · snap {o_snap.snap_m:.0f} m · hub {o_snap.hub_id}  \n"
            f"Destination **{d_snap.district}** · snap {d_snap.snap_m:.0f} m · hub {d_snap.hub_id}  \n"
            f"Archived street-model ETA · {f'{eta_min:.1f} min' if eta_min is not None else '—'}  \n"
            f"Hub-matrix ETA · {f'{hub_eta_min:.1f} min' if hub_eta_min is not None else '—'}  \n"
            f"OD source · `{st.session_state.get('od_source', '—')}`"
        )

    # Map
    try:
        import branca.colormap as cm
        import folium
        from streamlit_folium import st_folium
    except ImportError as e:
        st.error(f"Map deps missing: {e}")
        return

    tile = TILES[basemap]
    m = folium.Map(location=[22.30, 114.18], zoom_start=12, tiles=None, control_scale=True)
    folium.TileLayer(
        tiles=tile["url"], attr=tile["attr"], name=basemap, max_zoom=19, control=False
    ).add_to(m)

    if surge_mode == "District choropleth" and GEOJSON.exists() and not district_surge.empty:
        surge_map = {
            str(r.district): float(r.smoothed_surge) for r in district_surge.itertuples(index=False)
        }
        geo = json.loads(GEOJSON.read_text())
        for feat in geo["features"]:
            dname = feat["properties"].get("dc_eng")
            feat["properties"]["smoothed_surge"] = round(float(surge_map.get(dname, 1.0)), 3)
        colormap = cm.LinearColormap(
            ["#fff7ed", "#fdba74", "#ea580c", "#9a3412"], vmin=MAP_VMIN, vmax=MAP_VMAX
        )

        def style_fn(feature: dict) -> dict:
            val = feature["properties"].get("smoothed_surge", 1.0)
            return {
                "fillColor": colormap(val),
                "color": "#64748b",
                "weight": 1.0,
                "fillOpacity": 0.55,
            }

        folium.GeoJson(
            geo,
            style_function=style_fn,
            name="District choropleth",
            tooltip=folium.GeoJsonTooltip(
                fields=["dc_eng", "smoothed_surge"], aliases=["district", "surge ×"]
            ),
        ).add_to(m)
        _add_bottom_left_legend(
            m,
            title="District surge (1.0–2.0)",
            vmin=MAP_VMIN,
            vmax=MAP_VMAX,
            colors=["#fff7ed", "#fdba74", "#ea580c", "#9a3412"],
        )
    elif surge_mode.startswith("Fine") and not grid_100.empty:
        add_fine_grid_layer(m, grid_100, folium, cm)

    if show_hubs:
        for r in hubs.itertuples(index=False):
            folium.CircleMarker(
                [r.y, r.x],
                radius=3,
                color="#2563eb",
                fill=True,
                fill_opacity=0.75,
                tooltip=f"Hub {r.hub_id}",
            ).add_to(m)

    if show_path and path_coords and len(path_coords) >= 2:
        folium.PolyLine(path_coords, color="#2563eb", weight=5, opacity=0.95).add_to(m)

    folium.CircleMarker(
        [o_snap.lat, o_snap.lon],
        radius=8,
        color="#15803d",
        fill=True,
        fill_color="#22c55e",
        fill_opacity=1,
        tooltip="Pickup",
    ).add_to(m)
    folium.CircleMarker(
        [d_snap.lat, d_snap.lon],
        radius=8,
        color="#b91c1c",
        fill=True,
        fill_color="#ef4444",
        fill_opacity=1,
        tooltip="Drop-off",
    ).add_to(m)

    if zoom_mode == "Fit route" and path_coords:
        lats = [c[0] for c in path_coords]
        lons = [c[1] for c in path_coords]
        m.fit_bounds([[min(lats), min(lons)], [max(lats), max(lons)]], padding=(32, 32))
    elif zoom_mode == "Full HK":
        m.fit_bounds(HK_BOUNDS)
    else:
        m.fit_bounds(URBAN_BOUNDS)

    map_state = st_folium(m, width=None, height=560, returned_objects=["last_clicked"])
    if map_state and map_state.get("last_clicked"):
        lc = map_state["last_clicked"]
        lat_c, lon_c = float(lc["lat"]), float(lc["lng"])
        which = "origin" if click_mode == "Pickup" else "destination"
        click_key = f"{which}:{lat_c:.7f}:{lon_c:.7f}"
        if st.session_state.get("last_map_click") != click_key:
            st.session_state.last_map_click = click_key
            st.session_state.pending_od = {
                "lon": lon_c,
                "lat": lat_c,
                "which": which,
                "source": f"map_click:{which}",
            }
            st.rerun()

    st.caption(
        "District overlay = simulated surge (fixed colour scale 1.0–2.0). "
        "Fine grid = visual estimate only. Click map to set pickup/drop-off."
    )

    # Charts
    series = pd.DataFrame()
    if not history.empty:
        series = history.loc[history["district"] == o_snap.district].copy()
        if not series.empty:
            series["window_start"] = pd.to_datetime(series["window_start"])
            series = series.sort_values("window_start")

    t1, t2, t3, t4, t5, t6, t7 = st.tabs(
        [
            "Demand & Supply",
            "Trip Performance",
            "District Analytics",
            "Sensitivity",
            "System",
            "Experiments",
            "Data & assumptions",
        ]
    )
    with t1:
        if series.empty:
            st.info("No surge history — run `python -m pipelines.run_sim_surge_offline`.")
        else:
            c_a, c_b = st.columns(2, gap="large")
            with c_a:
                chart_demand_surge_over_time(
                    series, district=o_snap.district, current_time=str(clock), height=400
                )
                st.caption(
                    f"{o_snap.district} · raw ratio (log) + capped EMA surge. "
                    "Vertical line = clock."
                )
            with c_b:
                chart_supply_vs_demand(series, district=o_snap.district, height=400)
                st.caption(f"{o_snap.district} · idle drivers = 15-minute rolling mean.")
        if not history.empty:
            chart_district_heatmap(history, metric="smoothed_surge", height=480)
            st.caption("Districts ordered by region (Island → Kowloon → NT).")

    with t2:
        st.caption("Street ETA uses the 15-min historical speed slot nearest the clock.")
        p1, p2 = st.columns(2)
        p1.metric("Live / slot ETA", f"{eta_min:.1f} min" if eta_min else "—")
        p2.metric("Free-flow ETA", f"{ff_min:.1f} min" if ff_min else "—")
        eta_df = load_eta_by_origin_district()
        if not eta_df.empty:
            chart_eta_boxplots(eta_df, height=400)
            st.caption("Exact Dijkstra minutes by origin district (hub-approx sample).")
        if HUB_ETA_BINS.exists():
            st.markdown("**Hub ETA error by trip-distance bin**")
            st.dataframe(pd.read_csv(HUB_ETA_BINS), use_container_width=True, hide_index=True)
            st.caption(
                "Last-mile hub correction was removed — it raised MAE (143 s → ~447 s); see README."
            )
        if JTI_CSV.exists():
            jti = pd.read_csv(JTI_CSV)
            st.caption(
                f"JTI check · MAE live={jti['abs_err_live'].mean():.2f} min · "
                f"hub={jti['abs_err_hub'].mean():.2f} min · n={len(jti)}"
            )

    with t3:
        if not district_surge.empty:
            cols = [
                c
                for c in [
                    "district",
                    "smoothed_surge",
                    "raw_ratio",
                    "n_requests",
                    "n_idle",
                ]
                if c in district_surge.columns
            ]
            show = district_surge[cols].sort_values("smoothed_surge", ascending=False)
            st.dataframe(show, use_container_width=True, hide_index=True)
            st.caption(f"Snapshot at {clock_txt} — surge and raw ratio side by side.")
        if REFRESH_LOG.exists():
            st.markdown("**Hub-matrix refresh log**")
            st.dataframe(pd.read_csv(REFRESH_LOG), use_container_width=True, hide_index=True)

    with t4:
        if SENSITIVITY.exists():
            sens = pd.read_csv(SENSITIVITY)
            if "fleet_scale" in sens.columns:
                chart_sensitivity_heatmap(sens, metric="peak_surge", height=300)
                st.caption(
                    "Peak surge — fleet_scale × demand_scale (evidence; not retuned for looks)."
                )
                st.dataframe(sens, use_container_width=True, hide_index=True)
            else:
                st.dataframe(sens.head(20), use_container_width=True, hide_index=True)
        if CALIB_BEST.exists():
            st.markdown("**Calibration best**")
            st.json(json.loads(CALIB_BEST.read_text()))

    with t5:
        render_system_tab()

    with t6:
        render_experiments_tab()

    with t7:
        render_data_assumptions_tab()


if __name__ == "__main__":
    main()
