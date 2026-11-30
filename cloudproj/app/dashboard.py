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

from app import theme
from app.dashboard_system import (
    render_data_assumptions_tab,
    render_experiments_tab,
    render_system_tab,
)
from app.dashboard_viz import (
    chart_district_heatmap,
    chart_eta_boxplots,
    chart_sensitivity_heatmap,
    chart_supply_vs_demand,
    chart_surge_over_time,
)
from app.geo_snap import NodeIndex
from app.location_search import fuzzy_search, in_hk, load_gazetteer, nominatim_search
from app.presets import PRESETS, apply_preset_coords
from app.route_engine import RoadGraph, signals_on_route
from app.speed_snapshots import choose_edges_for_clock, freeflow_edges_path
from app.tdas_eta import TDASEta, fetch_tdas_eta
from pipelines.build_signals import OUT as SIGNALS
from pipelines.build_signals import signal_nodes

if TYPE_CHECKING:
    from scipy.sparse import csr_matrix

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
    "Light canvas (Esri)": {
        "url": "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}",
        "attr": "Tiles &copy; Esri",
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
MAP_CSS = f"""<style>
.leaflet-container {{ background: {theme.SUNK}; font-family: Geist, ui-sans-serif, sans-serif; }}
.leaflet-bar, .leaflet-bar a {{ border-radius: 0 !important; box-shadow: none !important; }}
.leaflet-bar {{ border: 1px solid {theme.INK} !important; }}
.leaflet-bar a {{ color: {theme.INK} !important; background: {theme.PAPER} !important; }}
.leaflet-control-attribution {{ font-size: 10px; background: rgba(250,250,247,.85) !important; }}
.leaflet-control-attribution svg {{ display: none !important; }}
.leaflet-control-scale-line {{ border-color: {theme.INK} !important; background: transparent;
  font: 10px 'Geist Mono', ui-monospace, monospace; }}
.leaflet-tooltip {{ border-radius: 0; box-shadow: none; border: 1px solid {theme.INK};
  font: 12px Geist, ui-sans-serif, sans-serif; }}
</style>"""
OVERLAY_OPTS = ["District choropleth", "Fine grid (visualization)", "None"]


def inject_css() -> None:
    """Inject the dashboard's visual system (see ``app/theme.py``)."""
    st.markdown(theme.CSS, unsafe_allow_html=True)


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
def get_road_graph() -> RoadGraph:
    """Shared node numbering for all routing (cached once per server)."""
    return RoadGraph()


@st.cache_resource
def get_signal_nodes() -> frozenset[int]:
    """Graph junctions with a traffic signal (empty until ``make signals`` has run)."""
    if not SIGNALS.exists():
        return frozenset()
    return frozenset(signal_nodes(pd.read_parquet(SIGNALS)))


@st.cache_resource(max_entries=128)
def get_weights(edges_path: str, signal_delay_s: float = 0.0) -> csr_matrix:
    """Weight matrix for one edge table (~2.5 MB; one per speed slot and delay used)."""
    return get_road_graph().weights(
        edges_path, signal_nodes=get_signal_nodes(), signal_delay_s=signal_delay_s
    )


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


def _add_scale_legend(m: Any, *, title: str, vmin: float, vmax: float, colors: list[str]) -> None:
    """Flat colour-scale legend pinned bottom-left of the map."""
    import branca

    stops = "".join(f'<span style="flex:1;height:10px;background:{c}"></span>' for c in colors)
    html = f"""
    <div style="position:fixed;top:12px;right:12px;z-index:9999;background:{theme.PAPER};
      border-top:2px solid {theme.INK};padding:8px 10px 8px;min-width:170px;
      font:500 11px Geist,ui-sans-serif,system-ui,sans-serif;color:{theme.INK};">
      <div style="font:500 10px 'Geist Mono',ui-monospace,monospace;letter-spacing:.08em;
        text-transform:uppercase;color:{theme.MUTED};margin-bottom:6px">{title}</div>
      <div style="display:flex;gap:2px">{stops}</div>
      <div style="display:flex;justify-content:space-between;margin-top:4px;
        font:400 10px 'Geist Mono',ui-monospace,monospace;color:{theme.INK_2}">
        <span>{vmin:.1f}&times;</span><span>{vmax:.1f}&times;+</span>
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
    colormap = cm.LinearColormap(theme.GOLD_RAMP, vmin=MAP_VMIN, vmax=MAP_VMAX)

    def style_fn(feature: dict) -> dict:
        val = feature["properties"].get("visual_estimate", 1.0)
        return {"fillColor": colormap(val), "color": theme.PAPER, "weight": 0, "fillOpacity": 0.6}

    folium.GeoJson(
        geo,
        style_function=style_fn,
        name="Fine grid (visualization)",
        tooltip=folium.GeoJsonTooltip(
            fields=["cell_id", "district", "visual_estimate"],
            aliases=["cell", "district", "visual estimate"],
        ),
    ).add_to(m)
    _add_scale_legend(
        m, title="Visual estimate", vmin=MAP_VMIN, vmax=MAP_VMAX, colors=theme.GOLD_RAMP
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
            label=label.capitalize(),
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


def _readout_html(rows: list[tuple[str, str, bool]]) -> str:
    """Definition-list rows for the readout column; third item marks the accent row."""
    return "".join(
        f'<div class="ro-row{" accent" if accent else ""}"><span>{k}</span><span>{v}</span></div>'
        for k, v, accent in rows
    )


def _lights_text(n: int | None, delay_s: float) -> str:
    """Readout text for the traffic lights the route passes."""
    if n is None:
        return "&mdash;"
    return f"{n} &middot; +{n * delay_s / 60:.1f} min" if delay_s else f"{n}"


def _fmt(value: float | None, fmt: str, unit: str = "") -> str:
    return "&mdash;" if value is None else f"{value:{fmt}}{unit}"


def main() -> None:
    """Render the Streamlit dashboard (``streamlit run app/dashboard.py``)."""
    st.set_page_config(
        page_title="HK ride-hailing — COMP4651",
        page_icon=str(theme.LOGO) if theme.LOGO.exists() else None,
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
    road = get_road_graph()
    gaz = load_gazetteer_df()

    with st.sidebar:
        st.markdown('<p class="sb-h">Simulated clock</p>', unsafe_allow_html=True)
        default_t = time(day1.hour, (day1.minute // 5) * 5)
        if "sim_clock" not in st.session_state:
            st.session_state.sim_clock = default_t
        clock_t: time = st.slider(
            "Time of day",
            min_value=time(0, 0),
            max_value=time(23, 55),
            step=timedelta(minutes=5),
            format="HH:mm",
            key="sim_clock",
        )
        clock = day0.replace(hour=clock_t.hour, minute=clock_t.minute, second=0, microsecond=0)

        st.markdown('<p class="sb-h">Trip</p>', unsafe_allow_html=True)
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
                placeholder="Search online",
            )
        if st.button("Search online", use_container_width=True):
            try:
                st.session_state.nominatim_hits = nominatim_search(online_q)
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

        st.markdown('<p class="sb-h">Map</p>', unsafe_allow_html=True)
        surge_mode = st.radio("Overlay", OVERLAY_OPTS, index=0)
        click_mode = st.radio("Map click sets", ["Pickup", "Drop-off"], horizontal=True)
        show_hubs = st.checkbox("Hub locations", value=False)
        show_path = st.checkbox("Route", value=True)
        basemap = st.selectbox("Basemap", list(TILES.keys()), index=0)
        zoom_mode = st.radio("Zoom", ["Fit route", "Urban harbour", "Full HK"], index=0)

        st.markdown('<p class="sb-h">Traffic lights</p>', unsafe_allow_html=True)
        has_signals = bool(get_signal_nodes())
        signal_delay_s = float(
            st.number_input(
                "Delay per traffic light (s)",
                min_value=0,
                max_value=90,
                value=0,
                step=5,
                key="signal_delay_s",
                disabled=not has_signals,
                help=(
                    "Effective extra seconds for each signalised junction the route enters "
                    "(OpenStreetMap signals). 0 = speeds only. Calibrate with "
                    "`make eta-vs-tdas`."
                ),
            )
        )
        if not has_signals:
            st.caption("No signal data: run `make signals`.")

    district_surge = district_at_clock(history, clock)
    clock_txt = clock_t.strftime("%H:%M")
    speed_choice = choose_edges_for_clock(clock_t)

    st.markdown(
        theme.header_html(
            clock_txt=clock.strftime("%Y-%m-%d %H:%M"),
            speed_label=speed_choice.label,
            rows=len(history),
            districts=int(history["district"].nunique()) if not history.empty else 0,
        ),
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

    ff_weights = get_weights(str(freeflow_edges_path().resolve()), signal_delay_s)
    ff_route = road.route_detail(ff_weights, o_snap.node_id, d_snap.node_id)
    ff_min = ff_route.seconds / 60.0 if ff_route.coords else None
    if speed_choice.has_matching_slot and speed_choice.path is not None:
        slot_weights = get_weights(str(Path(speed_choice.path).resolve()), signal_delay_s)
        trip = road.route_detail(slot_weights, o_snap.node_id, d_snap.node_id)
        eta_min = trip.seconds / 60.0 if trip.coords else None
        slower = (eta_min / ff_min - 1.0) * 100.0 if eta_min and ff_min and ff_min > 0.2 else None
    else:
        # No matching-time speeds: free-flow path only; hide the vs-free-flow delta.
        trip, eta_min, slower = ff_route, ff_min, None
    path_coords = trip.coords
    n_lights = signals_on_route(trip, get_signal_nodes()) if trip.coords else None

    km = path_length_km(path_coords) if path_coords else None
    official_eta = get_official_eta(o_lat, o_lon, d_lat, d_lon)
    if official_eta.available and official_eta.eta_minutes is not None:
        hero_min = official_eta.eta_minutes
        avg = official_eta.average_speed_kph
        hero_src = (
            "Official TD current ETA (TDAS, 5-min feed"
            + (f", reported average {avg:.0f} km/h" if avg is not None else "")
            + "). Route + distance: our shortest path. The sim clock does not apply."
        )
        hero_slower = (hero_min / ff_min - 1.0) * 100.0 if ff_min and ff_min > 0.2 else None
    else:
        hero_min = eta_min
        hero_src = (
            f"Model ETA: shortest path on {speed_choice.label}"
            + (f", plus {signal_delay_s:g} s per traffic light" if signal_delay_s else "")
            + f". Official TDAS unavailable ({official_eta.error})."
        )
        hero_slower = slower

    dist_s = raw_ratio = None
    if not district_surge.empty:
        row = district_surge.loc[district_surge["district"] == o_snap.district]
        if not row.empty:
            dist_s = float(row.iloc[0]["smoothed_surge"])
            if "raw_ratio" in row.columns:
                raw_ratio = float(row.iloc[0]["raw_ratio"])
    hub_eta = matrix.get((o_snap.hub_id, d_snap.hub_id))
    hub_eta_min = hub_eta / 60.0 if hub_eta is not None else None

    # Map (8 of 12 columns) and readout (4 of 12).
    map_col, ro_col = st.columns([8, 4], gap="large")

    with ro_col:
        hero = f"{hero_min:.1f}<small>min</small>" if hero_min else "&mdash;"
        rows = [
            ("vs free-flow", _fmt(hero_slower, "+.0f", "%"), False),
            ("Free-flow ETA", _fmt(ff_min, ".1f", " min"), False),
            ("Distance", _fmt(km, ".2f", " km"), False),
            ("Traffic lights on route", _lights_text(n_lights, signal_delay_s), False),
            ("Hub-matrix ETA", _fmt(hub_eta_min, ".1f", " min"), False),
            (f"Surge &middot; {o_snap.district}", _fmt(dist_s, ".2f", "&times;"), True),
            ("Requests / idle", _fmt(raw_ratio, ".2f"), False),
            ("Pickup", f"{o_snap.district} &middot; snap {o_snap.snap_m:.0f} m", False),
            ("Drop-off", f"{d_snap.district} &middot; snap {d_snap.snap_m:.0f} m", False),
        ]
        st.markdown(
            f"""
<div class="ro-k">Trip ETA &middot; {clock_txt}</div>
<div class="ro-hero">{hero}</div>
<div class="ro-src">{hero_src}</div>
{_readout_html(rows)}
<div class="ro-note"><b>Real:</b> road graph (96k junctions), TD sensor speeds, districts.
<b>Simulated:</b> riders, drivers, surge. Surge is the district EMA at the sim clock.</div>
""",
            unsafe_allow_html=True,
        )
        with st.expander("Trip details", expanded=False):
            st.markdown(
                f"Pickup hub `{o_snap.hub_id}` &middot; drop-off hub `{d_snap.hub_id}`  \n"
                f"Street-model ETA `{_fmt(eta_min, '.1f', ' min')}`  \n"
                f"OD source `{st.session_state.get('od_source', '—')}`",
                unsafe_allow_html=True,
            )

    with map_col:
        try:
            import branca.colormap as cm
            import folium
            from streamlit_folium import st_folium
        except ImportError as e:
            st.error(f"Map deps missing: {e}")
            return

        tile = TILES[basemap]
        m = folium.Map(location=[22.30, 114.18], zoom_start=12, tiles=None, control_scale=True)
        m.get_root().header.add_child(folium.Element(MAP_CSS))
        folium.TileLayer(
            tiles=tile["url"], attr=tile["attr"], name=basemap, max_zoom=19, control=False
        ).add_to(m)

        if surge_mode == "District choropleth" and GEOJSON.exists() and not district_surge.empty:
            surge_map = {
                str(r.district): float(r.smoothed_surge)
                for r in district_surge.itertuples(index=False)
            }
            geo = json.loads(GEOJSON.read_text())
            for feat in geo["features"]:
                dname = feat["properties"].get("dc_eng")
                feat["properties"]["smoothed_surge"] = round(float(surge_map.get(dname, 1.0)), 3)
            colormap = cm.LinearColormap(theme.GOLD_RAMP, vmin=MAP_VMIN, vmax=MAP_VMAX)

            def style_fn(feature: dict) -> dict:
                val = feature["properties"].get("smoothed_surge", 1.0)
                return {
                    "fillColor": colormap(val),
                    "color": theme.MUTED,
                    "weight": 0.8,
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
            _add_scale_legend(
                m,
                title=f"District surge · {clock_txt}",
                vmin=MAP_VMIN,
                vmax=MAP_VMAX,
                colors=theme.GOLD_RAMP,
            )
        elif surge_mode.startswith("Fine") and not grid_100.empty:
            add_fine_grid_layer(m, grid_100, folium, cm)

        if show_hubs:
            for r in hubs.itertuples(index=False):
                folium.CircleMarker(
                    [r.y, r.x],
                    radius=3,
                    color=theme.INK,
                    weight=1,
                    fill=True,
                    fill_color=theme.PAPER,
                    fill_opacity=1,
                    tooltip=f"Hub {r.hub_id} · {r.district}",
                ).add_to(m)

        if show_path and path_coords and len(path_coords) >= 2:
            folium.PolyLine(path_coords, color=theme.PAPER, weight=8, opacity=1).add_to(m)
            folium.PolyLine(path_coords, color=theme.NAVY, weight=4, opacity=1).add_to(m)

        folium.CircleMarker(
            [o_snap.lat, o_snap.lon],
            radius=7,
            color=theme.PAPER,
            weight=2,
            fill=True,
            fill_color=theme.INK,
            fill_opacity=1,
            tooltip=f"Pickup · {o_snap.district}",
        ).add_to(m)
        folium.CircleMarker(
            [d_snap.lat, d_snap.lon],
            radius=7,
            color=theme.INK,
            weight=3,
            fill=True,
            fill_color=theme.PAPER,
            fill_opacity=1,
            tooltip=f"Drop-off · {d_snap.district}",
        ).add_to(m)

        if zoom_mode == "Fit route" and path_coords:
            lats = [c[0] for c in path_coords]
            lons = [c[1] for c in path_coords]
            m.fit_bounds([[min(lats), min(lons)], [max(lats), max(lons)]], padding=(40, 40))
        elif zoom_mode == "Full HK":
            m.fit_bounds(HK_BOUNDS)
        else:
            m.fit_bounds(URBAN_BOUNDS)

        map_state = st_folium(m, width=None, height=600, returned_objects=["last_clicked"])
        st.caption(
            "Filled dot = pickup, ring = drop-off. District colour = simulated surge "
            "(fixed 1.0–2.0× scale). Fine grid = visual estimate only. Click to set "
            f"{click_mode.lower()}."
        )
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

    series = pd.DataFrame()
    if not history.empty:
        series = history.loc[history["district"] == o_snap.district].copy()
        if not series.empty:
            series["window_start"] = pd.to_datetime(series["window_start"])
            series = series.sort_values("window_start")

    t1, t2, t3, t4, t5, t6, t7 = st.tabs(
        ["Demand", "Routing", "Districts", "Calibration", "System", "Experiments", "Data"]
    )
    with t1:
        if series.empty:
            st.info("No surge history: run `make sim-offline`.")
        else:
            window_min = _window_minutes(series)
            c_a, c_b = st.columns([7, 5], gap="large")
            with c_a:
                st.markdown(
                    f'<div class="sec">Surge &middot; {o_snap.district}</div>',
                    unsafe_allow_html=True,
                )
                chart_surge_over_time(series, current_time=str(clock), height=300)
                st.caption("Smoothed (EMA) surge per window. Vertical rule = sim clock.")
            with c_b:
                st.markdown(
                    f'<div class="sec">Requests vs idle drivers &middot; {o_snap.district}</div>',
                    unsafe_allow_html=True,
                )
                chart_supply_vs_demand(series, height=300)
                st.caption(
                    f"Per {window_min}-min window. Idle drivers as a "
                    f"{3 * window_min}-min rolling mean."
                )
        if not history.empty:
            st.markdown(
                '<div class="sec">Mean surge by district and hour</div>', unsafe_allow_html=True
            )
            chart_district_heatmap(history, metric="smoothed_surge", height=470)
            st.caption("Districts ordered Island → Kowloon → New Territories.")

    with t2:
        st.markdown('<div class="sec">This trip</div>', unsafe_allow_html=True)
        st.markdown(
            _readout_html(
                [
                    ("Time-of-day ETA (speed slot)", _fmt(eta_min, ".1f", " min"), False),
                    ("Free-flow ETA", _fmt(ff_min, ".1f", " min"), False),
                    ("Hub-matrix ETA", _fmt(hub_eta_min, ".1f", " min"), False),
                ]
            ),
            unsafe_allow_html=True,
        )
        eta_df = load_eta_by_origin_district()
        if not eta_df.empty:
            st.markdown(
                '<div class="sec">Exact trip time by origin district</div>',
                unsafe_allow_html=True,
            )
            chart_eta_boxplots(eta_df, height=400)
            st.caption("Exact Dijkstra minutes, hub-approximation sample (n=200).")
        if HUB_ETA_BINS.exists():
            st.markdown(
                '<div class="sec">Hub ETA error by trip distance</div>', unsafe_allow_html=True
            )
            st.dataframe(pd.read_csv(HUB_ETA_BINS), use_container_width=True, hide_index=True)
            st.caption(
                "A last-mile hub correction (node to hub access plus hub to node egress) was tried "
                "and removed because it made the error larger than routing hub to hub."
            )
        if JTI_CSV.exists():
            jti = pd.read_csv(JTI_CSV)
            st.caption(
                f"TD Journey Time Indicator check: MAE live {jti['abs_err_live'].mean():.2f} min, "
                f"hub {jti['abs_err_hub'].mean():.2f} min, n={len(jti)}."
            )

    with t3:
        if not district_surge.empty:
            cols = [
                c
                for c in ["district", "smoothed_surge", "raw_ratio", "n_requests", "n_idle"]
                if c in district_surge.columns
            ]
            st.markdown(f'<div class="sec">Districts at {clock_txt}</div>', unsafe_allow_html=True)
            show = district_surge[cols].sort_values("smoothed_surge", ascending=False)
            st.dataframe(show, use_container_width=True, hide_index=True)
        if REFRESH_LOG.exists():
            st.markdown('<div class="sec">Hub-matrix refresh log</div>', unsafe_allow_html=True)
            st.dataframe(pd.read_csv(REFRESH_LOG), use_container_width=True, hide_index=True)

    with t4:
        if SENSITIVITY.exists():
            sens = pd.read_csv(SENSITIVITY)
            st.markdown(
                '<div class="sec">Peak surge: fleet scale × demand scale</div>',
                unsafe_allow_html=True,
            )
            if "fleet_scale" in sens.columns:
                chart_sensitivity_heatmap(sens, metric="peak_surge", height=320)
            st.dataframe(sens, use_container_width=True, hide_index=True)
        if CALIB_BEST.exists():
            st.markdown('<div class="sec">Selected calibration</div>', unsafe_allow_html=True)
            st.json(json.loads(CALIB_BEST.read_text()))

    with t5:
        render_system_tab()

    with t6:
        render_experiments_tab()

    with t7:
        render_data_assumptions_tab()


def _window_minutes(series: pd.DataFrame) -> int:
    """Surge window length in minutes, from the history's window bounds."""
    if {"window_start", "window_end"}.issubset(series.columns) and len(series):
        span = pd.to_datetime(series["window_end"]) - pd.to_datetime(series["window_start"])
        return max(1, int(round(span.dt.total_seconds().median() / 60)))
    return 5


if __name__ == "__main__":
    main()
