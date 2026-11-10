"""Kafka ride / driver simulator driven by hubs + district pop/employment.

Publishes JSON events whose ``event_time`` is the *simulated* clock.
Wall-clock pacing uses ``simulation.acceleration`` so one day finishes in minutes.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from app.geo_snap import NodeIndex
from pipelines.config import kafka_partitions, load_config
from pipelines.taxi_zones import ALL_CLASSES, can_serve, normalize_class

# ---------------------------------------------------------------------------
# Demand profile: prefer detector-volume calibration; else hand bimodal TOD.
# ---------------------------------------------------------------------------
_FALLBACK_HOURLY = {
    0: 0.15,
    1: 0.10,
    2: 0.08,
    3: 0.08,
    4: 0.12,
    5: 0.25,
    6: 0.55,
    7: 1.20,
    8: 1.80,
    9: 1.10,
    10: 0.70,
    11: 0.65,
    12: 0.75,
    13: 0.70,
    14: 0.65,
    15: 0.70,
    16: 0.90,
    17: 1.40,
    18: 1.85,
    19: 1.30,
    20: 0.95,
    21: 0.70,
    22: 0.45,
    23: 0.25,
}


# Resamples of a drop-off node that equals the pickup node (zero-length trip).
MAX_DROPOFF_RESAMPLES = 10


def load_hourly_profile(path: str | Path | None = None) -> dict[int, float]:
    """Load ``hourly_demand_weights.csv`` if present; else hand-tuned profile."""
    p = Path(path) if path else Path("data/static/hourly_demand_weights.csv")
    if p.exists():
        df = pd.read_csv(p)
        if {"hour", "weight"}.issubset(df.columns) and len(df) >= 12:
            return {int(r.hour): float(r.weight) for r in df.itertuples(index=False)}
    return dict(_FALLBACK_HOURLY)


def reset_topics(bootstrap: str, topics: list[str], *, timeout_s: float = 30.0) -> None:
    """Delete the existing ``topics`` and wait until the broker has removed them.

    A rerun that reads with ``--from-beginning`` would otherwise also read the
    events of every earlier run on the same topics and double-count them.
    Raises ``TimeoutError`` if a topic is still listed after ``timeout_s``.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=10).topics.keys())
    to_delete = [t for t in topics if t in existing]
    if not to_delete:
        return
    for t, fut in admin.delete_topics(to_delete, operation_timeout=timeout_s).items():
        fut.result()
        print(f"deleted topic {t}", flush=True)
    # The broker removes topics asynchronously; recreating one too early fails.
    deadline = time.monotonic() + timeout_s
    while set(to_delete) & set(admin.list_topics(timeout=10).topics.keys()):
        if time.monotonic() > deadline:
            raise TimeoutError(f"Kafka still lists {to_delete} after {timeout_s:.0f}s")
        time.sleep(0.5)


def ensure_topics(bootstrap: str, topics: list[str], *, partitions: int = 1) -> None:
    """Create any missing Kafka topics with ``partitions`` partitions (replication 1).

    An existing topic keeps its partition count; a mismatch is reported, since
    recreating it (``--fresh-topics``) is the only way to change it here.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=10).topics
    for t in topics:
        if t in existing and len(existing[t].partitions) != partitions:
            print(
                f"topic {t} already has {len(existing[t].partitions)} partition(s), "
                f"not {partitions}; rerun with --fresh-topics to recreate it",
                flush=True,
            )
    to_create = [
        NewTopic(t, num_partitions=partitions, replication_factor=1)
        for t in topics
        if t not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for t, fut in futures.items():
        try:
            fut.result()
            print(f"created topic {t}", flush=True)
        except Exception as e:
            # Already exists / race is fine.
            print(f"topic {t}: {e}", flush=True)


def _norm(s: pd.Series) -> pd.Series:
    s = s.astype(float)
    total = float(s.sum())
    if total <= 0:
        return pd.Series([1.0 / len(s)] * len(s), index=s.index)
    return s / total


def build_neighbour_map(districts: list[str], geojson_path: Path | None) -> dict[str, list[str]]:
    """District adjacency for idle drift (GeoJSON touches, else complete graph)."""
    districts = list(districts)
    neighbours = {d: [] for d in districts}
    if geojson_path and geojson_path.exists():
        try:
            import geopandas as gpd

            gdf = gpd.read_file(geojson_path)[["dc_eng", "geometry"]].copy()
            gdf["dc_eng"] = gdf["dc_eng"].astype(str)
            gdf = gdf[gdf["dc_eng"].isin(districts)]
            names = gdf["dc_eng"].tolist()
            geoms = gdf.geometry.tolist()
            # Buffer each polygon once (was once per pair; buffering dominated setup).
            buffered = [g.buffer(1e-9) for g in geoms]
            for i in range(len(geoms)):
                for j in range(i + 1, len(geoms)):
                    if geoms[i].touches(geoms[j]) or geoms[i].intersects(buffered[j]):
                        neighbours[names[i]].append(names[j])
                        neighbours[names[j]].append(names[i])
        except Exception as e:
            print(f"neighbour geo fallback ({e})", flush=True)
    for d in districts:
        if not neighbours[d]:
            neighbours[d] = [x for x in districts if x != d]
        else:
            neighbours[d] = sorted(set(neighbours[d]))
    return neighbours


@dataclass
class Driver:
    """One simulated taxi. ``target_*`` is where it is heading now; ``trip_*``
    is the passenger drop-off it continues to after reaching a pickup."""

    driver_id: str
    district: str
    hub: int
    state: str = "idle"  # idle | to_pickup | on_trip
    taxi_class: str = "red"
    busy_until: datetime | None = None
    target_district: str | None = None
    target_hub: int | None = None
    # Precise map position (snapped OSM node).
    node_id: int | None = None
    lon: float | None = None
    lat: float | None = None
    target_node_id: int | None = None
    target_lon: float | None = None
    target_lat: float | None = None
    # Drop-off of the matched request, set at match time and used on pickup.
    # ``trip_dest_hub is None`` means the current move is an idle drift.
    trip_dest_district: str | None = None
    trip_dest_hub: int | None = None
    trip_dest_node_id: int | None = None
    trip_dest_lon: float | None = None
    trip_dest_lat: float | None = None
    trip_seconds: float = 600.0
    matched_request: str | None = None


@dataclass
class SimState:
    cfg: dict
    rng: Any
    hubs_by_district: dict[str, list[int]]
    hub_district: dict[int, str]
    travel: dict[tuple[int, int], float]
    pop_w: dict[str, float]
    emp_w: dict[str, float]
    neighbours: dict[str, list[str]]
    node_index: NodeIndex | None = None
    coordinate_mode: bool = True
    drivers: list[Driver] = field(default_factory=list)
    request_seq: int = 0
    # Hour -> demand weight; read once on the first tick (see expected_requests).
    hourly_profile: dict[int, float] | None = None
    # Dense hub-to-hub travel table for vectorised matching (built on first use).
    hub_pos: dict[int, int] | None = None
    travel_table: np.ndarray | None = None


def load_sim_inputs(cfg: dict) -> SimState:
    """Build the initial ``SimState`` from hubs, hub matrix and district weights.

    Places ``fleet_size * fleet_scale`` drivers with a seeded RNG.
    """
    paths = cfg["paths"]
    hubs = pd.read_parquet(paths["hubs"])
    matrix = pd.read_parquet(paths["hub_matrix"])
    pop_emp = pd.read_csv(paths["population_employment"])

    hubs_by_district: dict[str, list[int]] = (
        hubs.groupby("district")["hub_id"].apply(lambda s: sorted(int(x) for x in s)).to_dict()
    )
    hub_district = {int(r.hub_id): str(r.district) for r in hubs.itertuples(index=False)}
    travel = {
        (int(r.src_hub), int(r.dst_hub)): float(r.seconds) for r in matrix.itertuples(index=False)
    }

    # Keep only districts that appear in the hub table.
    pop_emp = pop_emp[pop_emp["district"].isin(hubs_by_district)].copy()
    pop_emp["pop_w"] = _norm(pop_emp["population"])
    pop_emp["emp_w"] = _norm(pop_emp["employment"])
    pop_w = dict(zip(pop_emp["district"], pop_emp["pop_w"]))
    emp_w = dict(zip(pop_emp["district"], pop_emp["emp_w"]))

    geo = Path("data/static/census_dcd/dcd_layer0.geojson")
    neighbours = build_neighbour_map(list(hubs_by_district), geo)

    seed = int(cfg["simulation"]["random_seed"])
    rng = random.Random(seed)
    raw_classes = list(cfg["simulation"].get("taxi_classes") or list(ALL_CLASSES))
    classes = [normalize_class(c) for c in raw_classes]
    # Default mix (used when the config sets no weights) dates from the older
    # Island+Kowloon graph: mostly red, a minority of green/blue.
    class_weights = cfg["simulation"].get("taxi_class_weights") or {
        "red": 0.85,
        "green": 0.10,
        "blue": 0.05,
    }
    weights = [float(class_weights.get(c, 0.01)) for c in classes]
    fleet_scale = float(cfg["simulation"].get("fleet_scale", 1.0))
    fleet = max(1, int(round(int(cfg["simulation"]["fleet_size"]) * fleet_scale)))
    districts = list(hubs_by_district.keys())
    coordinate_mode = bool(cfg["simulation"].get("coordinate_mode", True))
    node_index = NodeIndex() if coordinate_mode else None
    drivers: list[Driver] = []
    for i in range(fleet):
        d = rng.choice(districts)
        hub = rng.choice(hubs_by_district[d])
        taxi_class = rng.choices(classes, weights=weights, k=1)[0]
        node_id = lon = lat = None
        if node_index is not None:
            snap = node_index.sample_in_district(d, rng)
            hub = snap.hub_id
            node_id, lon, lat = snap.node_id, snap.lon, snap.lat
        drivers.append(
            Driver(
                driver_id=f"D{i:04d}",
                district=d,
                hub=int(hub),
                taxi_class=taxi_class,
                node_id=node_id,
                lon=lon,
                lat=lat,
            )
        )

    return SimState(
        cfg=cfg,
        rng=rng,
        hubs_by_district=hubs_by_district,
        hub_district=hub_district,
        travel=travel,
        pop_w=pop_w,
        emp_w=emp_w,
        neighbours=neighbours,
        node_index=node_index,
        coordinate_mode=coordinate_mode,
        drivers=drivers,
    )


def travel_seconds(state: SimState, src_hub: int, dst_hub: int) -> float:
    """Hub-to-hub travel time; 60 s within a hub, 900 s if the pair is missing."""
    if src_hub == dst_hub:
        return 60.0  # short local reposition
    return float(state.travel.get((src_hub, dst_hub), 900.0))


def sample_district(state: SimState, weights: dict[str, float]) -> str:
    """Draw a district with probability proportional to ``weights``."""
    districts = list(weights.keys())
    w = [max(float(weights[d]), 0.0) for d in districts]
    return state.rng.choices(districts, weights=w, k=1)[0]


def sample_hub(state: SimState, district: str) -> int:
    """Draw a random hub in ``district``."""
    return int(state.rng.choice(state.hubs_by_district[district]))


def is_morning(sim_t: datetime) -> bool:
    """True before noon (home to work demand), else evening (work to home)."""
    # Morning commute window emphasises home→work; evening the reverse.
    return sim_t.hour < 12


def expected_requests(state: SimState, sim_t: datetime, tick_seconds: int) -> float:
    """Expected ride requests in one tick: base rate x demand scale x hourly weight."""
    sim = state.cfg["simulation"]
    base = float(sim["base_requests_per_minute"]) * float(sim["demand_scale"])
    if state.hourly_profile is None:
        profile_path = state.cfg.get("paths", {}).get("hourly_demand_weights")
        state.hourly_profile = load_hourly_profile(profile_path)
    profile = state.hourly_profile.get(sim_t.hour, 0.5)
    return base * profile * (tick_seconds / 60.0)


def sample_request_count(state: SimState, lam: float) -> int:
    """Requests arriving in one tick: Poisson(``lam``), drawn from ``state.rng``.

    Knuth's method below 30, normal approximation above. Shared by the Kafka
    simulator and the offline path so the same seed gives the same demand.
    """
    if lam < 30:
        k = 0
        p = 1.0
        exp_l = math.exp(-lam)
        while p > exp_l:
            k += 1
            p *= state.rng.random()
        return max(0, k - 1)
    return max(0, int(round(state.rng.gauss(lam, lam**0.5))))


def produce_json(producer: Producer, topic: str, key: str, payload: dict) -> None:
    """Send ``payload`` as JSON, adding a wall-clock ``produced_at`` timestamp."""
    payload = dict(payload)
    # Wall-clock timestamp for end-to-end latency; event_time remains simulated.
    payload["produced_at"] = datetime.now(timezone.utc).isoformat()
    producer.produce(
        topic,
        key=key.encode("utf-8"),
        value=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
    )


def emit_request(state: SimState, producer: Producer, topic: str, sim_t: datetime) -> dict:
    """Create and publish one ride request.

    Mornings draw origins by population and destinations by employment; evenings reverse it.
    """
    state.request_seq += 1
    morning = is_morning(sim_t)
    if morning:
        origin_d = sample_district(state, state.pop_w)
        dest_d = sample_district(state, state.emp_w)
    else:
        origin_d = sample_district(state, state.emp_w)
        dest_d = sample_district(state, state.pop_w)

    if state.coordinate_mode and state.node_index is not None:
        o = state.node_index.sample_in_district(origin_d, state.rng)
        d = state.node_index.sample_in_district(dest_d, state.rng)
        # Avoid identical pickup/drop-off nodes (bounded retries; was a single retry).
        for _ in range(MAX_DROPOFF_RESAMPLES):
            if o.node_id != d.node_id:
                break
            d = state.node_index.sample_in_district(dest_d, state.rng)
        origin_hub, dest_hub = o.hub_id, d.hub_id
        payload = {
            "request_id": f"R{state.request_seq:08d}",
            "event_time": sim_t.isoformat(),
            "origin_district": origin_d,
            "origin_hub": int(origin_hub),
            "origin_node_id": int(o.node_id),
            "origin_lon": float(o.lon),
            "origin_lat": float(o.lat),
            "dest_district": dest_d,
            "dest_hub": int(dest_hub),
            "dest_node_id": int(d.node_id),
            "dest_lon": float(d.lon),
            "dest_lat": float(d.lat),
        }
    else:
        origin_hub = sample_hub(state, origin_d)
        dest_hub = sample_hub(state, dest_d)
        if origin_hub == dest_hub and len(state.hubs_by_district[dest_d]) > 1:
            dest_hub = sample_hub(state, dest_d)
        payload = {
            "request_id": f"R{state.request_seq:08d}",
            "event_time": sim_t.isoformat(),
            "origin_district": origin_d,
            "origin_hub": int(origin_hub),
            "dest_district": dest_d,
            "dest_hub": int(dest_hub),
        }
    produce_json(producer, topic, payload["request_id"], payload)
    return payload


def emit_driver(producer: Producer, topic: str, sim_t: datetime, driver: Driver) -> None:
    """Publish one driver location/state event."""
    payload = {
        "driver_id": driver.driver_id,
        "event_time": sim_t.isoformat(),
        "district": driver.district,
        "hub": int(driver.hub),
        "state": driver.state,
        "taxi_class": driver.taxi_class,
    }
    if driver.node_id is not None:
        payload["node_id"] = int(driver.node_id)
        payload["lon"] = float(driver.lon) if driver.lon is not None else None
        payload["lat"] = float(driver.lat) if driver.lat is not None else None
    produce_json(producer, topic, driver.driver_id, payload)


def assign_idle_drivers(
    state: SimState,
    open_requests: list[dict],
    sim_t: datetime,
) -> None:
    """Match zone-eligible idle drivers by shortest hub travel time to pickup.

    Requests are served in order; each takes the eligible idle driver with the
    smallest hub travel time to the pickup, ties going to the driver listed
    first (as ``min`` over the driver list would). Vectorised with numpy.
    """
    idle = [d for d in state.drivers if d.state == "idle"]
    if not idle:
        return
    still_open: list[dict] = []
    classes = sorted({d.taxi_class for d in idle})
    cls_code = np.array([classes.index(d.taxi_class) for d in idle])
    pos, table = _travel_table(state)
    idle_rows = np.array([pos.get(int(d.hub), -1) for d in idle])
    taken = np.zeros(len(idle), dtype=bool)
    for req in open_requests:
        origin_d = req["origin_district"]
        dest_d = req.get("dest_district")
        ok_codes = [i for i, c in enumerate(classes) if can_serve(c, origin_d, dest_d)]
        eligible = ~taken & np.isin(cls_code, ok_codes)
        if not eligible.any():
            still_open.append(req)
            continue
        pickup_hub = int(req["origin_hub"])
        col = pos.get(pickup_hub)
        if col is not None and (idle_rows >= 0).all():
            cost = table[idle_rows, col]
        else:  # hub outside the matrix: same per-driver lookup as travel_seconds
            cost = np.array([travel_seconds(state, d.hub, pickup_hub) for d in idle])
        k = int(np.argmin(np.where(eligible, cost, np.inf)))
        taken[k] = True
        driver = idle[k]
        pickup_s = travel_seconds(state, driver.hub, pickup_hub)
        trip_s = travel_seconds(state, pickup_hub, int(req["dest_hub"]))
        driver.state = "to_pickup"
        driver.target_district = origin_d
        driver.target_hub = pickup_hub
        driver.target_node_id = req.get("origin_node_id")
        driver.target_lon = req.get("origin_lon")
        driver.target_lat = req.get("origin_lat")
        driver.busy_until = sim_t + timedelta(seconds=pickup_s)
        driver.trip_dest_district = dest_d
        driver.trip_dest_hub = int(req["dest_hub"])
        driver.trip_dest_node_id = req.get("dest_node_id")
        driver.trip_dest_lon = req.get("dest_lon")
        driver.trip_dest_lat = req.get("dest_lat")
        driver.trip_seconds = trip_s
        driver.matched_request = req.get("request_id")
    open_requests[:] = still_open


def _travel_table(state: SimState) -> tuple[dict[int, int], np.ndarray]:
    """Dense ``travel_seconds`` table over all known hubs, built once per run."""
    if state.travel_table is None or state.hub_pos is None:
        hubs = sorted(
            set(state.hub_district) | {a for a, _ in state.travel} | {b for _, b in state.travel}
        )
        pos = {h: i for i, h in enumerate(hubs)}
        table = np.full((len(hubs), len(hubs)), 900.0)
        for (a, b), sec in state.travel.items():
            table[pos[a], pos[b]] = float(sec)
        np.fill_diagonal(table, 60.0)  # travel_seconds: same hub -> 60 s
        state.hub_pos, state.travel_table = pos, table
    return state.hub_pos, state.travel_table


def count_zone_blocked(open_requests: list[dict], drivers: list[Driver]) -> int:
    """Open requests that no idle driver's taxi class may serve (0 if none idle)."""
    idle_classes = {d.taxi_class for d in drivers if d.state == "idle"}
    if not idle_classes:
        return 0
    return sum(
        1
        for req in open_requests
        if not any(
            can_serve(c, req["origin_district"], req.get("dest_district")) for c in idle_classes
        )
    )


def update_drivers(state: SimState, sim_t: datetime) -> None:
    """Advance every driver one tick: idle drift, pickup arrival, trip completion."""
    for driver in state.drivers:
        if driver.state == "idle":
            # Occasional random drift to a neighbouring district.
            if state.rng.random() < 0.05:
                nbrs = state.neighbours.get(driver.district) or [
                    d for d in state.hubs_by_district if d != driver.district
                ]
                if nbrs:
                    nd = state.rng.choice(nbrs)
                    if state.node_index is not None:
                        snap = state.node_index.sample_in_district(nd, state.rng)
                        nh = snap.hub_id
                        driver.target_node_id = snap.node_id
                        driver.target_lon = snap.lon
                        driver.target_lat = snap.lat
                    else:
                        nh = sample_hub(state, nd)
                    drift_s = travel_seconds(state, driver.hub, nh)
                    driver.state = "to_pickup"  # repositioning as light movement
                    driver.target_district = nd
                    driver.target_hub = nh
                    driver.busy_until = sim_t + timedelta(seconds=max(drift_s, 60.0))
                    driver.trip_dest_district = None
                    driver.trip_dest_hub = None
                    driver.trip_seconds = 0.0
            continue

        if driver.busy_until is None or sim_t < driver.busy_until:
            continue

        if driver.state == "to_pickup":
            # Arrived at pickup (or finished idle drift).
            driver.district = driver.target_district or driver.district
            driver.hub = int(driver.target_hub if driver.target_hub is not None else driver.hub)
            if driver.target_node_id is not None:
                driver.node_id = int(driver.target_node_id)
                driver.lon = driver.target_lon
                driver.lat = driver.target_lat
            trip_hub = driver.trip_dest_hub
            if trip_hub is None:
                driver.state = "idle"
                driver.busy_until = None
                driver.target_district = None
                driver.target_hub = None
                driver.target_node_id = None
            else:
                driver.state = "on_trip"
                driver.target_district = driver.trip_dest_district
                driver.target_hub = int(trip_hub)
                driver.target_node_id = driver.trip_dest_node_id
                driver.target_lon = driver.trip_dest_lon
                driver.target_lat = driver.trip_dest_lat
                driver.busy_until = sim_t + timedelta(seconds=float(driver.trip_seconds))
        elif driver.state == "on_trip":
            driver.district = driver.target_district or driver.district
            driver.hub = int(driver.target_hub if driver.target_hub is not None else driver.hub)
            if driver.target_node_id is not None:
                driver.node_id = int(driver.target_node_id)
                driver.lon = driver.target_lon
                driver.lat = driver.target_lat
            driver.state = "idle"
            driver.busy_until = None
            driver.target_district = None
            driver.target_hub = None
            driver.target_node_id = None
            driver.trip_dest_district = None
            driver.trip_dest_hub = None


def run(cfg_path: str = "config.yaml", *, fresh_topics: bool = False) -> None:
    """Run the paced simulator and publish requests and driver events to Kafka.

    With ``fresh_topics``, first delete this config's request, driver and surge
    topics so the run starts from empty topics.
    """
    cfg = load_config(cfg_path)
    kcfg = cfg["kafka"]
    sim = cfg["simulation"]
    bootstrap = kcfg["bootstrap_servers"]
    topic_req = kcfg["topic_requests"]
    topic_drv = kcfg["topic_drivers"]

    if fresh_topics:
        reset_topics(bootstrap, [topic_req, topic_drv, kcfg.get("topic_surge", "surge-prices")])
    ensure_topics(bootstrap, [topic_req, topic_drv], partitions=kafka_partitions(cfg))
    state = load_sim_inputs(cfg)

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "linger.ms": 20,
            "acks": "1",
        }
    )

    start = datetime.fromisoformat(sim["start_time"])
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone(timedelta(hours=8)))
    duration = timedelta(hours=float(sim["duration_hours"]))
    end = start + duration
    tick = int(sim["tick_seconds"])
    accel = float(sim["acceleration"])
    wall_per_tick = tick / accel

    print(
        f"Simulating {sim['duration_hours']}h from {start.isoformat()} "
        f"accel={accel}x tick={tick}s fleet={len(state.drivers)} "
        f"(~{duration.total_seconds() / accel / 60:.1f} wall minutes)",
        flush=True,
    )

    open_requests: list[dict] = []
    sim_t = start
    last_flush = time.perf_counter()
    n_req = 0
    n_drv = 0
    n_matched = 0
    n_zone_blocked = 0
    class_counts = Counter(d.taxi_class for d in state.drivers)
    print(f"fleet mix: {dict(class_counts)}", flush=True)

    while sim_t < end:
        tick_start_wall = time.perf_counter()

        # 1) Generate ride requests for this tick (Poisson).
        lam = expected_requests(state, sim_t, tick)
        n = sample_request_count(state, lam)

        for _ in range(n):
            req = emit_request(state, producer, topic_req, sim_t)
            open_requests.append(req)
            n_req += 1

        # Cap queue so backlog cannot grow without bound in demo runs.
        if len(open_requests) > 500:
            open_requests = open_requests[-500:]

        # 2) Advance driver agents; match idle drivers to requests.
        update_drivers(state, sim_t)
        before_open = len(open_requests)
        n_zone_blocked += count_zone_blocked(open_requests, state.drivers)
        assign_idle_drivers(state, open_requests, sim_t)
        n_matched += max(0, before_open - len(open_requests))

        # 3) Publish driver locations each tick.
        for driver in state.drivers:
            emit_driver(producer, topic_drv, sim_t, driver)
            n_drv += 1

        producer.poll(0)
        now = time.perf_counter()
        if now - last_flush > 1.0:
            producer.flush(5)
            last_flush = now
            print(
                f"sim={sim_t.isoformat()} req_total={n_req} "
                f"open={len(open_requests)} drv_events={n_drv}",
                flush=True,
            )

        sim_t += timedelta(seconds=tick)
        # Pace wall clock to match acceleration (skip sleep if already behind).
        elapsed = time.perf_counter() - tick_start_wall
        sleep_for = wall_per_tick - elapsed
        if sleep_for > 0:
            time.sleep(sleep_for)

    producer.flush(10)
    print(
        f"DONE sim_end={end.isoformat()} requests={n_req} matched≈{n_matched} "
        f"zone_blocked_ticks={n_zone_blocked} driver_events={n_drv} "
        f"open_left={len(open_requests)}",
        flush=True,
    )


def main() -> None:
    """CLI entry point: ``python -m pipelines.simulator`` (see module docstring)."""
    ap = argparse.ArgumentParser(description="HK hub-based Kafka ride simulator")
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument(
        "--fresh-topics",
        action="store_true",
        help="Delete this config's Kafka topics first, so a rerun starts from empty topics",
    )
    args = ap.parse_args()
    run(args.config, fresh_topics=args.fresh_topics)


if __name__ == "__main__":
    main()
