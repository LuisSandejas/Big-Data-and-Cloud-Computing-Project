# COMP4651 cloudproj — HK simulated ride-hailing

Spark Bellman–Ford routing · Kafka demand/supply simulator · Structured Streaming surge · Streamlit/Folium dashboard · AWS scaling (planned).

**Integrity rule:** every reported number/plot comes from `results/` produced by a script (fixed seeds, config + timestamp in meta). Demand, drivers and surge counts are **synthetic** and labelled as such.

## Layout

Code is grouped by job. Run everything from this `cloudproj/` directory.

| Folder | What lives there |
|--------|------------------|
| `app/` | Streamlit dashboard, search, map snap, official ETA, presets |
| `pipelines/` | Graph, speeds, hub matrix, Kafka/Spark surge, simulator |
| `experiments/` | Benchmarks, calibration, validation, plots |
| `experiments/smoke/` | Tiny Kafka / Bellman–Ford connectivity checks |
| `tests/` | Unit checks |
| `scripts/` | AWS EMR helper shells only |
| `docs/` | Experiment notes and AWS runbook |
| `data/`, `results/` | Inputs and measured outputs (unchanged) |

Root keepers: `dashboard.py` (thin Streamlit entry), `run_demo.sh`, `run_phase0_sim_day.sh`, configs, `cloudproj_paths.py`.

## Architecture

```mermaid
flowchart LR
  OSM[OSM drive graph] --> Hubs[54 hubs]
  TD[TD rawSpeedVol] --> Live[edges_live]
  OSM --> Live
  Hubs --> Matrix[hub_matrix BF/NX]
  Live --> Matrix
  Pop[TPEDM pop/emp] --> Sim[Kafka simulator SYNTHETIC]
  Sim --> SS[surge_stream / offline scorer]
  SS --> Hist[results/surge_history.parquet]
  Hist --> Dash[Streamlit dashboard]
  Matrix --> Dash
  Live --> Dash
```

## Data provenance

| Asset | Source | Real / synthetic |
|-------|--------|------------------|
| Road graph | Geofabrik OSM HK, drive-filtered | Real |
| Districts | DCD GeoJSON + census/TPEDM | Real stats |
| Detector speeds | data.gov.hk `rawSpeedVol` | Real |
| JTI times | TD Journey Time Indicators | Real |
| Ride requests / drivers | `pipelines.simulator` gravity+TOD | **Synthetic** |
| District surge | Kafka/`run_sim_surge_offline` counts → formula | **Synthetic inputs**, real math |
| Point/H3/grid surge | IDW from district peaks | Interpolated viz only |
| `results/fixtures/surge_all18_seed_TEST_ONLY.csv` | Hand seed | **Test fixture only** |

### Synthetic assumptions (must cite in talk)

1. No public HK taxi trip feed → OD from district pop/employment gravity.
2. Hourly demand weights hand-tuned / detector-volume optional.
3. Fleet size, taxi colour mix, matching heuristic are simulated.
4. Surge = `clip(1+k*max(0,req/idle-1),1,cap)` + EMA on windowed counts.
5. Fine map layers are **interpolated** from district peaks (clipped to max district peak).

## Quick demo

```bash
cd cloudproj
./run_demo.sh          # Kafka if Docker works, else offline history + dashboard
# or:
.venv/bin/python -m streamlit run dashboard.py
.venv/bin/python -m streamlit run app/dashboard.py
```

Phase-0 full simulated day (18 districts):

```bash
./run_phase0_sim_day.sh config_phase0_day.yaml
# Offline path used when Docker Desktop unavailable:
.venv/bin/python -m pipelines.run_sim_surge_offline --config config_phase0_day.yaml
```

## Hub matrix

```bash
# Baseline (validation)
.venv/bin/python -m pipelines.build_hub_matrix --engine nx --skip-assign

# Course engine — chunked Spark BF (run in a normal Terminal if agent sandbox blocks Java DNS)
source ~/.local/jdk17.env && export SPARK_LOCAL_IP=127.0.0.1
.venv/bin/python -m pipelines.build_hub_matrix_spark --chunk-size 6

# Refresh snapshots — Spark BF frontier_v2 is the default engine; NX validates
source ~/.local/jdk17.env && export SPARK_LOCAL_IP=127.0.0.1
.venv/bin/python -m pipelines.refresh_hub_matrix --edges data/graph/edges.parquet --snapshot-id freeflow_static
.venv/bin/python -m pipelines.refresh_hub_matrix --edges data/graph/edges_live.parquet --snapshot-id live_default
# Log: results/hub_matrix_refresh_log.csv (engine, rounds, wall_seconds, nx_max_abs_diff_seconds)
```

## Speeds by time of day

```bash
.venv/bin/python -m pipelines.download_historical_speeds --days 7 --every-min 15
.venv/bin/python -m pipelines.build_speed_slots
# Dashboard clock picks data/graph/speed_slots/edges_HHMM.parquet
```

Current build covers 2026-10-28 through 2026-11-03: 363 archived
`rawSpeedVol` snapshots and 95 available 15-minute time-of-day slots. A missing
slot is reported as **“no matching-time speeds”**; the dashboard does not
substitute another time of day or show a vs-free-flow delta.

## Surge calibration

```bash
.venv/bin/python -m experiments.calibrate_surge --duration-hours 12 --try-prior-if-noisy
# Evidence grid (untouched by plot cosmetics): results/surge_sensitivity.csv
```

Selected exact target hit: `fleet_scale=0.5`, `demand_scale=0.6`,
10-minute windows, no additive prior. Calibration run: off-peak mean surge
1.036, busiest-five rush ratio≥1 share 20.3%, all-window surge>1.2 share
5.45%, and peak-hour on-trip utilisation 64.0%.


## Validation / plots

```bash
.venv/bin/python -m experiments.run_validation_metrics
.venv/bin/python -m experiments.run_streaming_perf
.venv/bin/python -m experiments.make_plots
.venv/bin/python -m tests.test_week2_units
```

## Phase status

Detailed consolidated notes: `docs/EXPERIMENTS.md`.

| Phase | Status |
|-------|--------|
| 0 Integrity | **DONE** (Kafka blocked → offline surge_history, 18 districts) |
| 1 Spark BF hub | **DONE** — chunked frontier_v2 runs completed; NetworkX max difference 0.0 s |
| 2 Validation | **DONE** (JTI 1 daypart honest; LOO; hub approx n=200; surge sensitivity) |
| 3 Streaming perf | **DONE** offline proxy CSV; Kafka live rows pending Docker |
| 4 AWS | **Runbook+scripts only** — no resources created |
| 5 Fault tolerance | **Docs ready** — experiments pending Spark/Kafka |
| 6 Closed loop | **SKIPPED** (optional; phases 0–5 not all green by day 8) |
| 7 Demo/packaging | **DONE** run_demo, make_plots, README |

## Known limitations

- Docker Desktop failed to launch in this environment → no live Kafka streaming for Phase 0/3/5.
- Agent sandbox may block Spark JVM `getLocalHost` → run hub refresh with `SPARK_LOCAL_IP=127.0.0.1` (and hostname in `/etc/hosts` if needed).
- JTI anchors sparse; correlation near zero on current 27 OD pairs — report honestly.
- Hub approx MAE ~143–152 s on random pairs — coarse hub shortcut.
- **Last-mile hub correction rejected:** adding node→hub access + hub→node egress on top of the hub matrix raised MAE from **143 s → ~447 s** vs exact Dijkstra (hub detour ≠ shortest path). Removed from the dashboard and `results/`; hub error-by-distance-bin table is kept.

## Java 17

```bash
source ~/.local/jdk17.env
java -version
```
