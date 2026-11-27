# Hong Kong ride-hailing simulator (COMP4651)

HKUST COMP4651 (Cloud Computing and Big Data) group project. A simulated
ride-hailing system for Hong Kong, built on real public data:

- **Routing** on the real OpenStreetMap road network with real Transport
  Department (TD) detector speeds, using Bellman–Ford on **Apache Spark**.
- **Demand and supply** (riders, drivers) simulated and streamed through
  **Apache Kafka**.
- **Surge pricing** per district computed with **Spark Structured Streaming**.
- A **Streamlit** dashboard for maps, ETAs, surge and experiment results.

All code lives in [`cloudproj/`](cloudproj/). Every reported number comes from
a script in this repo that writes to `cloudproj/results/` (fixed seeds, config
and timestamp recorded in the matching `.meta.json` or CSV columns).

## Real vs simulated data

| Component | Source | Kind |
|-----------|--------|------|
| Road graph (full HKSAR, about 96k nodes) | Geofabrik OSM extract, drive network | Real |
| District boundaries, population, employment | DCD boundaries, 2021 census `DC_21C`, TPEDM 2021 | Real |
| Live and historical road speeds | data.gov.hk TD `rawSpeedVol` detector feed and archive | Real |
| Journey-time validation | TD Journey Time Indicators | Real |
| Ride requests and driver movement | `pipelines/simulator.py` (gravity model + hourly profile) | **Simulated** |
| District surge | Formula applied to simulated request/idle counts | **Simulated inputs**, real math |
| Point / H3 / grid surge layers | Interpolated from district surge | Visual only |
| `results/fixtures/*TEST_ONLY*` | Hand-made | Test fixture only |

Simulation assumptions (state these when presenting results):

1. There is no public Hong Kong taxi trip feed, so origin/destination come from
   a gravity model on district population and employment.
2. The time-of-day demand curve comes from real road traffic: mean vehicles
   per active detector lane, by hour, over 5 weekdays of the TD archive
   (`make demand-profile`; `results/hourly_demand_weights.meta.json`). General
   traffic is a proxy for ride demand, not taxi trips.
3. Fleet size, taxi colour mix and the matching heuristic are simulated.
4. Surge = `clip(1 + k * max(0, requests/idle - 1), 1, cap)`, then EMA
   smoothing over tumbling windows.

## Architecture

```mermaid
flowchart LR
  OSM[OSM drive graph] --> Hubs[54 district hubs]
  TD[TD rawSpeedVol] --> Live[edges_live / speed slots]
  OSM --> Live
  Hubs --> Matrix[hub matrix: Spark Bellman-Ford, NetworkX check]
  Live --> Matrix
  Pop[Census + TPEDM] --> Sim[simulator: SIMULATED riders + drivers]
  Matrix --> Sim
  Sim -->|Kafka| SS[Spark Structured Streaming surge]
  Sim -.->|no Kafka| Off[offline scorer, same math]
  SS --> Hist[results/surge_history.parquet]
  Off --> Hist
  Hist --> Dash[Streamlit dashboard]
  Matrix --> Dash
  Live --> Dash
```

| Folder | Contents |
|--------|----------|
| `cloudproj/pipelines/` | Graph and speed builds, hub matrix, Bellman–Ford (`bf_spark.py`), simulator, surge streaming |
| `cloudproj/app/` | Streamlit dashboard, place search, map snapping, official ETA client |
| `cloudproj/experiments/` | Benchmarks, calibration, validation, plots; `smoke/` has tiny connectivity checks |
| `cloudproj/tests/` | pytest suite |
| `cloudproj/data/` | Static inputs (in git) and generated graph files (not in git) |
| `cloudproj/results/` | Measured outputs used in the report |
| `cloudproj/docs/` | Experiment notes, AWS runbook, fault-tolerance procedure |

## Quick start

Requirements: Python 3.12 (3.13 does not work with the pinned scipy), `make`,
Java 17 for Spark jobs, and Docker Desktop for Kafka. On macOS:

```bash
brew install python@3.12 openjdk@17   # Java is found automatically, no PATH change needed
```

Then:

```bash
make setup        # cloudproj/.venv + requirements-dev.txt
make test         # fast tests (no Kafka, no Spark)
make lint
make help         # all targets
```

If you cloned before 2026-11-05, `main` was reset once (to bring the first
pipeline in through review). Update your copy once with:

```bash
git fetch origin
git switch main
git reset --hard origin/main   # discards local changes on main only
```

Then branch per task: `git switch -c <name>/<task>` (see CONTRIBUTING.md).

### Graph data

The generated files under `cloudproj/data/graph/` (`*.parquet` and the map
layer `*.geojson` files) are too large for git. The dashboard needs them. Get
them one of two ways:

- **Rebuild** (needs internet; downloads OSM and TD data): `make data`.
  Steps run in dependency order: graph, hubs + hub matrix, detector mapping,
  live speeds, historical speeds, speed slots, gazetteer, fine grid, map layers.
  Some steps also rewrite summaries in `cloudproj/results/`, so check
  `git status` afterwards. After a new simulated day, `make viz` refreshes
  only the map layers.
- **Download** the team snapshot: `data_graph.zip` from the shared drive
  https://drive.google.com/drive/folders/1YQB9CEIXKhDkY6E8KRUQynzxjj2blZWf?usp=drive_link , then `unzip data_graph.zip -d cloudproj/data/graph/`.

Tests that need these files skip with a message until they exist.

### Run it

```bash
make sim-offline  # simulated day without Kafka/Spark, seed 4651
                  # (overwrites results/surge_history.parquet)
make demo         # Kafka + Spark surge if Docker works, else offline; then dashboard
make check-java   # confirm Java 17 before any Spark job
make hub-matrix-spark   # hub matrix with chunked Spark Bellman-Ford (~35 min)
```

Other entry points (run from `cloudproj/` with `.venv/bin/python -m ...`):

| Task | Command |
|------|---------|
| Hub-matrix refresh on a speed snapshot | `pipelines.refresh_hub_matrix --edges data/graph/edges_live.parquet --snapshot-id live_default` |
| Surge calibration | `experiments.calibrate_surge --duration-hours 12 --try-prior-if-noisy` |
| Validation metrics | `experiments.run_validation_metrics` |
| Streaming performance | `experiments.run_streaming_perf` |
| Full-day Kafka stream vs offline scorer | `experiments.compare_stream_vs_offline` |
| Live Kafka + Spark load grid | `experiments.run_streaming_grid` |
| Figures | `experiments.make_plots` |
| Legacy Bellman–Ford benchmarks | `experiments.run_bf_eval`, `experiments.run_bf_batch_eval` |

## Status: works today / not yet

| Area | Status | Evidence / notes |
|------|--------|------------------|
| Full-HK OSM graph, districts, 54 hubs | Works | `make graph`, `make hubs` |
| Live speeds from TD detectors | Works | `edges_live.parquet`; leave-one-out in `results/live_speed_loo_summary.csv` |
| Speeds by time of day | Works | 363 archived snapshots (2026-10-28 to 11-03), 95 of 96 15-minute slots; a missing slot is reported, never substituted |
| Hub matrix, Spark Bellman–Ford `frontier_v2` (chunked) | Works | `results/hub_matrix_refresh_log.csv`: free-flow 3,805 rounds / 2,031 s; earlier live 4,000 rounds / 2,070 s. Latest live rerun `live_default_rerun`: 4,000 rounds / 3,001.9 s, 2,916 pairs, max and mean difference vs NetworkX 0.0 s |
| `refresh_hub_matrix` default Spark engine | Rerun confirmed | `live_default_rerun` on `edges_live.parquet` (96,243 nodes, 176,150 edges) matches a fresh NetworkX Dijkstra |
| Offline simulated day + district surge | Works | `make sim-offline` → `results/surge_history.parquet` (1,658 windows, 18 districts); reproduces bit-for-bit |
| Surge calibration and sensitivity | Works | Full-day grid: fleet 0.4, demand 0.3, 15-min windows hit all targets (`results/surge_calibration_best.json`); `results/surge_sensitivity.csv` |
| Simulator as workload generator | Works | 0.4–1.0 M events/s offline up to 4,000 taxis (`results/sim_workload_bench.csv`) |
| Streamlit dashboard | Works | `make demo` |
| Kafka → Spark Structured Streaming surge | Works (synthetic event log) | `experiments.streaming_e2e_check`: all 120 district-windows equal the offline scorer, including after a restart from checkpoint (`results/streaming_e2e_check.csv`). The full-day Kafka vs offline comparison (`experiments.compare_stream_vs_offline` → `results/stream_vs_offline.csv`) is implemented and not run yet. |
| Streaming throughput / latency | **Proxy only** | `results/streaming_perf.csv` rows are offline scoring, not Kafka end-to-end. The live load grid (`experiments.run_streaming_grid` → `results/streaming_grid.csv`) is implemented and not run yet. |
| Bellman–Ford benchmarks (`results/bf_benchmark.csv`, `bf_batch_benchmark.csv`) | Rerun on full HK | 96,243 nodes, 176,150 edges; 50/50 pairs matched NetworkX. Single-source mean seconds at 1/2/4 cores: naive 154.7 / 140.5 / 141.2, frontier 156.3 / 147.7 / 149.0. `frontier_v2` batch 1/10/100 finished at 1 and 4 cores (batch 100: 3,671 s and 1,714 s). Batch 1000 at 4 cores did not finish (disk full). Older Island + Kowloon rows are in `results/archive/` |
| JTI journey-time validation | Weak | Correlation near zero on 27 pairs: anchors are hand-placed and routed hub-to-hub (see EXPERIMENTS) |
| Hub approximation | Coarse | MAE 164 s on 200 random pairs, against the hub matrix the simulator uses (`results/hub_approx_error_summary.csv`) |
| AWS EMR scaling | **Not yet** | Runbook and scripts only (`cloudproj/docs/AWS_RUNBOOK.md`); no resources created |
| Fault-tolerance experiments | Partly | Streaming restart from checkpoint verified by `streaming_e2e_check --mode restart`. Executor kill: clean local-cluster hub BF finished in 2,780.7 s and matched `hub_matrix.parquet` (max difference 0.0 s). The fault run aborted when the killed executor held the `localCheckpoint` blocks, so no recovery penalty was measured (`results/fault_tolerance_log.csv`) |

Rejected approach, kept for the report: adding node→hub access and hub→node
egress on top of the hub matrix raised MAE from 143 s to about 447 s against
exact Dijkstra, so it was removed.

More detail per experiment: [`cloudproj/docs/EXPERIMENTS.md`](cloudproj/docs/EXPERIMENTS.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md): one branch per task, pull requests with
one approval, every number reproducible from a script, synthetic data labelled.

## Spark core and batch-size benchmark (full HK graph)

Setup: AWS t3.large (2 vCPU, 7.6 GiB), Spark local mode, 96,243 nodes, 176,150 edges, commit 1c0d759. One run per cell.

| Cores | Batch | Rounds | Total (s) | Per source (s) |
|---|---|---|---|---|
| 1 | 1  | 375 | 399.9  | 399.9 |
| 2 | 1  | 375 | 327.9  | 327.9 |
| 1 | 10 | 460 | 1253.2 | 125.3 |
| 2 | 10 | 460 | 1022.7 | 102.3 |

![Per-source time](cloudproj/results/figures/spark_cores_batch_benchmark.svg)

Findings:
- A second core gives only about 1.2x, so the job is not purely CPU-bound.
- Batching 10 sources cuts per-source time about 3.2x by sharing Spark overhead.
- Best setting (2 cores, batch 10) is about 3.9x faster per source than 1 core, batch 1.
- Single-machine NetworkX is still about 270x faster per source here (0.37 s), so Spark pays off only for larger graphs or more sources.

Caveats: single runs, no repeats; the 2-core batch-10 run used a 3 GB driver heap (a 4 GB heap was OOM-killed on this 7.6 GiB machine); "2 cores" means 2 local threads, not a multi-node cluster.
