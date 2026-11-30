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

## The project at a glance

| What the course asks for | What we built and measured | Evidence |
|---|---|---|
| Several big-data / cloud technologies working together | OSM + TD data pipelines → Spark Bellman–Ford (batch) → simulator → Kafka → Spark Structured Streaming → Streamlit; Spark jobs also run on EC2 and on an EMR (YARN) cluster | Architecture below; `make demo`; `cloudproj/aws_setup_notes.md` |
| Real public data | Full Hong Kong OSM road graph (96,243 nodes, 176,150 edges), TD detector speeds (live feed and 7-day archive), census and TPEDM, OSM traffic signals, official TD ETAs | [Real vs simulated data](#real-vs-simulated-data) |
| Performance across workloads | Spark Bellman–Ford over cores, batch sizes, two machines and an EMR cluster; live streaming load grid over trigger and load; simulator throughput; hub-matrix refresh | [Status](#status-works-today--not-yet), [Spark benchmark](#spark-core-and-batch-size-benchmark-full-hk-graph), `cloudproj/docs/EXPERIMENTS.md` |
| Correctness | Spark hub matrix vs NetworkX: max difference 0.0 s on 2,916 pairs. Kafka + Spark day vs offline scorer: all 1,605 emitted district-windows identical. Late / out-of-order events tested against the watermark | `results/hub_matrix_refresh_log.csv`, `results/stream_vs_offline.csv`, `tests/test_surge_watermark.py` |
| Fault tolerance | Stream killed with SIGKILL and restarted on its checkpoint: back in 3.6–4.9 s, output identical, no duplicate surge messages. Executor kill during batch BF: job aborted (reported as a negative result) | `results/streaming_recovery.csv`, `results/fault_tolerance_log.csv`, `cloudproj/docs/FAULT_TOLERANCE.md` |
| Checked against reality | Our ETAs vs the official TD ETA on EC2: 6.1–6.8 min too fast with speeds alone; an effective 45 s per traffic light cut the error to 2.5–3.1 min (held-out check agrees) | `results/eta_vs_tdas_summary.csv`, [Traffic-signal delays](cloudproj/docs/EXPERIMENTS.md#traffic-signal-delays) |
| Reproducible engineering | `make` targets for the pipeline steps, fixed seeds, run metadata (seed, commit, timestamp) in the results files, 134 tests (Spark and Kafka included), GitHub Actions CI on every pull request | `Makefile`, `cloudproj/tests/`, `.github/workflows/ci.yml` |
| Own code identified | Who built what, plus third-party libraries and data | [Who did what](#who-did-what) |

## Real vs simulated data

| Component | Source | Kind |
|-----------|--------|------|
| Road graph (full HKSAR, about 96k nodes) | Geofabrik OSM extract, drive network | Real |
| District boundaries, population, employment | DCD boundaries, 2021 census `DC_21C`, TPEDM 2021 | Real |
| Live and historical road speeds | data.gov.hk TD `rawSpeedVol` detector feed and archive | Real |
| Journey-time validation | TD Journey Time Indicators | Real |
| Traffic signals | OSM `highway=traffic_signals` nodes (same extract as the graph) | Real (coverage depends on OSM mappers); the delay per signal is a parameter, not measured |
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
| `cloudproj/aws_setup_notes.md` | What ran on AWS: instances, EMR release, `spark-submit` command, cost, termination |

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
  live speeds, historical speeds, speed slots, demand profile, gazetteer,
  traffic signals, fine grid, map layers.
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
| Hourly demand curve from detector volumes | `make demand-profile` |
| Surge calibration (as used for the current results) | `experiments.calibrate_surge --duration-hours 24 --fresh --fleet-scales 0.3 0.4 0.5 0.6 0.7 0.8 --demand-scales 0.25 0.3 0.35 0.4 0.45 0.5 0.6` |
| Fleet x demand sensitivity | `experiments.run_surge_sensitivity --fresh` |
| Validation metrics | `experiments.run_validation_metrics` |
| Hub ETA error by distance | `experiments.run_hub_eta_eval --n-pairs 500 --seed 4651` |
| Simulator throughput | `experiments.sim_workload_bench --fresh` |
| Streaming check on a fixed log (incl. restart) | `experiments.streaming_e2e_check --mode single` / `--mode restart` |
| Full-day Kafka stream vs offline scorer | `experiments.compare_stream_vs_offline` |
| Live Kafka + Spark load grid | `experiments.run_streaming_grid` |
| Streaming crash recovery | `experiments.streaming_recovery` |
| Streaming performance (offline proxy) | `experiments.run_streaming_perf` |
| Bellman–Ford benchmarks | `experiments.run_bf_eval`, `experiments.run_bf_batch_eval` |
| Bellman–Ford on EMR (YARN) | `spark-submit ... experiments/run_bf_cluster.py --batch-size N` (full command in `cloudproj/aws_setup_notes.md`); needs `results/bf_batch_source_pool.txt`, written by `experiments.run_bf_batch_eval` (seed 4651) |
| Traffic signals matched to the graph | `make signals` |
| Our ETA (with / without signal delay) vs the official TD ETA | `make eta-vs-tdas` (needs a network where TDAS answers, e.g. EC2) |
| Figures | `experiments.make_plots` |

## Status: works today / not yet

| Area | Status | Evidence / notes |
|------|--------|------------------|
| Full-HK OSM graph, districts, 54 hubs | Works | `make graph`, `make hubs` |
| Live speeds from TD detectors | Works | `edges_live.parquet`; leave-one-out in `results/live_speed_loo_summary.csv` |
| Speeds by time of day | Works | 363 archived snapshots (2026-10-28 to 11-03), 95 of 96 15-minute slots; a missing slot is reported, never substituted |
| Hub matrix, Spark Bellman–Ford `frontier_v2` (chunked) | Works | Free-flow 3,805 rounds / 2,030.9 s; latest live rerun `live_default_rerun` 4,000 rounds / 3,001.9 s; 2,916 hub pairs, max difference vs NetworkX 0.0 s (`results/hub_matrix_refresh_log.csv`) |
| `refresh_hub_matrix` default Spark engine | Rerun, works | `live_default_rerun` on `edges_live.parquet` (96,243 nodes, 176,150 edges), max and mean difference vs NetworkX 0.0 s (`results/hub_matrix_refresh_log.csv`) |
| Offline simulated day + district surge | Works | `make sim-offline` → `results/surge_history.parquet` (1,658 windows, 18 districts); reproduces bit-for-bit |
| Surge calibration and sensitivity | Works | Full-day grid: fleet 0.4, demand 0.3, 15-min windows hit all targets (`results/surge_calibration_best.json`); `results/surge_sensitivity.csv` |
| Simulator as workload generator | Works | 0.4–1.0 M events/s offline up to 4,000 taxis (`results/sim_workload_bench.csv`) |
| Streamlit dashboard | Works | `make demo` |
| Kafka → Spark Structured Streaming surge | Works, full simulated day | Simulator → Kafka → Spark for the whole day: all 1,605 district-windows the stream emitted are identical to the offline scorer (counts, surge, smoothed surge; 0 missing, 0 extra). 53 more offline windows fall after the stream's last emitted window (the final watermark span), so they are reported separately, not as misses (`results/stream_vs_offline.csv`). Fixed-log check incl. restart: 120/120 (`results/streaming_e2e_check.csv`) |
| Streaming throughput / latency | Measured (live load test) | 21 runs (7 settings x 3 repeats, 2 min each), all kept up. p50 latency at 960x: 5.5 / 17.6 / 48.0 s for a 2 / 10 / 30 s trigger; 23.8 / 17.6 / 16.0 s at 240x / 960x / 3840x (10 s trigger); means over the 3 repeats. Stream CPU 8-24% of one core (mean), peak memory 0.72-1.0 GB (`results/streaming_grid.csv`). Latency is measured on accelerated replay: at 960x the 1,800 s watermark costs about 1.9 s of wall time. In real time a window is emitted only after the watermark passes its end (window 900 s, watermark 1,800 s), so real-time latency would be dominated by window + watermark. At 3840x the simulator reached 78-87% of its target rate, so the generator, not Spark, was the limit there |
| Bellman–Ford benchmarks (`results/bf_benchmark.csv`, `bf_batch_benchmark.csv`) | Rerun on full HK | 96,243 nodes, 176,150 edges; each source reached 95,939 nodes. Single-source mean seconds at 1 / 2 / 4 local cores (5 sources each): naive 154.7 / 140.5 / 141.2, frontier 156.3 / 147.7 / 149.0 (`bf_benchmark.csv`). `frontier_v2` batch: 1 / 10 / 100 sources at 1 and 4 cores on `local-arm64` (batch 100: 3,671.1 s and 1,714.5 s), and 1 / 10 sources at 1 and 2 cores on `t3.large` (`bf_batch_benchmark.csv`). Island + Kowloon rows are in `results/archive/` |
| Traffic-signal delays | Works, calibrated against TD | 5,574 OSM junction signals, 5,449 matched to a graph node (465 by OSM id, 4,984 within 20 m); 4,970 of 96,243 graph nodes carry a signal (`results/signals.meta.json`). Against the official TD ETA on EC2 (3 runs, 40 pairs each): with speeds alone our ETAs are 6.1–6.8 min too fast; an effective 45 s per signal node gave the lowest error in every run (MAE 2.5–3.1 min) and was chosen in all six held-out halves (`results/eta_vs_tdas_summary.csv`). Available in the dashboard route engine and as an edge-table copy for Spark / NetworkX; default 0 s, so all other results are unchanged |
| Late and out-of-order events | Tested | Spark streaming query over shuffled and late events: windows inside the watermark counted exactly, an event past the watermark dropped, a repeated idle ping counted once (`tests/test_surge_watermark.py`) |
| JTI journey-time validation | Weak | Correlation near zero on 27 pairs: anchors are hand-placed and routed hub-to-hub (see EXPERIMENTS) |
| Hub approximation | Coarse | MAE 163.6 s on 200 random pairs (`results/hub_approx_error_summary.csv`); 151.4 s on 500 pairs, by distance bin (`results/hub_eta_distance_bins.csv`, `results/hub_eta_runs.csv`); both against the hub matrix the simulator uses |
| AWS (EC2, EMR) | One cluster size, not a scaling curve | EMR, 2 executors x 2 cores: `frontier_v2` batch 1 in 467.0 s, batch 10 in 831.6 s (83.2 s per source) (`results/bf_cluster_benchmark.csv`). EC2 `t3.large`, Spark local mode: 4 runs (`results/bf_batch_benchmark.csv`); the same machine served the dashboard and ran the TD ETA calibration. Setup (`emr-spark-8.0.0`, 1 primary + 2 core `m4.large`), `spark-submit` command, termination record and cost (about USD 4.2 for EMR): `cloudproj/aws_setup_notes.md` |
| Fault-tolerance experiments | Streaming: measured. Batch: job aborted | Streaming crash recovery (SIGKILL, restart on the same checkpoint, 0 / 30 / 60 s down, plus mid-batch): restart 3.6-4.9 s, output identical to offline and no duplicate surge messages in every trial (`results/streaming_recovery.csv`). Executor kill during the hub-matrix BF: the job aborted with `CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND` and wrote no matrix, so no recovery penalty could be measured; clean run 2,780.7 s (`results/fault_tolerance_log.csv`, `cloudproj/docs/FAULT_TOLERANCE.md`) |

Rejected approach, kept for the report: adding node→hub access and hub→node
egress on top of the hub matrix made the error against exact Dijkstra larger
(the hub detour is not the shortest path), so it was removed. That comparison
was made early on and its numbers are not in a results file.

More detail per experiment: [`cloudproj/docs/EXPERIMENTS.md`](cloudproj/docs/EXPERIMENTS.md).

## Spark core and batch-size benchmark (full HK graph)

Setup: AWS t3.large (2 vCPU, 7.6 GiB), Spark local mode, 96,243 nodes, 176,150 edges, commit 1c0d759. One run per cell. Rows: `cloudproj/results/bf_batch_benchmark.csv` (`instance_type=t3.large`).

| Cores | Batch | Rounds | Total (s) | Per source (s) |
|---|---|---|---|---|
| 1 | 1  | 375 | 399.9  | 399.9 |
| 2 | 1  | 375 | 327.9  | 327.9 |
| 1 | 10 | 460 | 1253.2 | 125.3 |
| 2 | 10 | 460 | 1022.7 | 102.3 |

![Per-source time](cloudproj/results/figures/spark_cores_batch_benchmark.svg)

The same per-source times, with the `local-arm64` rows from the same CSV, are
regenerated by `experiments.make_plots` as
`cloudproj/results/figures/bf_batch_per_source.svg`.

Findings:
- A second core gives only about 1.2x, so the job is not purely CPU-bound.
- Batching 10 sources cuts per-source time about 3.2x by sharing Spark overhead.
- Best setting (2 cores, batch 10) is about 3.9x faster per source than 1 core, batch 1.
- Single-machine NetworkX is still about 270x faster per source here (0.37 s), so Spark pays off only for larger graphs or more sources.

Caveats: single runs, no repeats; "2 cores" means 2 local threads, not a multi-node cluster. The instance size (2 vCPU, 7.6 GiB) and the 3 GB driver heap for the 2-core batch-10 run (a 4 GB heap was OOM-killed) are recorded in `cloudproj/aws_setup_notes.md`. The same job on a 2-worker EMR cluster is in the Status table above.

## Who did what

The design, the choice of data and the first pipeline skeleton were worked out
together as a group. Bernice then built that skeleton into the first complete
implementation, which the whole team extended. Line-by-line history is in
`git log` and `git blame`; each area below is listed with its main files.

| Member | Main contributions | Main files |
|---|---|---|
| **Bernice** | First complete implementation of the pipeline: OSM graph and districts, live and historical TD speeds and detector mapping, hub matrix (NetworkX and chunked Spark), Spark Bellman–Ford, simulator, surge streaming, first dashboard. Later reran Bellman–Ford and the live hub matrix on the full Hong Kong graph and ran the executor-kill fault test | `pipelines/build_*.py`, `pipelines/bf_spark.py`, `pipelines/refresh_hub_matrix.py`, `pipelines/simulator.py`, `experiments/run_bf_eval.py`, `experiments/run_bf_batch_eval.py`, `experiments/jti_compare.py` |
| **Danika** | Kafka + Spark Structured Streaming evaluation: configurable partitions and Spark master, full simulated day against the offline scorer, live load test with repeats and CPU / memory, crash-recovery experiment, late and out-of-order event tests with the watermark logic factored out (`surge_windows`) | `experiments/compare_stream_vs_offline.py`, `experiments/run_streaming_grid.py`, `experiments/streaming_recovery.py`, `tests/test_surge_watermark.py` |
| **Lexie** | AWS: Spark core and batch-size benchmark on EC2 `t3.large`, the EMR cluster run on YARN, AWS setup and cost record, and the TD ETA calibration runs on EC2 | `experiments/run_bf_cluster.py`, `aws_setup_notes.md`, `results/bf_cluster_benchmark.csv`, `results/eta_vs_tdas*.csv` |
| **Luis** | Integration and engineering: repo layout, Makefile, CI, pytest suite and shared config; streaming fixes (EMA state across restarts, exact idle count, clean shutdown) and the end-to-end streaming check; demand calibrated from detector volumes, full-day surge recalibration, a 4–7x faster simulator; dashboard redesign with the SciPy routing engine; traffic signals and the TD ETA comparison; final integration and docs | `Makefile`, `.github/workflows/ci.yml`, `cloudproj/tests/`, `app/route_engine.py`, `app/dashboard*.py`, `pipelines/build_demand_profile.py`, `pipelines/build_signals.py`, `experiments/eta_vs_tdas.py`, `experiments/streaming_e2e_check.py` |

Third-party code is used only through the libraries pinned in
`requirements.txt` (PySpark, confluent-kafka, Streamlit, NetworkX, SciPy,
OSMnx, pyosmium, pandas, GeoPandas and others).

### Data sources and licences

- Road network and traffic signals: © OpenStreetMap contributors, available
  under the Open Database License (ODbL), via the Geofabrik Hong Kong extract.
- Road speeds, journey times and the point-to-point ETA: Transport Department
  open data via DATA.GOV.HK, used under its terms of use.
- District Council district boundaries, the 2021 Population Census district
  tables (`DC_21C`, Census and Statistics Department) and the 2021-based TPEDM
  (Planning Department): Hong Kong Government open data. The original
  downloads are kept in `cloudproj/data/static/original_downloads/`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md): one branch per task, pull requests with
one approval, every number reproducible from a script, synthetic data labelled.
