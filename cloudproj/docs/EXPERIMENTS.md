# Experiment status

This file consolidates the former `results/PHASE0_STATUS.md` through
`PHASE7_STATUS.md` notes. Numeric evidence remains in `results/*.csv`,
`results/*.parquet`, and the associated metadata JSON files.

## Phase 0 — simulation and data integrity

Complete via the reproducible offline fallback. Requests, drivers, matching,
waits, and surge are synthetic and use seed 4651. The preferred Kafka/Spark
path remains available through `run_phase0_sim_day.sh`.

Primary outputs:

- `results/surge_history.parquet`
- `results/surge_history.meta.json`
- `results/surge_district_peaks.csv`
- `results/fixtures/surge_all18_seed_TEST_ONLY.csv` (tests only)

## Phase 1 — Spark Bellman–Ford

Complete. `frontier_v2` with chunked hub sources is the refresh engine;
NetworkX is validation only.

- Free-flow: 3,805 rounds, 2,030.859 s, 2,916 rows.
- Corrected live snapshot: 4,000 rounds, 2,070.483 s, 2,916 rows.
- Maximum absolute difference from NetworkX: 0.0 s for both completed runs.
- Canonical log: `results/hub_matrix_refresh_log.csv`.

## Phase 2 — validation

Complete with documented coverage limitations.

- JTI comparison: `results/jti_metrics_summary.csv`
- Detector leave-one-out: `results/live_speed_loo_summary.csv`
- Hub approximation: `results/hub_approx_error.csv`
- Fleet/demand sensitivity: `results/surge_sensitivity.csv`
- Window/k/EMA grid: `results/surge_ema_param_grid.csv`
- EMA ablation: `results/surge_ema_ablation.csv`

JTI coverage is sparse and detector interpolation is not navigation-grade.

## Phase 3 — streaming performance

Instrumentation is implemented. Historical `streaming_perf.csv` rows are
offline proxy measurements, not Kafka end-to-end throughput. Live runs write:

- `results/streaming_progress.csv`
- `results/streaming_latency.csv`
- `results/latency_timeseries.csv`

Missing live-run files are shown as `not run yet` in the dashboard.

## Phase 4 — cloud deployment

Runbook only; no cloud resources were created:

- `docs/AWS_RUNBOOK.md`
- `scripts/aws_emr_create.sh`
- `scripts/aws_emr_terminate.sh`

Cloud costs must not be reported until measured. Setting
`HOURLY_COST_USD` enables measured wall-time cost rows.

## Phase 5 — fault tolerance

Procedure documented in `docs/FAULT_TOLERANCE.md`; experiments remain
`not run yet` until a real fault-recovery CSV is produced.

## Phase 6 — optional closed loop

Skipped. No results are claimed.

## Phase 7 — dashboard and packaging

Complete:

- `run_demo.sh`
- `app/` dashboard package (`dashboard.py`, `dashboard_viz.py`, `dashboard_system.py`)
- `experiments/make_plots.py`
- provenance and limitations in `README.md`

The System, Experiments, and Data & assumptions tabs consume result files only
and never manufacture missing values.
