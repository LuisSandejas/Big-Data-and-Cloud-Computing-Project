# Experiment status

Numeric evidence lives in `results/*.csv`, `results/*.parquet` and the matching
`.meta.json` files. This page says where each result comes from and how far it
can be trusted. Demand, drivers and surge counts are simulated (seed 4651).

## Simulated day and district surge

Produced with the offline path (`make sim-offline`, which runs
`pipelines.run_sim_surge_offline --config config_phase0_day.yaml`). It uses the
same surge math as the Kafka + Spark path in `run_phase0_sim_day.sh`, which has
not been run end to end yet (needs Docker Kafka).

- `results/surge_history.parquet` and `results/surge_history.meta.json`
- `results/surge_district_peaks.csv`
- `results/fixtures/surge_all18_seed_TEST_ONLY.csv` (tests only)

## Spark Bellman–Ford hub matrix

`frontier_v2` with chunked hub sources (`pipelines.build_hub_matrix_spark`) is
the refresh engine; NetworkX Dijkstra is the validation baseline.

- Free-flow: 3,805 rounds, 2,030.859 s, 2,916 rows.
- Corrected live snapshot: 4,000 rounds, 2,070.483 s, 2,916 rows.
- Maximum absolute difference from NetworkX: 0.0 s for both runs.
- Log: `results/hub_matrix_refresh_log.csv`.

## Bellman–Ford benchmarks (needs rerun)

`results/bf_benchmark.csv` and `results/bf_batch_benchmark.csv` come from the
legacy naive/frontier modes on the older Island + Kowloon graph (BF reached
21,176 nodes). The current graph is full Hong Kong, so rerun
`experiments.run_bf_eval` / `experiments.run_bf_batch_eval` before quoting them.

## Validation

Coverage limits are noted per result.

- JTI comparison: `results/jti_metrics_summary.csv` (27 pairs, one daypart;
  correlation near zero)
- Detector leave-one-out: `results/live_speed_loo_summary.csv`
- Hub approximation: `results/hub_approx_error.csv` (n=200)
- Fleet/demand sensitivity: `results/surge_sensitivity.csv`
- Window/k/EMA grid: `results/surge_ema_param_grid.csv`
- EMA ablation: `results/surge_ema_ablation.csv`

JTI coverage is sparse and detector interpolation is not navigation-grade.

## Streaming correctness (Kafka + Spark)

`experiments.streaming_e2e_check` replays a fixed SYNTHETIC event log
(5 districts x 24 five-minute windows) through Kafka and
`pipelines.surge_stream`, and compares every district-window with the offline
scorer. Results: `results/streaming_e2e_check.csv`.

- `--mode single`: 120/120 rows identical (counts, surge, smoothed surge).
- `--mode restart` (stop after the first hour, restart on the same
  checkpoint): 120/120 identical; the EMA continues from `ema_state.json`.
- Before the EMA-order and EMA-state fixes, the same checks got 119/120
  smoothed values wrong.
- Idle drivers are counted with `approx_count_distinct` in the stream and
  exactly offline; they agree on this log but may differ at large counts.
- Append mode only emits a window once the watermark (10 min) passes it, so
  the last windows of a replay need later events to be emitted.

## Streaming performance

Instrumentation is implemented. The rows in `streaming_perf.csv` are offline
scoring proxy measurements, not Kafka end-to-end throughput. Live runs will write:

- `results/streaming_progress.csv`
- `results/streaming_latency.csv`
- `results/latency_timeseries.csv`

The dashboard shows missing live-run files as `not run yet`.

## Cloud deployment

Runbook only; no cloud resources have been created:

- `docs/AWS_RUNBOOK.md`
- `scripts/aws_emr_create.sh`
- `scripts/aws_emr_terminate.sh`

Do not report cloud costs until they are measured. Setting `HOURLY_COST_USD`
enables measured wall-time cost rows.

## Fault tolerance

Procedure in `docs/FAULT_TOLERANCE.md`. Streaming restart from checkpoint is
covered by `streaming_e2e_check --mode restart` (correctness only, no timing).
Executor-kill and recovery-time experiments are not run yet.

## Closed-loop pricing (optional)

Not attempted. No results are claimed.

## Dashboard and packaging

- `run_demo.sh` / `make demo`
- `app/` dashboard package (`dashboard.py`, `dashboard_viz.py`, `dashboard_system.py`)
- `experiments/make_plots.py`

The System, Experiments, and Data & assumptions tabs only read result files
and never fill in missing values.
