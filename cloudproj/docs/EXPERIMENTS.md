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

## Demand calibration and surge calibration

- Hourly demand: `make demand-profile` on 511 archived rawSpeedVol snapshots
  (2026-10-28 to 11-03). Weekday mean volume per active lane, 24-36 periods per
  hour. Peaks at 08:00 (1.63x the daily mean) and 17:00 (1.60x), 1.2-1.35x
  through midday, 0.18x at 03:00. The previous hand-tuned curve dipped to ~0.65
  at midday and peaked at 2.6x its mean. Limitation: road traffic on strategic
  roads is a proxy for ride demand.
- Surge calibration (`experiments.calibrate_surge --duration-hours 24 --fresh`):
  126 cells, two exact hits, both with 15-min windows; the first is used
  (fleet 0.4, demand 0.3). Off-peak mean surge 1.02; busiest-5 districts at
  rush: requests/idle >= 1 in 27% of windows; 5.0% of windows above 1.2x (lower
  edge of the 5-15% target); peak on-trip utilisation 58%.
- EMA (`surge_ema_param_grid.csv`, scored from raw events): alpha 0.4 cuts
  step oscillation ~3x at 5, 10 and 15-min windows.

## Simulator performance

`experiments.sim_workload_bench`: 0.39-1.02 M events/s offline for fleets of
80-4,000 taxis (`results/sim_workload_bench.csv`). A simulated day runs in
~1.6 s (was ~6 s before vectorised matching; same output).

## JTI validation: known weakness

`experiments.jti_compare` snaps each JTI location to the nearest hub (up to
3.5 km away) and routes hub to hub, so most of the error is hub snapping. The
anchor coordinates in `data/static/jti_anchors.csv` are hand-placed; official
JTI board coordinates are not in the repo (the old `data/static/jti_locations.json`
was an HTTP 403 error page; now `results/archive/jti_locations_http403_error_page.html`). The TD archive keeps ~1,000 JTI versions per day, so a
node-snapped, time-of-day comparison is possible once official coordinates
are available.

## Validation

Coverage limits are noted per result.

- JTI comparison: `results/jti_metrics_summary.csv` (27 pairs, one daypart;
  correlation near zero)
- Detector leave-one-out: `results/live_speed_loo_summary.csv`
- Hub approximation: `results/hub_approx_error.csv` (n=200; MAE 163.6 s). The earlier
  152.4 s was computed against an older hub matrix (`hub_matrix_nx.parquet`, up to
  1,190 s different per pair); the current number uses the matrix the simulator uses.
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
- Idle drivers are counted exactly in both paths (`collect_set` in the
  stream; it used `approx_count_distinct` before).
- Append mode only emits a window once the watermark (10 min) passes it, so
  the last windows of a replay need later events to be emitted.

Full simulated day: after `run_phase0_sim_day.sh` has taken the Kafka path,
`experiments.compare_stream_vs_offline` reruns the offline scorer with the same
config and seed and compares every district-window with the stream output in
`data/streaming/surge_out_phase0`. Results: `results/stream_vs_offline.csv`.
Request and idle counts must be identical and smoothed surge
equal up to floating-point noise (`--tolerance`, default 1e-9). Windows after the stream's last emitted window (the final
watermark span of the day) are reported separately, not as mismatches.

Result (SYNTHETIC, seed 4651, one MacBook): all 1605 district-windows of the
day identical (request and idle counts, surge, smoothed surge); 0 missing,
0 extra.

## Streaming performance

Instrumentation is implemented. The rows in `streaming_perf.csv` are offline
scoring proxy measurements, not Kafka end-to-end throughput. Live runs will write:

- `results/streaming_progress.csv`
- `results/streaming_latency.csv`
- `results/latency_timeseries.csv`

The dashboard shows missing live-run files as `not run yet`.

Live load test: `experiments.run_streaming_grid` runs the simulator and the
stream concurrently for each combination of acceleration, trigger interval,
Kafka partitions and Spark master, each on fresh topics and for the same wall
time (`--wall-minutes`). One row per run goes to `results/streaming_grid.csv`:

- simulator target vs actual send rate (`sim_speed_ratio` below 1 means the
  simulator, not Spark, was the bottleneck);
- processed rows/s and batch durations from the 5-second progress snapshots;
  `keeps_up` means p95 batch duration fits in the trigger interval;
- p50/p95 latency `published_at - last_produced_at` per district-window. A
  window is only emitted after the watermark passes it, so latency includes
  about `watermark_seconds / acceleration` of waiting plus about 1.5 triggers;
- CPU (100% = one core) and peak resident memory of the stream (Python driver
  and Spark JVM), sampled with `ps` every 2 s while the simulator runs.

`--repeats N` runs the whole grid N times (rows carry `repeat`). Figures:
`make_plots` writes `streaming_latency_vs_trigger.svg`,
`streaming_latency_vs_load.svg` (median over repeats with min-max range and the
model `watermark / acceleration + 1.5 x trigger`) and `streaming_batch_time.svg`.

Result (SYNTHETIC, seed 4651, one MacBook, 7 settings x 3 repeats x 2 min, all
runs ok): p50 latency at 960x is 5.5 / 17.6 / 48.0 s for a 2 / 10 / 30 s
trigger (model 4.9 / 16.9 / 46.9 s), and 23.8 / 17.6 / 16.0 s at 240x / 960x /
3840x with a 10 s trigger; repeats differ by at most 0.7 s. Every setting kept
up: p95 batch time 0.8-0.9 s with 1 partition, 1.97 s with 4 partitions on
`local[2]` and 1.17 s on `local[4]`. The stream used 9-24% of one core and
about 0.8-0.9 GB. At 3840x the simulator reached only 84% of its target rate
(4.3k of 5.1k events/s), so it, not Spark, was the limit.

Spark stores `last_produced_at` as a naive local time; it is read with
`surge_io.as_utc` (`report_streaming_latency` read it as UTC before, which put
every latency 8 hours off on a Hong Kong machine).

## Cloud deployment

Runbook only; no cloud resources have been created:

- `docs/AWS_RUNBOOK.md`
- `scripts/aws_emr_create.sh`
- `scripts/aws_emr_terminate.sh`

Do not report cloud costs until they are measured. Setting `HOURLY_COST_USD`
enables measured wall-time cost rows.

## Fault tolerance

Procedure in `docs/FAULT_TOLERANCE.md`. Streaming restart from checkpoint is
covered by `streaming_e2e_check --mode restart` (correctness on a fixed log).

Streaming crash recovery: `experiments.streaming_recovery` runs the simulator
live, kills the stream and its Spark JVM with SIGKILL after `--kill-after`
seconds while the simulator keeps producing, and restarts from the same
checkpoint after each `--downtime` (default 0, 30, 60 s), plus a control trial
without a crash and one trial killed while a batch is in flight
(`--mid-batch-downtime`, default 30 s), which Spark replays after the restart.
Per trial (`results/streaming_recovery.csv`): Spark restart time, outage
(longest time without a new surge publish), the backlog batch after the restart
(rows and duration, from the checkpoint's offset log), time until latency is
back to normal, the output checked against the offline scorer, and duplicate
surge messages (`foreachBatch` is at-least-once). Summary rows go to `results/fault_tolerance_log.csv`; the latest
crash trial's per-batch latency to `results/fault_recovery.csv` (dashboard
System tab and `streaming_recovery_timeline.svg`).

Result (SYNTHETIC, seed 4651, 960x, trigger 10 s, one MacBook; one run per
trial, so read the numbers as indicative):

| Trial | Restart | Outage (normal gap 10.5 s) | Backlog batch | Back to normal latency | vs offline |
|---|---|---|---|---|---|
| crash, 0 s down | 3.6 s | 10.0 s | 9,601 rows in 2.5 s | 6.3 s after the crash | identical |
| crash, 30 s down | 3.6 s | 39.1 s | 45,764 rows in 2.1 s | 47.3 s | identical |
| crash, 60 s down | 4.9 s | 70.6 s | 83,146 rows in 3.0 s | 77.7 s | identical |
| crash mid-batch, 30 s down | 3.8 s | 45.5 s | 49,103 rows in 0.7 s | 60.3 s | identical |

The outage is about the downtime plus Spark start-up (about 4 s) plus up to
one trigger. One batch clears the backlog, after which latency is back to
normal. In the mid-batch trial batch 7 was in flight; Spark replayed and
committed it after the restart, and the output still matched offline. No
trial produced a duplicate surge message (in the mid-batch trial the kill
came before the batch published).

The hub-matrix executor-kill experiment is not run yet.

## Closed-loop pricing (optional)

Not attempted. No results are claimed.

## Dashboard and packaging

- `run_demo.sh` / `make demo`
- `app/` dashboard package (`dashboard.py`, `dashboard_viz.py`, `dashboard_system.py`)
- `experiments/make_plots.py`

The System, Experiments, and Data & assumptions tabs only read result files
and never fill in missing values.
