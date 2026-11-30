# Experiment status

Numeric evidence lives in `results/*.csv`, `results/*.parquet` and the matching
`.meta.json` files. This page says where each result comes from and how far it
can be trusted. Demand, drivers and surge counts are simulated (seed 4651).

## Simulated day and district surge

Produced with the offline path (`make sim-offline`, which runs
`pipelines.run_sim_surge_offline --config config_phase0_day.yaml`). It uses the
same surge math as the Kafka + Spark path in `run_phase0_sim_day.sh`; that path
has also been run for the full day and matches (see *Streaming correctness*).

- `results/surge_history.parquet` and `results/surge_history.meta.json`
- `results/surge_district_peaks.csv`
- `results/fixtures/surge_all18_seed_TEST_ONLY.csv` (tests only)

## Spark Bellman–Ford hub matrix

`frontier_v2` with chunked hub sources (`pipelines.build_hub_matrix_spark`) is
the refresh engine; NetworkX Dijkstra is the validation baseline.

- Free-flow: 3,805 rounds, 2,030.859 s, 2,916 rows.
- Corrected live snapshot: 4,000 rounds, 2,070.483 s, 2,916 rows.
- Live rerun through `refresh_hub_matrix` (`live_default_rerun`, after the
  import fix): 4,000 rounds, 3,001.869 s, 2,916 rows.
- Maximum absolute difference from NetworkX: 0.0 s for all three runs.
- Log: `results/hub_matrix_refresh_log.csv`. A clean free-flow run on a
  4-executor `local-cluster` (the baseline for the executor-kill test) matched
  NetworkX on all 2,916 pairs (`results/hub_matrix_spark_vs_nx.csv`) in
  2,780.680 s (`results/hub_matrix_spark_runs.csv`).

## Bellman–Ford benchmarks (full Hong Kong graph)

All rows below are on the full graph (96,243 nodes, 176,150 edges); every
source reached 95,939 nodes. The older Island + Kowloon rows (BF reached
21,176 nodes) are kept in `results/archive/bf_benchmark_island_kowloon.csv` and
`results/archive/bf_batch_benchmark_island_kowloon.csv`.

Single source (`results/bf_benchmark.csv`, `experiments.run_bf_eval`, 5 sources
per cell, `instance_type=local-arm64`), mean seconds:

| Mode | 1 core | 2 cores | 4 cores |
|---|---|---|---|
| naive | 154.7 | 140.5 | 141.2 |
| frontier | 156.3 | 147.7 | 149.0 |

Batch `frontier_v2` (`results/bf_batch_benchmark.csv`,
`experiments.run_bf_batch_eval`; one run per cell; each row records its
`instance_type`, cores and workers):

| Machine | Cores | Batch | Total (s) | Per source (s) | NetworkX total (s) |
|---|---|---|---|---|---|
| local-arm64 | 1 | 1 | 148.2 | 148.2 | 0.089 |
| local-arm64 | 1 | 10 | 529.3 | 52.9 | 0.854 |
| local-arm64 | 1 | 100 | 3,671.1 | 36.7 | 8.644 |
| local-arm64 | 4 | 1 | 115.9 | 115.9 | 0.089 |
| local-arm64 | 4 | 10 | 300.8 | 30.1 | 0.854 |
| local-arm64 | 4 | 100 | 1,714.5 | 17.1 | 8.644 |
| t3.large | 1 | 1 | 399.9 | 399.9 | 0.408 |
| t3.large | 2 | 1 | 327.9 | 327.9 | 0.408 |
| t3.large | 1 | 10 | 1,253.2 | 125.3 | 3.741 |
| t3.large | 2 | 10 | 1,022.7 | 102.3 | 3.741 |

EMR (`results/bf_cluster_benchmark.csv`, 2 executors x 2 cores, YARN):
batch 1 in 467.0 s, batch 10 in 831.6 s (83.2 s per source); NetworkX on the
same sources 0.392 s and 3.86 s. See *Cloud deployment*.

Reading: batching shares Spark's per-round overhead (per-source time falls
from 148.2 s to 36.7 s at 1 core, batch 1 to 100), and more local cores help
only modestly. NetworkX on one machine stays two to three orders of magnitude
faster per source on this graph size; Spark's value here is that the same job
can scale out, not single-machine speed. Earlier attempts that hit the 10-min
cap are in `results/archive/*_before_full_hk_filter.csv`.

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
- Hub error by trip distance: `results/hub_eta_distance_bins.csv` (500 pairs,
  seed 4651, `experiments.run_hub_eta_eval`, regenerated against the current
  matrix; run log `results/hub_eta_runs.csv`): MAE 151.4 s overall, 113.8 s for
  2-5 km trips up to 377.1 s for 20-50 km trips. The previous version of this
  file (against the older matrix) gave 143.0 s.
- Fleet/demand sensitivity: `results/surge_sensitivity.csv`
- Window/k/EMA grid: `results/surge_ema_param_grid.csv`
- EMA ablation: `results/surge_ema_ablation.csv`

JTI coverage is sparse and detector interpolation is not navigation-grade.

## Traffic-signal delays

Free-flow and detector speeds describe moving traffic and do not include time
spent waiting at lights. `pipelines.build_signals` (`make signals`)
reads the OSM `highway=traffic_signals` nodes from the same extract as the
graph and matches each one to a graph node: same OSM id, else the nearest node
within 20 m (the signal node was dropped when the graph was simplified), else
unmatched. From `results/signals.meta.json`:

| Signal type | By OSM id | Snapped (<= 20 m) | Unmatched |
|---|---|---|---|
| Junction (`highway=traffic_signals`) | 465 | 4,987 | 125 |
| Signal-controlled pedestrian crossing | 5,119 | 181 | 15 |

Only junction signals are used by default; 4,972 of the 96,243 graph nodes
carry one (several OSM signals often map to the same junction node).
Crossings are counted but used only with `--include-crossings`.

The delay model adds a fixed number of seconds to every arc that enters a
signal node. Because OSM often tags each approach of a large junction, this is
an *effective* delay per signal node, not a signal cycle length. It is
available in three places, all defaulting to 0 s so that existing results do
not change:

- the dashboard route engine (sidebar "Traffic lights"; the readout shows the
  number of lights on the route and the added time)
- `app.route_engine.RoadGraph.weights(..., signal_nodes=, signal_delay_s=)`
- `pipelines.build_signals --delay-s D --write-edges OUT`, an edge-table copy
  that the Spark Bellman-Ford, NetworkX and hub-matrix builders read unchanged

With a delay, the shortest path can change, not just its cost
(`tests/test_signals.py` checks a toy graph where a 15 s delay moves the route
onto a detour without the light).

**Calibration against real ETAs (TODO, needs EC2).** `experiments.eta_vs_tdas`
(`make eta-vs-tdas`) samples origin/destination pairs (seed 4651, 2-15 km
apart), asks the official TD TDAS point-to-point ETA for each, and routes the
same pair on the speed slot for the current Hong Kong time with delays of 0, 5,
10, 15, 20, 30 and 45 s. It reports MAE, bias, MAPE and Pearson r per delay,
plus a 2-fold check (delay chosen on half the pairs, error reported on the
other half) so the chosen delay is not scored on the pairs that picked it.
TDAS refuses requests from our development machine (HTTP 403) and answers
from AWS EC2, so this has not been run yet and `results/eta_vs_tdas_summary.csv` does
not exist. Run it on EC2 at a few times of day, then quote the summary file.
Caveat: TDAS uses today's traffic and our slot speeds are the median over the archived days for that slot.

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
- Append mode only emits a window once the watermark passes it (1,800 s with
  the current config), so the last windows of a replay need later events to
  be emitted.

Full simulated day: after `run_phase0_sim_day.sh` has taken the Kafka path,
`experiments.compare_stream_vs_offline` reruns the offline scorer with the same
config and seed and compares every district-window with the stream output in
`data/streaming/surge_out_phase0`. Results: `results/stream_vs_offline.csv`.
Request and idle counts must be identical and smoothed surge
equal up to floating-point noise (`--tolerance`, default 1e-9). Windows after the stream's last emitted window (the final
watermark span of the day) are reported separately, not as mismatches.

Result (SYNTHETIC, seed 4651, one MacBook, `results/stream_vs_offline.csv`):
the offline scorer produced 1,658 district-windows; the stream emitted 1,605,
and all 1,605 are identical (request and idle counts, surge, smoothed surge;
max difference 0.0); 0 missing, 0 extra, 0 duplicates. The other 53 offline
windows fall after the stream's last emitted window (the final watermark span
of the day) and are reported as `only_offline_after_stream_end`, not as
mismatches.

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

Latency here is measured on accelerated replay. At 960x the 1,800 s
watermark is about 1.9 s of wall time, which is why latencies are seconds. In
real time a window (900 s) is emitted only once the watermark has passed its
end, i.e. about 30 min after the window closes, so real-time surge latency
would be dominated by window + watermark, not by Spark processing.

Spark stores `last_produced_at` as a naive local time; it is read with
`surge_io.as_utc` (`report_streaming_latency` read it as UTC before, which put
every latency 8 hours off on a Hong Kong machine).

## Cloud deployment

- **EC2 `t3.large`**: Spark local-mode batch Bellman-Ford benchmarks, 4 runs
  (`results/bf_batch_benchmark.csv`, `instance_type=t3.large`; table above). The
  team also served the Streamlit dashboard from an EC2 instance. **TODO:** the
  dashboard host's instance type is not recorded in a results file.
- **EMR**: one cluster, 2 executors x 2 cores on YARN, `frontier_v2` batch 1
  and 10 (`results/bf_cluster_benchmark.csv`). One cluster size only, so it is
  a data point, not a scaling curve. **TODO (Lexie):** EMR release, instance
  types, the exact `spark-submit` command, input location and cost are not in
  the repo; the list is in `docs/AWS_RUNBOOK.md`.
- `scripts/aws_emr_create.sh` / `aws_emr_terminate.sh` are still templates.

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

`stream_exit_code` is 1 in every row of `results/streaming_recovery.csv` and
`results/streaming_grid.csv`, including the control trial. It is the exit
code of the final Ctrl+C stop, not of the crash: PySpark's own SIGINT handler
called into the JVM while the main thread was blocked in `awaitTermination`
on the same py4j connection, so `awaitTermination` raised `Py4JError` and the
process exited 1 after the output had been written. Runs stopped by
`--duration-seconds` instead exit 0 (`results/streaming_e2e_check.csv`).
`pipelines.surge_stream` now handles SIGINT / SIGTERM itself and stops the
query cleanly (exit 0); the existing rows were recorded before that change.

Hub-matrix executor kill (`results/fault_tolerance_log.csv`; details in
`docs/FAULT_TOLERANCE.md`): the clean run on `local-cluster[4,1,1024]` finished
in 2,780.680 s and matched NetworkX. In the fault run one executor was killed
(`kill -9`) about 9 s after chunk 2 of 9 started; Spark lost the
`localCheckpoint` blocks that executor held (`CHECKPOINT_RDD_BLOCK_ID_NOT_FOUND`)
and the driver exited at 473.5 s without a matrix, so no recovery penalty
could be measured.

## Closed-loop pricing (optional)

Not attempted. No results are claimed.

## Dashboard and packaging

- `run_demo.sh` / `make demo`
- `app/` dashboard package (`dashboard.py`, `dashboard_viz.py`, `dashboard_system.py`)
- `experiments/make_plots.py`

The System, Experiments, and Data & assumptions tabs only read result files
and never fill in missing values.
