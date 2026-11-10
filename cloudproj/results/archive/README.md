# Archive

Outputs kept as evidence but not used by any script or the dashboard.

| File | What it is |
|------|------------|
| `jti_locations_http403_error_page.html` | Was `data/static/jti_locations.json`. Not data: an ArcGIS Server "HTTP 403" error page saved when a download of the official JTI board locations failed. No code read it. Official JTI coordinates are still needed for a node-snapped JTI validation (see `docs/EXPERIMENTS.md`). |
| `surge_stream_batch_00001_early.parquet` | One micro-batch (`batch_id` 1) written by an early version of `pipelines/surge_stream.py` (Kafka + Spark Structured Streaming). 3,379 district-window rows over 12 districts (so most likely from the older Island + Kowloon graph), SIMULATED demand. Older schema without the latency columns (`last_produced_at`, `published_at`); run config not recorded. It used to sit in `data/streaming/surge_out/`, where a new streaming run would overwrite or mix with it. |
| `streaming_progress_e2e_check_synthetic_2026-11-05.csv` | Spark query-progress telemetry (121 rows, 2026-11-05 ~18:50 HKT) written by `pipelines.streaming_telemetry` while `experiments.streaming_e2e_check` replayed its SYNTHETIC test log. It was committed by mistake as `results/streaming_progress.csv`, where the dashboard read it as live pipeline status. Real Kafka/Spark pipeline runs write a fresh `results/streaming_progress.csv`. |
