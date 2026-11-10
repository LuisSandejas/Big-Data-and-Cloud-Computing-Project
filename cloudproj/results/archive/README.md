# Archive

Outputs kept as evidence but not used by any script or the dashboard.

| File | What it is |
|------|------------|
| `jti_locations_http403_error_page.html` | Was `data/static/jti_locations.json`. Not data: an ArcGIS Server "HTTP 403" error page saved when a download of the official JTI board locations failed. No code read it. Official JTI coordinates are still needed for a node-snapped JTI validation (see `docs/EXPERIMENTS.md`). |
| `surge_stream_batch_00001_early.parquet` | One micro-batch (`batch_id` 1) written by an early version of `pipelines/surge_stream.py` (Kafka + Spark Structured Streaming). 3,379 district-window rows over 12 districts (so most likely from the older Island + Kowloon graph), SIMULATED demand. Older schema without the latency columns (`last_produced_at`, `published_at`); run config not recorded. It used to sit in `data/streaming/surge_out/`, where a new streaming run would overwrite or mix with it. |
