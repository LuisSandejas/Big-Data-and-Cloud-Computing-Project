# Archive

Outputs kept as evidence but not used by any script or the dashboard.

| File | What it is |
|------|------------|
| `surge_stream_batch_00001_early.parquet` | One micro-batch (`batch_id` 1) written by an early version of `pipelines/surge_stream.py` (Kafka + Spark Structured Streaming). 3,379 district-window rows over 12 districts (so most likely from the older Island + Kowloon graph), SIMULATED demand. Older schema without the latency columns (`last_produced_at`, `published_at`); run config not recorded. It used to sit in `data/streaming/surge_out/`, where a new streaming run would overwrite or mix with it. |
