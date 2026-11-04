# Smoke checks

Small manual diagnostics, not production pipelines or experiment evidence:

- `bf_toy.py` — tiny Bellman–Ford correctness demonstration.
- `kafka_roundtrip.py` — local Kafka produce/consume connectivity check.
- `consume_requests_hourly.py` — inspect simulated request counts.

Run from the `cloudproj` directory, for example:

```bash
.venv/bin/python experiments/smoke/bf_toy.py
.venv/bin/python experiments/smoke/kafka_roundtrip.py
.venv/bin/python experiments/smoke/consume_requests_hourly.py --config config.yaml
```
