#!/usr/bin/env bash
# One-command local demo: Kafka + Spark surge if Docker works, else offline surge + dashboard.
set -euo pipefail
cd "$(dirname "$0")"
export SPARK_LOCAL_IP=127.0.0.1

echo "== demo stack =="
if docker compose up -d 2>/tmp/cloudproj_docker_err; then
  sleep 6
  # Spark Structured Streaming needs Java 17; fails here with install instructions.
  source scripts/require_java17.sh
  echo "Kafka up — starting short sim + surge (week2 demo config)"
  .venv/bin/python -u -m pipelines.simulator --config config_week2_demo.yaml &
  SIMPID=$!
  sleep 5
  .venv/bin/python -u -m pipelines.surge_stream --config config_week2_demo.yaml \
    --from-beginning --duration-seconds 90 \
    --checkpoint data/streaming/surge_ckpt_demo \
    --parquet-dir data/streaming/surge_out_demo &
  SURGEPID=$!
  wait "$SIMPID" || true
  wait "$SURGEPID" || true
  .venv/bin/python -m pipelines.consolidate_surge_history \
    --parquet-dir data/streaming/surge_out_demo \
    --out results/surge_history.parquet \
    --config config_week2_demo.yaml || true
else
  echo "Docker/Kafka unavailable — using prerecorded / offline surge_history"
  if [[ ! -f results/surge_history.parquet ]]; then
    .venv/bin/python -u -m pipelines.run_sim_surge_offline --config config_phase0_day.yaml
  fi
fi

echo "== dashboard =="
exec .venv/bin/python -m streamlit run app/dashboard.py
