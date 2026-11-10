#!/usr/bin/env bash
# Full-HK accelerated simulated day → results/surge_history.parquet.
# Demand/drivers are SYNTHETIC. Prefer Kafka+Spark; fall back to offline.
set -euo pipefail
cd "$(dirname "$0")"
CFG="${1:-config_phase0_day.yaml}"
export SPARK_LOCAL_IP=127.0.0.1
mkdir -p results data/streaming

USE_KAFKA=0
if docker compose up -d 2>results/phase0_docker.log; then
  sleep 8
  if docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
    USE_KAFKA=1
  fi
fi

if [[ "$USE_KAFKA" -eq 1 ]]; then
  echo "== Kafka path =="
  # Spark Structured Streaming needs Java 17; fails here with install instructions.
  source scripts/require_java17.sh
  # Start clean: checkpoint, output and Kafka topics. The stream reads the topics
  # from the beginning, so events left from an earlier run would be counted twice.
  rm -rf data/streaming/surge_ckpt_phase0 data/streaming/surge_out_phase0
  mkdir -p data/streaming/surge_out_phase0
  .venv/bin/python -u -m pipelines.simulator --config "$CFG" --fresh-topics 2>&1 | tee results/phase0_simulator.log
  DUR="${SURGE_DURATION_SECONDS:-480}"
  .venv/bin/python -u -m pipelines.surge_stream --config "$CFG" \
    --from-beginning --duration-seconds "$DUR" \
    --checkpoint data/streaming/surge_ckpt_phase0 \
    --parquet-dir data/streaming/surge_out_phase0 \
    2>&1 | tee results/phase0_surge_stream.log
  .venv/bin/python -m pipelines.consolidate_surge_history \
    --parquet-dir data/streaming/surge_out_phase0 \
    --out results/surge_history.parquet --config "$CFG"
else
  echo "== Docker/Kafka unavailable — offline SYNTHETIC path (same surge math) =="
  cat results/phase0_docker.log 2>/dev/null || true
  .venv/bin/python -u -m pipelines.run_sim_surge_offline --config "$CFG" 2>&1 | tee results/phase0_offline.log
fi

echo "== rebuild interpolated viz layers =="
.venv/bin/python -m pipelines.build_grid_surge 2>&1 | tee results/phase0_grid_surge.log
.venv/bin/python -m pipelines.build_point_hex_surge 2>&1 | tee results/phase0_point_hex.log

echo "== unit tests =="
.venv/bin/python -m pytest -q tests/test_week2_units.py

echo "PHASE0 DONE → results/surge_history.parquet"
