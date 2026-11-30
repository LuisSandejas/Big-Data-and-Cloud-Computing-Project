#!/usr/bin/env bash
# TEMPLATE, not used for the reported runs. The reported EMR benchmark ran
# experiments/run_bf_cluster.py; its cluster settings, spark-submit command,
# cost and termination record are in aws_setup_notes.md.
# Creates nothing: it only prints the command it would run, and only with --confirm YES.
set -euo pipefail
WORKERS=2
CONFIRM=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --workers) WORKERS="$2"; shift 2 ;;
    --confirm) CONFIRM="$2"; shift 2 ;;
    *) echo "unknown $1"; exit 1 ;;
  esac
done
if [[ "$CONFIRM" != "YES" ]]; then
  echo "Refusing: pass --confirm YES after reading docs/AWS_RUNBOOK.md"
  exit 2
fi
echo "TODO: aws emr create-cluster --instance-count $((WORKERS+1)) --tags Project=COMP4651 ..."
echo "Record cost estimate before launch."
