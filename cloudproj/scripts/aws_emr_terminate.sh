#!/usr/bin/env bash
# TEMPLATE, not used for the reported runs. The termination record of both
# reported EMR clusters is in aws_setup_notes.md.
# Terminates nothing: it only prints the command it would run.
set -euo pipefail
CONFIRM=""
CLUSTER_ID=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --cluster-id) CLUSTER_ID="$2"; shift 2 ;;
    --confirm) CONFIRM="$2"; shift 2 ;;
    *) echo "unknown $1"; exit 1 ;;
  esac
done
if [[ "$CONFIRM" != "YES" || -z "$CLUSTER_ID" ]]; then
  echo "Usage: $0 --cluster-id j-XXX --confirm YES"
  exit 2
fi
echo "TODO: aws emr terminate-clusters --cluster-ids $CLUSTER_ID"
echo "Also terminate Kafka EC2 and cancel spot requests."
