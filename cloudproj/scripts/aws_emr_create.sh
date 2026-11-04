#!/usr/bin/env bash
# TEMPLATE — creates nothing unless --confirm YES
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
