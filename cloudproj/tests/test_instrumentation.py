"""Schema-evolving results CSV and streaming instrumentation."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pandas as pd

from pipelines.experiment_log import append_csv_row
from pipelines.simulator import produce_json


def test_schema_evolving_csv_append(tmp_path: Path) -> None:
    path = tmp_path / "runs.csv"
    append_csv_row(path, {"run_id": "a", "metric_a": 1})
    append_csv_row(path, {"run_id": "b", "metric_b": 2})
    out = pd.read_csv(path)
    assert list(out["run_id"]) == ["a", "b"]
    assert {"metric_a", "metric_b"}.issubset(out.columns)


def test_produced_at_is_added_to_every_event() -> None:
    producer = Mock()
    produce_json(producer, "topic", "key", {"event_time": "2026-11-03T00:00:00+08:00"})
    payload = json.loads(producer.produce.call_args.kwargs["value"].decode("utf-8"))
    assert payload["produced_at"].endswith("+00:00")
