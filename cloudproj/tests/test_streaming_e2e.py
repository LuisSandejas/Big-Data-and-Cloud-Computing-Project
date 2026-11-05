"""Kafka -> Spark Structured Streaming surge equals the offline scorer (slow, ~3 min).

Needs a Kafka broker (docker compose up -d) and Java 17; run with `make test-all`.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from experiments.streaming_e2e_check import run_check

pytestmark = [pytest.mark.kafka, pytest.mark.spark]


def test_stream_matches_offline(tmp_path: Path) -> None:
    row = run_check("single", workdir=tmp_path)
    assert row["stream_exit_codes"] == "0"
    assert row["match"], row
