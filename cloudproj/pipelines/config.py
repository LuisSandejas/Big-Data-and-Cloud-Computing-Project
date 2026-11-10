"""Shared YAML config loader for simulator, surge and experiment entry points."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

DEFAULT_KAFKA_PARTITIONS = 1
DEFAULT_SPARK_MASTER = "local[2]"


def load_config(path: str | Path) -> dict[str, Any]:
    """Read a run config (e.g. ``config_phase0_day.yaml``) into a plain dict.

    Relative paths resolve against the working directory, so run from ``cloudproj/``.
    """
    with open(path) as f:
        return yaml.safe_load(f)


def kafka_partitions(cfg: dict[str, Any]) -> int:
    """Partitions for the Kafka topics this project creates (``kafka.partitions``, default 1).

    Only used when a topic is created: an existing topic keeps its partition count.
    """
    n = int(cfg.get("kafka", {}).get("partitions", DEFAULT_KAFKA_PARTITIONS))
    if n < 1:
        raise ValueError(f"kafka.partitions must be at least 1, got {n}")
    return n


def spark_master(cfg: dict[str, Any]) -> str:
    """Spark master URL for the surge stream (``surge.spark_master``, default ``local[2]``)."""
    return str(cfg.get("surge", {}).get("spark_master", DEFAULT_SPARK_MASTER))
