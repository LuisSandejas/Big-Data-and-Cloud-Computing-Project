"""Shared pytest setup.

- Every test runs with ``cloudproj/`` as the working directory, because the
  code reads ``data/`` and ``results/`` relative to it.
- ``@pytest.mark.needs_data("data/graph/x.parquet", ...)`` skips a test when a
  generated input is missing (build it with ``make data``).
- ``@pytest.mark.spark`` tests skip without Java 17; ``@pytest.mark.kafka``
  tests skip when no broker answers on localhost:9092. ``make test`` deselects
  both; ``make test-all`` runs them.
"""

from __future__ import annotations

import os
import re
import socket
import subprocess
from functools import lru_cache
from pathlib import Path

import pytest

CLOUDPROJ = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _run_from_cloudproj(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(CLOUDPROJ)


@pytest.fixture(scope="session")
def cloudproj_root() -> Path:
    """Absolute path of the cloudproj/ directory."""
    return CLOUDPROJ


@lru_cache(maxsize=1)
def _java17_home() -> str | None:
    """JAVA_HOME of a Java 17+ runtime found by scripts/require_java17.sh, else None."""
    script = CLOUDPROJ / "scripts" / "require_java17.sh"
    result = subprocess.run(["bash", str(script)], capture_output=True, text=True)
    match = re.search(r"JAVA_HOME=(.+)\)\s*$", result.stdout)
    return match.group(1) if result.returncode == 0 and match else None


@lru_cache(maxsize=1)
def _kafka_available(host: str = "localhost", port: int = 9092) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.0):
            return True
    except OSError:
        return False


def pytest_runtest_setup(item: pytest.Item) -> None:
    for marker in item.iter_markers(name="needs_data"):
        missing = [p for p in marker.args if not (CLOUDPROJ / p).exists()]
        if missing:
            pytest.skip(f"missing {', '.join(missing)} (run `make data`)")
    if item.get_closest_marker("spark"):
        java_home = _java17_home()
        if java_home is None:
            pytest.skip("Java 17 not found (brew install openjdk@17)")
        os.environ.setdefault("JAVA_HOME", java_home)
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    if item.get_closest_marker("kafka") and not _kafka_available():
        pytest.skip("no Kafka broker on localhost:9092 (docker compose up -d)")
