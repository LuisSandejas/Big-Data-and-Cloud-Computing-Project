"""The Kafka simulator and the offline path produce the same demand for a seed.

Uses tiny synthetic inputs (3 districts, 6 hubs) written to tmp_path, with Kafka
replaced by an in-memory recorder, so no graph data or broker is needed.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest
import yaml

import pipelines.simulator as simulator
from pipelines.run_sim_surge_offline import run_sim_collect

DISTRICTS = ["Wan Chai", "Sha Tin", "Kwun Tong"]


@pytest.fixture
def cfg(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
    hubs = pd.DataFrame(
        [{"hub_id": i, "district": DISTRICTS[i // 2], "node_id": 100 + i} for i in range(6)]
    )
    matrix = pd.DataFrame(
        [
            {"src_hub": a, "dst_hub": b, "seconds": 0.0 if a == b else 120.0 + 30 * abs(a - b)}
            for a in range(6)
            for b in range(6)
        ]
    )
    pop_emp = pd.DataFrame(
        {"district": DISTRICTS, "population": [180, 690, 670], "employment": [300, 200, 250]}
    )
    hubs.to_parquet(tmp_path / "hubs.parquet")
    matrix.to_parquet(tmp_path / "hub_matrix.parquet")
    pop_emp.to_csv(tmp_path / "pop_emp.csv", index=False)
    # Skip the 23 MB district GeoJSON: every district neighbours every other.
    monkeypatch.setattr(
        simulator,
        "build_neighbour_map",
        lambda ds, _geo: {d: [x for x in ds if x != d] for d in ds},
    )
    return {
        "kafka": {"bootstrap_servers": "unused", "topic_requests": "req", "topic_drivers": "drv"},
        "simulation": {
            "start_time": "2026-11-03T06:00:00+08:00",
            "duration_hours": 4,
            "acceleration": 1e12,  # no wall-clock sleeping
            "tick_seconds": 60,
            "fleet_size": 20,
            "demand_scale": 1.0,
            "base_requests_per_minute": 3.0,
            "random_seed": 4651,
            "coordinate_mode": False,
            "taxi_classes": ["red", "green", "blue"],
            "taxi_class_weights": {"red": 0.7, "green": 0.25, "blue": 0.05},
        },
        "paths": {
            "hubs": str(tmp_path / "hubs.parquet"),
            "hub_matrix": str(tmp_path / "hub_matrix.parquet"),
            "population_employment": str(tmp_path / "pop_emp.csv"),
            "hourly_demand_weights": str(tmp_path / "missing.csv"),  # hand-tuned fallback
        },
    }


def test_kafka_and_offline_paths_emit_identical_requests(
    cfg: dict, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    offline_requests, _idles, stats = run_sim_collect(cfg, max_speed=True)
    assert stats["n_requests"] > 50

    produced: list[dict] = []

    class RecordingProducer:
        def __init__(self, *_a: object, **_k: object) -> None:
            pass

        def produce(self, topic: str, key: bytes, value: bytes) -> None:
            if topic == "req":
                produced.append(json.loads(value))

        def poll(self, *_a: object) -> int:
            return 0

        def flush(self, *_a: object) -> int:
            return 0

    monkeypatch.setattr(simulator, "Producer", RecordingProducer)
    monkeypatch.setattr(simulator, "ensure_topics", lambda *_a, **_k: None)
    cfg_path = tmp_path / "cfg.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg))
    simulator.run(str(cfg_path))

    kafka_requests = [
        (datetime.fromisoformat(p["event_time"]), p["origin_district"]) for p in produced
    ]
    assert kafka_requests == offline_requests
