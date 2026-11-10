"""Configurable Kafka partitions and Spark master for the streaming path.

The unit tests use an in-memory AdminClient; the last test needs a real
broker (``docker compose up -d``).
"""

from __future__ import annotations

import uuid
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

import pipelines.simulator as simulator
from pipelines.config import kafka_partitions, spark_master


def test_defaults_match_the_previous_hard_coded_values() -> None:
    assert kafka_partitions({}) == 1
    assert kafka_partitions({"kafka": {"bootstrap_servers": "x"}}) == 1
    assert spark_master({}) == "local[2]"
    assert spark_master({"surge": {"k": 0.5}}) == "local[2]"


def test_settings_are_read_from_the_config() -> None:
    assert kafka_partitions({"kafka": {"partitions": 4}}) == 4
    assert spark_master({"surge": {"spark_master": "local[4]"}}) == "local[4]"


@pytest.mark.parametrize("bad", [0, -1])
def test_partitions_below_one_are_rejected(bad: int) -> None:
    with pytest.raises(ValueError):
        kafka_partitions({"kafka": {"partitions": bad}})


def _done() -> Future:
    fut: Future = Future()
    fut.set_result(None)
    return fut


class FakeAdmin:
    """AdminClient stand-in that records the topics it is asked to create."""

    def __init__(self, existing: dict[str, int]) -> None:
        self.existing = dict(existing)
        self.created: dict[str, int] = {}

    def list_topics(self, timeout: float | None = None) -> SimpleNamespace:
        return SimpleNamespace(
            topics={
                name: SimpleNamespace(partitions=dict.fromkeys(range(n)))
                for name, n in self.existing.items()
            }
        )

    def create_topics(self, new_topics: list) -> dict[str, Future]:
        for t in new_topics:
            self.created[t.topic] = t.num_partitions
        return {t.topic: _done() for t in new_topics}


def test_ensure_topics_creates_missing_topics_with_the_partition_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin = FakeAdmin({"req": 3})
    monkeypatch.setattr(simulator, "AdminClient", lambda _conf: admin)

    simulator.ensure_topics("broker:9092", ["req", "drv"], partitions=3)

    assert admin.created == {"drv": 3}


def test_ensure_topics_reports_an_existing_topic_with_other_partitions(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    admin = FakeAdmin({"req": 1})
    monkeypatch.setattr(simulator, "AdminClient", lambda _conf: admin)

    simulator.ensure_topics("broker:9092", ["req"], partitions=4)

    assert admin.created == {}
    out = capsys.readouterr().out
    assert "req already has 1 partition(s), not 4" in out


class _StopAfterTopics(Exception):
    pass


@pytest.mark.parametrize(("kafka_extra", "expected"), [({}, 1), ({"partitions": 4}, 4)])
def test_run_creates_topics_with_the_configured_partitions(
    monkeypatch: pytest.MonkeyPatch, kafka_extra: dict, expected: int
) -> None:
    seen: list[int] = []
    cfg = {
        "kafka": {
            "bootstrap_servers": "broker:9092",
            "topic_requests": "req",
            "topic_drivers": "drv",
            **kafka_extra,
        },
        "simulation": {},
    }
    monkeypatch.setattr(simulator, "load_config", lambda _path: cfg)
    monkeypatch.setattr(
        simulator, "ensure_topics", lambda _b, _t, *, partitions: seen.append(partitions)
    )

    def stop(_cfg: dict) -> None:
        raise _StopAfterTopics

    monkeypatch.setattr(simulator, "load_sim_inputs", stop)

    with pytest.raises(_StopAfterTopics):
        simulator.run("cfg.yaml")

    assert seen == [expected]


@pytest.mark.kafka
def test_topics_get_the_requested_partitions_on_a_real_broker() -> None:
    from confluent_kafka.admin import AdminClient

    bootstrap = "localhost:9092"
    topic = f"test-partitions-{uuid.uuid4().hex[:8]}"
    simulator.ensure_topics(bootstrap, [topic], partitions=3)
    try:
        meta = AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=10)
        assert len(meta.topics[topic].partitions) == 3
    finally:
        simulator.reset_topics(bootstrap, [topic])
