"""Fresh Kafka topics for simulator reruns (``simulator.reset_topics``).

The unit tests replace Kafka's AdminClient with an in-memory fake; the last
test needs a real broker (``docker compose up -d``).
"""

from __future__ import annotations

import time
import uuid
from concurrent.futures import Future
from types import SimpleNamespace

import pytest

import pipelines.simulator as simulator


def _done() -> Future:
    fut: Future = Future()
    fut.set_result(None)
    return fut


class FakeAdmin:
    """AdminClient stand-in whose deletions take effect after a few listings."""

    def __init__(self, topics: set[str], *, delete_after_lists: int = 1) -> None:
        self.topics = set(topics)
        self.deleted: list[str] = []
        self._pending: set[str] = set()
        self._delete_after = delete_after_lists

    def list_topics(self, timeout: float | None = None) -> SimpleNamespace:
        if self._pending:
            if self._delete_after <= 0:
                self.topics -= self._pending
                self._pending.clear()
            else:
                self._delete_after -= 1
        return SimpleNamespace(topics=dict.fromkeys(self.topics))

    def delete_topics(
        self, topics: list[str], operation_timeout: float | None = None
    ) -> dict[str, Future]:
        self.deleted.extend(topics)
        self._pending |= set(topics)
        return {t: _done() for t in topics}


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    sleeps: list[float] = []
    monkeypatch.setattr(simulator.time, "sleep", sleeps.append)
    return sleeps


def test_reset_deletes_existing_topics_and_waits(
    monkeypatch: pytest.MonkeyPatch, no_sleep: list[float]
) -> None:
    admin = FakeAdmin({"req", "drv", "other"}, delete_after_lists=2)
    monkeypatch.setattr(simulator, "AdminClient", lambda _conf: admin)

    simulator.reset_topics("broker:9092", ["req", "drv", "surge"])

    assert admin.deleted == ["req", "drv"]
    assert admin.topics == {"other"}
    assert no_sleep, "should wait while the broker still lists the deleted topics"


def test_reset_does_nothing_when_topics_are_absent(
    monkeypatch: pytest.MonkeyPatch, no_sleep: list[float]
) -> None:
    admin = FakeAdmin({"other"})
    monkeypatch.setattr(simulator, "AdminClient", lambda _conf: admin)

    simulator.reset_topics("broker:9092", ["req", "drv"])

    assert admin.deleted == []
    assert admin.topics == {"other"}


def test_reset_times_out_if_a_topic_is_never_removed(
    monkeypatch: pytest.MonkeyPatch, no_sleep: list[float]
) -> None:
    admin = FakeAdmin({"req"}, delete_after_lists=10**6)
    monkeypatch.setattr(simulator, "AdminClient", lambda _conf: admin)

    with pytest.raises(TimeoutError):
        simulator.reset_topics("broker:9092", ["req"], timeout_s=0)


class _StopAfterTopics(Exception):
    pass


@pytest.mark.parametrize(
    ("fresh_topics", "expected"),
    [
        (False, [("ensure", ["req", "drv"])]),
        (True, [("reset", ["req", "drv", "surge"]), ("ensure", ["req", "drv"])]),
    ],
)
def test_run_resets_topics_only_when_asked(
    monkeypatch: pytest.MonkeyPatch, fresh_topics: bool, expected: list
) -> None:
    calls: list[tuple[str, list[str]]] = []
    cfg = {
        "kafka": {
            "bootstrap_servers": "broker:9092",
            "topic_requests": "req",
            "topic_drivers": "drv",
            "topic_surge": "surge",
        },
        "simulation": {},
    }
    monkeypatch.setattr(simulator, "load_config", lambda _path: cfg)
    monkeypatch.setattr(simulator, "reset_topics", lambda _b, t: calls.append(("reset", t)))
    monkeypatch.setattr(simulator, "ensure_topics", lambda _b, t, **_k: calls.append(("ensure", t)))

    def stop(_cfg: dict) -> None:
        raise _StopAfterTopics

    monkeypatch.setattr(simulator, "load_sim_inputs", stop)

    with pytest.raises(_StopAfterTopics):
        simulator.run("cfg.yaml", fresh_topics=fresh_topics)

    assert calls == expected


def _message_count(bootstrap: str, topic: str) -> int:
    """Messages currently stored in partition 0 of ``topic`` (retries until ready)."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"test-{uuid.uuid4().hex}"})
    try:
        for _ in range(20):
            try:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=5)
                return high - low
            except KafkaException:
                time.sleep(0.5)  # a just-created topic may not have a leader yet
        raise AssertionError(f"could not read offsets of {topic}")
    finally:
        consumer.close()


@pytest.mark.kafka
def test_reset_empties_a_topic_on_a_real_broker() -> None:
    from confluent_kafka import Producer

    bootstrap = "localhost:9092"
    topic = f"test-reset-{uuid.uuid4().hex[:8]}"
    simulator.ensure_topics(bootstrap, [topic])
    producer = Producer({"bootstrap.servers": bootstrap})
    producer.produce(topic, value=b"event from an earlier run")
    producer.flush(10)
    assert _message_count(bootstrap, topic) == 1

    simulator.reset_topics(bootstrap, [topic])
    simulator.ensure_topics(bootstrap, [topic])
    try:
        assert _message_count(bootstrap, topic) == 0
    finally:
        simulator.reset_topics(bootstrap, [topic])
