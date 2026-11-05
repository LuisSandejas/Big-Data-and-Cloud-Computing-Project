"""Five-second Spark/Kafka progress snapshots for the System dashboard."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pipelines.experiment_log import append_csv_row

if TYPE_CHECKING:
    from pyspark.sql import SparkSession
    from pyspark.sql.streaming import StreamingQuery

OUT = Path("results/streaming_progress.csv")


def _offsets(value: Any) -> dict[tuple[str, int], int]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return {}
    out: dict[tuple[str, int], int] = {}
    if not isinstance(value, dict):
        return out
    for topic, partitions in value.items():
        if isinstance(partitions, dict):
            for partition, offset in partitions.items():
                try:
                    out[(str(topic), int(partition))] = int(offset)
                except (TypeError, ValueError):
                    pass
    return out


def _kafka_state(
    bootstrap: str, topics: list[str], consumed: dict[tuple[str, int], int]
) -> tuple[str, int | None, str]:
    try:
        from confluent_kafka import Consumer, TopicPartition

        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": "telemetry-read-only",
                "enable.auto.commit": False,
            }
        )
        metadata = consumer.list_topics(timeout=2)
        lag = 0
        observed = False
        for topic in topics:
            topic_meta = metadata.topics.get(topic)
            if topic_meta is None or topic_meta.error is not None:
                continue
            for partition in topic_meta.partitions:
                _, high = consumer.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=2, cached=False
                )
                if (topic, partition) in consumed:
                    observed = True
                    lag += max(0, int(high) - consumed[(topic, partition)])
        consumer.close()
        surge_status = "up" if topics[-1] in metadata.topics else "missing"
        return "up", lag if observed else None, surge_status
    except Exception:
        return "down", None, "unknown"


def append_streaming_progress(
    query: StreamingQuery,
    spark: SparkSession,
    *,
    bootstrap: str,
    topics: list[str],
    run_id: str,
) -> None:
    """Append one Spark query progress + Kafka lag row to results/."""
    progress = query.lastProgress or {}
    consumed: dict[tuple[str, int], int] = {}
    for source in progress.get("sources", []):
        consumed.update(_offsets(source.get("endOffset")))
    kafka_status, lag, surge_status = _kafka_state(bootstrap, topics, consumed)
    duration = progress.get("durationMs", {})
    try:
        executors = max(0, len(spark.sparkContext.statusTracker().getExecutorInfos()) - 1)
    except Exception:
        executors = None
    row = {
        "run_id": run_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "simulator_status": (
            "active" if float(progress.get("inputRowsPerSecond") or 0) > 0 else "idle"
        ),
        "kafka_status": kafka_status,
        "spark_streaming_status": "active" if query.isActive else "stopped",
        "surge_topic_status": surge_status,
        "input_rows_per_second": progress.get("inputRowsPerSecond"),
        "processed_rows_per_second": progress.get("processedRowsPerSecond"),
        "batch_duration_ms": duration.get("triggerExecution"),
        "inputRowsPerSecond": progress.get("inputRowsPerSecond"),
        "processedRowsPerSecond": progress.get("processedRowsPerSecond"),
        "batchDuration": duration.get("triggerExecution"),
        "consumer_lag": lag,
        "active_executors": executors,
        "batch_id": progress.get("batchId"),
        "num_input_rows": progress.get("numInputRows"),
    }
    append_csv_row(OUT, row)
