"""Late and out-of-order events in the surge stream's window aggregation.

Runs :func:`pipelines.surge_stream.surge_windows` as a real Structured
Streaming query over a directory of JSON files (no Kafka), one file per
micro-batch, so the watermark advances exactly as it does in the live job.

Needs pyspark and Java 17 (skipped otherwise; deselected by ``make test``).
"""

from __future__ import annotations

import json
import random
from collections import Counter
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from pipelines.surge_stream import compute_surge, surge_windows

pytestmark = pytest.mark.spark

WINDOW_S = 300
WATERMARK_S = 600
K, CAP = 0.5, 3.0
HKT = timezone(timedelta(hours=8))
T0 = datetime(2026, 11, 3, 8, 0, tzinfo=HKT)


@pytest.fixture(scope="module")
def spark() -> Iterator[object]:
    from pyspark.sql import SparkSession

    from pipelines.spark_env import prepare_spark_env

    prepare_spark_env()
    session = (
        SparkSession.builder.master("local[2]")
        .appName("pytest-surge-watermark")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def request(district: str, minute: float) -> dict:
    """A ride request ``minute`` minutes after ``T0``."""
    return _event(district, minute, driver_id=None, is_req=1, is_idle=0)


def idle(district: str, minute: float, driver_id: str) -> dict:
    """An idle-driver ping ``minute`` minutes after ``T0``."""
    return _event(district, minute, driver_id=driver_id, is_req=0, is_idle=1)


def _event(district: str, minute: float, *, driver_id: str | None, is_req: int, is_idle: int):
    et = (T0 + timedelta(minutes=minute)).isoformat()
    return {
        "district": district,
        "et": et,
        "produced_at": et,
        "driver_id": driver_id,
        "is_req": is_req,
        "is_idle": is_idle,
    }


def run_batches(spark, tmp_path: Path, batches: list[list[dict]]) -> tuple[list[dict], int]:
    """Feed ``batches`` to a streaming query, one file per micro-batch.

    Returns the emitted window rows and the total rows Spark dropped because
    they arrived behind the watermark.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    src = tmp_path / "events"
    src.mkdir()
    schema = T.StructType(
        [
            T.StructField("district", T.StringType()),
            T.StructField("et", T.StringType()),
            T.StructField("produced_at", T.StringType()),
            T.StructField("driver_id", T.StringType()),
            T.StructField("is_req", T.IntegerType()),
            T.StructField("is_idle", T.IntegerType()),
        ]
    )
    events = (
        spark.readStream.schema(schema)
        .option("maxFilesPerTrigger", 1)
        .json(str(src))
        .withColumn("et", F.to_timestamp("et"))
        .withColumn("produced_at", F.to_timestamp("produced_at"))
    )
    out: list[dict] = []
    query = (
        surge_windows(events, window_s=WINDOW_S, watermark_s=WATERMARK_S, k=K, cap=CAP)
        .writeStream.outputMode("append")
        .foreachBatch(lambda df, _: out.extend(r.asDict() for r in df.collect()))
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .start()
    )
    try:
        for i, rows in enumerate(batches):
            tmp = src / f".batch_{i:03d}.tmp"
            tmp.write_text("\n".join(json.dumps(r) for r in rows))
            tmp.rename(src / f"batch_{i:03d}.json")  # atomic: Spark never sees a half file
            query.processAllAvailable()
        dropped = sum(
            op.get("numRowsDroppedByWatermark", 0)
            for p in query.recentProgress
            for op in p.get("stateOperators", [])
        )
    finally:
        query.stop()
    return out, dropped


def expected_windows(events: list[dict]) -> dict[tuple[str, datetime], tuple[int, int]]:
    """(district, window start) -> (requests, distinct idle drivers), counted directly."""
    req: Counter = Counter()
    idle_ids: dict[tuple[str, datetime], set[str]] = {}
    for e in events:
        et = datetime.fromisoformat(e["et"])
        start = T0 + timedelta(seconds=(et - T0).total_seconds() // WINDOW_S * WINDOW_S)
        key = (e["district"], start)
        req[key] += e["is_req"]
        if e["is_idle"]:
            idle_ids.setdefault(key, set()).add(e["driver_id"])
    keys = set(req) | set(idle_ids)
    return {key: (req[key], len(idle_ids.get(key, ()))) for key in keys}


def by_window(rows: list[dict]) -> dict[tuple[str, datetime], dict]:
    """Emitted rows keyed like :func:`expected_windows`; fails on duplicates."""
    out: dict[tuple[str, datetime], dict] = {}
    for r in rows:
        # PySpark returns naive timestamps in the Python process's local time.
        start = r["window_start"].astimezone(HKT)
        key = (r["district"], start)
        assert key not in out, f"window emitted twice: {key}"
        out[key] = r
    return out


def flush(minute: float) -> list[dict]:
    """An event far enough ahead to push the watermark past every earlier window."""
    return [request("ZZ_flush", minute)]


def test_out_of_order_events_within_watermark_are_all_counted(spark, tmp_path: Path) -> None:
    rng = random.Random(4651)
    events = [
        e
        for m in range(15)  # three 5-minute windows
        for e in (
            [request("Sha Tin", m + 0.5)] * rng.randint(0, 4)
            + [request("Wan Chai", m + 0.2)] * rng.randint(0, 3)
            + [idle("Sha Tin", m + 0.1, f"taxi-{rng.randint(1, 6)}")]
            + [idle("Wan Chai", m + 0.7, f"taxi-{rng.randint(7, 9)}")]
        )
    ]
    shuffled = events[:]
    rng.shuffle(shuffled)
    # Up to 15 minutes out of order, but never more than the 10-minute
    # watermark behind the newest event already delivered.
    batches = [shuffled[i : i + 10] for i in range(0, len(shuffled), 10)]
    batches.sort(key=lambda b: max(e["et"] for e in b))
    rows, dropped = run_batches(spark, tmp_path, batches + [flush(60), flush(90)])

    got = {k: v for k, v in by_window(rows).items() if k[0] != "ZZ_flush"}
    want = expected_windows(events)
    assert dropped == 0
    assert set(got) == set(want)
    for key, (n_req, n_idle) in want.items():
        assert (got[key]["n_requests"], got[key]["n_idle"]) == (n_req, n_idle), key
        assert got[key]["surge"] == pytest.approx(compute_surge(n_req, n_idle, k=K, cap=CAP))


def test_event_later_than_watermark_is_dropped(spark, tmp_path: Path) -> None:
    on_time = [request("Sha Tin", 1), request("Sha Tin", 2), idle("Sha Tin", 2, "taxi-1")]
    advance = [request("Sha Tin", 20)]  # watermark moves to minute 10
    late = [request("Sha Tin", 3)]  # its window ended at minute 5 < 10: too late
    rows, dropped = run_batches(spark, tmp_path, [on_time, advance, late, flush(60), flush(90)])

    first = by_window(rows)[("Sha Tin", T0)]
    assert (first["n_requests"], first["n_idle"]) == (2, 1)
    assert dropped == 1


def test_event_late_but_inside_watermark_is_counted(spark, tmp_path: Path) -> None:
    on_time = [request("Sha Tin", 1)]
    advance = [request("Sha Tin", 12)]  # watermark moves to minute 2
    late = [request("Sha Tin", 4)]  # 8 minutes late, but its window ends at 5 > 2
    rows, dropped = run_batches(spark, tmp_path, [on_time, advance, late, flush(60), flush(90)])

    assert by_window(rows)[("Sha Tin", T0)]["n_requests"] == 2
    assert dropped == 0


def test_idle_driver_pinging_many_times_counts_once(spark, tmp_path: Path) -> None:
    pings = [idle("Kwun Tong", m / 2, "taxi-7") for m in range(8)]  # 8 pings, one taxi
    pings += [idle("Kwun Tong", 3, "taxi-8"), request("Kwun Tong", 4)]
    rows, _ = run_batches(spark, tmp_path, [pings, flush(60), flush(90)])

    first = by_window(rows)[("Kwun Tong", T0)]
    assert (first["n_requests"], first["n_idle"]) == (1, 2)
