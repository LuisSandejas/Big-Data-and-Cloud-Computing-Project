"""District surge pricing via Spark Structured Streaming.

Inputs (Kafka JSON):
  - ride-requests: origin_district, event_time
  - driver-locations: district, state, event_time  (idle = free supply)

Output (Kafka topic surge-prices + optional parquet):
  district, window_start, n_requests, n_idle, raw_ratio, surge, smoothed_surge

Surge = clip(1 + k * max(0, requests/idle - 1), 1.0, cap), then EMA smooth.
This is a *simulated* ride-hailing what-if — not a taxi tariff proposal.
"""

from __future__ import annotations

import argparse
import json
import re
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable, Mapping

from pipelines.config import DEFAULT_SPARK_MASTER, kafka_partitions, load_config, spark_master
from pipelines.spark_env import prepare_spark_env

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DEFAULT_CFG = "config.yaml"


def compute_surge(
    n_requests: float,
    n_idle: float,
    *,
    k: float = 0.5,
    cap: float = 3.0,
    floor: float = 1.0,
    idle_floor: float = 1.0,
) -> float:
    """Stateless surge from request/idle counts in one window."""
    idle = max(float(n_idle), idle_floor)
    ratio = float(n_requests) / idle
    raw = floor + k * max(0.0, ratio - 1.0)
    return float(min(cap, max(floor, raw)))


def ema(prev: float | None, value: float, alpha: float) -> float:
    """Exponential moving average step; the first value passes through."""
    if prev is None:
        return value
    a = min(1.0, max(0.0, float(alpha)))
    return a * value + (1.0 - a) * prev


def smooth_rows(
    rows: Iterable[Mapping[str, Any]], state: dict[str, float], alpha: float
) -> list[tuple[Mapping[str, Any], float, float]]:
    """Apply the per-district EMA to one micro-batch, in time order.

    A batch can hold many windows per district (e.g. the first batch of a
    ``--from-beginning`` replay holds the whole day), and Spark returns rows in
    no particular order, so rows are sorted by ``(window_start, district)``
    first. ``state`` is updated in place. Returns ``(row, surge, smoothed)``.
    """

    def key(r: Mapping[str, Any]) -> tuple:
        ws = r.get("window_start")
        return (ws is None, ws if ws is not None else 0, str(r.get("district")))

    out = []
    for r in sorted(rows, key=key):
        d = r.get("district")
        if d is None:
            continue
        raw = float(r["surge"])
        sm = ema(state.get(d), raw, alpha)
        state[d] = sm
        out.append((r, raw, sm))
    return out


class EmaState:
    """Per-district EMA state that survives restarts from the Spark checkpoint.

    ``foreachBatch`` is at-least-once: after a crash Spark re-runs the last
    batch it had not committed. The file stores the state before and after the
    last processed batch, so a replayed batch id starts again from "before" and
    the EMA is never applied twice. Keep the file inside the checkpoint
    directory, so deleting the checkpoint also resets the EMA.
    """

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.batch_id: int | None = None
        self.before: dict[str, float] = {}
        self.after: dict[str, float] = {}
        if self.path.exists():
            saved = json.loads(self.path.read_text())
            self.batch_id = int(saved["batch_id"])
            self.before = {str(k): float(v) for k, v in saved["before"].items()}
            self.after = {str(k): float(v) for k, v in saved["after"].items()}

    def begin(self, batch_id: int) -> dict[str, float]:
        """State to start ``batch_id`` from (a copy; safe to mutate)."""
        if self.batch_id is not None and int(batch_id) == self.batch_id:
            return dict(self.before)  # replay of the last batch
        return dict(self.after)

    def commit(self, batch_id: int, before: dict[str, float], after: dict[str, float]) -> None:
        """Record the state after ``batch_id``; written atomically."""
        self.batch_id = int(batch_id)
        self.before, self.after = dict(before), dict(after)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        payload = {"batch_id": self.batch_id, "before": self.before, "after": self.after}
        tmp.write_text(json.dumps(payload))
        tmp.replace(self.path)


def ema_state_path(checkpoint: str) -> Path:
    """Where ``EmaState`` lives for a Spark ``checkpoint`` location.

    Inside the checkpoint dir when it is a local path; for URIs (``s3://``,
    ``hdfs://``) a local file under ``data/streaming/`` named after the URI.
    """
    if "://" in checkpoint:
        safe = re.sub(r"[^A-Za-z0-9._-]+", "_", checkpoint).strip("_")
        return Path("data/streaming") / f"ema_state_{safe}.json"
    return Path(checkpoint) / "ema_state.json"


def build_spark(app_name: str = "hk-surge", master: str = DEFAULT_SPARK_MASTER) -> SparkSession:
    """SparkSession on ``master`` with the Kafka connector, bound to loopback."""
    import os

    from pyspark.sql import SparkSession

    # macOS + VPN often advertises a unreachable utun IP; pin loopback.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    prepare_spark_env()
    # Spark 4.0.x ships with Scala 2.13.
    kafka_pkg = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5"
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.jars.packages", kafka_pkg)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def surge_windows(
    events: DataFrame,
    *,
    window_s: int,
    watermark_s: int,
    k: float,
    cap: float,
) -> DataFrame:
    """Raw surge per district and event-time window, for a streaming ``events`` frame.

    ``events`` has one row per request or idle-driver ping, with columns
    ``district``, ``et`` (event time), ``produced_at``, ``driver_id`` (null
    for requests), ``is_req`` and ``is_idle``. Rows are grouped by the time
    they happened, not the time they arrived, so out-of-order events land in
    the right window. In append mode a window is emitted once, after the
    watermark (the latest event time seen minus ``watermark_s``) passes its
    end; an event that arrives after that is dropped by Spark and counted in
    the query progress as ``numRowsDroppedByWatermark``.

    The surge expression matches :func:`compute_surge`.
    """
    from pyspark.sql import functions as F

    return (
        events.withWatermark("et", f"{watermark_s} seconds")
        .groupBy(F.window("et", f"{window_s} seconds"), "district")
        .agg(
            F.sum("is_req").alias("n_requests"),
            # Exact distinct idle drivers per window, as the offline scorer counts
            # them. countDistinct is not allowed in streaming aggregations, but
            # collect_set is; nulls (request rows) are ignored.
            F.size(F.collect_set(F.when(F.col("is_idle") == 1, F.col("driver_id")))).alias(
                "n_idle"
            ),
            F.max("produced_at").alias("last_produced_at"),
        )
        .na.fill({"n_requests": 0, "n_idle": 0})
        .withColumn(
            "raw_ratio",
            F.col("n_requests") / F.greatest(F.col("n_idle"), F.lit(1.0)),
        )
        .withColumn(
            "surge_raw",
            F.least(
                F.lit(cap),
                F.greatest(
                    F.lit(1.0),
                    F.lit(1.0) + F.lit(k) * F.greatest(F.lit(0.0), F.col("raw_ratio") - F.lit(1.0)),
                ),
            ),
        )
        .select(
            F.col("district"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("n_requests").cast("long"),
            F.col("n_idle").cast("long"),
            F.col("raw_ratio"),
            F.col("surge_raw").alias("surge"),
            F.col("last_produced_at"),
        )
    )


def run_stream(
    cfg: dict,
    *,
    checkpoint: str,
    output_parquet: str | None,
    duration_s: float,
    starting_offsets: str = "latest",
) -> None:
    """Run the Structured Streaming surge job for ``duration_s`` seconds.

    Reads requests and driver events from Kafka, writes surge to Kafka and parquet.
    """
    import pandas as pd
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    kcfg = cfg["kafka"]
    scfg = cfg.get("surge", {})
    bootstrap = kcfg["bootstrap_servers"]
    topic_req = kcfg["topic_requests"]
    topic_drv = kcfg["topic_drivers"]
    topic_out = kcfg.get("topic_surge", "surge-prices")

    window_s = int(scfg.get("window_seconds", 300))
    watermark_s = int(scfg.get("watermark_seconds", 600))
    k = float(scfg.get("k", 0.5))
    cap = float(scfg.get("cap", 3.0))
    alpha = float(scfg.get("ema_alpha", 0.4))
    trigger_s = int(scfg.get("trigger_seconds", 10))

    master = spark_master(cfg)
    spark = build_spark(master=master)
    spark.sparkContext.setLogLevel("WARN")

    req_schema = StructType(
        [
            StructField("request_id", StringType()),
            StructField("event_time", StringType()),
            StructField("produced_at", StringType()),
            StructField("origin_district", StringType()),
            StructField("origin_hub", IntegerType()),
            StructField("dest_district", StringType()),
            StructField("dest_hub", IntegerType()),
        ]
    )
    drv_schema = StructType(
        [
            StructField("driver_id", StringType()),
            StructField("event_time", StringType()),
            StructField("produced_at", StringType()),
            StructField("district", StringType()),
            StructField("hub", IntegerType()),
            StructField("state", StringType()),
            StructField("taxi_class", StringType()),
        ]
    )

    def kafka_df(topic: str):
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", topic)
            .option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false")
            .load()
        )

    # Single unioned stream (avoids stream–stream join / Update-mode limits).
    req_events = (
        kafka_df(topic_req)
        .select(F.from_json(F.col("value").cast("string"), req_schema).alias("j"))
        .select(
            F.col("j.origin_district").alias("district"),
            F.to_timestamp("j.event_time").alias("et"),
            F.to_timestamp("j.produced_at").alias("produced_at"),
            F.lit(None).cast("string").alias("driver_id"),
            F.lit(1).alias("is_req"),
            F.lit(0).alias("is_idle"),
        )
    )
    idle_events = (
        kafka_df(topic_drv)
        .select(F.from_json(F.col("value").cast("string"), drv_schema).alias("j"))
        .filter(F.col("j.state") == "idle")
        .select(
            F.col("j.district").alias("district"),
            F.to_timestamp("j.event_time").alias("et"),
            F.to_timestamp("j.produced_at").alias("produced_at"),
            F.col("j.driver_id").alias("driver_id"),
            F.lit(0).alias("is_req"),
            F.lit(1).alias("is_idle"),
        )
    )
    joined = surge_windows(
        req_events.unionByName(idle_events),
        window_s=window_s,
        watermark_s=watermark_s,
        k=k,
        cap=cap,
    )

    # Stateful EMA per district across micro-batches, persisted next to the
    # Spark checkpoint so a restart continues the smoothing.
    ema_state = EmaState(ema_state_path(checkpoint))

    def smooth_and_publish(batch_df: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch_df.collect()]
        state = ema_state.begin(batch_id)
        before = dict(state)
        out_rows = []
        published_at = datetime.now(timezone.utc)
        for r, raw, sm in smooth_rows(rows, state, alpha):
            out_rows.append(
                {
                    "district": r["district"],
                    "window_start": r["window_start"].isoformat() if r["window_start"] else None,
                    "window_end": r["window_end"].isoformat() if r["window_end"] else None,
                    "n_requests": int(r["n_requests"] or 0),
                    "n_idle": int(r["n_idle"] or 0),
                    "raw_ratio": float(r["raw_ratio"] or 0.0),
                    "surge": raw,
                    "smoothed_surge": sm,
                    "batch_id": int(batch_id),
                    "last_produced_at": (
                        r["last_produced_at"].isoformat() if r["last_produced_at"] else None
                    ),
                    "published_at": published_at.isoformat(),
                }
            )
        if not out_rows:
            return

        # Console sample.
        top = sorted(out_rows, key=lambda x: -x["smoothed_surge"])[:5]
        print(
            f"batch={batch_id} zones={len(out_rows)} "
            f"top={[(t['district'], round(t['smoothed_surge'], 2)) for t in top]}",
            flush=True,
        )

        # Kafka sink via driver (small zone cardinality).
        try:
            from confluent_kafka import Producer

            prod = Producer({"bootstrap.servers": bootstrap, "linger.ms": 10})
            for row in out_rows:
                prod.produce(
                    topic_out,
                    key=row["district"].encode("utf-8"),
                    value=json.dumps(row, separators=(",", ":")).encode("utf-8"),
                )
            prod.flush(5)
        except Exception as e:
            print(f"kafka publish skipped: {e}", flush=True)

        if output_parquet:
            out_dir = Path(output_parquet)
            out_dir.mkdir(parents=True, exist_ok=True)
            pdf = pd.DataFrame(out_rows)
            # Append-friendly: one file per batch.
            pdf.to_parquet(out_dir / f"surge_batch_{batch_id:05d}.parquet", index=False)

        ema_state.commit(batch_id, before, state)

    query = (
        joined.writeStream.outputMode("append")
        .foreachBatch(smooth_and_publish)
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=f"{trigger_s} seconds")
        .start()
    )
    monitor_stop = threading.Event()
    monitor_run_id = uuid.uuid4().hex

    def monitor_progress() -> None:
        from pipelines.streaming_telemetry import append_streaming_progress

        while not monitor_stop.wait(5.0):
            append_streaming_progress(
                query,
                spark,
                bootstrap=bootstrap,
                topics=[topic_req, topic_drv, topic_out],
                run_id=monitor_run_id,
            )

    monitor_thread = threading.Thread(
        target=monitor_progress, name="streaming-progress", daemon=True
    )
    monitor_thread.start()

    print(
        f"Surge stream started master={master} window={window_s}s trigger={trigger_s}s "
        f"k={k} cap={cap} alpha={alpha} → topic={topic_out}",
        flush=True,
    )
    if duration_s and duration_s > 0:
        query.awaitTermination(duration_s)
        query.stop()
        monitor_stop.set()
        monitor_thread.join(timeout=2)
        print("Surge stream stopped (duration elapsed).", flush=True)
    else:
        try:
            if wait_for_stop_signal(query):
                query.stop()
                print("Surge stream stopped (signal).", flush=True)
        finally:
            monitor_stop.set()
            monitor_thread.join(timeout=2)


def wait_for_stop_signal(query: Any, poll_s: float = 1.0) -> bool:
    """Block until the query ends or the process gets SIGINT / SIGTERM.

    Returns True if a signal arrived (the caller then stops the query cleanly
    and the process exits 0), False if the query ended by itself. A query
    that fails still raises from ``awaitTermination``.

    Without this, Ctrl+C reaches PySpark's own SIGINT handler, which calls
    into the JVM while the main thread is blocked in ``awaitTermination`` on
    the same py4j connection; that call fails, ``awaitTermination`` raises
    ``Py4JError`` and the process exits 1 even though every emitted window
    is correct.
    """
    import signal

    stop = threading.Event()
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
    while not stop.is_set():
        if query.awaitTermination(poll_s):
            return False
    return True


def run_offline_demo(cfg: dict, out_csv: str) -> None:
    """No Kafka: synthetic window counts → surge CSV (unit/smoke)."""
    import pandas as pd

    scfg = cfg.get("surge", {})
    k = float(scfg.get("k", 0.5))
    cap = float(scfg.get("cap", 3.0))
    alpha = float(scfg.get("ema_alpha", 0.4))
    districts = [
        "Yau Tsim Mong",
        "Wan Chai",
        "Central and Western",
        "Sha Tin",
        "Kwun Tong",
    ]
    # Evening rush: business districts hotter.
    scenarios = [
        {
            "Yau Tsim Mong": (40, 8),
            "Wan Chai": (35, 10),
            "Central and Western": (30, 12),
            "Sha Tin": (10, 20),
            "Kwun Tong": (15, 18),
        },
        {
            "Yau Tsim Mong": (50, 6),
            "Wan Chai": (42, 8),
            "Central and Western": (28, 11),
            "Sha Tin": (12, 22),
            "Kwun Tong": (18, 16),
        },
        {
            "Yau Tsim Mong": (20, 15),
            "Wan Chai": (18, 14),
            "Central and Western": (16, 16),
            "Sha Tin": (8, 20),
            "Kwun Tong": (10, 18),
        },
    ]
    state: dict[str, float] = {}
    rows = []
    for t, scen in enumerate(scenarios):
        for d in districts:
            n_req, n_idle = scen[d]
            raw = compute_surge(n_req, n_idle, k=k, cap=cap)
            sm = ema(state.get(d), raw, alpha)
            state[d] = sm
            rows.append(
                {
                    "tick": t,
                    "district": d,
                    "n_requests": n_req,
                    "n_idle": n_idle,
                    "surge": raw,
                    "smoothed_surge": sm,
                }
            )
    pdf = pd.DataFrame(rows)
    Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
    pdf.to_csv(out_csv, index=False)
    print(f"wrote offline surge demo → {out_csv}", flush=True)
    print(pdf.groupby("district")["smoothed_surge"].max().sort_values(ascending=False), flush=True)


def main() -> None:
    """CLI entry point: ``python -m pipelines.surge_stream`` (see module docstring)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=DEFAULT_CFG)
    ap.add_argument(
        "--offline",
        action="store_true",
        help="Synthetic surge CSV without Kafka/Spark streaming",
    )
    ap.add_argument("--duration-seconds", type=float, default=120.0)
    ap.add_argument("--checkpoint", default="data/streaming/surge_ckpt")
    ap.add_argument("--parquet-dir", default="data/streaming/surge_out")
    ap.add_argument("--offline-csv", default="results/surge_offline_demo.csv")
    ap.add_argument(
        "--from-beginning",
        action="store_true",
        help="Read Kafka from earliest (needed to replay a finished sim)",
    )
    args = ap.parse_args()
    cfg = load_config(args.config)

    if args.offline:
        run_offline_demo(cfg, args.offline_csv)
        return

    # Ensure Kafka topic exists.
    try:
        from confluent_kafka.admin import AdminClient, NewTopic

        bootstrap = cfg["kafka"]["bootstrap_servers"]
        topic = cfg["kafka"].get("topic_surge", "surge-prices")
        admin = AdminClient({"bootstrap.servers": bootstrap})
        existing = set(admin.list_topics(timeout=10).topics.keys())
        if topic not in existing:
            admin.create_topics([NewTopic(topic, kafka_partitions(cfg), 1)])[topic].result()
            print(f"created topic {topic}", flush=True)
    except Exception as e:
        print(f"topic ensure: {e}", flush=True)

    run_stream(
        cfg,
        checkpoint=args.checkpoint,
        output_parquet=args.parquet_dir,
        duration_s=args.duration_seconds,
        starting_offsets="earliest" if args.from_beginning else "latest",
    )


if __name__ == "__main__":
    main()
