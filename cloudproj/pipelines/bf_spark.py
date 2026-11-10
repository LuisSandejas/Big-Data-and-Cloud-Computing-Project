"""Bellman–Ford on Spark DataFrames.

Current engine (used by the hub-matrix pipelines):
  - ``bellman_ford_v2`` / ``bellman_ford_batch(mode="frontier_v2")`` with
    ``configure_bf_v2_spark``: broadcast edges + ``localCheckpoint``,
    convergence checked every N rounds (fewer Spark actions).

LEGACY (kept only so the older benchmarks in ``experiments/run_bf_eval.py`` and
``experiments/run_bf_batch_eval.py`` can be rerun; do not use for new work):
  - ``bellman_ford(mode="naive" | "frontier")``, ``nearest_k_to`` and
    ``configure_small_local_spark``: cut lineage via unique Parquet snapshots.
  - ``bellman_ford_batch(mode="naive")``: naive batch baseline.

The small demonstration lives in ``experiments/smoke/bf_toy.py``.
"""

from __future__ import annotations

import os
import time
import uuid
from pathlib import Path
from typing import Iterable, Literal, Sequence

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipelines.spark_env import prepare_spark_env

# LEGACY modes for bellman_ford(); see module docstring.
Mode = Literal["naive", "frontier"]
ModeV2 = Literal["frontier_v2"]
BatchMode = Literal["naive", "frontier_v2"]


def configure_small_local_spark(
    master: str = "local[*]",
    app_name: str = "bf-spark",
    checkpoint_dir: str = "/tmp/ckpt-bf-spark",
) -> SparkSession:
    """LEGACY: SparkSession for the legacy naive/frontier ``bellman_ford``.

    8 shuffle partitions, AQE on. If a SparkSession is already active,
    ``getOrCreate`` returns it with its existing settings. New work should use
    ``configure_bf_v2_spark``.
    """
    prepare_spark_env()
    spark = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(checkpoint_dir)
    return spark


def configure_bf_v2_spark(
    master: str = "local[*]",
    app_name: str = "bf-spark-v2",
    checkpoint_dir: str = "/tmp/ckpt-bf-spark-v2",
    shuffle_partitions: int = 4,
    driver_memory: str = "6g",
) -> SparkSession:
    """SparkSession for frontier_v2 / batch: small shuffle, UI off.

    AQE is disabled here: with AQE on, Spark 4 ``localCheckpoint`` can OOM inside
    ``SizeInBytesOnlyStatsPlanVisitor`` on this join-heavy BF plan. Legacy
    ``configure_small_local_spark`` keeps AQE on for the original naive/frontier path.
    """
    if shuffle_partitions < 1:
        raise ValueError("shuffle_partitions must be >= 1")
    # Drop any leftover session so master / memory configs actually apply.
    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()
    # Avoid Ivy/Maven host lookup failures on locked-down sandboxes / VPN.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
    prepare_spark_env()
    spark = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.ui.enabled", "false")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    Path(checkpoint_dir).mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(checkpoint_dir)
    return spark


def edges_from_parquet(
    spark: SparkSession,
    path: str = "data/graph/edges.parquet",
    *,
    reverse: bool = False,
) -> DataFrame:
    """Load graph edges as ``(src, dst, w)``. Optionally reverse arcs.

    Historical/live edge tables carry ``live_travel_time`` while the static
    graph only carries ``travel_time``. Prefer the live weight when present so
    Spark BF and the NetworkX validator solve the same graph.
    """
    raw = spark.read.parquet(path)
    weight_col = "live_travel_time" if "live_travel_time" in raw.columns else "travel_time"
    if reverse:
        base = raw.select(
            F.col("v").alias("src"),
            F.col("u").alias("dst"),
            F.col(weight_col).cast("double").alias("w"),
        )
    else:
        base = raw.select(
            F.col("u").alias("src"),
            F.col("v").alias("dst"),
            F.col(weight_col).cast("double").alias("w"),
        )
    # Same rule as the NetworkX loaders (refresh_nx, geo_snap.load_route_graph):
    # drop arcs whose weight is missing, NaN or not positive.
    base = base.where(F.col("w").isNotNull() & ~F.isnan("w") & (F.col("w") > 0))
    # Collapse parallel arcs to the cheapest travel time (matches NetworkX min-weight).
    return base.groupBy("src", "dst").agg(F.min("w").alias("w"))


def _snapshot(df: DataFrame, directory: Path) -> DataFrame:
    """Write df to a new Parquet directory and reload (cuts the logical plan)."""
    directory.mkdir(parents=True, exist_ok=True)
    # directory must be empty / unused — caller supplies unique paths
    df.write.mode("overwrite").parquet(str(directory))
    return df.sparkSession.read.parquet(str(directory))


def bellman_ford(
    spark: SparkSession,
    edges_df: DataFrame,
    sources: Sequence[int],
    mode: Mode = "frontier",
    checkpoint_every: int = 10,
    max_rounds: int = 100_000,
    work_dir: str | None = None,
) -> tuple[DataFrame, dict]:
    """LEGACY multi-source Bellman–Ford / label-correcting shortest paths.

    Superseded by ``bellman_ford_v2``; kept to reproduce the older benchmarks.

    Parameters
    ----------
    edges_df:
        Must have columns ``src``, ``dst``, ``w`` (non-negative travel time).
        Pass reversed edges for "nearest driver → pickup" style queries.
    sources:
        Vertices initialised with distance 0.
    mode:
        ``naive`` — relax using all currently labelled vertices each round.
        ``frontier`` — relax only out of vertices improved in the last round.
    checkpoint_every:
        Write/reload distance (and frontier) Parquet every N rounds.
        Also used as the lineage cut interval (same mechanism).

    Returns
    -------
    dist_df : DataFrame
        Columns ``v``, ``d``.
    stats : dict
        ``rounds``, ``frontier_sizes`` (list[int]), ``round_seconds`` (list[float]),
        ``total_seconds``, ``mode``.
    """
    if mode not in ("naive", "frontier"):
        raise ValueError(f"mode must be 'naive' or 'frontier', got {mode!r}")
    if not sources:
        raise ValueError("sources must be non-empty")
    if checkpoint_every < 1:
        raise ValueError("checkpoint_every must be >= 1")

    root = Path(work_dir or f"/tmp/bf-spark-{uuid.uuid4().hex}")
    root.mkdir(parents=True, exist_ok=True)
    snap_i = 0

    def snap(df: DataFrame, tag: str) -> DataFrame:
        nonlocal snap_i
        path = root / f"{tag}_{snap_i}"
        snap_i += 1
        return _snapshot(df, path)

    edges = edges_df.select(
        F.col("src").cast("long").alias("src"),
        F.col("dst").cast("long").alias("dst"),
        F.col("w").cast("double").alias("w"),
    )
    edges = snap(edges, "edges")

    src_rows = [(int(s), 0.0) for s in sources]
    dist = snap(spark.createDataFrame(src_rows, ["v", "d"]), "dist")
    frontier = dist

    frontier_sizes: list[int] = []
    round_seconds: list[float] = []
    rounds_done = 0
    t_all = time.perf_counter()

    for i in range(max_rounds):
        t0 = time.perf_counter()
        left = dist if mode == "naive" else frontier
        left_n = left.count()
        frontier_sizes.append(int(left_n))

        cand = (
            left.alias("L")
            .join(edges.alias("E"), F.col("L.v") == F.col("E.src"))
            .select(
                F.col("E.dst").alias("v"),
                (F.col("L.d") + F.col("E.w")).alias("d"),
            )
            .groupBy("v")
            .agg(F.min("d").alias("d"))
        )
        improved = (
            cand.alias("C")
            .join(dist.alias("D"), "v", "left")
            .where(F.col("D.d").isNull() | (F.col("C.d") < F.col("D.d")))
            .select(F.col("C.v").alias("v"), F.col("C.d").alias("d"))
        )
        improved = snap(improved, "improved")
        n_imp = improved.count()
        round_seconds.append(time.perf_counter() - t0)
        rounds_done = i + 1

        if n_imp == 0:
            break

        new_dist = (
            dist.alias("D")
            .join(improved.alias("I"), "v", "full")
            .select(
                F.col("v"),
                F.least(F.col("D.d"), F.col("I.d")).alias("d"),
            )
        )

        # Snapshot every round to cut lineage (required for Spark 4 + AQE stability).
        # checkpoint_every is retained in the API and recorded in stats.
        dist = snap(new_dist, "dist")
        if mode == "frontier":
            frontier = snap(improved, "frontier")
        else:
            frontier = dist

    total_seconds = time.perf_counter() - t_all
    stats = {
        "mode": mode,
        "rounds": rounds_done,
        "frontier_sizes": frontier_sizes,
        "round_seconds": round_seconds,
        "total_seconds": total_seconds,
        "sources": [int(s) for s in sources],
    }
    return dist, stats


def nearest_k_to(
    spark: SparkSession,
    pickup_node: int,
    driver_nodes: Iterable[int],
    k: int,
    *,
    edges_path: str = "data/graph/edges.parquet",
    mode: Mode = "frontier",
    checkpoint_every: int = 10,
) -> list[tuple[int, float]]:
    """LEGACY: return the k nearest drivers to ``pickup_node`` by travel time.

    Built on the legacy ``bellman_ford``.

    Runs Bellman–Ford on **reversed** edges from the pickup so distances are
    travel times on paths that end at the pickup (driver → pickup on the
    original digraph).
    """
    drivers = [int(d) for d in driver_nodes]
    if k < 1:
        raise ValueError("k must be >= 1")
    if not drivers:
        return []

    rev = edges_from_parquet(spark, edges_path, reverse=True)
    dist, _stats = bellman_ford(
        spark,
        rev,
        sources=[int(pickup_node)],
        mode=mode,
        checkpoint_every=checkpoint_every,
    )
    driver_df = spark.createDataFrame([(d,) for d in drivers], ["v"])
    ranked = dist.join(driver_df, "v", "inner").orderBy("d", "v").limit(k).collect()
    return [(int(r["v"]), float(r["d"])) for r in ranked]


def _prep_edges(edges_df: DataFrame) -> DataFrame:
    return edges_df.select(
        F.col("src").cast("long").alias("src"),
        F.col("dst").cast("long").alias("dst"),
        F.col("w").cast("double").alias("w"),
    )


def _lineage_cut(
    df: DataFrame,
    *,
    round_i: int,
    converge_every: int,
    work_root: Path,
    tag: str,
    heavy: bool = False,
) -> DataFrame:
    """Cut lineage; prefer localCheckpoint for small jobs, durable cuts for large.

    ``heavy=True`` (batch size >= 100): ``persist(MEMORY_AND_DISK)`` + reliable
    ``checkpoint(eager=True)`` every round — avoids localCheckpoint OOM on big
    ``(src_id, v)`` tables.
    Otherwise: localCheckpoint most rounds; Parquet reload on check rounds.
    """
    if heavy:
        out = df.persist(StorageLevel.MEMORY_AND_DISK)
        return out.checkpoint(eager=True)
    if (round_i + 1) % converge_every == 0:
        return _snapshot(df, work_root / f"{tag}_{round_i}")
    return df.localCheckpoint(eager=True)


def bellman_ford_v2(
    spark: SparkSession,
    edges_df: DataFrame,
    sources: Sequence[int],
    *,
    converge_every: int = 5,
    max_rounds: int = 100_000,
    work_dir: str | None = None,
) -> tuple[DataFrame, dict]:
    """Frontier BF with lower per-round overhead (broadcast + deferred checks).

    Optimisations vs ``bellman_ford(..., mode="frontier")``:
    - ``F.broadcast(edges)`` for the relax join
    - no convergence ``count()`` every round — only every ``converge_every``
    - ``localCheckpoint(eager=True)`` most rounds; Parquet cut on check rounds
    """
    if not sources:
        raise ValueError("sources must be non-empty")
    if converge_every < 1:
        raise ValueError("converge_every must be >= 1")

    root = Path(work_dir or f"/tmp/bf-v2-{uuid.uuid4().hex}")
    root.mkdir(parents=True, exist_ok=True)

    edges_local = _prep_edges(edges_df).localCheckpoint(eager=True)
    edges = F.broadcast(edges_local)
    src_rows = [(int(s), 0.0) for s in sources]
    dist = spark.createDataFrame(src_rows, ["v", "d"]).localCheckpoint(eager=True)
    frontier = dist

    frontier_sizes: list[int] = []
    round_seconds: list[float] = []
    rounds_done = 0
    t_all = time.perf_counter()

    for i in range(max_rounds):
        t0 = time.perf_counter()
        cand = (
            frontier.alias("L")
            .join(edges.alias("E"), F.col("L.v") == F.col("E.src"))
            .select(
                F.col("E.dst").alias("v"),
                (F.col("L.d") + F.col("E.w")).alias("d"),
            )
            .groupBy("v")
            .agg(F.min("d").alias("d"))
        )
        improved = (
            cand.alias("C")
            .join(dist.alias("D"), "v", "left")
            .where(F.col("D.d").isNull() | (F.col("C.d") < F.col("D.d")))
            .select(F.col("C.v").alias("v"), F.col("C.d").alias("d"))
        )
        # Checkpoint improved first; build new_dist from the cut frontier.
        frontier = _lineage_cut(
            improved, round_i=i, converge_every=converge_every, work_root=root, tag="front"
        )
        new_dist = (
            dist.alias("D")
            .join(frontier.alias("I"), "v", "full")
            .select(
                F.col("v"),
                F.least(F.col("D.d"), F.col("I.d")).alias("d"),
            )
        )
        dist = _lineage_cut(
            new_dist, round_i=i, converge_every=converge_every, work_root=root, tag="dist"
        )
        round_seconds.append(time.perf_counter() - t0)
        rounds_done = i + 1

        if (i + 1) % converge_every == 0:
            n_imp = int(frontier.count())
            frontier_sizes.append(n_imp)
            if n_imp == 0:
                break
        else:
            frontier_sizes.append(-1)

    total_seconds = time.perf_counter() - t_all
    stats = {
        "mode": "frontier_v2",
        "rounds": rounds_done,
        "frontier_sizes": frontier_sizes,
        "round_seconds": round_seconds,
        "total_seconds": total_seconds,
        "sources": [int(s) for s in sources],
        "converge_every": converge_every,
        "mean_round_seconds": (total_seconds / rounds_done) if rounds_done else 0.0,
    }
    return dist, stats


def bellman_ford_batch(
    spark: SparkSession,
    edges_df: DataFrame,
    sources: Sequence[int],
    mode: BatchMode = "frontier_v2",
    *,
    converge_every: int = 5,
    max_rounds: int = 100_000,
    work_dir: str | None = None,
) -> tuple[DataFrame, dict]:
    """Independent multi-source BF in one job.

    Distance table columns: ``src_id``, ``v``, ``d``. Each source is a separate
    origin (not the shared distance-0 multi-source mode). Rounds stop when no
    ``(src_id, v)`` label improves.

    ``naive`` — LEGACY baseline: relax from all labelled ``(src_id, v)`` each
    round (Parquet snaps).
    ``frontier_v2`` — broadcast edges, frontier per source, deferred convergence
    checks + ``localCheckpoint``.
    """
    if mode not in ("naive", "frontier_v2"):
        raise ValueError(f"mode must be 'naive' or 'frontier_v2', got {mode!r}")
    if not sources:
        raise ValueError("sources must be non-empty")
    if converge_every < 1:
        raise ValueError("converge_every must be >= 1")

    src_list = [int(s) for s in sources]
    # (src_id, v, d) — origin labelled at distance 0.
    init_rows = [(s, s, 0.0) for s in src_list]
    heavy = len(src_list) >= 100

    if mode == "naive":
        return _bellman_ford_batch_naive(
            spark,
            edges_df,
            init_rows,
            src_list,
            converge_every=converge_every,
            max_rounds=max_rounds,
            work_dir=work_dir,
            heavy=heavy,
        )
    return _bellman_ford_batch_frontier_v2(
        spark,
        edges_df,
        init_rows,
        src_list,
        converge_every=converge_every,
        max_rounds=max_rounds,
        work_dir=work_dir,
        heavy=heavy,
    )


def _init_cut(df: DataFrame, *, heavy: bool) -> DataFrame:
    if heavy:
        return df.persist(StorageLevel.MEMORY_AND_DISK).checkpoint(eager=True)
    return df.localCheckpoint(eager=True)


def _bellman_ford_batch_naive(
    spark: SparkSession,
    edges_df: DataFrame,
    init_rows: list[tuple[int, int, float]],
    src_list: list[int],
    *,
    converge_every: int,
    max_rounds: int,
    work_dir: str | None,
    heavy: bool = False,
) -> tuple[DataFrame, dict]:
    """LEGACY naive batch: relax all labelled (src_id, v); count only every N rounds."""
    root = Path(work_dir or f"/tmp/bf-batch-naive-{uuid.uuid4().hex}")
    root.mkdir(parents=True, exist_ok=True)
    edges = _init_cut(_prep_edges(edges_df), heavy=heavy)
    dist = _init_cut(spark.createDataFrame(init_rows, ["src_id", "v", "d"]), heavy=heavy)

    frontier_sizes: list[int] = []
    round_seconds: list[float] = []
    rounds_done = 0
    t_all = time.perf_counter()
    last_improved: DataFrame | None = None

    for i in range(max_rounds):
        t0 = time.perf_counter()
        cand = (
            dist.alias("L")
            .join(edges.alias("E"), F.col("L.v") == F.col("E.src"))
            .select(
                F.col("L.src_id").alias("src_id"),
                F.col("E.dst").alias("v"),
                (F.col("L.d") + F.col("E.w")).alias("d"),
            )
            .groupBy("src_id", "v")
            .agg(F.min("d").alias("d"))
        )
        improved = (
            cand.alias("C")
            .join(dist.alias("D"), ["src_id", "v"], "left")
            .where(F.col("D.d").isNull() | (F.col("C.d") < F.col("D.d")))
            .select(
                F.col("C.src_id").alias("src_id"),
                F.col("C.v").alias("v"),
                F.col("C.d").alias("d"),
            )
        )
        last_improved = _lineage_cut(
            improved,
            round_i=i,
            converge_every=converge_every,
            work_root=root,
            tag="imp",
            heavy=heavy,
        )
        new_dist = (
            dist.alias("D")
            .join(last_improved.alias("I"), ["src_id", "v"], "full")
            .select(
                F.col("src_id"),
                F.col("v"),
                F.least(F.col("D.d"), F.col("I.d")).alias("d"),
            )
        )
        dist = _lineage_cut(
            new_dist,
            round_i=i,
            converge_every=converge_every,
            work_root=root,
            tag="dist",
            heavy=heavy,
        )
        round_seconds.append(time.perf_counter() - t0)
        rounds_done = i + 1

        if (i + 1) % converge_every == 0:
            assert last_improved is not None
            n_imp = int(last_improved.count())
            frontier_sizes.append(n_imp)
            if n_imp == 0:
                break
        else:
            frontier_sizes.append(-1)

    total_seconds = time.perf_counter() - t_all
    stats = {
        "mode": "naive",
        "rounds": rounds_done,
        "frontier_sizes": frontier_sizes,
        "round_seconds": round_seconds,
        "total_seconds": total_seconds,
        "sources": src_list,
        "batch_size": len(src_list),
        "mean_round_seconds": (total_seconds / rounds_done) if rounds_done else 0.0,
        "converge_every": converge_every,
        "heavy_lineage": heavy,
    }
    return dist, stats


def _bellman_ford_batch_frontier_v2(
    spark: SparkSession,
    edges_df: DataFrame,
    init_rows: list[tuple[int, int, float]],
    src_list: list[int],
    *,
    converge_every: int,
    max_rounds: int,
    work_dir: str | None = None,
    heavy: bool = False,
) -> tuple[DataFrame, dict]:
    root = Path(work_dir or f"/tmp/bf-batch-v2-{uuid.uuid4().hex}")
    root.mkdir(parents=True, exist_ok=True)
    edges_local = _init_cut(_prep_edges(edges_df), heavy=heavy)
    edges = F.broadcast(edges_local)
    dist = _init_cut(spark.createDataFrame(init_rows, ["src_id", "v", "d"]), heavy=heavy)
    frontier = dist

    frontier_sizes: list[int] = []
    round_seconds: list[float] = []
    rounds_done = 0
    t_all = time.perf_counter()

    for i in range(max_rounds):
        t0 = time.perf_counter()
        cand = (
            frontier.alias("L")
            .join(edges.alias("E"), F.col("L.v") == F.col("E.src"))
            .select(
                F.col("L.src_id").alias("src_id"),
                F.col("E.dst").alias("v"),
                (F.col("L.d") + F.col("E.w")).alias("d"),
            )
            .groupBy("src_id", "v")
            .agg(F.min("d").alias("d"))
        )
        improved = (
            cand.alias("C")
            .join(dist.alias("D"), ["src_id", "v"], "left")
            .where(F.col("D.d").isNull() | (F.col("C.d") < F.col("D.d")))
            .select(
                F.col("C.src_id").alias("src_id"),
                F.col("C.v").alias("v"),
                F.col("C.d").alias("d"),
            )
        )
        frontier = _lineage_cut(
            improved,
            round_i=i,
            converge_every=converge_every,
            work_root=root,
            tag="front",
            heavy=heavy,
        )
        new_dist = (
            dist.alias("D")
            .join(frontier.alias("I"), ["src_id", "v"], "full")
            .select(
                F.col("src_id"),
                F.col("v"),
                F.least(F.col("D.d"), F.col("I.d")).alias("d"),
            )
        )
        dist = _lineage_cut(
            new_dist,
            round_i=i,
            converge_every=converge_every,
            work_root=root,
            tag="dist",
            heavy=heavy,
        )
        round_seconds.append(time.perf_counter() - t0)
        rounds_done = i + 1

        if (i + 1) % converge_every == 0:
            n_imp = int(frontier.count())
            frontier_sizes.append(n_imp)
            if n_imp == 0:
                break
        else:
            frontier_sizes.append(-1)

    total_seconds = time.perf_counter() - t_all
    stats = {
        "mode": "frontier_v2",
        "rounds": rounds_done,
        "frontier_sizes": frontier_sizes,
        "round_seconds": round_seconds,
        "total_seconds": total_seconds,
        "sources": src_list,
        "batch_size": len(src_list),
        "mean_round_seconds": (total_seconds / rounds_done) if rounds_done else 0.0,
        "converge_every": converge_every,
        "heavy_lineage": heavy,
    }
    return dist, stats
