"""Spark Bellman–Ford matches NetworkX Dijkstra on a small toy graph.

Needs pyspark and Java 17 (skipped otherwise; deselected by ``make test``).
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import networkx as nx
import pytest

pytestmark = pytest.mark.spark

# Directed toy graph (src, dst, seconds) with a shorter two-hop path 1->3->2
# than the direct arc 1->2, a parallel arc, and an unreachable node 5.
TOY_EDGES = [
    (1, 2, 4.0),
    (1, 3, 1.0),
    (3, 2, 2.0),
    (2, 4, 1.0),
    (3, 4, 5.0),
    (3, 4, 6.0),
    (5, 1, 1.0),
]


def _nx_distances(source: int) -> dict[int, float]:
    G = nx.DiGraph()
    for u, v, w in TOY_EDGES:
        if G.has_edge(u, v):
            G[u][v]["w"] = min(G[u][v]["w"], w)
        else:
            G.add_edge(u, v, w=w)
    return dict(nx.single_source_dijkstra_path_length(G, source, weight="w"))


@pytest.fixture(scope="module")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[object]:
    from pipelines.bf_spark import configure_bf_v2_spark

    session = configure_bf_v2_spark(
        master="local[2]",
        app_name="pytest-bf",
        checkpoint_dir=str(tmp_path_factory.mktemp("ckpt")),
        shuffle_partitions=2,
        driver_memory="1g",
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def edges(spark: object) -> object:
    from pyspark.sql import functions as F

    df = spark.createDataFrame(TOY_EDGES, ["src", "dst", "w"])  # type: ignore[attr-defined]
    return df.groupBy("src", "dst").agg(F.min("w").alias("w"))


@pytest.mark.parametrize("mode", ["naive", "frontier"])
def test_legacy_bellman_ford_matches_networkx(
    spark: object, edges: object, tmp_path: Path, mode: str
) -> None:
    from pipelines.bf_spark import bellman_ford

    dist, stats = bellman_ford(
        spark, edges, sources=[1], mode=mode, checkpoint_every=2, work_dir=str(tmp_path)
    )
    got = {int(r["v"]): float(r["d"]) for r in dist.collect()}
    assert got == _nx_distances(1)
    assert stats["rounds"] >= 1


def test_bellman_ford_v2_matches_networkx(spark: object, edges: object, tmp_path: Path) -> None:
    from pipelines.bf_spark import bellman_ford_v2

    dist, _stats = bellman_ford_v2(
        spark, edges, sources=[1], converge_every=2, work_dir=str(tmp_path)
    )
    got = {int(r["v"]): float(r["d"]) for r in dist.collect()}
    assert got == _nx_distances(1)


def test_bellman_ford_batch_matches_networkx(spark: object, edges: object, tmp_path: Path) -> None:
    from pipelines.bf_spark import bellman_ford_batch

    dist, _stats = bellman_ford_batch(
        spark, edges, sources=[1, 3], mode="frontier_v2", converge_every=2, work_dir=str(tmp_path)
    )
    rows = dist.collect()
    for source in (1, 3):
        got = {int(r["v"]): float(r["d"]) for r in rows if int(r["src_id"]) == source}
        assert got == _nx_distances(source)
