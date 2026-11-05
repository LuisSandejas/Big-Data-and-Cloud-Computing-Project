"""Append-only experiment metadata and Spark REST metrics.

Rows are schema-evolved safely: when a new metric appears, the existing CSV
is rewritten with the union of columns, while previous rows remain unchanged.
"""

from __future__ import annotations

import json
import os
import platform
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import URLError
from urllib.request import urlopen

import pandas as pd

RESULTS = Path("results")


def git_commit() -> str:
    """Short HEAD commit hash, or ``unknown`` outside git."""
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def graph_size(edges_path: str | Path | None) -> tuple[int | None, int | None]:
    """``(n_nodes, n_edges)`` of an edge table, or ``(None, None)`` if missing."""
    if not edges_path or not Path(edges_path).exists():
        return None, None
    edges = pd.read_parquet(edges_path, columns=["u", "v"])
    nodes = pd.unique(pd.concat([edges["u"], edges["v"]], ignore_index=True))
    return int(len(nodes)), int(len(edges))


def run_metadata(
    *,
    workers: int | None = None,
    instance_type: str | None = None,
    batch_size: int | None = None,
    edges_path: str | Path | None = None,
    seed: int | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Common metadata (run id, time, commit, graph size, ...) for a results row."""
    nodes, edges = graph_size(edges_path)
    return {
        "run_id": run_id or uuid.uuid4().hex,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_commit": git_commit(),
        "workers": workers,
        "instance_type": instance_type
        or os.getenv("INSTANCE_TYPE")
        or f"local-{platform.machine()}",
        "batch_size": batch_size,
        "graph_nodes": nodes,
        "graph_edges": edges,
        "seed": seed,
    }


def append_experiment_row(
    experiment: str,
    metrics: dict[str, Any],
    *,
    config: dict[str, Any] | None = None,
    output: str | Path | None = None,
) -> Path:
    """Append one run to ``results/<experiment>.csv`` without losing old rows."""
    path = Path(output) if output else RESULTS / f"{experiment}.csv"
    row = {**run_metadata(**(config or {})), **metrics}
    hourly_cost = os.getenv("HOURLY_COST_USD")
    try:
        if hourly_cost is not None and row.get("wall_seconds") is not None:
            row["hourly_cost_usd"] = float(hourly_cost)
            row["cost_usd"] = float(hourly_cost) * float(row["wall_seconds"]) / 3600.0
    except (TypeError, ValueError):
        pass
    written = append_csv_row(path, row)
    if row.get("cost_usd") is not None and path.name != "run_costs.csv":
        append_csv_row(
            RESULTS / "run_costs.csv",
            {
                "run_id": row["run_id"],
                "timestamp_utc": row["timestamp_utc"],
                "experiment": experiment,
                "instance_type": row["instance_type"],
                "workers": row["workers"],
                "wall_seconds": row.get("wall_seconds"),
                "hourly_cost_usd": row.get("hourly_cost_usd"),
                "cost_usd": row.get("cost_usd"),
            },
        )
    return written


def append_csv_row(path: str | Path, row: dict[str, Any]) -> Path:
    """Append a schema-evolving row to an arbitrary CSV."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and path.stat().st_size:
        columns = pd.read_csv(path, nrows=0).columns.tolist()
        if set(row).issubset(columns):
            pd.DataFrame([row]).reindex(columns=columns).to_csv(
                path, mode="a", header=False, index=False
            )
            return path
    old = pd.read_csv(path) if path.exists() and path.stat().st_size else pd.DataFrame()
    new = pd.concat([old, pd.DataFrame([row])], ignore_index=True, sort=False)
    tmp = path.with_suffix(path.suffix + ".tmp")
    new.to_csv(tmp, index=False)
    tmp.replace(path)
    return path


def _get_json(url: str, timeout: float) -> Any:
    with urlopen(url, timeout=timeout) as response:
        return json.load(response)


def spark_rest_metrics(
    base_url: str = "http://127.0.0.1:4040/api/v1",
    *,
    timeout: float = 1.5,
) -> dict[str, Any]:
    """Best-effort stage shuffle and executor-memory metrics from Spark UI."""
    empty = {
        "spark_application_id": None,
        "stage_shuffle_read_bytes": None,
        "stage_shuffle_write_bytes": None,
        "peak_executor_memory_bytes": None,
        "active_executors": None,
    }
    try:
        apps = _get_json(f"{base_url}/applications", timeout)
        if not apps:
            return empty
        app_id = apps[-1]["id"]
        stages = _get_json(f"{base_url}/applications/{app_id}/stages", timeout)
        executors = _get_json(f"{base_url}/applications/{app_id}/executors", timeout)
        active = [e for e in executors if bool(e.get("isActive", True))]
        stage_peak = max((float(s.get("peakExecutionMemory") or 0) for s in stages), default=0)
        executor_peak = max((float(e.get("memoryUsed") or 0) for e in executors), default=0)
        return {
            "spark_application_id": app_id,
            "stage_shuffle_read_bytes": int(
                sum(float(s.get("shuffleReadBytes") or 0) for s in stages)
            ),
            "stage_shuffle_write_bytes": int(
                sum(float(s.get("shuffleWriteBytes") or 0) for s in stages)
            ),
            "peak_executor_memory_bytes": int(max(stage_peak, executor_peak)),
            "active_executors": len(active),
        }
    except (KeyError, TypeError, ValueError, URLError, OSError, TimeoutError):
        return empty
