"""CSV-only System, Experiments, and Data/assumptions dashboard tabs."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"


def _read(name: str) -> pd.DataFrame:
    path = RESULTS / name
    if not path.exists() or path.stat().st_size == 0:
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except Exception:
        return pd.DataFrame()


def _not_run(label: str, filename: str) -> None:
    st.info(f"{label}: not run yet (`results/{filename}` is missing).")


def _age(timestamp: object) -> str:
    ts = pd.to_datetime(timestamp, utc=True, errors="coerce")
    if pd.isna(ts):
        return "not run yet"
    seconds = max(0.0, (datetime.now(timezone.utc) - ts.to_pydatetime()).total_seconds())
    if seconds < 120:
        return f"{seconds:.0f} s"
    if seconds < 7200:
        return f"{seconds / 60:.0f} min"
    return f"{seconds / 3600:.1f} h"


def render_system_tab() -> None:
    """Render pipeline status and streaming telemetry from results/ CSVs."""
    progress = _read("streaming_progress.csv")
    latency = _read("streaming_latency.csv")
    latest = progress.iloc[-1] if not progress.empty else None
    statuses = [
        ("Simulator", latest.get("simulator_status") if latest is not None else None),
        ("Kafka", latest.get("kafka_status") if latest is not None else None),
        (
            "Spark streaming",
            latest.get("spark_streaming_status") if latest is not None else None,
        ),
        ("Surge topic", latest.get("surge_topic_status") if latest is not None else None),
    ]
    st.caption(
        " → ".join(
            f"{name}: {value if value is not None and pd.notna(value) else 'not run yet'}"
            for name, value in statuses
        )
    )
    cols = st.columns(4)
    for col, (name, value) in zip(cols, statuses):
        col.metric(name, str(value) if pd.notna(value) else "not run yet")

    refresh = _read("hub_matrix_refresh_log.csv")
    speed_index = ROOT / "data/graph/speed_slots/index.parquet"
    speed_age = "not run yet"
    historical = sorted((ROOT / "data/raw/speed_vol_hist").glob("*/*.xml"))
    if historical:
        latest_file = historical[-1]
        try:
            snapshot_time = datetime.strptime(
                latest_file.parent.name + latest_file.stem, "%Y%m%d%H%M"
            ).replace(tzinfo=timezone(timedelta(hours=8)))
            speed_age = _age(snapshot_time)
        except ValueError:
            speed_age = _age(datetime.fromtimestamp(latest_file.stat().st_mtime, timezone.utc))
    elif speed_index.exists():
        speed_age = _age(datetime.fromtimestamp(speed_index.stat().st_mtime, timezone.utc))
    hub_age = _age(refresh.iloc[-1].get("timestamp_utc")) if not refresh.empty else "not run yet"
    latest_latency = latency.iloc[-1] if not latency.empty else None
    cards = st.columns(6)
    values = [
        (
            "Events/s",
            latest.get("processed_rows_per_second") if latest is not None else None,
        ),
        (
            "p95 latency",
            f"{float(latest_latency['p95_latency_ms']):.0f} ms"
            if latest_latency is not None and pd.notna(latest_latency.get("p95_latency_ms"))
            else None,
        ),
        ("Consumer lag", latest.get("consumer_lag") if latest is not None else None),
        (
            "Micro-batch",
            f"{float(latest['batch_duration_ms']):.0f} ms"
            if latest is not None and pd.notna(latest.get("batch_duration_ms"))
            else None,
        ),
        (
            "Active executors",
            latest.get("active_executors") if latest is not None else None,
        ),
        ("Speed / hub age", f"{speed_age} / {hub_age}"),
    ]
    for col, (label, value) in zip(cards, values):
        col.metric(label, value if value is not None and pd.notna(value) else "not run yet")

    timeline = _read("latency_timeseries.csv")
    if timeline.empty:
        _not_run("Latency timeline", "latency_timeseries.csv")
    else:
        time_col = "published_at" if "published_at" in timeline.columns else timeline.columns[0]
        timeline[time_col] = pd.to_datetime(timeline[time_col], errors="coerce")
        metrics = [c for c in ["p50_latency_ms", "p95_latency_ms"] if c in timeline]
        st.line_chart(timeline.set_index(time_col)[metrics], use_container_width=True)
        st.caption("Measured wall-clock produced_at → published_at latency.")


def _summary(df: pd.DataFrame, groups: list[str], metric: str) -> pd.DataFrame:
    clean = df.copy()
    clean[metric] = pd.to_numeric(clean[metric], errors="coerce")
    clean = clean.dropna(subset=[metric])
    if clean.empty:
        return clean
    return (
        clean.groupby(groups, dropna=False)[metric]
        .agg(median="median", minimum="min", maximum="max", n="size")
        .reset_index()
    )


def _range_chart(
    summary: pd.DataFrame,
    *,
    x: str,
    title: str,
    y_title: str,
    color: str | None = None,
) -> None:
    if summary.empty:
        st.info(f"{title}: not run yet.")
        return
    import altair as alt

    base = alt.Chart(summary).encode(
        x=alt.X(f"{x}:O", title=x.replace("_", " ")),
        tooltip=[x, "median:Q", "minimum:Q", "maximum:Q", "n:Q"],
    )
    color_enc = alt.Color(f"{color}:N") if color else alt.value("#2563eb")
    whisker = base.mark_rule().encode(
        y=alt.Y("minimum:Q", title=y_title),
        y2="maximum:Q",
        color=color_enc,
    )
    points = base.mark_point(filled=True, size=70).encode(
        y=alt.Y("median:Q", title=y_title),
        color=color_enc,
    )
    st.altair_chart((whisker + points).properties(title=title), use_container_width=True)


def render_experiments_tab() -> None:
    """Render benchmark and validation results; missing files show as not run."""
    bf = _read("bf_benchmark.csv")
    if bf.empty:
        _not_run("Speedup and efficiency", "bf_benchmark.csv")
    else:
        bf["total_seconds"] = pd.to_numeric(bf["total_seconds"], errors="coerce")
        baselines = (
            bf.loc[bf["cores"] == 1]
            .groupby("mode", as_index=False)["total_seconds"]
            .median()
            .rename(columns={"total_seconds": "baseline"})
        )
        perf = bf.merge(baselines, on="mode", how="left")
        perf["speedup"] = perf["baseline"] / perf["total_seconds"]
        perf["efficiency"] = perf["speedup"] / perf["cores"]
        _range_chart(
            _summary(perf, ["mode", "cores"], "speedup"),
            x="cores",
            color="mode",
            title="Speedup vs workers",
            y_title="Speedup ×",
        )
        _range_chart(
            _summary(perf, ["mode", "cores"], "efficiency"),
            x="cores",
            color="mode",
            title="Parallel efficiency",
            y_title="Efficiency",
        )
        st.caption("Config: local Spark cores; median with min/max whiskers; n in tooltip.")

    ablation = _read("surge_ema_ablation.csv")
    if ablation.empty:
        _not_run("Ablation", "surge_ema_ablation.csv")
    else:
        ablation["variant"] = ablation.apply(
            lambda r: f"EMA={r.get('ema_on')} α={r.get('ema_alpha')}", axis=1
        )
        _range_chart(
            _summary(ablation, ["variant"], "oscillation_std_step"),
            x="variant",
            title="EMA ablation",
            y_title="Step oscillation",
        )
        st.caption(
            "Config: "
            f"window={sorted(ablation['window_seconds'].unique().tolist())}; "
            f"k={sorted(ablation['k'].unique().tolist())}; "
            f"cap={sorted(ablation['cap'].unique().tolist())}. n in tooltip."
        )

    batch = _read("bf_batch_benchmark.csv")
    if batch.empty:
        _not_run("Per-source batch cost", "bf_batch_benchmark.csv")
    else:
        batch["seconds_per_source"] = pd.to_numeric(batch["seconds_per_source"], errors="coerce")
        spark_rows = batch.assign(source_type=lambda d: d["mode"])
        nx_rows = batch.copy()
        nx_rows["seconds_per_source"] = pd.to_numeric(
            nx_rows["networkx_seconds"], errors="coerce"
        ) / pd.to_numeric(nx_rows["batch_size"], errors="coerce")
        nx_rows["source_type"] = "networkx"
        comparison = pd.concat([spark_rows, nx_rows], ignore_index=True)
        _range_chart(
            _summary(
                comparison,
                ["source_type", "cores", "batch_size"],
                "seconds_per_source",
            ),
            x="batch_size",
            color="source_type",
            title="Per-source runtime vs batch size",
            y_title="Seconds / source",
        )
        st.caption("Spark modes against measured NetworkX; median/min/max and n in tooltip.")

    stream = _read("streaming_perf.csv")
    if stream.empty:
        _not_run("Throughput vs latency", "streaming_perf.csv")
    else:
        cols = [
            c
            for c in ["outputs_per_sec", "e2e_latency_proxy_s", "mode", "trigger_seconds"]
            if c in stream
        ]
        show = (
            stream[cols]
            .apply(pd.to_numeric, errors="ignore")
            .dropna(subset=["outputs_per_sec", "e2e_latency_proxy_s"])
        )
        if show.empty:
            st.info("Throughput vs latency: not run yet.")
        else:
            st.scatter_chart(
                show,
                x="e2e_latency_proxy_s",
                y="outputs_per_sec",
                color="mode" if "mode" in show else None,
                use_container_width=True,
            )
            st.caption(
                "Existing rows are explicitly labelled offline proxy measurements; "
                "measured live latency appears after running "
                "`python -m experiments.report_streaming_latency`."
            )

    recovery = _read("fault_recovery.csv")
    if recovery.empty:
        recovery = _read("fault_tolerance_log.csv")
    if recovery.empty:
        st.info(
            "Fault-recovery timeline: not run yet "
            "(`results/fault_recovery.csv` or `fault_tolerance_log.csv` is missing)."
        )
    else:
        st.line_chart(recovery, x=recovery.columns[0], use_container_width=True)

    cost = _read("run_costs.csv")
    if cost.empty:
        _not_run("Cost per run", "run_costs.csv")
    else:
        st.bar_chart(cost, x="run_id", y="cost_usd", use_container_width=True)
        st.caption(
            "Measured wall time × configured HOURLY_COST_USD; instance type and "
            "worker count are stored in results/run_costs.csv."
        )


def _dataset_row(label: str, path: Path) -> dict:
    if not path.exists():
        return {"dataset": label, "path": str(path.relative_to(ROOT)), "rows": None, "bytes": None}
    rows = None
    try:
        if path.suffix == ".parquet":
            import pyarrow.parquet as pq

            rows = pq.ParquetFile(path).metadata.num_rows
        elif path.suffix == ".csv":
            rows = max(0, sum(1 for _ in path.open()) - 1)
    except Exception:
        rows = None
    return {
        "dataset": label,
        "path": str(path.relative_to(ROOT)),
        "rows": rows,
        "bytes": path.stat().st_size,
    }


def render_data_assumptions_tab() -> None:
    """Render data provenance (real vs synthetic) and input file status."""
    provenance = pd.DataFrame(
        [
            {"component": "Road network, districts, detector speeds", "kind": "Real"},
            {"component": "Fleet total and taxi class rules", "kind": "Real"},
            {"component": "Ride requests and driver locations", "kind": "Synthetic"},
            {"component": "Surge and wait/unmatched outcomes", "kind": "Simulated"},
            {"component": "Fine-grid node values", "kind": "Visual estimate"},
        ]
    )
    st.dataframe(provenance, use_container_width=True, hide_index=True)
    paths = [
        ("Graph nodes", ROOT / "data/graph/nodes.parquet"),
        ("Graph edges", ROOT / "data/graph/edges.parquet"),
        ("Gazetteer", ROOT / "data/graph/gazetteer.parquet"),
        ("Surge history", ROOT / "results/surge_history.parquet"),
        ("Speed slots index", ROOT / "data/graph/speed_slots/index.parquet"),
    ]
    st.markdown("**Dataset sizes**")
    st.dataframe(
        pd.DataFrame([_dataset_row(label, path) for label, path in paths]),
        use_container_width=True,
        hide_index=True,
    )

    archive_files = [
        p
        for folder in [ROOT / "data/raw/speed", ROOT / "data/raw/speed_vol"]
        if folder.exists()
        for p in folder.glob("*")
        if p.is_file()
    ]
    if archive_files:
        growth = pd.DataFrame(
            {
                "day": [
                    datetime.fromtimestamp(p.stat().st_mtime).date().isoformat()
                    for p in archive_files
                ],
                "bytes": [p.stat().st_size for p in archive_files],
            }
        )
        growth = growth.groupby("day", as_index=False).agg(
            files=("bytes", "size"), bytes=("bytes", "sum")
        )
        st.bar_chart(growth, x="day", y="bytes", use_container_width=True)
        st.caption("Observed archive growth by file modification day.")
    else:
        st.info("Archive growth: not run yet.")

    st.markdown("**Limitations**")
    st.markdown(
        "- TD detector coverage is sparse; most network-edge speeds are interpolated.\n"
        "- The official arbitrary-OD TDAS endpoint may return HTTP 403; model ETA is a fallback.\n"
        "- OSM routing omits navigation-grade turn, queue and junction-delay calibration.\n"
        "- Requests, driver movements, surge, waits and unmatched outcomes are simulated.\n"
        "- Local Spark worker scaling is not equivalent to a multi-node cloud cluster.\n"
        "- Missing experiment CSVs are shown as “not run yet”; no values are synthesized."
    )
