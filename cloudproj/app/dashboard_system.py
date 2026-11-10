"""CSV-only System, Experiments, and Data/assumptions dashboard tabs."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

from app import theme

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


def _parquet_rows(path: Path) -> int | None:
    if not path.exists():
        return None
    import pyarrow.parquet as pq

    return pq.ParquetFile(path).metadata.num_rows


def _stage(n: str, title: str, desc: str, measured: str) -> str:
    return (
        f'<div><div class="n">{n}</div><div class="t">{title}</div>'
        f'<div class="d">{desc}</div><div class="m">{measured}</div></div>'
    )


def _pipeline_html() -> str:
    """Four pipeline stages, each with numbers read from data/ and results/ files."""
    graph = ROOT / "data/graph"
    nodes = _parquet_rows(graph / "nodes.parquet")
    edges = _parquet_rows(graph / "edges.parquet")
    slots = _read_any(graph / "speed_slots/index.csv")
    det = graph / "detector_to_edge.parquet"
    matched = None
    if det.exists():
        d = pd.read_parquet(det, columns=["matched"])
        matched = f"{int(d['matched'].sum())}/{len(d)}"
    ingest = " &middot; ".join(
        x
        for x in [
            f"{nodes:,} nodes" if nodes else None,
            f"{edges:,} edges" if edges else None,
            f"{matched} detectors matched" if matched else None,
            f"{len(slots)} speed slots" if not slots.empty else None,
        ]
        if x
    )

    refresh = _read("hub_matrix_refresh_log.csv")
    if refresh.empty:
        spark = "not run yet"
    else:
        r = refresh.iloc[-1]
        spark = (
            f"{int(r['matrix_rows']):,} hub pairs &middot; {int(r['rounds']):,} rounds &middot; "
            f"{float(r['wall_seconds']) / 60:.0f} min &middot; max |&Delta;| vs NetworkX "
            f"{float(r['nx_max_abs_diff_seconds']):.1f} s"
        )

    e2e = _read("streaming_e2e_check.csv")
    if e2e.empty:
        stream = "end-to-end check: not run yet"
    else:
        parts = [
            f"{m}: {int(g['stream_rows'].iloc[-1])}/{int(g['offline_rows'].iloc[-1])} windows "
            f"{'match' if str(g['match'].iloc[-1]) == 'True' else 'DIFFER'}"
            for m, g in e2e.groupby("mode")
        ]
        stream = " &middot; ".join(parts) + " vs offline scorer"

    history = ROOT / "results/surge_history.parquet"
    rows = _parquet_rows(history)
    serve = f"{rows:,} surge windows" if rows else "surge history: not run yet"
    serve += " &middot; per-query Dijkstra on a sparse matrix"

    return (
        '<div class="pipe">'
        + _stage(
            "01 / public data",
            "Ingest",
            "OpenStreetMap drive graph, TD detector speeds (live + 7-day archive), "
            "census and planning data per district.",
            ingest or "data/graph not present",
        )
        + _stage(
            "02 / Spark batch",
            "Route",
            "Bellman-Ford (frontier_v2) on Spark DataFrames computes hub-to-hub travel "
            "times; NetworkX Dijkstra checks every pair.",
            spark,
        )
        + _stage(
            "03 / Kafka + Structured Streaming",
            "Price",
            "The simulator publishes requests and driver states to Kafka; Spark windows "
            "them per district and smooths surge with an EMA.",
            stream,
        )
        + _stage(
            "04 / Streamlit",
            "Serve",
            "This dashboard: routing on time-of-day speeds, surge at the sim clock, "
            "experiment results read from results/.",
            serve,
        )
        + "</div>"
    )


def _read_any(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pd.read_csv(path) if path.suffix == ".csv" else pd.read_parquet(path)


def _row(k: str, v: object) -> str:
    shown = "not run yet" if v is None or (isinstance(v, float) and pd.isna(v)) else v
    return f'<div class="ro-row"><span>{k}</span><span>{shown}</span></div>'


def render_system_tab() -> None:
    """Render the pipeline with measured evidence, then live streaming telemetry."""
    st.markdown(_pipeline_html(), unsafe_allow_html=True)
    st.caption("Every figure above is read from data/ or results/ files on each page load.")

    progress = _read("streaming_progress.csv")
    latency = _read("streaming_latency.csv")
    latest = progress.iloc[-1] if not progress.empty else None
    last_lat = latency.iloc[-1] if not latency.empty else None

    def get(row: pd.Series | None, key: str) -> object:
        return None if row is None else row.get(key)

    refresh = _read("hub_matrix_refresh_log.csv")
    hub_age = _age(refresh.iloc[-1].get("timestamp_utc")) if not refresh.empty else None
    p95 = get(last_lat, "p95_latency_ms")
    batch_ms = get(latest, "batch_duration_ms")
    left, right = st.columns([6, 6], gap="large")
    with left:
        st.markdown('<div class="sec">Live pipeline status</div>', unsafe_allow_html=True)
        st.markdown(
            _row("Simulator", get(latest, "simulator_status"))
            + _row("Kafka", get(latest, "kafka_status"))
            + _row("Spark streaming", get(latest, "spark_streaming_status"))
            + _row("Surge topic", get(latest, "surge_topic_status"))
            + _row(
                "Last progress row",
                _age(get(latest, "timestamp_utc")) if latest is not None else None,
            ),
            unsafe_allow_html=True,
        )
    with right:
        st.markdown('<div class="sec">Streaming performance (latest)</div>', unsafe_allow_html=True)
        st.markdown(
            _row("Processed rows / s", get(latest, "processed_rows_per_second"))
            + _row(
                "p95 end-to-end latency",
                f"{float(p95):.0f} ms" if p95 is not None and pd.notna(p95) else None,
            )
            + _row(
                "Micro-batch duration",
                f"{float(batch_ms):.0f} ms"
                if batch_ms is not None and pd.notna(batch_ms)
                else None,
            )
            + _row("Consumer lag", get(latest, "consumer_lag"))
            + _row("Hub matrix age", hub_age),
            unsafe_allow_html=True,
        )

    timeline = _read("latency_timeseries.csv")
    st.markdown('<div class="sec">Latency over time</div>', unsafe_allow_html=True)
    if timeline.empty:
        st.caption("Not run yet: `results/latency_timeseries.csv` is written by live Kafka runs.")
    else:
        time_col = "published_at" if "published_at" in timeline.columns else timeline.columns[0]
        timeline[time_col] = pd.to_datetime(timeline[time_col], errors="coerce")
        metrics = [c for c in ["p50_latency_ms", "p95_latency_ms"] if c in timeline]
        st.line_chart(
            timeline.set_index(time_col)[metrics],
            color=theme.SERIES[: len(metrics)],
            use_container_width=True,
        )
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
        x=alt.X(f"{x}:O", title=x.replace("_", " "), axis=alt.Axis(labelAngle=0)),
        tooltip=[x, "median:Q", "minimum:Q", "maximum:Q", "n:Q"],
    )
    color_enc = (
        alt.Color(f"{color}:N", scale=alt.Scale(range=theme.SERIES))
        if color
        else alt.value(theme.NAVY)
    )
    whisker = base.mark_rule().encode(
        y=alt.Y("minimum:Q", title=y_title),
        y2="maximum:Q",
        color=color_enc,
    )
    points = base.mark_point(filled=True, size=70).encode(
        y=alt.Y("median:Q", title=y_title),
        color=color_enc,
    )
    st.markdown(f'<div class="sec">{title}</div>', unsafe_allow_html=True)
    chart = (
        (whisker + points)
        .configure(font="Geist")
        .configure_view(strokeWidth=0)
        .configure_axis(
            labelFont="Geist Mono",
            titleFont="Geist Mono",
            labelColor=theme.INK_2,
            titleColor=theme.MUTED,
            gridColor=theme.RULE,
            domainColor=theme.INK,
            tickColor=theme.INK,
        )
        .configure_legend(labelFont="Geist", titleFont="Geist Mono", titleColor=theme.MUTED)
    )
    st.altair_chart(chart, use_container_width=True)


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
        st.caption(
            "Local Spark cores; median with min/max whiskers. MEASURED ON THE OLDER "
            "Island + Kowloon graph (BF reached 21,176 nodes): rerun on the full-HK "
            "graph before quoting."
        )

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
        st.caption(
            "Spark modes against measured NetworkX; median/min/max. Older Island + Kowloon "
            "graph: rerun pending."
        )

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
            .apply(lambda c: pd.to_numeric(c) if c.name != "mode" else c)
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
        st.bar_chart(cost, x="run_id", y="cost_usd", color=theme.NAVY, use_container_width=True)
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
    st.markdown('<div class="sec">Dataset sizes</div>', unsafe_allow_html=True)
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
        st.bar_chart(growth, x="day", y="bytes", color=theme.NAVY, use_container_width=True)
        st.caption("Observed archive growth by file modification day.")
    else:
        st.info("Archive growth: not run yet.")

    st.markdown('<div class="sec">Limitations</div>', unsafe_allow_html=True)
    st.markdown(
        "- TD detector coverage is sparse; most network-edge speeds are interpolated.\n"
        "- The official arbitrary-OD TDAS endpoint may return HTTP 403; model ETA is a fallback.\n"
        "- OSM routing omits navigation-grade turn, queue and junction-delay calibration.\n"
        "- Requests, driver movements, surge, waits and unmatched outcomes are simulated.\n"
        "- Local Spark worker scaling is not equivalent to a multi-node cloud cluster.\n"
        "- Missing experiment CSVs are shown as “not run yet”; no values are synthesized."
    )
