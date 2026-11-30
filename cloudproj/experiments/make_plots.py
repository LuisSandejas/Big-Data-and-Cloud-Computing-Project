"""Figures from results/*.csv only (hand-written SVG, no matplotlib).

Same visual rules as the dashboard (``app/theme.py``): Geist type, paper/ink
neutrals, HKUST navy for single series and structure, HKUST gold for surge,
one-hue gold ramp for magnitude, solid hairline grid, one axis per chart.
"""

from __future__ import annotations

import json
import math
from html import escape
from pathlib import Path

import pandas as pd

RESULTS = Path("results")
FIG = RESULTS / "figures"
FIG.mkdir(parents=True, exist_ok=True)

PAPER, INK, INK_2, MUTED, RULE = "#fafaf7", "#0d1520", "#4a4f57", "#7a7f87", "#d9d8d2"
NAVY, GOLD = "#1d4f91", "#a87a1f"
GOLD_RAMP = ["#f4ecd9", "#e5cb92", "#cfa14a", "#a87a1f", "#6b4c10"]
SANS = "Geist, ui-sans-serif, system-ui, sans-serif"
MONO = "'Geist Mono', ui-monospace, monospace"


def _svg_open(w: int, h: int, title: str) -> list[str]:
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" '
        f'viewBox="0 0 {w} {h}" font-family="{SANS}">',
        f'<rect width="{w}" height="{h}" fill="{PAPER}"/>',
        f'<text x="16" y="26" font-size="14" font-weight="600" fill="{INK}">{escape(title)}</text>',
        f'<line x1="16" y1="36" x2="{w - 16}" y2="36" stroke="{INK}" stroke-width="1"/>',
    ]


def _write(parts: list[str], path: Path) -> None:
    parts.append("</svg>")
    path.write_text("\n".join(parts))
    print(f"wrote {path}", flush=True)


def _nice_ticks(hi: float, n: int = 4) -> list[float]:
    """0..top in a 1/2/2.5/5 x 10^k step, with the top tick >= hi."""
    if hi <= 0:
        return [0.0, 1.0]
    raw = hi / n
    mag = 10 ** math.floor(math.log10(raw))
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)
    top = math.ceil(hi / step - 1e-9) * step
    return [round(i * step, 10) for i in range(int(round(top / step)) + 1)]


def _tick(v: float) -> str:
    return f"{v:,.0f}" if abs(v) >= 10 or v == int(v) else f"{v:g}"


def _fmt(v: float) -> str:
    """Value label: 3 decimals below 1, 2 below 100, else integer."""
    if abs(v) >= 100:
        return f"{v:,.0f}"
    return f"{v:.3f}" if abs(v) < 1 else f"{v:.2f}"


def _svg_bars(
    labels: list[str],
    values: list[float],
    title: str,
    path: Path,
    xlabel: str,
    color: str = NAVY,
) -> None:
    """Horizontal bars, one series (one colour), value labels at the bar end."""
    row = 26
    left, right, top = 210, 70, 52
    w = 760
    h = top + row * len(labels) + 46
    ticks = _nice_ticks(max(values) if values else 1.0)
    vmax = ticks[-1] if ticks else 1.0
    usable = w - left - right

    def sx(v: float) -> float:
        return left + usable * (v / vmax if vmax else 0)

    parts = _svg_open(w, h, title)
    for t in ticks:
        x = sx(t)
        parts.append(
            f'<line x1="{x:.1f}" y1="{top - 6}" x2="{x:.1f}" y2="{h - 40}" stroke="{RULE}"/>'
        )
        parts.append(
            f'<text x="{x:.1f}" y="{h - 26}" text-anchor="middle" font-family="{MONO}" '
            f'font-size="10" fill="{INK_2}">{_tick(t)}</text>'
        )
    for i, (lab, val) in enumerate(zip(labels, values)):
        y = top + i * row
        parts.append(
            f'<text x="{left - 10}" y="{y + 13}" text-anchor="end" font-size="11" fill="{INK}">'
            f"{escape(str(lab))}</text>"
        )
        parts.append(
            f'<rect x="{left}" y="{y + 3}" width="{max(sx(val) - left, 0):.1f}" height="14" fill="{color}"/>'
        )
        parts.append(
            f'<text x="{sx(val) + 6:.1f}" y="{y + 14}" font-family="{MONO}" font-size="10" '
            f'fill="{INK_2}">{_fmt(val)}</text>'
        )
    parts.append(f'<line x1="{left}" y1="{top - 6}" x2="{left}" y2="{h - 40}" stroke="{INK}"/>')
    parts.append(
        f'<text x="{left}" y="{h - 8}" font-family="{MONO}" font-size="10" fill="{MUTED}">'
        f"{escape(xlabel)}</text>"
    )
    _write(parts, path)


def _svg_scatter(
    xs: list[float],
    ys: list[float],
    title: str,
    path: Path,
    xlabel: str,
    ylabel: str,
    ys2: list[float] | None = None,
    names: tuple[str, str] = ("series 1", "series 2"),
) -> None:
    """Square scatter with a y = x reference line (solid hairline) and tick values."""
    w, h = 520, 540
    left, right, top, bottom = 64, 24, 76, 56
    allv = xs + ys + (ys2 or [])
    ticks = _nice_ticks(max(allv) * 1.02 if allv else 1.0)
    hi = ticks[-1]

    def sx(v: float) -> float:
        return left + (w - left - right) * (v / hi if hi else 0)

    def sy(v: float) -> float:
        return h - bottom - (h - top - bottom) * (v / hi if hi else 0)

    parts = _svg_open(w, h, title)
    if ys2 is not None:  # legend for two series
        for k, (name, col) in enumerate(((names[0], NAVY), (names[1], GOLD))):
            lx = 16 + k * 170
            parts.append(f'<circle cx="{lx + 5}" cy="55" r="4.5" fill="{col}"/>')
            parts.append(
                f'<text x="{lx + 15}" y="59" font-size="11" fill="{INK_2}">{escape(name)}</text>'
            )
    for t in ticks:
        parts.append(
            f'<line x1="{left}" y1="{sy(t):.1f}" x2="{w - right}" y2="{sy(t):.1f}" stroke="{RULE}"/>'
        )
        parts.append(
            f'<text x="{left - 8}" y="{sy(t) + 3:.1f}" text-anchor="end" font-family="{MONO}" '
            f'font-size="10" fill="{INK_2}">{_tick(t)}</text>'
        )
        parts.append(
            f'<text x="{sx(t):.1f}" y="{h - bottom + 16}" text-anchor="middle" font-family="{MONO}" '
            f'font-size="10" fill="{INK_2}">{_tick(t)}</text>'
        )
    parts.append(
        f'<line x1="{sx(0):.1f}" y1="{sy(0):.1f}" x2="{sx(hi):.1f}" y2="{sy(hi):.1f}" '
        f'stroke="{MUTED}" stroke-width="1"/>'
    )
    parts.append(
        f'<line x1="{left}" y1="{h - bottom}" x2="{w - right}" y2="{h - bottom}" stroke="{INK}"/>'
    )
    for x, y in zip(xs, ys):
        parts.append(
            f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="4" fill="{NAVY}" stroke="{PAPER}" stroke-width="1.5"/>'
        )
    if ys2 is not None:
        for x, y in zip(xs, ys2):
            parts.append(
                f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="4" fill="{GOLD}" stroke="{PAPER}" stroke-width="1.5"/>'
            )
    parts.append(
        f'<text x="{(left + w - right) / 2}" y="{h - 14}" text-anchor="middle" font-family="{MONO}" '
        f'font-size="10" fill="{MUTED}">{escape(xlabel)}</text>'
    )
    yc = (top + h - bottom) / 2
    parts.append(
        f'<text x="18" y="{yc}" text-anchor="middle" font-family="{MONO}" font-size="10" fill="{MUTED}" '
        f'transform="rotate(-90 18 {yc})">{escape(ylabel)}</text>'
    )
    parts.append(
        f'<text x="{sx(hi) - 4:.1f}" y="{sy(hi) + 14:.1f}" text-anchor="end" font-family="{MONO}" '
        f'font-size="10" fill="{MUTED}">y = x</text>'
    )
    _write(parts, path)


def plot_surge_districts() -> None:
    """SVG bar chart of simulated district surge peaks."""
    p = RESULTS / "surge_district_peaks.csv"
    if not p.exists():
        return
    df = pd.read_csv(p).sort_values("peak_smoothed")
    _svg_bars(
        df["district"].tolist(),
        df["peak_smoothed"].tolist(),
        "Peak smoothed surge by district (simulated)",
        FIG / "surge_district_peaks.svg",
        "peak smoothed surge (x)",
        color=GOLD,
    )


def plot_ema_ablation() -> None:
    """SVG bar chart of surge oscillation with and without EMA."""
    p = RESULTS / "surge_ema_ablation.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    _svg_bars(
        [f"alpha={a}" for a in df["ema_alpha"]],
        df["oscillation_std_step"].tolist(),
        "Surge oscillation, EMA on vs off",
        FIG / "surge_ema_ablation.svg",
        "std of step changes",
    )


def plot_hub_approx() -> None:
    """SVG scatter of hub-approximation ETA vs exact Dijkstra."""
    p = RESULTS / "hub_approx_error.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    _svg_scatter(
        (df["exact_seconds"] / 60).tolist(),
        (df["hub_approx_seconds"] / 60).tolist(),
        f"Hub-matrix ETA vs exact Dijkstra (n={len(df)})",
        FIG / "hub_approx_scatter.svg",
        "Exact Dijkstra (min)",
        "Hub approx (min)",
    )


def plot_jti() -> None:
    """SVG scatter of model ETAs vs TD Journey Time Indicators."""
    p = RESULTS / "jti_eta_comparison.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    df = df.loc[df["src_hub"] != df["dst_hub"]]
    _svg_scatter(
        df["jti_minutes"].tolist(),
        df["live_path_min"].tolist(),
        f"Model ETA vs TD Journey Time Indicator (n={len(df)})",
        FIG / "jti_scatter.svg",
        "JTI (min)",
        "model ETA (min)",
        ys2=df["hub_matrix_min"].tolist(),
        names=("live-speed path", "hub matrix"),
    )


def plot_refresh() -> None:
    """SVG bar chart of hub-matrix refresh wall time per snapshot."""
    p = RESULTS / "hub_matrix_refresh_log.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    engines = sorted(df["engine"].dropna().astype(str).unique()) if "engine" in df else []
    _svg_bars(
        df["snapshot_id"].tolist(),
        df["wall_seconds"].tolist(),
        f"Hub-matrix refresh runtime ({', '.join(engines) or 'engine not logged'})",
        FIG / "hub_refresh_runtime.svg",
        "wall seconds",
    )


def plot_streaming() -> None:
    """SVG bar chart of the offline surge-scoring throughput proxy."""
    p = RESULTS / "streaming_perf.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    df = df.loc[df["mode"] == "offline_score"]
    if df.empty:
        return
    g = df.groupby("acceleration")["outputs_per_sec"].mean().reset_index()
    _svg_bars(
        [str(int(a)) for a in g["acceleration"]],
        g["outputs_per_sec"].tolist(),
        "Offline surge-score throughput proxy",
        FIG / "streaming_throughput_proxy.svg",
        "outputs/sec by acceleration",
    )


def plot_bf_batch() -> None:
    """Spark ``frontier_v2`` seconds per source by machine, local cores and batch size
    (``bf_batch_benchmark.csv``; one run per cell)."""
    p = RESULTS / "bf_batch_benchmark.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    df = df[df["seconds_per_source"].notna()].sort_values(["instance_type", "cores", "batch_size"])
    if df.empty:
        return
    labels = [
        f"{r.instance_type}, {r.cores:g} core{'s' if r.cores != 1 else ''}, batch {r.batch_size:g}"
        for r in df.itertuples()
    ]
    nodes = ", ".join(f"{n:,.0f}" for n in sorted(df["graph_nodes"].dropna().unique()))
    _svg_bars(
        labels,
        df["seconds_per_source"].tolist(),
        "Spark Bellman-Ford (frontier_v2): seconds per source",
        FIG / "bf_batch_per_source.svg",
        f"seconds per source; Spark local mode; graph nodes {nodes}; one run per row",
    )


def plot_surge_curves_csv() -> None:
    """Also dump a tidy CSV for external plotting of curves."""
    p = RESULTS / "surge_history.parquet"
    if not p.exists():
        return
    df = pd.read_parquet(p)
    top = df.groupby("district")["smoothed_surge"].max().nlargest(6).index
    out = FIG / "surge_curves_top6.csv"
    df.loc[df.district.isin(top)].to_csv(out, index=False)
    print(f"wrote {out}", flush=True)


def plot_fleet_demand_sensitivity() -> None:
    """Heatmap SVG for fleet_scale × demand_scale peak surge."""
    p = RESULTS / "surge_sensitivity.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    if "fleet_scale" not in df.columns or "peak_surge" not in df.columns:
        return
    fs = sorted(df["fleet_scale"].unique().tolist())
    ds = sorted(df["demand_scale"].unique().tolist())
    grid = {
        (float(r.fleet_scale), float(r.demand_scale)): float(r.peak_surge)
        for r in df.itertuples(index=False)
    }
    cell, left, top = 56, 64, 52
    w = max(left + cell * len(fs) + 40, 440)
    h = top + cell * len(ds) + 50
    vals = list(grid.values())
    lo, hi = min(vals), max(vals) if vals else (0, 1)

    def color(v: float) -> str:
        t = 0.0 if hi <= lo else (v - lo) / (hi - lo)
        pos = t * (len(GOLD_RAMP) - 1)
        i = min(int(pos), len(GOLD_RAMP) - 2)
        f = pos - i
        c0, c1 = GOLD_RAMP[i], GOLD_RAMP[i + 1]
        rgb = [
            round(int(c0[k : k + 2], 16) * (1 - f) + int(c1[k : k + 2], 16) * f) for k in (1, 3, 5)
        ]
        return "#" + "".join(f"{c:02x}" for c in rgb)

    def _dark(v: float) -> bool:
        return hi > lo and (v - lo) / (hi - lo) > 0.6

    parts = _svg_open(w, h, "Peak surge: fleet scale x demand scale (simulated)")
    for j, d in enumerate(ds):
        parts.append(
            f'<text x="{left - 8}" y="{top + j * cell + cell / 2 + 3:.0f}" text-anchor="end" '
            f'font-family="{MONO}" font-size="10" fill="{INK_2}">{d:g}</text>'
        )
        for i, f in enumerate(fs):
            v = grid.get((f, d), 0.0)
            x, y = left + i * cell, top + j * cell
            parts.append(
                f'<rect x="{x}" y="{y}" width="{cell - 2}" height="{cell - 2}" fill="{color(v)}"/>'
            )
            parts.append(
                f'<text x="{x + (cell - 2) / 2:.1f}" y="{y + (cell - 2) / 2 + 4:.1f}" '
                f'text-anchor="middle" font-family="{MONO}" font-size="10" '
                f'fill="{PAPER if _dark(v) else INK}">{v:.2f}</text>'
            )
    for i, f in enumerate(fs):
        parts.append(
            f'<text x="{left + i * cell + (cell - 2) / 2:.1f}" y="{top + len(ds) * cell + 14}" '
            f'text-anchor="middle" font-family="{MONO}" font-size="10" fill="{INK_2}">{f:g}</text>'
        )
    parts.append(
        f'<text x="{left}" y="{h - 8}" font-family="{MONO}" font-size="10" fill="{MUTED}">'
        "fleet scale (x) / demand scale (y)</text>"
    )
    _write(parts, FIG / "surge_sensitivity_heatmap.svg")


def _svg_categories(
    cats: list[str],
    measured: list[tuple[float, float, float]],
    model: list[float] | None,
    title: str,
    path: Path,
    ylabel: str,
    note: str,
) -> None:
    """Measured value per category (dot, with a min-max whisker over repeats) and a
    model value per category (hollow marker joined by a hairline)."""
    w, h = 620, 380
    left, right, top, bottom = 64, 24, 76, 74
    hi_v = max([m[2] for m in measured] + (model or [])) * 1.08
    ticks = _nice_ticks(hi_v)
    top_v = ticks[-1]
    step = (w - left - right) / max(len(cats), 1)

    def sx(i: int) -> float:
        return left + step * (i + 0.5)

    def sy(v: float) -> float:
        return h - bottom - (h - top - bottom) * (v / top_v if top_v else 0)

    parts = _svg_open(w, h, title)
    legend = [("measured median (range over repeats)", NAVY, True)]
    if model:
        legend.append(("model", GOLD, False))
    for k, (name, col, filled) in enumerate(legend):
        lx = 16 + k * 260
        fill = col if filled else PAPER
        parts.append(
            f'<circle cx="{lx + 5}" cy="55" r="4.5" fill="{fill}" stroke="{col}" stroke-width="1.5"/>'
        )
        parts.append(
            f'<text x="{lx + 15}" y="59" font-size="11" fill="{INK_2}">{escape(name)}</text>'
        )
    for t in ticks:
        parts.append(
            f'<line x1="{left}" y1="{sy(t):.1f}" x2="{w - right}" y2="{sy(t):.1f}" stroke="{RULE}"/>'
        )
        parts.append(
            f'<text x="{left - 8}" y="{sy(t) + 3:.1f}" text-anchor="end" font-family="{MONO}" '
            f'font-size="10" fill="{INK_2}">{_tick(t)}</text>'
        )
    parts.append(
        f'<line x1="{left}" y1="{h - bottom}" x2="{w - right}" y2="{h - bottom}" stroke="{INK}"/>'
    )
    if model and len(model) > 1:
        pts = " ".join(f"{sx(i):.1f},{sy(v):.1f}" for i, v in enumerate(model))
        parts.append(f'<polyline points="{pts}" fill="none" stroke="{GOLD}" stroke-width="1"/>')
    for i, cat in enumerate(cats):
        mean, lo, hi = measured[i]
        x = sx(i)
        parts.append(
            f'<line x1="{x:.1f}" y1="{sy(lo):.1f}" x2="{x:.1f}" y2="{sy(hi):.1f}" '
            f'stroke="{NAVY}" stroke-width="1.5"/>'
        )
        if model:
            parts.append(
                f'<circle cx="{x:.1f}" cy="{sy(model[i]):.1f}" r="4.5" fill="{PAPER}" '
                f'stroke="{GOLD}" stroke-width="1.5"/>'
            )
        parts.append(
            f'<circle cx="{x:.1f}" cy="{sy(mean):.1f}" r="4.5" fill="{NAVY}" stroke="{PAPER}" '
            f'stroke-width="1.5"/>'
        )
        parts.append(
            f'<text x="{x + 9:.1f}" y="{sy(mean) + 4:.1f}" font-family="{MONO}" font-size="10" '
            f'fill="{INK_2}">{_fmt(mean)}</text>'
        )
        for j, line in enumerate(cat.split("\n")):
            parts.append(
                f'<text x="{x:.1f}" y="{h - bottom + 16 + 13 * j}" text-anchor="middle" '
                f'font-family="{MONO}" font-size="10" fill="{INK_2}">{escape(line)}</text>'
            )
    yc = (top + h - bottom) / 2
    parts.append(
        f'<text x="18" y="{yc}" text-anchor="middle" font-family="{MONO}" font-size="10" '
        f'fill="{MUTED}" transform="rotate(-90 18 {yc})">{escape(ylabel)}</text>'
    )
    parts.append(
        f'<text x="16" y="{h - 10}" font-family="{MONO}" font-size="10" fill="{MUTED}">'
        f"{escape(note)}</text>"
    )
    _write(parts, path)


def _grid_summary() -> pd.DataFrame:
    """``streaming_grid.csv`` per setting: latency p50 (mean/min/max over repeats),
    p95 batch time, and the model ``watermark / acceleration + 1.5 x trigger``."""
    p = RESULTS / "streaming_grid.csv"
    if not p.exists():
        return pd.DataFrame()
    df = pd.read_csv(p)
    df = df[(df.get("status") == "ok") & df["latency_p50_s"].notna()]
    if df.empty:
        return df
    keys = ["acceleration", "trigger_seconds", "partitions", "spark_master"]
    g = (
        df.groupby(keys)
        .agg(
            latency=("latency_p50_s", "mean"),
            latency_lo=("latency_p50_s", "min"),
            latency_hi=("latency_p50_s", "max"),
            batch_ms_p95=("batch_ms_p95", "mean"),
            events_per_s=("actual_events_per_s", "mean"),
            watermark_s=("watermark_seconds", "first"),
            n=("latency_p50_s", "size"),
        )
        .reset_index()
    )
    g["model"] = g["watermark_s"] / g["acceleration"] + 1.5 * g["trigger_seconds"]
    return g


def _baseline(g: pd.DataFrame) -> pd.DataFrame:
    """Rows with the most common partitions / Spark master (the controlled setting)."""
    p = g["partitions"].mode().iloc[0]
    m = g["spark_master"].mode().iloc[0]
    return g[(g["partitions"] == p) & (g["spark_master"] == m)]


def plot_streaming_latency() -> None:
    """Live Kafka + Spark latency against the trigger and against the load."""
    g = _grid_summary()
    if g.empty:
        return
    base = _baseline(g)
    n = int(g["n"].min())
    note = (
        f"SYNTHETIC; one laptop; {n}+ run(s) per setting; model = watermark/speed + 1.5 x trigger"
    )
    accel = base.groupby("acceleration")["trigger_seconds"].nunique().idxmax()
    by_trigger = base[base["acceleration"] == accel].sort_values("trigger_seconds")
    if len(by_trigger) > 1:
        _svg_categories(
            [f"{t:g} s" for t in by_trigger["trigger_seconds"]],
            list(zip(by_trigger["latency"], by_trigger["latency_lo"], by_trigger["latency_hi"])),
            by_trigger["model"].tolist(),
            f"Live surge latency vs trigger interval ({accel:g}x)",
            FIG / "streaming_latency_vs_trigger.svg",
            "p50 latency (s)",
            note,
        )
    trig = base.groupby("trigger_seconds")["acceleration"].nunique().idxmax()
    by_load = base[base["trigger_seconds"] == trig].sort_values("acceleration")
    if len(by_load) > 1:
        _svg_categories(
            [
                f"{a:g}x\n{e:,.0f} ev/s"
                for a, e in zip(by_load["acceleration"], by_load["events_per_s"])
            ],
            list(zip(by_load["latency"], by_load["latency_lo"], by_load["latency_hi"])),
            by_load["model"].tolist(),
            f"Live surge latency vs load (trigger {trig:g} s)",
            FIG / "streaming_latency_vs_load.svg",
            "p50 latency (s)",
            note,
        )
    _svg_bars(
        [
            f"{r.acceleration:g}x, {r.trigger_seconds:g} s, {r.partitions:g}p {r.spark_master}"
            for r in g.itertuples()
        ],
        (g["batch_ms_p95"] / 1000).tolist(),
        "Spark p95 batch time per setting (keeps up while below the trigger)",
        FIG / "streaming_batch_time.svg",
        "p95 batch time (s) by acceleration, trigger, partitions and Spark master",
    )


def plot_streaming_recovery() -> None:
    """Per-batch latency across a stream crash and restart (fault_recovery.csv)."""
    p = RESULTS / "fault_recovery.csv"
    if not p.exists():
        return
    df = pd.read_csv(p)
    if df.empty or not {"t_s", "latency_p50_s"} <= set(df.columns):
        return
    meta_p = p.with_suffix(".meta.json")
    meta = json.loads(meta_p.read_text()) if meta_p.exists() else {}
    w, h = 720, 360
    left, right, top, bottom = 64, 24, 76, 56
    t_hi = max(df["t_s"].max(), meta.get("restart_t_s") or 0) * 1.02
    ticks_y = _nice_ticks(float(df[["latency_p50_s", "latency_max_s"]].max().max()) * 1.05)
    ticks_x = _nice_ticks(t_hi, 6)
    x_hi, y_hi = ticks_x[-1], ticks_y[-1]

    def sx(v: float) -> float:
        return left + (w - left - right) * (v / x_hi if x_hi else 0)

    def sy(v: float) -> float:
        return h - bottom - (h - top - bottom) * (v / y_hi if y_hi else 0)

    title = "Surge latency through a stream crash"
    if isinstance(meta.get("downtime_s"), (int, float)):
        title += f" ({meta['downtime_s']:g} s down)"
    parts = _svg_open(w, h, title)
    for k, (name, col) in enumerate((("batch median", NAVY), ("batch max", GOLD))):
        lx = 16 + k * 150
        parts.append(f'<circle cx="{lx + 5}" cy="55" r="4.5" fill="{col}"/>')
        parts.append(
            f'<text x="{lx + 15}" y="59" font-size="11" fill="{INK_2}">{escape(name)}</text>'
        )
    for t in ticks_y:
        parts.append(
            f'<line x1="{left}" y1="{sy(t):.1f}" x2="{w - right}" y2="{sy(t):.1f}" stroke="{RULE}"/>'
        )
        parts.append(
            f'<text x="{left - 8}" y="{sy(t) + 3:.1f}" text-anchor="end" font-family="{MONO}" '
            f'font-size="10" fill="{INK_2}">{_tick(t)}</text>'
        )
    for t in ticks_x:
        parts.append(
            f'<text x="{sx(t):.1f}" y="{h - bottom + 16}" text-anchor="middle" font-family="{MONO}" '
            f'font-size="10" fill="{INK_2}">{_tick(t)}</text>'
        )
    for key, label in (("kill_t_s", "crash"), ("restart_t_s", "restart")):
        v = meta.get(key)
        if isinstance(v, (int, float)):
            parts.append(
                f'<line x1="{sx(v):.1f}" y1="{top - 4}" x2="{sx(v):.1f}" y2="{h - bottom}" '
                f'stroke="{INK}" stroke-dasharray="3 3"/>'
            )
            parts.append(
                f'<text x="{sx(v) + 4:.1f}" y="{top + 8}" font-family="{MONO}" font-size="10" '
                f'fill="{INK}">{label}</text>'
            )
    parts.append(
        f'<line x1="{left}" y1="{h - bottom}" x2="{w - right}" y2="{h - bottom}" stroke="{INK}"/>'
    )
    # Break the lines where no batch was published (the outage), so the gap shows.
    df = df.sort_values("t_s").reset_index(drop=True)
    gaps = df["t_s"].diff()
    normal_gap = gaps.median() if gaps.notna().any() else 0.0
    segment = (gaps > 2.5 * normal_gap).cumsum() if normal_gap else pd.Series(0, index=df.index)
    for col, colour in (("latency_max_s", GOLD), ("latency_p50_s", NAVY)):
        if col not in df:
            continue
        for _, part in df.groupby(segment):
            pts = " ".join(f"{sx(a):.1f},{sy(b):.1f}" for a, b in zip(part["t_s"], part[col]))
            parts.append(
                f'<polyline points="{pts}" fill="none" stroke="{colour}" stroke-width="1.5"/>'
            )
        for a, b in zip(df["t_s"], df[col]):
            parts.append(f'<circle cx="{sx(a):.1f}" cy="{sy(b):.1f}" r="2.5" fill="{colour}"/>')
    parts.append(
        f'<text x="{(left + w - right) / 2}" y="{h - 14}" text-anchor="middle" font-family="{MONO}" '
        f'font-size="10" fill="{MUTED}">seconds since the simulator started producing (SYNTHETIC)</text>'
    )
    yc = (top + h - bottom) / 2
    parts.append(
        f'<text x="18" y="{yc}" text-anchor="middle" font-family="{MONO}" font-size="10" '
        f'fill="{MUTED}" transform="rotate(-90 18 {yc})">latency (s)</text>'
    )
    _write(parts, FIG / "streaming_recovery_timeline.svg")


def main() -> None:
    """CLI entry point: ``python -m experiments.make_plots`` (see module docstring)."""
    plot_surge_districts()
    plot_ema_ablation()
    plot_hub_approx()
    plot_jti()
    plot_refresh()
    plot_streaming()
    plot_streaming_latency()
    plot_streaming_recovery()
    plot_bf_batch()
    plot_surge_curves_csv()
    plot_fleet_demand_sensitivity()
    print(f"figures in {FIG}", flush=True)


if __name__ == "__main__":
    main()
