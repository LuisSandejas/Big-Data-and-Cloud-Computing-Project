"""Phase 7c — figures from results/*.csv only (SVG, no matplotlib required)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

RESULTS = Path("results")
FIG = RESULTS / "figures"
FIG.mkdir(parents=True, exist_ok=True)


def _svg_bars(labels: list[str], values: list[float], title: str, path: Path, xlabel: str) -> None:
    w, h = 720, max(220, 28 * len(labels) + 80)
    vmax = max(values) if values else 1.0
    left, right, top = 200, 40, 40
    bar_h = 18
    usable = w - left - right
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}">',
        f'<text x="12" y="24" font-family="Helvetica" font-size="14">{title}</text>',
    ]
    for i, (lab, val) in enumerate(zip(labels, values)):
        y = top + i * 28
        bw = usable * (val / vmax if vmax else 0)
        parts.append(
            f'<text x="8" y="{y + 14}" font-family="Helvetica" font-size="11">{lab}</text>'
        )
        parts.append(f'<rect x="{left}" y="{y}" width="{bw:.1f}" height="{bar_h}" fill="#e85d04"/>')
        parts.append(
            f'<text x="{left + bw + 6:.1f}" y="{y + 14}" font-family="Helvetica" font-size="11">{val:.3f}</text>'
        )
    parts.append(
        f'<text x="{left}" y="{h - 12}" font-family="Helvetica" font-size="11">{xlabel}</text>'
    )
    parts.append("</svg>")
    path.write_text("\n".join(parts))
    print(f"wrote {path}", flush=True)


def _svg_scatter(
    xs: list[float],
    ys: list[float],
    title: str,
    path: Path,
    xlabel: str,
    ylabel: str,
    ys2: list[float] | None = None,
) -> None:
    w, h = 480, 480
    pad = 50
    allv = xs + ys + (ys2 or [])
    lo, hi = 0.0, max(allv) * 1.05 if allv else 1.0

    def sx(v: float) -> float:
        return pad + (w - 2 * pad) * ((v - lo) / (hi - lo) if hi > lo else 0)

    def sy(v: float) -> float:
        return h - pad - (h - 2 * pad) * ((v - lo) / (hi - lo) if hi > lo else 0)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}">',
        f'<text x="12" y="24" font-family="Helvetica" font-size="14">{title}</text>',
        f'<line x1="{pad}" y1="{h - pad}" x2="{w - pad}" y2="{h - pad}" stroke="#333"/>',
        f'<line x1="{pad}" y1="{pad}" x2="{pad}" y2="{h - pad}" stroke="#333"/>',
        f'<line x1="{sx(lo)}" y1="{sy(lo)}" x2="{sx(hi)}" y2="{sy(hi)}" stroke="#999" stroke-dasharray="4"/>',
    ]
    for x, y in zip(xs, ys):
        parts.append(
            f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="3.5" fill="#1f7a8c" fill-opacity="0.7"/>'
        )
    if ys2 is not None:
        for x, y in zip(xs, ys2):
            parts.append(
                f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="3.5" fill="#e85d04" fill-opacity="0.7"/>'
            )
    parts.append(
        f'<text x="{w / 2}" y="{h - 12}" text-anchor="middle" font-family="Helvetica" font-size="11">{xlabel}</text>'
    )
    parts.append(
        f'<text x="14" y="{h / 2}" font-family="Helvetica" font-size="11" transform="rotate(-90 14 {h / 2})">{ylabel}</text>'
    )
    parts.append("</svg>")
    path.write_text("\n".join(parts))
    print(f"wrote {path}", flush=True)


def plot_surge_districts() -> None:
    """SVG bar chart of simulated district surge peaks."""
    p = RESULTS / "surge_district_peaks.csv"
    if not p.exists():
        return
    df = pd.read_csv(p).sort_values("peak_smoothed")
    _svg_bars(
        df["district"].tolist(),
        df["peak_smoothed"].tolist(),
        "Simulated district surge peaks (SYNTHETIC)",
        FIG / "surge_district_peaks.svg",
        "peak smoothed_surge",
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
        "Surge oscillation — EMA on vs off",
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
        "Hub approx vs exact (n=200)",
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
        "JTI vs live/hub ETA",
        FIG / "jti_scatter.svg",
        "JTI (min)",
        "Model ETA (min)",
        ys2=df["hub_matrix_min"].tolist(),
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
    cell, left, top = 56, 80, 48
    w = left + cell * len(fs) + 40
    h = top + cell * len(ds) + 50
    vals = list(grid.values())
    lo, hi = min(vals), max(vals) if vals else (0, 1)

    def color(v: float) -> str:
        t = 0.0 if hi <= lo else (v - lo) / (hi - lo)
        # light blue → deep blue
        r = int(239 - t * (239 - 29))
        g = int(246 - t * (246 - 78))
        b = int(255 - t * (255 - 216))
        return f"rgb({r},{g},{b})"

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}">',
        '<text x="12" y="24" font-family="Helvetica" font-size="14">'
        "Peak surge — fleet_scale × demand_scale</text>",
    ]
    for j, d in enumerate(ds):
        parts.append(
            f'<text x="8" y="{top + j * cell + cell / 2 + 4:.0f}" '
            f'font-family="Helvetica" font-size="11">ds={d}</text>'
        )
        for i, f in enumerate(fs):
            v = grid.get((f, d), 0.0)
            x, y = left + i * cell, top + j * cell
            parts.append(
                f'<rect x="{x}" y="{y}" width="{cell - 4}" height="{cell - 4}" '
                f'fill="{color(v)}" stroke="#cbd5e1"/>'
            )
            parts.append(
                f'<text x="{x + (cell - 4) / 2:.1f}" y="{y + (cell - 4) / 2 + 4:.1f}" '
                f'text-anchor="middle" font-family="Helvetica" font-size="11">{v:.2f}</text>'
            )
    for i, f in enumerate(fs):
        parts.append(
            f'<text x="{left + i * cell + (cell - 4) / 2:.1f}" y="{h - 16}" '
            f'text-anchor="middle" font-family="Helvetica" font-size="11">fs={f}</text>'
        )
    parts.append("</svg>")
    out = FIG / "surge_sensitivity_heatmap.svg"
    out.write_text("\n".join(parts))
    print(f"wrote {out}", flush=True)


def main() -> None:
    """CLI entry point: ``python -m experiments.make_plots`` (see module docstring)."""
    plot_surge_districts()
    plot_ema_ablation()
    plot_hub_approx()
    plot_jti()
    plot_refresh()
    plot_streaming()
    plot_surge_curves_csv()
    plot_fleet_demand_sensitivity()
    print(f"figures in {FIG}", flush=True)


if __name__ == "__main__":
    main()
