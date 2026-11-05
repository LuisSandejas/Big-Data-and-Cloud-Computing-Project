"""ECharts visualisations for the mobility dashboard (CDN, no extra pip dep).

All series come from caller-supplied DataFrames — never fabricated here.
Subtitles belong in ``st.caption`` (not inside the chart option).
"""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import streamlit.components.v1 as components

from app.district_regions import districts_by_region, region_separator_indices

ECHARTS_CDN = "https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js"

PALETTE = {
    "blue": "#2563eb",
    "orange": "#ea580c",
    "teal": "#0f766e",
    "rose": "#e11d48",
    "ink": "#15202b",
    "muted": "#64748b",
    "grid": "#e2e8f0",
}


def _render(option: dict[str, Any], height: int = 360) -> None:
    opt_json = json.dumps(option, default=str)
    html = f"""
<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8"/>
  <script src="{ECHARTS_CDN}"></script>
  <style>
    html, body {{ margin:0; padding:0; background:#ffffff; }}
    #c {{ width:100%; height:{height}px; }}
  </style>
</head>
<body>
  <div id="c"></div>
  <script>
    var chart = echarts.init(document.getElementById('c'), null, {{renderer:'canvas'}});
    var option = {opt_json};
    chart.setOption(option);
    window.addEventListener('resize', function() {{ chart.resize(); }});
  </script>
</body>
</html>
"""
    components.html(html, height=height + 10, scrolling=False)


def _with_rolling_idle(df: pd.DataFrame, window: int = 3) -> pd.DataFrame:
    """15-min rolling mean of idle when windows are 5 min → window=3."""
    out = df.sort_values("window_start").copy()
    if "n_idle" in out.columns:
        out["n_idle_roll15"] = out["n_idle"].astype(float).rolling(window, min_periods=1).mean()
    return out


def chart_demand_surge_over_time(
    series: pd.DataFrame,
    *,
    district: str,
    current_time: str | None = None,
    height: int = 360,
) -> None:
    """Raw ratio (log) + capped surge overlay vs simulated time."""
    if series.empty or "window_start" not in series.columns:
        return
    df = _with_rolling_idle(series)
    df["window_start"] = pd.to_datetime(df["window_start"])
    times = [t.strftime("%H:%M") for t in df["window_start"]]
    if "raw_ratio" in df.columns:
        ratios = [max(1e-3, float(v)) for v in df["raw_ratio"]]
    else:
        ratios = [
            max(1e-3, float(r) / max(float(i), 1.0)) for r, i in zip(df["n_requests"], df["n_idle"])
        ]
    surge = [round(float(v), 3) for v in df["smoothed_surge"]]
    mark_line = [
        {
            "yAxis": 1.0,
            "name": "1.0",
            "lineStyle": {"color": PALETTE["muted"], "type": "dashed"},
        }
    ]
    if current_time:
        try:
            ct = pd.to_datetime(current_time).strftime("%H:%M")
            if ct in times:
                mark_line.append(
                    {
                        "xAxis": ct,
                        "name": "Sim clock",
                        "lineStyle": {
                            "color": PALETTE["blue"],
                            "type": "solid",
                            "width": 1.5,
                        },
                    }
                )
        except Exception:
            pass
    option = {
        "backgroundColor": "#ffffff",
        "title": {
            "text": "Ratio & surge",
            "left": 8,
            "top": 8,
            "textStyle": {"color": PALETTE["ink"], "fontSize": 14, "fontWeight": 600},
        },
        "legend": {
            "data": ["Requests / idle (log)", "Capped surge (EMA)"],
            "top": 36,
            "right": 12,
            "textStyle": {"color": PALETTE["ink"]},
        },
        "tooltip": {
            "trigger": "axis",
            "backgroundColor": "#fff",
            "borderColor": PALETTE["grid"],
            "textStyle": {"color": PALETTE["ink"]},
        },
        "grid": {"left": 72, "right": 72, "top": 88, "bottom": 88},
        "dataZoom": [{"type": "inside"}, {"type": "slider", "height": 16, "bottom": 8}],
        "xAxis": {
            "type": "category",
            "data": times,
            "axisLabel": {"color": PALETTE["ink"], "hideOverlap": True},
            "axisLine": {"lineStyle": {"color": PALETTE["grid"]}},
            "name": "Simulated time",
            "nameLocation": "middle",
            "nameGap": 32,
            "nameTextStyle": {"color": PALETTE["muted"]},
        },
        "yAxis": [
            {
                "type": "log",
                "name": "Requests / idle",
                "min": 0.05,
                "axisLabel": {"color": PALETTE["ink"]},
                "splitLine": {"lineStyle": {"color": PALETTE["grid"]}},
                "nameTextStyle": {"color": PALETTE["muted"]},
                "nameGap": 48,
                "nameLocation": "middle",
                "nameRotate": 90,
            },
            {
                "type": "value",
                "name": "Surge ×",
                "min": 1,
                "axisLabel": {"color": PALETTE["ink"], "formatter": "{value}×"},
                "splitLine": {"show": False},
                "nameTextStyle": {"color": PALETTE["muted"]},
                "nameGap": 42,
                "nameLocation": "middle",
                "nameRotate": -90,
            },
        ],
        "series": [
            {
                "name": "Requests / idle (log)",
                "type": "line",
                "smooth": True,
                "symbol": "none",
                "yAxisIndex": 0,
                "lineStyle": {"width": 2, "color": PALETTE["blue"]},
                "data": ratios,
                "markLine": {
                    "symbol": "none",
                    "data": [m for m in mark_line if "xAxis" in m],
                    "label": {"color": PALETTE["muted"]},
                },
            },
            {
                "name": "Capped surge (EMA)",
                "type": "line",
                "smooth": True,
                "symbol": "none",
                "yAxisIndex": 1,
                "lineStyle": {"width": 2.5, "color": PALETTE["orange"]},
                "areaStyle": {"color": "rgba(234,88,12,0.12)"},
                "data": surge,
            },
        ],
    }
    _render(option, height=height)


def chart_supply_vs_demand(series: pd.DataFrame, *, district: str, height: int = 340) -> None:
    """ECharts line chart of requests vs rolling idle drivers for one district."""
    if series.empty:
        return
    df = _with_rolling_idle(series)
    df["window_start"] = pd.to_datetime(df["window_start"])
    times = [t.strftime("%H:%M") for t in df["window_start"]]
    req = [int(v) for v in df["n_requests"]]
    idle_roll = [round(float(v), 2) for v in df["n_idle_roll15"]]
    option = {
        "backgroundColor": "#ffffff",
        "title": {
            "text": "Supply vs demand",
            "left": 8,
            "top": 8,
            "textStyle": {"color": PALETTE["ink"], "fontSize": 14, "fontWeight": 600},
        },
        "legend": {
            "data": ["Ride requests", "Idle drivers (15-min mean)"],
            "top": 40,
            "right": 12,
            "textStyle": {"color": PALETTE["ink"]},
        },
        "tooltip": {
            "trigger": "axis",
            "backgroundColor": "#fff",
            "textStyle": {"color": PALETTE["ink"]},
        },
        "grid": {"left": 64, "right": 28, "top": 88, "bottom": 72},
        "xAxis": {
            "type": "category",
            "data": times,
            "axisLabel": {"color": PALETTE["ink"], "hideOverlap": True},
            "name": "Simulated time",
            "nameLocation": "middle",
            "nameGap": 32,
            "nameTextStyle": {"color": PALETTE["muted"]},
        },
        "yAxis": {
            "type": "value",
            "name": "Count / window",
            "splitLine": {"lineStyle": {"color": PALETTE["grid"]}},
            "axisLabel": {"color": PALETTE["ink"]},
            "nameTextStyle": {"color": PALETTE["muted"]},
            "nameGap": 48,
            "nameLocation": "middle",
            "nameRotate": 90,
        },
        "series": [
            {
                "name": "Ride requests",
                "type": "line",
                "smooth": True,
                "symbol": "none",
                "lineStyle": {"width": 2, "color": PALETTE["blue"]},
                "areaStyle": {"color": "rgba(37,99,235,0.12)"},
                "data": req,
            },
            {
                "name": "Idle drivers (15-min mean)",
                "type": "line",
                "smooth": True,
                "symbol": "none",
                "lineStyle": {"width": 2, "color": PALETTE["teal"]},
                "areaStyle": {"color": "rgba(15,118,110,0.10)"},
                "data": idle_roll,
            },
        ],
    }
    _render(option, height=height)


def chart_district_heatmap(
    history: pd.DataFrame, *, metric: str = "smoothed_surge", height: int = 460
) -> None:
    """ECharts district x hour heatmap of the mean of ``metric``."""
    if history.empty:
        return
    df = history.copy()
    df["window_start"] = pd.to_datetime(df["window_start"])
    df["hour"] = df["window_start"].dt.hour
    agg = df.groupby(["district", "hour"], as_index=False)[metric].mean()
    districts = districts_by_region(agg["district"].unique().tolist())
    hours = list(range(24))
    hour_idx = {h: i for i, h in enumerate(hours)}
    dist_idx = {d: i for i, d in enumerate(districts)}
    data = []
    vmax = 1.0
    for r in agg.itertuples(index=False):
        v = float(getattr(r, metric))
        vmax = max(vmax, v)
        data.append([hour_idx[int(r.hour)], dist_idx[r.district], round(v, 3)])
    title_metric = "Demand multiplier" if metric == "smoothed_surge" else "Mean requests"
    # Mark region boundaries as lightly empty rows via y-axis labels with prefixes
    y_labels = []
    seps = set(region_separator_indices(districts))
    for i, d in enumerate(districts):
        prefix = "── " if i in seps else ""
        y_labels.append(prefix + d)
    option = {
        "backgroundColor": "#ffffff",
        "title": {
            "text": "District demand heatmap",
            "left": 8,
            "top": 8,
            "textStyle": {"color": PALETTE["ink"], "fontSize": 14, "fontWeight": 600},
        },
        "tooltip": {
            "position": "top",
            "backgroundColor": "#fff",
            "textStyle": {"color": PALETTE["ink"]},
        },
        "grid": {"left": 148, "right": 36, "top": 64, "bottom": 100},
        "xAxis": {
            "type": "category",
            "data": [f"{h:02d}:00" for h in hours],
            "splitArea": {"show": True},
            "axisLabel": {"color": PALETTE["ink"], "fontSize": 10},
            "name": "Hour of simulated day",
            "nameLocation": "middle",
            "nameGap": 36,
            "nameTextStyle": {"color": PALETTE["muted"]},
        },
        "yAxis": {
            "type": "category",
            "data": y_labels,
            "axisLabel": {"color": PALETTE["ink"], "fontSize": 10},
            "name": "District (by region)",
            "nameLocation": "middle",
            "nameGap": 120,
            "nameTextStyle": {"color": PALETTE["muted"]},
        },
        "visualMap": {
            "min": 1.0 if metric == "smoothed_surge" else 0,
            "max": min(2.0, vmax) if metric == "smoothed_surge" else vmax,
            "calculable": True,
            "orient": "horizontal",
            "left": "center",
            "bottom": 8,
            "itemWidth": 16,
            "itemHeight": 120,
            "inRange": {"color": ["#fff7ed", "#fdba74", "#ea580c", "#9a3412"]},
            "textStyle": {"color": PALETTE["ink"]},
        },
        "series": [
            {
                "name": title_metric,
                "type": "heatmap",
                "data": data,
                "label": {"show": False},
                "emphasis": {"itemStyle": {"shadowBlur": 6, "shadowColor": "rgba(0,0,0,0.2)"}},
            }
        ],
    }
    _render(option, height=height)


def chart_eta_boxplots(df: pd.DataFrame, *, height: int = 380) -> None:
    """ECharts box plots of exact trip minutes by origin district."""
    if df.empty or "origin_district" not in df.columns:
        return
    districts = districts_by_region(df["origin_district"].unique().tolist())
    box_data = []
    outliers = []
    shown = []
    for d in districts:
        g = df.loc[df["origin_district"] == d]
        vals = sorted((g["exact_seconds"] / 60.0).tolist())
        if len(vals) < 3:
            continue
        q1 = float(pd.Series(vals).quantile(0.25))
        med = float(pd.Series(vals).quantile(0.5))
        q3 = float(pd.Series(vals).quantile(0.75))
        iqr = q3 - q1
        low = max(min(vals), q1 - 1.5 * iqr)
        high = min(max(vals), q3 + 1.5 * iqr)
        shown.append(d)
        box_data.append([round(low, 2), round(q1, 2), round(med, 2), round(q3, 2), round(high, 2)])
        for v in vals:
            if v < low or v > high:
                outliers.append([len(shown) - 1, round(v, 2)])
    if not shown:
        return
    option = {
        "backgroundColor": "#ffffff",
        "title": {
            "text": "Path time by origin district",
            "left": 8,
            "top": 8,
            "textStyle": {"color": PALETTE["ink"], "fontSize": 14, "fontWeight": 600},
        },
        "tooltip": {
            "trigger": "item",
            "backgroundColor": "#fff",
            "textStyle": {"color": PALETTE["ink"]},
        },
        "grid": {"left": 56, "right": 20, "top": 56, "bottom": 110},
        "xAxis": {
            "type": "category",
            "data": shown,
            "axisLabel": {"color": PALETTE["ink"], "rotate": 35, "fontSize": 10},
        },
        "yAxis": {
            "type": "value",
            "name": "Minutes",
            "splitLine": {"lineStyle": {"color": PALETTE["grid"]}},
            "axisLabel": {"color": PALETTE["ink"]},
            "nameTextStyle": {"color": PALETTE["muted"]},
            "nameGap": 36,
        },
        "series": [
            {
                "name": "boxplot",
                "type": "boxplot",
                "data": box_data,
                "itemStyle": {"color": "#dbeafe", "borderColor": PALETTE["blue"]},
            },
            {
                "name": "outlier",
                "type": "scatter",
                "data": outliers,
                "itemStyle": {"color": PALETTE["rose"]},
            },
        ],
    }
    _render(option, height=height)


def chart_sensitivity_heatmap(
    df: pd.DataFrame, *, metric: str = "peak_surge", height: int = 320
) -> None:
    """Heatmap of fleet_scale × demand_scale from results/surge_sensitivity.csv."""
    if df.empty or "fleet_scale" not in df.columns:
        return
    fs = sorted(df["fleet_scale"].unique().tolist())
    ds = sorted(df["demand_scale"].unique().tolist())
    f_idx = {v: i for i, v in enumerate(fs)}
    d_idx = {v: i for i, v in enumerate(ds)}
    data = []
    vmax = 0.0
    for r in df.itertuples(index=False):
        v = float(getattr(r, metric))
        vmax = max(vmax, v)
        data.append([f_idx[float(r.fleet_scale)], d_idx[float(r.demand_scale)], round(v, 3)])
    option = {
        "backgroundColor": "#ffffff",
        "title": {
            "text": f"Sensitivity — {metric}",
            "left": 8,
            "top": 8,
            "textStyle": {"color": PALETTE["ink"], "fontSize": 14, "fontWeight": 600},
        },
        "tooltip": {"backgroundColor": "#fff", "textStyle": {"color": PALETTE["ink"]}},
        "grid": {"left": 72, "right": 28, "top": 56, "bottom": 72},
        "xAxis": {
            "type": "category",
            "data": [str(x) for x in fs],
            "name": "fleet_scale",
            "nameLocation": "middle",
            "nameGap": 28,
            "axisLabel": {"color": PALETTE["ink"]},
            "nameTextStyle": {"color": PALETTE["muted"]},
        },
        "yAxis": {
            "type": "category",
            "data": [str(x) for x in ds],
            "name": "demand_scale",
            "nameLocation": "middle",
            "nameGap": 48,
            "axisLabel": {"color": PALETTE["ink"]},
            "nameTextStyle": {"color": PALETTE["muted"]},
        },
        "visualMap": {
            "min": 0,
            "max": vmax if vmax > 0 else 1,
            "orient": "horizontal",
            "left": "center",
            "bottom": 8,
            "inRange": {"color": ["#eff6ff", "#60a5fa", "#1d4ed8"]},
            "textStyle": {"color": PALETTE["ink"]},
        },
        "series": [
            {"type": "heatmap", "data": data, "label": {"show": True, "color": PALETTE["ink"]}}
        ],
    }
    _render(option, height=height)
