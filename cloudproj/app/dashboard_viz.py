"""ECharts visualisations for the dashboard (CDN, no extra pip dep).

All series come from caller-supplied DataFrames, never fabricated here. Section
titles live outside the chart (``.sec`` labels in the page), so charts carry only
axes, a legend when there are two or more series, and a hover tooltip.

Rules (see ``app/theme.py``): one y-axis per chart; solid hairline grid; gold means
surge / market pressure; navy carries structure; magnitude uses the one-hue gold ramp.
"""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import streamlit.components.v1 as components

from app import theme
from app.district_regions import districts_by_region, region_separator_indices

ECHARTS_CDN = "https://cdn.jsdelivr.net/npm/echarts@5.5.1/dist/echarts.min.js"

_TEXT = {"color": theme.INK_2, "fontFamily": "Geist Mono, ui-monospace, monospace", "fontSize": 11}
_AXIS_LINE = {"lineStyle": {"color": theme.INK, "width": 1}}
_GRID_LINE = {"lineStyle": {"color": theme.RULE, "width": 1, "type": "solid"}}
_TOOLTIP = {
    "backgroundColor": theme.PAPER,
    "borderColor": theme.INK,
    "borderWidth": 1,
    "padding": [6, 8],
    "textStyle": {
        "color": theme.INK,
        "fontFamily": "Geist, ui-sans-serif, sans-serif",
        "fontSize": 12,
    },
    "extraCssText": "border-radius:0;box-shadow:none;",
}


def _render(option: dict[str, Any], height: int = 360) -> None:
    option = {
        "backgroundColor": theme.PAPER,
        "textStyle": {"fontFamily": "Geist, ui-sans-serif, sans-serif", "color": theme.INK},
        "animation": False,
        **option,
    }
    opt_json = json.dumps(option, default=str)
    html = f"""
<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8"/>
  {theme.FONT_LINKS}
  <script src="{ECHARTS_CDN}"></script>
  <style>
    html, body {{ margin:0; padding:0; background:{theme.PAPER}; }}
    #c {{ width:100%; height:{height}px; }}
  </style>
</head>
<body>
  <div id="c"></div>
  <script>
    function draw() {{
      var chart = echarts.init(document.getElementById('c'), null, {{renderer:'svg'}});
      chart.setOption({opt_json});
      window.addEventListener('resize', function() {{ chart.resize(); }});
    }}
    (document.fonts && document.fonts.ready ? document.fonts.ready : Promise.resolve()).then(draw);
  </script>
</body>
</html>
"""
    components.html(html, height=height + 6, scrolling=False)


def _with_rolling_idle(df: pd.DataFrame, window: int = 3) -> pd.DataFrame:
    """Rolling mean of idle drivers over ``window`` surge windows."""
    out = df.sort_values("window_start").copy()
    if "n_idle" in out.columns:
        out["n_idle_roll15"] = out["n_idle"].astype(float).rolling(window, min_periods=1).mean()
    return out


def _time_axis(times: list[str]) -> dict[str, Any]:
    return {
        "type": "category",
        "data": times,
        "boundaryGap": False,
        "axisLabel": {**_TEXT, "hideOverlap": True},
        "axisLine": _AXIS_LINE,
        "axisTick": {"show": False},
    }


def chart_surge_over_time(
    series: pd.DataFrame, *, current_time: str | None = None, height: int = 300
) -> None:
    """Smoothed surge for one district over the simulated day (single series)."""
    if series.empty or "window_start" not in series.columns:
        return
    df = series.sort_values("window_start").copy()
    df["window_start"] = pd.to_datetime(df["window_start"])
    times = [t.strftime("%H:%M") for t in df["window_start"]]
    surge = [round(float(v), 3) for v in df["smoothed_surge"]]
    mark = []
    if current_time:
        ct = pd.to_datetime(current_time)
        at_or_before = [t for t in df["window_start"] if t <= ct]
        if at_or_before:
            mark.append(
                {"xAxis": max(at_or_before).strftime("%H:%M"), "lineStyle": {"color": theme.INK}}
            )
    option = {
        "grid": {"left": 44, "right": 16, "top": 16, "bottom": 28},
        "tooltip": {**_TOOLTIP, "trigger": "axis"},
        "xAxis": _time_axis(times),
        "yAxis": {
            "type": "value",
            "min": 1,
            "axisLabel": {**_TEXT, "formatter": "{value}×"},
            "splitLine": _GRID_LINE,
            "axisLine": {"show": False},
        },
        "series": [
            {
                "name": "Surge ×",
                "type": "line",
                "step": "end",
                "symbol": "none",
                "lineStyle": {"width": 2, "color": theme.GOLD},
                "areaStyle": {"color": theme.GOLD_RAMP[0], "opacity": 1},
                "data": surge,
                "markLine": {
                    "symbol": "none",
                    "silent": True,
                    "label": {"show": False},
                    "lineStyle": {"type": "solid", "width": 1},
                    "data": mark,
                },
            }
        ],
    }
    _render(option, height=height)


def chart_supply_vs_demand(series: pd.DataFrame, *, height: int = 300) -> None:
    """Requests vs (rolling) idle drivers per surge window for one district."""
    if series.empty:
        return
    df = _with_rolling_idle(series)
    df["window_start"] = pd.to_datetime(df["window_start"])
    times = [t.strftime("%H:%M") for t in df["window_start"]]
    req = [int(v) for v in df["n_requests"]]
    idle = [round(float(v), 2) for v in df["n_idle_roll15"]]
    end_label = {
        "show": True,
        "fontFamily": "Geist, sans-serif",
        "fontSize": 11,
        "color": theme.INK,
    }
    option = {
        "grid": {"left": 36, "right": 92, "top": 30, "bottom": 28},
        "legend": {
            "top": 0,
            "left": 0,
            "icon": "rect",
            "itemWidth": 14,
            "itemHeight": 2,
            "textStyle": {"color": theme.INK_2, "fontSize": 11},
        },
        "tooltip": {**_TOOLTIP, "trigger": "axis"},
        "xAxis": _time_axis(times),
        "yAxis": {
            "type": "value",
            "minInterval": 1,
            "axisLabel": _TEXT,
            "splitLine": _GRID_LINE,
            "axisLine": {"show": False},
        },
        "series": [
            {
                "name": "Requests",
                "type": "line",
                "symbol": "none",
                "lineStyle": {"width": 2, "color": theme.NAVY},
                "itemStyle": {"color": theme.NAVY},
                "endLabel": {**end_label, "formatter": "Requests"},
                "labelLayout": {"moveOverlap": "shiftY"},
                "data": req,
            },
            {
                "name": "Idle drivers",
                "type": "line",
                "symbol": "none",
                "lineStyle": {"width": 2, "color": theme.GOLD},
                "itemStyle": {"color": theme.GOLD},
                "endLabel": {**end_label, "formatter": "Idle"},
                "labelLayout": {"moveOverlap": "shiftY"},
                "data": idle,
            },
        ],
    }
    _render(option, height=height)


def chart_district_heatmap(
    history: pd.DataFrame, *, metric: str = "smoothed_surge", height: int = 460
) -> None:
    """District x hour heatmap of the mean of ``metric`` (one-hue gold ramp)."""
    if history.empty:
        return
    df = history.copy()
    df["window_start"] = pd.to_datetime(df["window_start"])
    df["hour"] = df["window_start"].dt.hour
    agg = df.groupby(["district", "hour"], as_index=False)[metric].mean()
    districts = districts_by_region(agg["district"].unique().tolist())
    hours = list(range(24))
    dist_idx = {d: i for i, d in enumerate(districts)}
    data = []
    vmax = 1.0
    for r in agg.itertuples(index=False):
        v = float(getattr(r, metric))
        vmax = max(vmax, v)
        data.append([int(r.hour), dist_idx[r.district], round(v, 3)])
    seps = set(region_separator_indices(districts))
    y_labels = [("— " if i in seps else "") + d for i, d in enumerate(districts)]
    is_surge = metric == "smoothed_surge"
    option = {
        "tooltip": {**_TOOLTIP, "position": "top"},
        "grid": {"left": 150, "right": 16, "top": 8, "bottom": 70},
        "xAxis": {
            "type": "category",
            "data": [f"{h:02d}" for h in hours],
            "axisLabel": _TEXT,
            "axisLine": _AXIS_LINE,
            "axisTick": {"show": False},
            "name": "hour",
            "nameLocation": "end",
            "nameTextStyle": _TEXT,
        },
        "yAxis": {
            "type": "category",
            "data": y_labels,
            "inverse": True,
            "axisLabel": {**_TEXT, "fontFamily": "Geist, sans-serif", "color": theme.INK},
            "axisLine": {"show": False},
            "axisTick": {"show": False},
        },
        "visualMap": {
            "min": 1.0 if is_surge else 0,
            "max": min(2.0, vmax) if is_surge else vmax,
            "calculable": False,
            "orient": "horizontal",
            "left": 150,
            "bottom": 0,
            "itemWidth": 12,
            "itemHeight": 220,
            "text": ["2.0×", "1.0×"] if is_surge else None,
            "textStyle": _TEXT,
            "inRange": {"color": theme.GOLD_RAMP},
        },
        "series": [
            {
                "name": "Mean surge ×" if is_surge else "Mean requests",
                "type": "heatmap",
                "data": data,
                "itemStyle": {"borderColor": theme.PAPER, "borderWidth": 2},
                "label": {"show": False},
                "emphasis": {"itemStyle": {"borderColor": theme.INK, "borderWidth": 1}},
            }
        ],
    }
    _render(option, height=height)


def chart_eta_boxplots(df: pd.DataFrame, *, height: int = 380) -> None:
    """Box plots of exact trip minutes by origin district."""
    if df.empty or "origin_district" not in df.columns:
        return
    districts = districts_by_region(df["origin_district"].unique().tolist())
    box_data, outliers, shown = [], [], []
    for d in districts:
        vals = sorted((df.loc[df["origin_district"] == d, "exact_seconds"] / 60.0).tolist())
        if len(vals) < 3:
            continue
        s = pd.Series(vals)
        q1, med, q3 = float(s.quantile(0.25)), float(s.quantile(0.5)), float(s.quantile(0.75))
        iqr = q3 - q1
        low = max(min(vals), q1 - 1.5 * iqr)
        high = min(max(vals), q3 + 1.5 * iqr)
        shown.append(d)
        box_data.append([round(low, 2), round(q1, 2), round(med, 2), round(q3, 2), round(high, 2)])
        outliers += [[len(shown) - 1, round(v, 2)] for v in vals if v < low or v > high]
    if not shown:
        return
    option = {
        "tooltip": {**_TOOLTIP, "trigger": "item"},
        "grid": {"left": 44, "right": 16, "top": 16, "bottom": 96},
        "xAxis": {
            "type": "category",
            "data": shown,
            "axisLabel": {
                **_TEXT,
                "rotate": 40,
                "fontFamily": "Geist, sans-serif",
                "color": theme.INK,
            },
            "axisLine": _AXIS_LINE,
            "axisTick": {"show": False},
        },
        "yAxis": {
            "type": "value",
            "name": "min",
            "nameTextStyle": _TEXT,
            "axisLabel": _TEXT,
            "splitLine": _GRID_LINE,
            "axisLine": {"show": False},
        },
        "series": [
            {
                "name": "Trip minutes",
                "type": "boxplot",
                "boxWidth": [6, 18],
                "data": box_data,
                "itemStyle": {
                    "color": theme.NAVY_TINT,
                    "borderColor": theme.NAVY,
                    "borderWidth": 1.5,
                },
            },
            {
                "name": "Outlier",
                "type": "scatter",
                "symbolSize": 6,
                "itemStyle": {"color": theme.NAVY},
                "data": outliers,
            },
        ],
    }
    _render(option, height=height)


def chart_sensitivity_heatmap(
    df: pd.DataFrame, *, metric: str = "peak_surge", height: int = 320
) -> None:
    """Heatmap of fleet_scale x demand_scale from results/surge_sensitivity.csv."""
    if df.empty or "fleet_scale" not in df.columns:
        return
    fs = sorted(df["fleet_scale"].unique().tolist())
    ds = sorted(df["demand_scale"].unique().tolist())
    f_idx = {v: i for i, v in enumerate(fs)}
    d_idx = {v: i for i, v in enumerate(ds)}
    data, vmin, vmax = [], float("inf"), 0.0
    for r in df.itertuples(index=False):
        v = float(getattr(r, metric))
        vmin, vmax = min(vmin, v), max(vmax, v)
        data.append([f_idx[float(r.fleet_scale)], d_idx[float(r.demand_scale)], round(v, 2)])
    option = {
        "tooltip": {**_TOOLTIP, "position": "top"},
        "grid": {"left": 64, "right": 16, "top": 8, "bottom": 44},
        "xAxis": {
            "type": "category",
            "data": [f"{x:g}" for x in fs],
            "name": "fleet scale",
            "nameLocation": "middle",
            "nameGap": 28,
            "nameTextStyle": _TEXT,
            "axisLabel": _TEXT,
            "axisLine": _AXIS_LINE,
            "axisTick": {"show": False},
        },
        "yAxis": {
            "type": "category",
            "data": [f"{y:g}" for y in ds],
            "name": "demand scale",
            "nameLocation": "middle",
            "nameGap": 44,
            "nameTextStyle": _TEXT,
            "axisLabel": _TEXT,
            "axisLine": {"show": False},
            "axisTick": {"show": False},
        },
        "visualMap": {
            "min": vmin,
            "max": vmax,
            "show": False,
            "inRange": {"color": theme.GOLD_RAMP},
        },
        "series": [
            {
                "name": metric,
                "type": "heatmap",
                "data": data,
                "itemStyle": {"borderColor": theme.PAPER, "borderWidth": 2},
                "label": {
                    "show": True,
                    "fontFamily": "Geist Mono, monospace",
                    "fontSize": 11,
                    "color": theme.INK,
                    "textBorderColor": theme.PAPER,
                    "textBorderWidth": 3,
                },
            }
        ],
    }
    _render(option, height=height)
