"""Visual system for the dashboard: palette, type, page chrome.

Flat surfaces, hairline rules, one accent. HKUST navy carries structure (route,
demand series); HKUST gold is the single accent and always means market pressure
(surge, current clock). Palette pairs validated for CVD separation and >= 3:1
contrast on the page surface.
"""

from __future__ import annotations

import base64
from functools import lru_cache
from pathlib import Path

ASSETS = Path(__file__).resolve().parent / "assets"
LOGO = ASSETS / "hkust_logo.png"

# Surfaces and text
PAPER = "#fafaf7"
SUNK = "#f1f0eb"
RULE = "#d9d8d2"
INK = "#0d1520"
INK_2 = "#4a4f57"
MUTED = "#7a7f87"
# Data
NAVY = "#1d4f91"
NAVY_TINT = "#dce5f1"
GOLD = "#a87a1f"
# Categorical order for charts with 2-3 series (validated all-pairs, light surface).
SERIES = [NAVY, GOLD, "#a83c5e"]
# One-hue sequential ramp for surge / magnitude (light -> dark gold).
GOLD_RAMP = ["#f4ecd9", "#e5cb92", "#cfa14a", "#a87a1f", "#6b4c10"]

FONT_UI = '"Geist", ui-sans-serif, system-ui, sans-serif'
FONT_MONO = '"Geist Mono", ui-monospace, "SF Mono", Menlo, monospace'
FONT_HEAD = '"Cabinet Grotesk", "Geist", ui-sans-serif, sans-serif'
FONT_IMPORTS = (
    "@import url('https://fonts.googleapis.com/css2?family=Geist:wght@400;500;600"
    "&family=Geist+Mono:wght@400;500&display=swap');\n"
    "@import url('https://api.fontshare.com/v2/css?f[]=cabinet-grotesk@500,700,800"
    "&display=swap');"
)
# Same fonts for standalone documents (chart iframes).
FONT_LINKS = (
    '<link href="https://fonts.googleapis.com/css2?family=Geist:wght@400;500;600'
    '&family=Geist+Mono:wght@400;500&display=swap" rel="stylesheet">'
)


@lru_cache(maxsize=1)
def logo_data_uri() -> str:
    """HKUST logo as a data URI (empty if the asset is missing)."""
    if not LOGO.exists():
        return ""
    return "data:image/png;base64," + base64.b64encode(LOGO.read_bytes()).decode()


CSS = f"""
<style>
{FONT_IMPORTS}
:root {{
  --paper:{PAPER}; --sunk:{SUNK}; --rule:{RULE}; --ink:{INK}; --ink2:{INK_2};
  --muted:{MUTED}; --navy:{NAVY}; --gold:{GOLD};
  --ui:{FONT_UI}; --mono:{FONT_MONO}; --head:{FONT_HEAD};
}}
html, body, .stApp, [data-testid="stAppViewContainer"] {{
  background: var(--paper) !important; color: var(--ink) !important;
}}
.stApp, .stApp p, .stApp li, .stApp label, .stApp input, .stApp textarea, .stApp button,
.stApp [data-testid="stMarkdownContainer"], .stApp [data-testid="stWidgetLabel"] p,
.stApp [data-baseweb="select"], .stApp [data-testid="stCaptionContainer"] {{
  font-family: var(--ui) !important;
}}
[data-testid="stIconMaterial"], .material-symbols-rounded {{
  font-family: "Material Symbols Rounded" !important;
}}
.block-container {{ padding: 1.6rem 2.2rem 3rem !important; max-width: 1560px; }}
header[data-testid="stHeader"] {{ background: transparent !important; }}

/* Type */
.stApp h1, .stApp h2, .stApp h3 {{ font-family: var(--head) !important; color: var(--ink) !important;
  letter-spacing: -0.01em; font-weight: 700 !important; }}
.stApp [data-testid="stCaptionContainer"], .stApp [data-testid="stCaptionContainer"] p {{
  color: var(--muted) !important; font-size: 0.78rem !important; }}
code, .stApp code {{ font-family: var(--mono) !important; background: var(--sunk) !important;
  color: var(--ink) !important; border-radius: 0 !important; }}

/* Sidebar: flat, one hairline, section labels in mono caps */
section[data-testid="stSidebar"] {{ background: var(--sunk) !important;
  border-right: 1px solid var(--rule) !important; }}
section[data-testid="stSidebar"] * {{ color: var(--ink); }}
.sb-h {{ font-family: var(--mono) !important; font-size: 0.68rem !important; letter-spacing: 0.08em;
  text-transform: uppercase; color: var(--muted) !important; margin: 1.1rem 0 0.3rem !important;
  padding-top: 0.6rem; border-top: 1px solid var(--rule); }}

/* Controls: square corners, no shadows */
.stApp button, .stApp [data-baseweb="select"] > div, .stApp [data-baseweb="input"],
.stApp input, .stApp [data-testid="stExpander"] details,
.stApp [data-testid="stExpander"] {{ border-radius: 0 !important; box-shadow: none !important; }}
.stApp button[kind="primary"] {{ background: var(--ink) !important; border-color: var(--ink) !important; }}
.stApp button[kind="primary"] p {{ color: var(--paper) !important; }}
.stApp [data-testid="stExpander"] details {{ border: 0 !important; border-top: 1px solid var(--rule) !important; }}

/* Tabs: mono caps text + ink underline (Streamlit >= 1.5x uses react-aria tabs) */
.stApp [data-testid="stTab"] p, .stApp button[data-baseweb="tab"] p {{
  font-family: var(--mono) !important; font-size: 0.74rem !important; text-transform: uppercase;
  letter-spacing: 0.07em; color: var(--muted) !important; }}
.stApp [data-testid="stTab"][aria-selected="true"] p,
.stApp button[data-baseweb="tab"][aria-selected="true"] p {{ color: var(--ink) !important; }}
.stApp .react-aria-SelectionIndicator, .stApp [data-baseweb="tab-highlight"] {{
  background: var(--ink) !important; height: 2px !important; border-radius: 0 !important; }}

/* Dataframes */
.stApp [data-testid="stDataFrame"] {{ border-top: 1px solid var(--ink); border-radius: 0; }}

/* Header: 12-column grid, asymmetric */
.hd {{ display: grid; grid-template-columns: repeat(12, minmax(0, 1fr)); column-gap: 1.25rem;
  align-items: end; padding-bottom: 0.9rem; border-bottom: 2px solid var(--ink); margin-bottom: 1.2rem; }}
.hd-logo {{ grid-column: 1 / span 1; display: flex; align-items: flex-end; }}
.hd-logo img {{ height: 64px; width: auto; display: block; }}
.hd-title {{ grid-column: 2 / span 6; }}
.hd-title h1 {{ font-family: var(--head) !important; font-weight: 800 !important; font-size: 2.35rem !important;
  line-height: 1.0 !important; margin: 0 !important; padding: 0 !important; letter-spacing: -0.025em; }}
.hd-sub {{ font-family: var(--mono); font-size: 0.72rem; color: var(--ink2); margin-top: 0.45rem;
  letter-spacing: 0.02em; }}
.hd-stat {{ grid-column: 9 / span 4; font-family: var(--mono); font-size: 0.72rem; color: var(--ink2);
  line-height: 1.65; }}
.hd-stat div {{ display: grid; grid-template-columns: 6.5rem 1fr; }}
.hd-stat span:first-child {{ color: var(--muted); text-transform: uppercase; letter-spacing: 0.06em; }}

/* Readout column next to the map */
.ro-k {{ font-family: var(--mono); font-size: 0.68rem; text-transform: uppercase; letter-spacing: 0.08em;
  color: var(--muted); }}
.ro-hero {{ font-family: var(--ui); font-weight: 500; font-size: 3.6rem; line-height: 1; color: var(--ink);
  margin: 0.25rem 0 0.2rem; letter-spacing: -0.03em; }}
.ro-hero small {{ font-size: 1.1rem; font-weight: 500; color: var(--ink2); margin-left: 0.25rem;
  letter-spacing: 0; }}
.ro-src {{ font-size: 0.78rem; color: var(--ink2); margin-bottom: 1rem; }}
.ro-row {{ display: grid; grid-template-columns: 1fr auto; gap: 1rem; padding: 0.55rem 0;
  border-top: 1px solid var(--rule); font-size: 0.86rem; }}
.ro-row span:first-child {{ color: var(--ink2); }}
.ro-row span:last-child {{ font-family: var(--ui); font-weight: 500; font-variant-numeric: tabular-nums; }}
.ro-row.accent span:last-child {{ color: var(--gold); font-weight: 600; }}
.ro-note {{ border-top: 1px solid var(--ink); padding-top: 0.6rem; margin-top: 0.4rem; font-size: 0.74rem;
  color: var(--muted); line-height: 1.5; }}
.ro-note b {{ color: var(--ink2); font-weight: 600; }}

/* Section labels inside tabs */
.sec {{ font-family: var(--mono); font-size: 0.68rem; text-transform: uppercase; letter-spacing: 0.08em;
  color: var(--muted); border-top: 1px solid var(--ink); padding-top: 0.45rem; margin: 1.2rem 0 0.3rem; }}

/* Pipeline strip (System tab) */
.pipe {{ display: grid; grid-template-columns: repeat(12, minmax(0, 1fr)); column-gap: 1.25rem;
  border-top: 2px solid var(--ink); margin-top: 0.4rem; }}
.pipe > div {{ grid-column: span 3; padding: 0.7rem 0 0.9rem; border-bottom: 1px solid var(--rule); }}
.pipe .n {{ font-family: var(--mono); font-size: 0.68rem; color: var(--muted); }}
.pipe .t {{ font-family: var(--head); font-weight: 700; font-size: 1.15rem; margin: 0.15rem 0 0.3rem; }}
.pipe .d {{ font-size: 0.8rem; color: var(--ink2); line-height: 1.45; }}
.pipe .m {{ font-family: var(--mono); font-size: 0.74rem; color: var(--ink); margin-top: 0.45rem; }}
</style>
"""


def header_html(*, clock_txt: str, speed_label: str, rows: int, districts: int) -> str:
    """Page header: logo, title, and a mono status block on the right.

    ``clock_txt`` is the full simulated timestamp, e.g. ``2026-11-03 08:30``.
    """
    logo = logo_data_uri()
    logo_tag = f'<img src="{logo}" alt="HKUST">' if logo else ""
    return f"""
<div class="hd">
  <div class="hd-logo">{logo_tag}</div>
  <div class="hd-title">
    <h1>Hong Kong ride-hailing, simulated</h1>
    <div class="hd-sub">COMP4651 &middot; Spark Bellman-Ford &middot; Kafka &middot; Structured Streaming &middot; Streamlit</div>
  </div>
  <div class="hd-stat">
    <div><span>sim clock</span><span>{clock_txt} HKT</span></div>
    <div><span>road speed</span><span>{speed_label}</span></div>
    <div><span>surge data</span><span>{rows:,} windows &middot; {districts} districts</span></div>
    <div><span>provenance</span><span>real roads + sensors &middot; simulated riders</span></div>
  </div>
</div>
"""
