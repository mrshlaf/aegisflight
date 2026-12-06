"""Palette, labels and small formatting helpers shared by every dashboard panel."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math
from typing import Any

import streamlit as st

BG = "#F4F7FB"
PANEL = "#FFFFFF"
BORDER = "#CBD5E1"
TEXT = "#14263D"
MUTED = "#526276"
BLUE = "#1D4ED8"
BLUE_SOFT = "#1E40AF"
NEUTRAL_BG = "#F1F5F9"

HUB_ORDER = ["CGK", "SIN", "KUL", "DPS", "SUB"]
CHART_COLORS = ["#1D4ED8", "#0F766E", "#6D28D9", "#B45309", "#475569"]

TIER_COLORS = {"NORMAL": "#2f9bff", "HOLD_ADVISORY": "#f5a524", "CRITICAL": "#ff4d4f"}
TIER_INKS = {"NORMAL": "#1D4ED8", "HOLD_ADVISORY": "#92400E", "CRITICAL": "#B91C1C"}
TIER_BACKGROUNDS = {"NORMAL": "#EFF6FF", "HOLD_ADVISORY": "#FFFBEB", "CRITICAL": "#FEF2F2"}
TIER_LABELS = {
    "NORMAL": "NORMAL", "HOLD_ADVISORY": "HOLD ADVISORY", "CRITICAL": "CRITICAL",
    "NO_DATA": "NO DATA", "UNKNOWN": "UNKNOWN",
}
SEVERITY_COLORS = {"CRITICAL": "#B91C1C", "HIGH": "#9A3412", "MEDIUM": "#92400E", "LOW": "#1D4ED8"}
ANOMALY_LABELS = {
    "HOLDING_PATTERN": "Holding pattern",
    "RAPID_DESCENT": "Rapid descent",
    "EMERGENCY_SQUAWK": "Emergency squawk",
}

STATUS_RGB = {
    "emergency": [255, 77, 79],
    "rapid_descent": [255, 138, 61],
    "holding": [245, 197, 66],
    "approach": [59, 140, 255],
    "enroute": [210, 225, 245],
    "ground": [110, 125, 150],
}
STATUS_LABELS = {
    "emergency": "Emergency squawk",
    "rapid_descent": "Rapid descent",
    "holding": "Holding",
    "approach": "In 80 km approach zone",
    "enroute": "En route",
    "ground": "On ground",
}

WIB = timezone(timedelta(hours=7))

CSS = f"""
<style>
.stApp {{ background: {BG}; color: {TEXT}; }}
[data-testid="stSidebar"] {{ background: #EAF0F7; border-right: 1px solid {BORDER}; }}
[data-testid="stHeader"] {{ background: transparent; height: 0; }}
.block-container {{ padding-top: 1.6rem; padding-bottom: 1rem; max-width: 1700px; }}
h1, h2, h3, h4 {{ color: {TEXT}; letter-spacing: 0.2px; }}
.af-header {{ display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 1rem;
  border-bottom: 1px solid {BORDER}; padding-bottom: .4rem; margin-bottom: .4rem; }}
.af-title {{ font-size: 1.55rem; font-weight: 700; color: {TEXT}; }}
.af-title span {{ color: {BLUE}; }}
.af-sub {{ color: {MUTED}; font-size: .85rem; margin-top: .1rem; }}
.af-pills {{ display: flex; gap: .35rem; flex-wrap: wrap; justify-content: flex-end; max-width: 60%; }}
.af-pill {{ border: 1px solid {BORDER}; background: {PANEL}; color: {TEXT}; border-radius: 0;
  padding: .15rem .6rem; font-size: .74rem; white-space: nowrap; }}
.af-pill b {{ color: {BLUE_SOFT}; font-weight: 600; }}
.af-status-live b {{ color: {BLUE}; }}
.af-status-stale b {{ color: {SEVERITY_COLORS['MEDIUM']}; }}
.af-status-no-data b {{ color: {MUTED}; }}
.af-dot {{ display: inline-block; width: .55rem; height: .55rem; border-radius: 50%; margin-right: .35rem; }}
.af-kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(120px, 1fr)); gap: .75rem; }}
.af-card {{ background: {PANEL}; border: 1px solid {BORDER}; border-radius: 0; padding: .45rem .75rem; }}
.af-kpi-label {{ color: {MUTED}; font-size: .75rem; min-height: 3.2em;
  text-transform: uppercase; letter-spacing: .6px; }}
.af-kpi-value {{ color: {TEXT}; font-size: 1.35rem; font-weight: 700; line-height: 1.2; white-space: nowrap; }}
.af-kpi-note {{ color: {MUTED}; font-size: .75rem; }}
.af-hub {{ background: {PANEL}; border: 1px solid {BORDER}; border-radius: 0;
  padding: .45rem .7rem; margin-bottom: .45rem; }}
.af-hub-top {{ display: flex; justify-content: space-between; align-items: baseline; }}
.af-hub-code {{ color: {TEXT}; font-weight: 700; font-size: 1.05rem; }}
.af-hub-score {{ font-weight: 700; font-size: 1.15rem; }}
.af-hub-meta {{ color: {MUTED}; font-size: .76rem; }}
.af-tier {{ display: inline-block; border: 1px solid currentColor; border-radius: 0;
  padding: .05rem .45rem; font-size: .72rem; font-weight: 700; }}
.af-legend {{ background: #0e1626; color: #e8eef8; border: 1px solid #1c2a44; border-radius: 0;
  padding: .6rem .75rem; font-size: .76rem; display: flex; flex-wrap: wrap; gap: .9rem; margin-top: .3rem; }}
.af-action {{ color: {TEXT}; font-size: .86rem; margin: .2rem 0 .2rem 0; padding-left: .6rem;
  border-left: 2px solid {BORDER}; }}
.af-code {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; color: {BLUE_SOFT}; }}
div[data-testid="stTabs"] button p {{ font-size: .95rem; }}
.stApp button, .stApp input:not([type="radio"]):not([type="checkbox"]), .stApp textarea,
.stApp [data-baseweb="input"], .stApp [data-baseweb="base-input"],
.stApp [data-baseweb="select"] > div, .stApp [data-testid="stDataFrame"],
.stApp [data-testid="stDataFrame"] > div, .stApp [data-testid="stAlert"],
.stApp [data-testid="stAlertContainer"], .stApp [data-testid="stExpander"] details,
.stApp [data-testid="stTextInputRootElement"], .stApp [data-testid="stTextAreaRootElement"],
.stApp [data-testid="stSelectbox"] [role="group"], .stApp [data-testid="stElementToolbarButtonContainer"],
.stApp [data-testid="stDeckGlJsonChart"] > div,
.stApp [data-testid="stDeckGlJsonChartZoomButton"] div {{ border-radius: 0; }}
.stApp [data-testid="stDataFrameResizable"],
.stApp [data-testid="stDataFrameResizable"] > div:first-child {{ border-radius: 0 !important; }}
@media (max-width: 1100px) {{
  .af-pills {{ max-width: 100%; justify-content: flex-start; }}
  .stApp [data-testid="stHorizontalBlock"]:has(> [data-testid="stColumn"] .af-hub)
    > [data-testid="stColumn"] {{ flex-basis: 100%; }}
}}
</style>
"""


def inject_css() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def kpi_card(label: str, value: str, note: str = "", accent: str | None = None) -> str:
    color = f' style="color:{accent}"' if accent else ""
    return (
        f'<div class="af-card"><div class="af-kpi-label">{label}</div>'
        f'<div class="af-kpi-value"{color}>{value}</div><div class="af-kpi-note">{note}</div></div>'
    )


def advice_tier(advice: dict[str, Any]) -> str:
    if not advice:
        return "NO_DATA"
    tier = advice.get("tier")
    return tier if tier in TIER_COLORS else "UNKNOWN"


def tier_badge(tier: str) -> str:
    ink = TIER_INKS.get(tier, MUTED)
    background = TIER_BACKGROUNDS.get(tier, NEUTRAL_BG)
    return (
        f'<span class="af-tier" style="background:{background};color:{ink}">'
        f'{TIER_LABELS.get(tier, "UNKNOWN")}</span>'
    )


def hub_card(code: str, advice: dict[str, Any], kpis: dict[str, Any], weather: dict[str, Any]) -> str:
    tier = advice_tier(advice)
    ink = TIER_INKS.get(tier, MUTED)
    background = TIER_BACKGROUNDS.get(tier, NEUTRAL_BG)
    visibility = weather.get("visibility_m")
    return (
        f'<div class="af-hub" style="background:{background}">'
        f'<div class="af-hub-top"><span class="af-hub-code">{code}</span>'
        f'<span class="af-hub-score" style="color:{ink}">{fmt_int(advice.get("congestion_score"))}</span></div>'
        f'{tier_badge(tier)}'
        f'<div class="af-hub-meta">live: {fmt_int(kpis.get("active_aircraft_80km"))} in 80 km · '
        f'{fmt_int(kpis.get("holding_count"))} holding</div>'
        f'<div class="af-hub-meta">wx: gust {fmt_num(weather.get("wind_gusts_kmh"), 0, " km/h")} · '
        f'rain {fmt_num(weather.get("precipitation_mm"), 1, " mm")} · '
        f'vis {fmt_num(visibility / 1000 if visibility is not None else None, 1, " km")} · '
        f'idx {fmt_num(weather.get("weather_severity_idx"), 2)}</div></div>'
    )


def fmt_int(value) -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "–"
    return f"{int(value):,}"


def fmt_num(value, digits: int = 1, unit: str = "") -> str:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "–"
    return f"{value:,.{digits}f}{unit}"


def fmt_time(ts: datetime | None, with_date: bool = False) -> str:
    if ts is None:
        return "–"
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    local = ts.astimezone(WIB)
    return local.strftime("%d %b %H:%M:%S WIB" if with_date else "%H:%M:%S WIB")


def age_seconds(ts: datetime | None) -> float | None:
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds()


def parse_iso(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
