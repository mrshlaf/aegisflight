"""Palette, labels and small formatting helpers shared by every dashboard panel."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import math

import streamlit as st

BG = "#070b14"
PANEL = "#0e1626"
BORDER = "#1c2a44"
TEXT = "#e8eef8"
MUTED = "#8a9bb8"
BLUE = "#3b8cff"
BLUE_SOFT = "#7fb2ff"

TIER_COLORS = {"NORMAL": "#2f9bff", "HOLD_ADVISORY": "#f5a524", "CRITICAL": "#ff4d4f"}
TIER_LABELS = {"NORMAL": "NORMAL", "HOLD_ADVISORY": "HOLD ADVISORY", "CRITICAL": "CRITICAL"}
SEVERITY_COLORS = {"CRITICAL": "#ff4d4f", "HIGH": "#ff8a3d", "MEDIUM": "#f5c542", "LOW": "#7fb2ff"}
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
.stApp {{ background: {BG}; }}
[data-testid="stSidebar"] {{ background: #0a1120; border-right: 1px solid {BORDER}; }}
[data-testid="stHeader"] {{ background: transparent; height: 0; }}
.block-container {{ padding-top: 1.6rem; padding-bottom: 1rem; max-width: 1700px; }}
h1, h2, h3, h4 {{ color: {TEXT}; letter-spacing: 0.2px; }}
.af-header {{ display: flex; align-items: center; justify-content: space-between; gap: 1rem;
  border-bottom: 1px solid {BORDER}; padding-bottom: .4rem; margin-bottom: .4rem; }}
.af-title {{ font-size: 1.55rem; font-weight: 700; color: {TEXT}; }}
.af-title span {{ color: {BLUE}; }}
.af-sub {{ color: {MUTED}; font-size: .85rem; margin-top: .1rem; }}
.af-pills {{ display: flex; gap: .35rem; flex-wrap: wrap; justify-content: flex-end; max-width: 60%; }}
.af-pill {{ border: 1px solid {BORDER}; background: {PANEL}; color: {TEXT}; border-radius: 999px;
  padding: .15rem .6rem; font-size: .74rem; white-space: nowrap; }}
.af-pill b {{ color: {BLUE_SOFT}; font-weight: 600; }}
.af-dot {{ display: inline-block; width: .55rem; height: .55rem; border-radius: 50%; margin-right: .35rem; }}
.af-card {{ background: {PANEL}; border: 1px solid {BORDER}; border-radius: 10px; padding: .45rem .75rem; }}
.af-kpi-label {{ color: {MUTED}; font-size: .68rem; text-transform: uppercase; letter-spacing: .6px; }}
.af-kpi-value {{ color: {TEXT}; font-size: 1.35rem; font-weight: 700; line-height: 1.2; }}
.af-kpi-note {{ color: {MUTED}; font-size: .68rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.af-hub {{ background: {PANEL}; border: 1px solid {BORDER}; border-left-width: 4px; border-radius: 8px;
  padding: .45rem .7rem; margin-bottom: .45rem; }}
.af-hub-top {{ display: flex; justify-content: space-between; align-items: baseline; }}
.af-hub-code {{ color: {TEXT}; font-weight: 700; font-size: 1.05rem; }}
.af-hub-score {{ font-weight: 700; font-size: 1.15rem; }}
.af-hub-meta {{ color: {MUTED}; font-size: .76rem; }}
.af-tier {{ display: inline-block; border-radius: 4px; padding: .05rem .45rem; font-size: .72rem;
  font-weight: 700; color: #08111f; }}
.af-legend {{ color: {MUTED}; font-size: .76rem; display: flex; flex-wrap: wrap; gap: .9rem; margin-top: .3rem; }}
.af-action {{ color: {TEXT}; font-size: .86rem; margin: .2rem 0 .2rem 0; padding-left: .6rem;
  border-left: 2px solid {BORDER}; }}
.af-code {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; color: {BLUE_SOFT}; }}
div[data-testid="stTabs"] button p {{ font-size: .95rem; }}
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


def tier_badge(tier: str) -> str:
    color = TIER_COLORS.get(tier, MUTED)
    return f'<span class="af-tier" style="background:{color}">{TIER_LABELS.get(tier, tier)}</span>'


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
