"""Prescriptive runway advisor (Gold ``prescriptive_advice.json``) and the batch-layer charts behind it:
hourly hub profile and weather vs holding correlation (FR-11, FR-12 view 3)."""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.components.theme import (
    BORDER, CHART_COLORS, HUB_ORDER, MUTED, TEXT, TIER_INKS, TIER_LABELS,
    advice_tier, fmt_time, parse_iso, tier_badge,
)

WEIGHTS = {"T_norm": 0.30, "H_norm": 0.30, "W_idx": 0.20, "P_ML": 0.20}
TERM_LABELS = {
    "T_norm": "Traffic in 80 km (÷35)",
    "H_norm": "Holding count (÷8)",
    "W_idx": "Weather severity",
    "P_ML": "MLlib risk 30–60 min",
}
WEATHER_VARS = {
    "precipitation_mm": "Precipitation (mm)",
    "wind_gusts_kmh": "Wind gusts (km/h)",
    "wind_speed_kmh": "Wind speed (km/h)",
    "visibility_m": "Visibility (m)",
    "weather_severity_idx": "Weather severity idx",
}


def score_terms(hub: dict[str, Any]) -> dict[str, float]:
    return {
        "T_norm": min((hub.get("active_aircraft_80km") or 0) / 35.0, 1.0),
        "H_norm": min((hub.get("holding_count") or 0) / 8.0, 1.0),
        "W_idx": float(hub.get("weather_severity_idx") or 0.0),
        "P_ML": float(hub.get("ml_risk_prob_60m") or 0.0),
    }


def gauge(score: float, tier: str) -> alt.LayerChart:
    color = TIER_INKS.get(tier, MUTED)
    data = pd.DataFrame({"part": ["score", "rest"], "value": [score, max(100 - score, 0)]})
    arc = (
        alt.Chart(data)
        .mark_arc(innerRadius=46, outerRadius=62, cornerRadius=0)
        .encode(
            theta=alt.Theta("value:Q", stack=True),
            color=alt.Color("part:N", scale=alt.Scale(domain=["score", "rest"], range=[color, BORDER]), legend=None),
            order=alt.Order("part:N", sort="descending"),
        )
    )
    text = (
        alt.Chart(pd.DataFrame({"t": [f"{score:.0f}"]}))
        .mark_text(fontSize=26, fontWeight="bold", color=TEXT)
        .encode(text="t:N")
    )
    return (arc + text).properties(width=140, height=140)


def contribution_chart(hubs: list[dict[str, Any]]) -> alt.Chart:
    rows = []
    for h in hubs:
        for term, value in score_terms(h).items():
            rows.append({"hub": h["hub_code"], "term": TERM_LABELS[term], "points": round(100 * WEIGHTS[term] * value, 1)})
    df = pd.DataFrame(rows)
    return (
        alt.Chart(df)
        .mark_bar()
        .encode(
            y=alt.Y("hub:N", title=None, sort=[h["hub_code"] for h in hubs], axis=alt.Axis(labelOverlap=False)),
            x=alt.X("points:Q", title="score points (PRD §9.4 weights)", scale=alt.Scale(domain=[0, 100])),
            color=alt.Color("term:N", title=None,
                            scale=alt.Scale(domain=list(TERM_LABELS.values()), range=CHART_COLORS[:4]),
                            legend=alt.Legend(orient="top", columns=2)),
            tooltip=["hub", "term", "points"],
        )
        .properties(height=max(120, 46 * len(hubs)))
    )


def render_advice(advice: dict[str, Any], hub_filter: str) -> None:
    hubs = advice.get("hubs", [])
    if not hubs:
        st.info("prescriptive_advice.json is not in the Gold store yet. Run "
                "`processing/batch/run_batch.sh prescriptive_engine`.")
        return
    generated = parse_iso(advice.get("generated_at"))
    st.caption(f"Scored minute {fmt_time(generated, with_date=True)} · MLlib model + speed-layer KPIs · "
               "score = 100 × (0.30·T + 0.30·H + 0.20·W + 0.20·P_ML)")
    shown = [h for h in hubs if hub_filter in ("ALL", h["hub_code"])]
    if not shown:
        st.info(f"No prescriptive advice available for {hub_filter}.")
        return
    cols = st.columns(len(shown))
    for col, hub in zip(cols, shown):
        with col:
            tier = advice_tier(hub)
            st.markdown(f"**{hub['hub_code']}** &nbsp;{tier_badge(tier)}", unsafe_allow_html=True)
            st.altair_chart(gauge(float(hub.get("congestion_score", 0)), tier), width="content")
            st.markdown(
                f"<div class='af-hub-meta'>ML risk 60 m <b>{hub.get('ml_risk_prob_60m', 0):.2f}</b> · "
                f"active {hub.get('active_aircraft_80km', 0)} · holding {hub.get('holding_count', 0)} · "
                f"wx {hub.get('weather_severity_idx', 0):.2f}</div>",
                unsafe_allow_html=True,
            )

    left, right = st.columns([1, 1.25])
    with left:
        st.markdown("##### What drives each score")
        st.altair_chart(contribution_chart(shown), width="stretch")
    with right:
        st.markdown("##### Recommended actions")
        for hub in shown:
            tier = advice_tier(hub)
            st.markdown(f"**{hub['hub_code']}** · {TIER_LABELS.get(tier, tier)} · score {hub.get('congestion_score')}")
            for action in hub.get("recommended_actions", []):
                st.markdown(f"<div class='af-action'>{action}</div>", unsafe_allow_html=True)


def render_hourly(hourly: pd.DataFrame, hub_filter: str) -> None:
    if hourly.empty:
        st.info("hourly_hub_stats is not in the Gold store yet.")
        return
    df = hourly.copy()
    if hub_filter != "ALL":
        df = df[df["hub_code"] == hub_filter]
    df["hour"] = pd.to_datetime(df["tgl"]) + pd.to_timedelta(df["hour_utc"], unit="h")
    df["hour"] = df["hour"].dt.tz_localize("UTC").dt.tz_convert("Asia/Jakarta").dt.tz_localize(None)
    base = alt.Chart(df).encode(
        x=alt.X("hour:T", title="hour (WIB)", axis=alt.Axis(format="%d %b %H:%M")),
        color=alt.Color("hub_code:N", title="hub",
                        scale=alt.Scale(domain=HUB_ORDER, range=CHART_COLORS)),
    )
    lines = base.mark_line(point=True).encode(
        y=alt.Y("avg_active_80km:Q", title="avg aircraft in 80 km"),
        tooltip=["hub_code", "hour:T", "avg_active_80km", "peak_active_80km", "holding_aircraft",
                 "arrival_aircraft", "is_peak_hour"],
    )
    peaks = base.transform_filter("datum.is_peak_hour").mark_point(size=160, shape="diamond", filled=True).encode(
        y="avg_active_80km:Q"
    )
    st.altair_chart((lines + peaks).properties(height=300), width="stretch")
    st.caption("Diamonds mark each hub's peak hour (Spark SQL over batch Silver). "
               "Holding aircraft per hour are in the tooltip.")


def render_correlation(corr: pd.DataFrame, windows: pd.DataFrame, hub_filter: str) -> None:
    if corr.empty:
        st.info("weather_holding_corr is not in the Gold store yet.")
        return
    left, right = st.columns([1, 1.2])
    with left:
        df = corr.copy()
        df["variable"] = df["weather_variable"].map(WEATHER_VARS).fillna(df["weather_variable"])
        df["r_text"] = df["pearson_r"].map(lambda r: "–" if pd.isna(r) else f"{r:.2f}")
        heat = (
            alt.Chart(df)
            .mark_rect()
            .encode(
                x=alt.X("hub_code:N", title=None, sort=["ALL", "CGK", "SIN", "KUL", "DPS", "SUB"]),
                y=alt.Y("variable:N", title=None),
                color=alt.Color("pearson_r:Q", title="Pearson r",
                                scale=alt.Scale(scheme="redblue", domain=[-1, 1], reverse=True)),
                tooltip=["hub_code", "variable", "pearson_r", "n_windows", "weather_min", "weather_max"],
            )
        )
        labels = alt.Chart(df).mark_text(fontSize=11, color="#0b1220", fontWeight="bold").encode(
            x=alt.X("hub_code:N", sort=["ALL", "CGK", "SIN", "KUL", "DPS", "SUB"]),
            y="variable:N",
            text="r_text:N",
        )
        st.altair_chart((heat + labels).properties(height=260), width="stretch")
    with right:
        if windows.empty:
            return
        var = st.selectbox("Weather variable", list(WEATHER_VARS), format_func=WEATHER_VARS.get, index=1,
                           key="corr_var")
        w = windows if hub_filter == "ALL" else windows[windows["hub_code"] == hub_filter]
        scatter = (
            alt.Chart(w)
            .mark_circle(size=55, opacity=0.75)
            .encode(
                x=alt.X(f"{var}:Q", title=WEATHER_VARS[var]),
                y=alt.Y("holding_aircraft:Q", title="holding aircraft per 15 min"),
                color=alt.Color("hub_code:N", title="hub",
                                scale=alt.Scale(domain=HUB_ORDER, range=CHART_COLORS)),
                tooltip=["hub_code", "window_start:T", var, "holding_aircraft", "active_aircraft_80km"],
            )
            .properties(height=260)
        )
        st.altair_chart(scatter, width="stretch")
    st.caption("15-minute windows, holding aircraft vs the as-of Open-Meteo observation. "
               f"<span style='color:{MUTED}'>NULL r means one side was constant.</span>", unsafe_allow_html=True)
