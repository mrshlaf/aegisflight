"""Live anomaly feed (Gold ``anomalies_live``) and the icao24 trajectory lookup on HBase (FR-12 view 2)."""

from __future__ import annotations

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard.components.theme import ANOMALY_LABELS, SEVERITY_COLORS, WIB, fmt_num
from serving.hbase_client import LookupResult

SEVERITY_ORDER = ["CRITICAL", "HIGH", "MEDIUM", "LOW"]


def anomaly_table(anomalies: pd.DataFrame, hub_filter: str) -> pd.DataFrame:
    if anomalies.empty:
        return anomalies
    df = anomalies.copy()
    if hub_filter != "ALL":
        df = df[df["nearest_hub"] == hub_filter]
    df["type"] = df["anomaly_type"].map(ANOMALY_LABELS).fillna(df["anomaly_type"])
    df["detected (WIB)"] = df["detected_at"].dt.tz_convert(WIB).dt.strftime("%H:%M:%S")
    df["severity"] = pd.Categorical(df["severity"], SEVERITY_ORDER, ordered=True)
    df = df.sort_values(["severity", "detected_at"], ascending=[True, False])
    return df


def render_feed(anomalies: pd.DataFrame, hub_filter: str) -> None:
    df = anomaly_table(anomalies, hub_filter)
    if df.empty:
        st.info("No active anomalies in the live snapshot for this filter.")
        return

    counts = df["anomaly_type"].value_counts()
    cols = st.columns(3)
    for col, key in zip(cols, ("HOLDING_PATTERN", "RAPID_DESCENT", "EMERGENCY_SQUAWK")):
        col.metric(ANOMALY_LABELS[key], int(counts.get(key, 0)))

    view = df[["icao24", "callsign", "nearest_hub", "type", "severity", "detected (WIB)",
               "holding_duration_min", "baro_altitude_m", "latitude", "longitude"]].reset_index(drop=True)
    st.dataframe(
        view,
        hide_index=True,
        height=min(380, 40 + 35 * len(view)),
        column_config={
            "icao24": st.column_config.TextColumn("icao24"),
            "nearest_hub": st.column_config.TextColumn("hub"),
            "holding_duration_min": st.column_config.NumberColumn("holding (min)", format="%.1f"),
            "baro_altitude_m": st.column_config.NumberColumn("alt (m)", format="%.0f"),
            "latitude": st.column_config.NumberColumn("lat", format="%.3f"),
            "longitude": st.column_config.NumberColumn("lon", format="%.3f"),
        },
    )


def history_frame(result: LookupResult) -> pd.DataFrame:
    if not result.rows:
        return pd.DataFrame()
    df = pd.DataFrame(result.rows)
    df["time (WIB)"] = pd.to_datetime(df["epoch_ms"], unit="ms", utc=True).dt.tz_convert(WIB)
    return df


def render_lookup(result: LookupResult) -> None:
    if result.error:
        st.error(f"HBase lookup failed on {result.backend}: {result.error}")
        return
    meta = st.columns(4)
    meta[0].metric("Rows returned", len(result.rows))
    meta[1].metric("Scan latency", f"{result.latency_ms:.1f} ms")
    meta[2].metric("Backend", "HBase Thrift" if result.backend == "thrift" else "SQLite mirror")
    meta[3].metric("Row prefix", result.row_prefix)
    if not result.rows:
        st.warning(f"No rows in aircraft_telemetry for icao24 {result.icao24}.")
        return

    df = history_frame(result)
    newest = df.iloc[0]
    st.markdown(
        f"Newest row key <span class='af-code'>{newest['row_key']}</span> "
        f"(salt · icao24 · 9999999999999 − epoch_ms, so the newest position sorts first)",
        unsafe_allow_html=True,
    )

    left, right = st.columns([1.15, 1])
    with left:
        path = [[r["longitude"], r["latitude"], (r["baro_altitude_m"] or 0) * 8]
                for r in reversed(result.rows) if r["longitude"] is not None]
        points = [{"position": p, "alt": r["baro_altitude_m"]} for p, r in zip(path, reversed(result.rows))]
        if path:
            deck = pdk.Deck(
                layers=[
                    pdk.Layer("PathLayer", data=[{"path": path}], get_path="path",
                              get_color=[59, 140, 255, 230], width_min_pixels=3),
                    pdk.Layer("ScatterplotLayer", data=points, get_position="position",
                              get_fill_color=[232, 238, 248, 220], get_radius=900, radius_min_pixels=3),
                ],
                initial_view_state=pdk.ViewState(latitude=path[-1][1], longitude=path[-1][0], zoom=8.2,
                                                 pitch=45, bearing=0),
                map_provider="carto",
                map_style=pdk.map_styles.CARTO_DARK,
            )
            st.pydeck_chart(deck, height=320)
    with right:
        chart = (
            alt.Chart(df)
            .mark_line(point=True, color="#3b8cff")
            .encode(
                x=alt.X("time (WIB):T", title="event time (WIB)"),
                y=alt.Y("baro_altitude_m:Q", title="baro altitude (m)"),
                tooltip=["time (WIB):T", "baro_altitude_m:Q", "velocity_ms:Q", "vertical_rate_ms:Q",
                         "true_track_deg:Q"],
            )
            .properties(height=320)
        )
        st.altair_chart(chart, width="stretch")

    st.dataframe(
        df[["time (WIB)", "latitude", "longitude", "baro_altitude_m", "velocity_ms", "true_track_deg",
            "vertical_rate_ms", "nearest_hub", "distance_km", "callsign", "squawk", "is_holding",
            "is_rapid_descent", "is_emergency_squawk"]],
        hide_index=True,
        height=260,
        column_config={
            "time (WIB)": st.column_config.DatetimeColumn("time (WIB)", format="HH:mm:ss"),
            "latitude": st.column_config.NumberColumn("lat", format="%.4f"),
            "longitude": st.column_config.NumberColumn("lon", format="%.4f"),
            "baro_altitude_m": st.column_config.NumberColumn("alt (m)", format="%.0f"),
            "velocity_ms": st.column_config.NumberColumn("gs (m/s)", format="%.1f"),
            "true_track_deg": st.column_config.NumberColumn("trk (°)", format="%.0f"),
            "vertical_rate_ms": st.column_config.NumberColumn("v/s (m/s)", format="%.1f"),
            "distance_km": st.column_config.NumberColumn("dist (km)", format="%.1f"),
        },
    )
    turn = df["true_track_deg"].diff().abs()
    turn = turn.where(turn <= 180, 360 - turn).sum()
    st.caption(
        f"Cumulative heading change over these {len(df)} positions: {fmt_num(turn, 0, '°')} "
        "(holding is flagged at 360° within 10 minutes inside an 80 km approach zone, below 6,500 m)."
    )
