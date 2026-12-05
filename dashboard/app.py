"""AegisFlight 3D radar and runway advisor console (Streamlit + PyDeck, PRD FR-12).

    streamlit run dashboard/app.py                  # from the repo root
    docker compose up -d dashboard                   # http://localhost:8501

All data comes through ``serving.serving_repo.ServingRepository`` (Gold store, benchmark results,
HBase narrow scans). The dashboard never opens Silver, Bronze or the replay seed.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd
import streamlit as st
from streamlit.errors import StreamlitAPIException

from dashboard.components import anomaly_panel, benchmark_view, prescriptive_panel, radar_map
from dashboard.components.theme import (
    BLUE,
    TIER_COLORS,
    age_seconds,
    fmt_int,
    fmt_num,
    fmt_time,
    inject_css,
    kpi_card,
    parse_iso,
    tier_badge,
)
from serving.hbase_client import LookupResult
from serving.serving_repo import LiveSnapshot, ServingRepository

RENDER_LOG = ROOT / "logs" / "dashboard_render.log"
HUB_ORDER = ["CGK", "SIN", "KUL", "DPS", "SUB"]

st.set_page_config(page_title="AegisFlight · SEA Airspace Console", page_icon="✈", layout="wide")
inject_css()


@st.cache_resource
def get_repo() -> ServingRepository:
    return ServingRepository()


@st.cache_data(ttl=5, show_spinner=False)
def load_live() -> LiveSnapshot:
    return get_repo().live_snapshot()


@st.cache_data(ttl=60, show_spinner=False)
def load_batch() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    repo = get_repo()
    return repo.hourly_hub_stats(), repo.weather_holding_corr(), repo.weather_holding_windows()


@st.cache_data(ttl=5, show_spinner=False)
def load_batch_log() -> pd.DataFrame:
    return get_repo().batch_log()


@st.cache_data(ttl=5, show_spinner=False)
def lookup(icao24: str, limit: int) -> LookupResult:
    return get_repo().aircraft_history(icao24, limit)


@st.cache_data(ttl=3600, show_spinner=False)
def load_hubs() -> list[dict]:
    return get_repo().hubs()


def record_render(view: str, started: float) -> None:
    ms = (time.perf_counter() - started) * 1000.0
    st.session_state.setdefault("render_ms", []).append(ms)
    st.session_state["render_ms"] = st.session_state["render_ms"][-500:]
    try:
        RENDER_LOG.parent.mkdir(parents=True, exist_ok=True)
        with RENDER_LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({"view": view, "ms": round(ms, 1), "at": time.time()}) + "\n")
    except OSError:
        pass


def advice_by_hub(snap: LiveSnapshot) -> dict[str, dict]:
    return {h["hub_code"]: h for h in snap.advice.get("hubs", [])}


def kpis_by_hub(snap: LiveSnapshot) -> dict[str, dict]:
    if snap.hub_kpis.empty:
        return {}
    return {r["hub_code"]: r for r in snap.hub_kpis.to_dict("records")}


def header(snap: LiveSnapshot) -> None:
    updated = parse_iso(snap.metrics.get("updated_at"))
    age = age_seconds(updated)
    live = age is not None and age < 60
    dot = "#2f9bff" if live else "#ff4d4f"
    state = "LIVE" if live else ("STALE" if updated else "NO DATA")
    backend = snap.metrics.get("telemetry", {}).get("hbase_backend", "–")
    advice_time = parse_iso(snap.advice.get("generated_at"))
    pills = [
        f'<span class="af-pill"><span class="af-dot" style="background:{dot}"></span><b>{state}</b>'
        + (f" · {age:.0f} s" if age is not None else "") + "</span>",
        f'<span class="af-pill">event time <b>{fmt_time(snap.data_time)}</b></span>',
        f'<span class="af-pill">HBase <b>{backend}</b></span>',
        f'<span class="af-pill">advice <b>{fmt_time(advice_time)}</b></span>',
        f'<span class="af-pill">serving read <b>{snap.load_ms:.0f} ms</b></span>',
    ]
    st.markdown(
        '<div class="af-header"><div><div class="af-title">Aegis<span>Flight</span> · SEA Airspace Console</div>'
        '<div class="af-sub">ADS-B telemetry, anomaly detection and runway congestion advisor · '
        'CGK SIN KUL DPS SUB</div></div>'
        f'<div class="af-pills">{"".join(pills)}</div></div>',
        unsafe_allow_html=True,
    )


def kpi_strip(snap: LiveSnapshot, hub_filter: str) -> None:
    ac = snap.aircraft
    an = snap.anomalies
    if hub_filter != "ALL":
        ac = ac[ac["nearest_hub"] == hub_filter] if not ac.empty else ac
        an = an[an["nearest_hub"] == hub_filter] if not an.empty else an
    in_zone = int((ac["in_approach_zone"] & ~ac["on_ground"]).sum()) if not ac.empty else 0
    types = an["anomaly_type"].value_counts() if not an.empty else pd.Series(dtype=int)
    hubs = [h for h in snap.advice.get("hubs", []) if hub_filter in ("ALL", h["hub_code"])]
    top = max(hubs, key=lambda h: h.get("congestion_score", 0)) if hubs else None
    tel = snap.metrics.get("telemetry", {})
    cards = [
        kpi_card("Aircraft tracked", fmt_int(len(ac)), "latest position per icao24"),
        kpi_card("In approach zones", fmt_int(in_zone), "airborne within 80 km", BLUE),
        kpi_card("Holding patterns", fmt_int(types.get("HOLDING_PATTERN", 0)), "≥ 360° turn in 10 min", "#f5c542"),
        kpi_card("Rapid descents", fmt_int(types.get("RAPID_DESCENT", 0)), "vertical rate < −15 m/s", "#ff8a3d"),
        kpi_card("Emergency squawks", fmt_int(types.get("EMERGENCY_SQUAWK", 0)), "7500 · 7600 · 7700", "#ff4d4f"),
        kpi_card(
            "Highest congestion",
            f"{top['hub_code']} {top['congestion_score']}" if top else "–",
            top["tier"].replace("_", " ") if top else "no advice yet",
            TIER_COLORS.get(top["tier"]) if top else None,
        ),
        kpi_card("Last micro-batch", fmt_num(tel.get("duration_s"), 2, " s"),
                 f"latency {fmt_num((tel.get('e2e_latency_ms_avg') or 0) / 1000, 1, ' s')}"),
    ]
    cols = st.columns(len(cards))
    for col, card in zip(cols, cards):
        col.markdown(card, unsafe_allow_html=True)


def hub_cards(snap: LiveSnapshot, hub_filter: str) -> None:
    advice = advice_by_hub(snap)
    kpis = kpis_by_hub(snap)
    weather = {r["hub_code"]: r for r in snap.weather.to_dict("records")} if not snap.weather.empty else {}
    codes = [c for c in HUB_ORDER if hub_filter in ("ALL", c)]
    codes.sort(key=lambda c: -(advice.get(c, {}).get("congestion_score") or 0))
    for code in codes:
        a = advice.get(code, {})
        k = kpis.get(code, {})
        w = weather.get(code, {})
        tier = a.get("tier", "NORMAL")
        color = TIER_COLORS.get(tier, BLUE)
        st.markdown(
            f'<div class="af-hub" style="border-left-color:{color}">'
            f'<div class="af-hub-top"><span class="af-hub-code">{code}</span>'
            f'<span class="af-hub-score" style="color:{color}">{a.get("congestion_score", "–")}</span></div>'
            f'{tier_badge(tier)}'
            f'<div class="af-hub-meta">live: {fmt_int(k.get("active_aircraft_80km"))} in 80 km · '
            f'{fmt_int(k.get("holding_count"))} holding</div>'
            f'<div class="af-hub-meta">wx: gust {fmt_num(w.get("wind_gusts_kmh"), 0, " km/h")} · '
            f'rain {fmt_num(w.get("precipitation_mm"), 1, " mm")} · vis {fmt_num(w["visibility_m"] / 1000 if w.get("visibility_m") is not None else None, 1, " km")}'
            f' · idx {fmt_num(w.get("weather_severity_idx"), 2)}</div></div>',
            unsafe_allow_html=True,
        )


def selected_panel(icao24: str, limit: int) -> LookupResult | None:
    if not icao24:
        st.caption("Click an aircraft on the radar to pull its trajectory from HBase.")
        return None
    result = lookup(icao24, limit)
    if result.error:
        st.error(f"HBase lookup failed: {result.error}")
        return result
    first = result.rows[0] if result.rows else {}
    st.markdown(
        f"**Selected {first.get('callsign') or ''}** <span class='af-code'>{icao24}</span> · "
        f"{len(result.rows)} HBase rows in {result.latency_ms:.1f} ms ({result.backend}) · "
        f"prefix <span class='af-code'>{result.row_prefix}</span>",
        unsafe_allow_html=True,
    )
    if st.button("Clear selection", key="clear_sel"):
        st.session_state["lookup_icao"] = ""
        st.rerun()
    return result


with st.sidebar:
    st.markdown("### AegisFlight")
    hub_filter = st.radio("Hub", ["ALL", *HUB_ORDER], horizontal=True,
                          format_func=lambda c: "All SEA" if c == "ALL" else c)
    auto = st.toggle("Auto refresh", value=True)
    interval = st.select_slider("Refresh every (s)", options=[3, 5, 10, 15, 30], value=5)
    st.markdown("#### Radar layers")
    show_arcs = st.toggle("Approach arcs", value=True)
    show_stems = st.toggle("Altitude stems", value=True)
    show_geofence = st.toggle("Geofence rings", value=True)
    alt_x = st.slider("Altitude exaggeration", 1, 25, 10)
    trail_limit = st.slider("HBase history rows", 10, 50, 20, step=5)
    st.markdown("---")
    st.caption("Serving layer reads only data/gold, benchmarks/results and config/, "
               "plus HBase prefix scans by icao24.")

st.session_state.setdefault("lookup_icao", "")
run_every = interval if auto else None

header(load_live())

tabs = st.tabs(["Live 3D Airspace Radar", "Anomaly Feed & Aircraft Lookup", "Prescriptive Runway Advisor",
                "Pipeline Health & Benchmarks"])


@st.fragment(run_every=run_every)
def radar_view() -> None:
    started = time.perf_counter()
    snap = load_live()
    if snap.aircraft.empty and snap.hub_kpis.empty:
        st.warning("The speed layer has not written Gold snapshots yet. Start the stack with the "
                   "spark-streaming override and a producer (see README).")
    kpi_strip(snap, hub_filter)
    left, right = st.columns([4.2, 1])
    with left:
        trail = None
        icao = st.session_state.get("lookup_icao", "")
        if icao:
            res = lookup(icao, trail_limit)
            trail = res.rows if not res.error else None
        aircraft = snap.aircraft.sort_values("icao24") if not snap.aircraft.empty else snap.aircraft
        deck = radar_map.build_radar(
            aircraft, load_hubs(), advice_by_hub(snap), kpis_by_hub(snap), hub_filter=hub_filter,
            trail=trail, alt_exaggeration=float(alt_x), show_arcs=show_arcs, show_stems=show_stems,
            show_geofence=show_geofence,
        )
        event = st.pydeck_chart(deck, height=560, on_select="rerun", selection_mode="single-object", key="radar")
        selection = event.selection if event and event.selection else {}
        picked_idx = tuple((selection.get("indices") or {}).get("aircraft", []))
        objs = (selection.get("objects") or {}).get("aircraft", [])
        if picked_idx and picked_idx != st.session_state.get("radar_idx") and objs and objs[0].get("icao24"):
            st.session_state["radar_idx"] = picked_idx
            st.session_state["lookup_icao"] = objs[0]["icao24"]
            try:
                st.rerun(scope="fragment")
            except StreamlitAPIException:
                st.rerun()
        st.markdown(radar_map.legend_html(), unsafe_allow_html=True)
        st.caption(f"{radar_map.last_seen_note(snap.aircraft)} · altitude ×{alt_x} for visibility")
    with right:
        st.markdown("##### Hubs by congestion")
        hub_cards(snap, hub_filter)
        selected_panel(st.session_state.get("lookup_icao", ""), trail_limit)
    record_render("radar", started)


def _set_lookup_from_text() -> None:
    st.session_state["lookup_icao"] = st.session_state.get("icao_text", "").strip().lower()


def _set_lookup_from_pick() -> None:
    choice = st.session_state.get("ac_pick", "–")
    if choice and choice != "–":
        st.session_state["lookup_icao"] = choice.split("·")[-1].strip()


@st.fragment(run_every=run_every)
def anomalies_and_lookup() -> None:
    started = time.perf_counter()
    snap = load_live()
    st.markdown("##### Live anomaly feed")
    anomaly_panel.render_feed(snap.anomalies, hub_filter)

    st.markdown("---")
    st.markdown("##### Aircraft lookup on HBase `aircraft_telemetry`")
    c1, c2 = st.columns([1, 2])
    with c1:
        st.text_input("icao24", key="icao_text", placeholder="e.g. 8a01b2", on_change=_set_lookup_from_text)
    with c2:
        options = []
        if not snap.aircraft.empty:
            ac = snap.aircraft.sort_values(["is_emergency_squawk", "is_rapid_descent", "is_holding"], ascending=False)
            options = [f"{r.callsign or 'UNKNOWN'} · {r.icao24}" for r in ac.head(300).itertuples()]
        st.selectbox("or pick a tracked aircraft (anomalies first)", ["–", *options], key="ac_pick",
                     on_change=_set_lookup_from_pick)
    icao = st.session_state.get("lookup_icao", "")
    if icao:
        anomaly_panel.render_lookup(lookup(icao, trail_limit))
    else:
        st.caption("Select a row in the feed, click an aircraft on the radar, or enter an icao24.")
    record_render("anomalies", started)


@st.fragment(run_every=run_every)
def health_view() -> None:
    started = time.perf_counter()
    snap = load_live()
    benchmark_view.render_health(snap.metrics, load_batch_log(), st.session_state.get("render_ms", []))
    record_render("health", started)


with tabs[0]:
    radar_view()

with tabs[1]:
    anomalies_and_lookup()

with tabs[2]:
    page_started = time.perf_counter()
    snap = load_live()
    st.markdown("##### Congestion score per hub")
    prescriptive_panel.render_advice(snap.advice, hub_filter)
    hourly, corr, windows = load_batch()
    st.markdown("---")
    st.markdown("##### Hourly traffic profile (batch layer)")
    prescriptive_panel.render_hourly(hourly, hub_filter)
    st.markdown("##### Weather vs holding (batch layer)")
    prescriptive_panel.render_correlation(corr, windows, hub_filter)
    record_render("prescriptive", page_started)

with tabs[3]:
    health_view()
    st.markdown("---")
    st.markdown("##### Benchmarks")
    benchmark_view.render_benchmarks(get_repo())
