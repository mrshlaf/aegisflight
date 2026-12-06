"""Light-surface readability, missing advice, and stable chart identities."""

from __future__ import annotations

from xml.etree import ElementTree as ET

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from dashboard.components import benchmark_view, prescriptive_panel, theme


def _styles(element):
    return dict(part.split(":", 1) for part in element.get("style", "").split(";") if part)


def _contrast(foreground, background):
    def luminance(color):
        channels = [int(color[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        linear = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in channels]
        return sum(c * weight for c, weight in zip(linear, (0.2126, 0.7152, 0.0722)))

    a, b = sorted((luminance(foreground), luminance(background)))
    return (b + 0.05) / (a + 0.05)


@pytest.mark.parametrize("tier,score,label", [
    ("NORMAL", 0, "NORMAL"),
    ("HOLD_ADVISORY", 64, "HOLD ADVISORY"),
    ("CRITICAL", 94, "CRITICAL"),
    ("UNRECOGNIZED", 42, "UNKNOWN"),
])
def test_hub_card_preserves_scores_and_explains_tiers(tier, score, label):
    advice = {"tier": tier, "congestion_score": score}
    card = ET.fromstring(theme.hub_card("SIN", advice, {}, {}))
    badge = card.find(".//span[@class='af-tier']")
    value = card.find(".//span[@class='af-hub-score']")
    assert card.find(".//span[@class='af-hub-code']").text == "SIN"
    assert value.text == str(score)
    assert badge.text == label
    assert theme.TIER_LABELS[theme.advice_tier(advice)] == label
    assert _styles(card)["background"] == _styles(badge)["background"]
    assert _styles(value)["color"] == _styles(badge)["color"]
    assert _contrast(_styles(badge)["color"], _styles(card)["background"]) >= 4.5


def test_missing_advice_is_neutral_not_normal():
    card = ET.fromstring(theme.hub_card("CGK", {}, {}, {}))
    normal = ET.fromstring(theme.hub_card("CGK", {"tier": "NORMAL", "congestion_score": 0}, {}, {}))
    unknown = ET.fromstring(theme.hub_card("CGK", {"tier": "FUTURE", "congestion_score": 42}, {}, {}))
    assert theme.advice_tier({}) == "NO_DATA"
    assert card.find(".//span[@class='af-tier']").text == "NO DATA"
    assert card.find(".//span[@class='af-hub-score']").text == "–"
    assert _styles(card)["background"] != _styles(normal)["background"]
    assert _styles(card)["background"] == _styles(unknown)["background"]
    assert [el.text for el in card.findall(".//div[@class='af-hub-meta']")] == [
        "live: – in 80 km · – holding", "wx: gust – · rain – · vis – · idx –",
    ]


def test_hub_details_preserve_zero_and_convert_visibility():
    card = ET.fromstring(theme.hub_card(
        "CGK", {"tier": "NORMAL", "congestion_score": 0},
        {"active_aircraft_80km": 0, "holding_count": 0},
        {"wind_gusts_kmh": 12, "precipitation_mm": 0, "visibility_m": 1500, "weather_severity_idx": 0},
    ))
    assert [el.text for el in card.findall(".//div[@class='af-hub-meta']")] == [
        "live: 0 in 80 km · 0 holding", "wx: gust 12 km/h · rain 0.0 mm · vis 1.5 km · idx 0.00",
    ]


def test_tier_badges_are_distinct_and_readable_on_light_surfaces():
    fills = set()
    for tier in ("NORMAL", "HOLD_ADVISORY", "CRITICAL"):
        badge = ET.fromstring(theme.tier_badge(tier))
        style = _styles(badge)
        fills.add(style["background"])
        assert _contrast(style["color"], style["background"]) >= 4.5
    assert len(fills) == 3
    assert ET.fromstring(theme.tier_badge("FUTURE")).text == "UNKNOWN"
    for surface in (theme.PANEL, theme.BG, theme.NEUTRAL_BG, *fills):
        for text in (theme.TEXT, theme.MUTED):
            assert _contrast(text, surface) >= 4.5
    for accent in (theme.BLUE, theme.BLUE_SOFT, *theme.SEVERITY_COLORS.values()):
        assert _contrast(accent, theme.PANEL) >= 4.5


def _data(spec, node):
    data = node.get("data", spec.get("data"))
    return data["values"] if "values" in data else spec["datasets"][data["name"]]


def test_gauge_keeps_score_and_readable_center():
    spec = prescriptive_panel.gauge(64, "HOLD_ADVISORY").to_dict()
    arc, text = spec["layer"]
    assert {row["part"]: row["value"] for row in _data(spec, arc)} == {"score": 64, "rest": 36}
    assert _data(spec, text) == [{"t": "64"}]
    assert _contrast(text["mark"]["color"], theme.PANEL) >= 4.5


def test_advisor_filter_without_advice_reports_empty_state():
    app = AppTest.from_string('''
from dashboard.components.prescriptive_panel import render_advice
render_advice({"hubs": [{"hub_code": "SIN", "tier": "NORMAL", "congestion_score": 0}]}, "CGK")
''').run()
    assert not app.exception
    assert [info.value for info in app.info] == ["No prescriptive advice available for CGK."]


def test_empty_advisor_retains_missing_store_message():
    app = AppTest.from_string('''
from dashboard.components.prescriptive_panel import render_advice
render_advice({"hubs": []}, "ALL")
''').run()
    assert not app.exception
    assert "prescriptive_advice.json is not in the Gold store yet" in app.info[0].value


@pytest.fixture
def chart_sink(monkeypatch):
    charts = []
    monkeypatch.setattr(prescriptive_panel.st, "altair_chart", lambda chart, **kwargs: charts.append(chart.to_dict()))
    monkeypatch.setattr(prescriptive_panel.st, "selectbox", lambda label, options, **kwargs: options[kwargs.get("index", 0)])
    return charts


def _color_mapping(spec, field):
    encoding = spec.get("encoding", {}).get("color", {})
    if encoding.get("field") == field:
        scale = encoding["scale"]
        return dict(zip(scale["domain"], scale["range"]))
    for layer in spec.get("layer", []):
        result = _color_mapping(layer, field)
        if result is not None:
            return result
    return None


@pytest.mark.parametrize("hub_filter", ["SIN", "SUB"])
def test_hourly_and_scatter_keep_hub_color_when_filtered(chart_sink, hub_filter):
    hourly = pd.DataFrame([
        {"hub_code": hub, "tgl": "2026-12-05", "hour_utc": hour, "avg_active_80km": 4 + hour,
         "peak_active_80km": 8, "holding_aircraft": 1, "arrival_aircraft": 2, "is_peak_hour": hour == 1}
        for hub in ("CGK", "SIN", "SUB") for hour in (0, 1)
    ])
    corr = pd.DataFrame([
        {"hub_code": hub, "weather_variable": "wind_gusts_kmh", "pearson_r": 0.4,
         "n_windows": 2, "weather_min": 5, "weather_max": 20}
        for hub in ("CGK", "SIN", "SUB")
    ])
    windows = pd.DataFrame([
        {"hub_code": hub, "wind_gusts_kmh": gust, "holding_aircraft": 1, "active_aircraft_80km": 8,
         "window_start": "2026-12-05T00:00:00Z"}
        for hub in ("CGK", "SIN", "SUB") for gust in (5, 20)
    ])
    mappings = []
    for selected in ("ALL", hub_filter):
        prescriptive_panel.render_hourly(hourly, selected)
        hourly_spec = chart_sink[-1]
        prescriptive_panel.render_correlation(corr, windows, selected)
        scatter_spec = chart_sink[-1]
        hourly_mapping = _color_mapping(hourly_spec, "hub_code")
        scatter_mapping = _color_mapping(scatter_spec, "hub_code")
        assert set(hourly_mapping) == set(theme.HUB_ORDER)
        assert len(set(hourly_mapping.values())) == len(theme.HUB_ORDER)
        assert hourly_mapping == scatter_mapping
        mappings.append(hourly_mapping)
        if selected != "ALL":
            assert {row["hub_code"] for row in _data(scatter_spec, scatter_spec)} == {hub_filter}
    assert mappings[0][hub_filter] == mappings[1][hub_filter]


def test_score_terms_keep_colors_when_hubs_are_removed():
    hubs = [
        {"hub_code": "SIN", "active_aircraft_80km": 14, "holding_count": 2,
         "weather_severity_idx": 0.3, "ml_risk_prob_60m": 0.4},
        {"hub_code": "SUB", "active_aircraft_80km": 0, "holding_count": 0},
    ]
    all_hubs = prescriptive_panel.contribution_chart(hubs).to_dict()
    subset = prescriptive_panel.contribution_chart(hubs[1:]).to_dict()
    mapping = _color_mapping(all_hubs, "term")
    assert set(mapping) == set(prescriptive_panel.TERM_LABELS.values())
    assert len(set(mapping.values())) == 4
    assert _color_mapping(subset, "term") == mapping


def test_health_series_keep_colors_with_missing_observations(chart_sink):
    batch = pd.DataFrame([
        {"batch_id": 1, "duration_s": 2.0, "e2e_latency_ms_avg": 4000, "e2e_latency_ms_p95": 6000, "rows": 100},
        {"batch_id": 2, "duration_s": 3.0, "e2e_latency_ms_avg": 5000, "e2e_latency_ms_p95": 7000, "rows": 200},
    ])
    benchmark_view.render_health({}, batch, [])
    full = _color_mapping(chart_sink[-1], "series")
    assert set(full) == {"batch duration (s)", "latency avg (s)", "latency p95 (s)"}
    assert len(set(full.values())) == 3
    batch["e2e_latency_ms_p95"] = float("nan")
    benchmark_view.render_health({}, batch.iloc[1:], [])
    assert _color_mapping(chart_sink[-1], "series") == full
