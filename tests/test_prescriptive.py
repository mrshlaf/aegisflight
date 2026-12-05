"""Tests for the batch layer: PRD §9.4 scoring, the §8.6 advice contract, and the MLlib feature table."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from processing.batch import scoring
from processing.batch.prescriptive_engine import (
    HoldingAircraft,
    HubInputs,
    alternate_hubs,
    build_advice,
    hub_advice,
)
from processing.streaming.geofence import load_hubs

ADVICE_KEYS = {
    "hub_code", "congestion_score", "tier", "ml_risk_prob_60m", "active_aircraft_80km", "holding_count",
    "weather_severity_idx", "recommended_actions",
}


def test_score_rounds_half_up_and_clamps_inputs():
    # 0.20 * 0.225 * 100 = 4.5 -> 5 (Python's round() would give 4)
    assert scoring.congestion_score(0, 0, 0.225, 0.0) == 5
    assert scoring.congestion_score(500, 80, 3.0, 1.7) == 100
    assert scoring.congestion_score(-3, -1, -0.5, -0.2) == 0
    # 22/35 traffic, 4/8 holding, 0.55 weather, 0.68 ML = 58.46
    assert scoring.congestion_score(22, 4, 0.55, 0.68) == 58


@pytest.mark.parametrize("score,tier", [(0, "NORMAL"), (39, "NORMAL"), (40, "HOLD_ADVISORY"),
                                        (69, "HOLD_ADVISORY"), (70, "CRITICAL"), (100, "CRITICAL")])
def test_tier_boundaries(score, tier):
    assert scoring.tier_for(score) == tier


def test_critical_advice_prioritises_long_holdings_and_names_diversion():
    inputs = HubInputs(
        hub_code="CGK", active_aircraft_80km=40, holding_count=9, weather_severity_idx=0.8, ml_risk_prob_60m=0.9,
        holding_aircraft=(HoldingAircraft("GIA402", 11.0), HoldingAircraft("LNI610", 22.4),
                          HoldingAircraft("8a01b2", 16.0)),
        alternate_hub=("SUB", 663.2),
    )
    advice = hub_advice(inputs)
    assert set(advice) == ADVICE_KEYS
    assert advice["tier"] == "CRITICAL" and advice["congestion_score"] == 94
    first = advice["recommended_actions"][0]
    assert "LNI610 (22 menit), 8a01b2 (16 menit)" in first and "GIA402" not in first
    assert any("SUB (663 km)" in a for a in advice["recommended_actions"])
    assert any("Cuaca buruk" in a for a in advice["recommended_actions"])


def test_hold_advisory_names_at_most_three_holdings_longest_first():
    holdings = tuple(HoldingAircraft(f"AC{i}", float(i)) for i in range(1, 6))
    advice = hub_advice(HubInputs("SIN", 20, 4, 0.2, 0.6, holdings))
    assert advice["tier"] == "HOLD_ADVISORY"
    named = [a for a in advice["recommended_actions"] if a.startswith("Pantau pesawat holding")]
    assert [a.split()[3] for a in named] == ["AC5", "AC4", "AC3"]
    assert not any("Cuaca buruk" in a for a in advice["recommended_actions"])


def test_advice_document_matches_prd_contract():
    doc = build_advice(datetime(2026, 12, 5, 14, 20, tzinfo=timezone(timedelta(hours=7))),
                       [HubInputs("DPS", 3, 0, 0.1, 0.123)])
    assert doc["generated_at"] == "2026-12-05T07:20:00Z"
    (hub,) = doc["hubs"]
    assert hub["tier"] == "NORMAL" and hub["ml_risk_prob_60m"] == 0.12
    assert isinstance(hub["congestion_score"], int) and hub["recommended_actions"]


def test_alternate_hub_is_nearest_other_hub():
    alt = alternate_hubs(load_hubs())
    assert alt["SIN"][0] == "KUL" and alt["KUL"][0] == "SIN"
    assert alt["DPS"][0] == "SUB"
    assert 280 < alt["SIN"][1] < 320


# --------------------------------------------------------------------------------------------
# Feature table (PySpark)
# --------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("aegisflight-batch-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


T0 = datetime(2026, 12, 5, 10, 0, tzinfo=timezone.utc)


def _pos(icao, minute, holding=False, in_zone=True):
    t = T0 + timedelta(minutes=minute, seconds=5)
    return (icao, "TST1", "Indonesia", t, -6.2, 106.7, 2000.0, 120.0, 90.0, -2.0, "2145", False, "CGK",
            12.0 if in_zone else 150.0, in_zone, holding, False, False, t.strftime("%Y-%m-%d"),
            "CGK" if in_zone else "ENROUTE")


def test_feature_table_grid_label_and_weather_asof(spark):
    from processing.batch.features import LABEL_COLUMN, build_feature_table
    from storage.parquet_schema import silver_telemetry_schema, weather_latest_schema

    rows = [_pos("a00000", 0), _pos("a00001", 90), _pos("b00000", 20, in_zone=False)]
    # minute 45: 35 aircraft in the zone, 8 of them holding
    rows += [_pos(f"c{i:05d}", 45, holding=i < 8) for i in range(35)]
    silver = spark.createDataFrame(rows, silver_telemetry_schema())
    weather = spark.createDataFrame(
        [("CGK", T0 + timedelta(minutes=50), 10.0, 20.0, 9.0, 2000.0, 95, 0.9),
         ("CGK", T0 + timedelta(minutes=60), 5.0, 8.0, 0.0, 10000.0, 1, 0.1)],
        weather_latest_schema(),
    )
    table = build_feature_table(spark, silver, weather, ["CGK", "SIN"])
    got = {(r["hub_code"], (r["ts"] - int(T0.timestamp())) // 60): r for r in table.collect()}

    assert len(got) == 2 * 91  # complete grid: 2 hubs x minutes 0..90
    assert got[("CGK", 20)]["active_aircraft_80km"] == 0 and got[("CGK", 20)]["inbound_aircraft_250km"] == 1
    assert got[("CGK", 45)]["active_aircraft_80km"] == 35 and got[("CGK", 45)]["holding_count"] == 8
    # T = 1, H = 1, W = 0.9 (first weather observation, back-filled): (0.30 + 0.30 + 0.18) / 0.80
    assert got[("CGK", 45)]["pressure_idx"] == pytest.approx(0.975)
    # label = 1 when minute 45 lies in [t+30, t+60]; defined only while t+60 <= last minute (90)
    assert [got[("CGK", m)][LABEL_COLUMN] for m in (0, 15, 16, 30)] == [1.0, 1.0, 0.0, 0.0]
    assert got[("CGK", 31)][LABEL_COLUMN] is None
    assert got[("SIN", 10)][LABEL_COLUMN] == 0.0
    # weather as-of: before the first observation take the first; afterwards the latest prior one
    assert got[("CGK", 10)]["weather_severity_idx"] == 0.9
    assert got[("CGK", 58)]["weather_severity_idx"] == 0.9
    assert got[("CGK", 70)]["weather_severity_idx"] == 0.1
    assert got[("SIN", 70)]["weather_severity_idx"] == 0.0 and got[("SIN", 70)]["visibility_m"] == 10000.0
