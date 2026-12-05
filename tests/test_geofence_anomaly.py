"""Unit tests for Haversine geofencing (FR-05) and the anomaly engine (FR-06)."""

from __future__ import annotations

import math

import pytest

from processing.streaming.anomaly_detector import (
    ANOMALY_HOLDING,
    ANOMALY_RAPID_DESCENT,
    ANOMALY_SQUAWK,
    AirspaceState,
    HoldingTracker,
    anomaly_severity,
    heading_delta_deg,
    is_emergency_squawk,
    is_rapid_descent,
)
from processing.streaming.geofence import (
    ENROUTE_REGION,
    Hub,
    haversine_km,
    load_hubs,
    nearest_hub,
    region_for,
)

HUBS = load_hubs()
CGK = next(h for h in HUBS if h.hub_code == "CGK")


def offset_point(lat: float, lon: float, bearing_deg: float, distance_km: float) -> tuple[float, float]:
    """Exact destination point on the R=6371 km sphere (reference for the ±0.5 km check)."""
    r = 6371.0
    d = distance_km / r
    b = math.radians(bearing_deg)
    p1, l1 = math.radians(lat), math.radians(lon)
    p2 = math.asin(math.sin(p1) * math.cos(d) + math.cos(p1) * math.sin(d) * math.cos(b))
    l2 = l1 + math.atan2(math.sin(b) * math.sin(d) * math.cos(p1), math.cos(d) - math.sin(p1) * math.sin(p2))
    return math.degrees(p2), math.degrees(l2)


# ------------------------------------------------------------------ Haversine & geofence


def test_hubs_loaded_from_config():
    assert [h.hub_code for h in HUBS] == ["CGK", "SIN", "KUL", "DPS", "SUB"]
    assert all(h.approach_radius_km == 80.0 for h in HUBS)


def test_haversine_one_degree_on_equator():
    assert haversine_km(0.0, 0.0, 0.0, 1.0) == pytest.approx(111.195, abs=0.01)


def test_haversine_zero_and_symmetric():
    assert haversine_km(CGK.latitude, CGK.longitude, CGK.latitude, CGK.longitude) == 0.0
    a = haversine_km(-6.125556, 106.655833, 1.350189, 103.994433)
    b = haversine_km(1.350189, 103.994433, -6.125556, 106.655833)
    assert a == pytest.approx(b)


@pytest.mark.parametrize("distance", [5.0, 30.0, 79.5, 120.0, 400.0])
@pytest.mark.parametrize("bearing", [0.0, 77.0, 180.0, 260.0])
def test_haversine_matches_reference_within_half_km(distance, bearing):
    lat, lon = offset_point(CGK.latitude, CGK.longitude, bearing, distance)
    assert haversine_km(CGK.latitude, CGK.longitude, lat, lon) == pytest.approx(distance, abs=0.5)


def test_cgk_to_sin_great_circle():
    # independent reference: spherical law of cosines on the same 6371 km sphere
    p1, l1, p2, l2 = map(math.radians, (-6.125556, 106.655833, 1.350189, 103.994433))
    reference = 6371.0 * math.acos(math.sin(p1) * math.sin(p2) + math.cos(p1) * math.cos(p2) * math.cos(l2 - l1))
    assert reference == pytest.approx(882.2, abs=0.1)
    assert haversine_km(-6.125556, 106.655833, 1.350189, 103.994433) == pytest.approx(reference, abs=0.5)


def test_nearest_hub_and_zone_boundary():
    inside = offset_point(CGK.latitude, CGK.longitude, 90.0, 79.0)
    outside = offset_point(CGK.latitude, CGK.longitude, 90.0, 81.0)
    hub, dist, zone = nearest_hub(*inside, HUBS)
    assert (hub, zone) == ("CGK", True) and dist == pytest.approx(79.0, abs=0.01)
    hub, dist, zone = nearest_hub(*outside, HUBS)
    assert (hub, zone) == ("CGK", False)
    assert region_for(hub, zone) == ENROUTE_REGION
    assert region_for("CGK", True) == "CGK"


@pytest.mark.parametrize(
    "lat,lon,expected",
    [(1.36, 103.99, "SIN"), (2.74, 101.70, "KUL"), (-8.74, 115.16, "DPS"), (-7.38, 112.78, "SUB")],
)
def test_nearest_hub_each_airport(lat, lon, expected):
    assert nearest_hub(lat, lon, HUBS)[0] == expected


def test_load_hubs_falls_back_when_file_missing(tmp_path):
    hubs = load_hubs(tmp_path / "missing.json")
    assert len(hubs) == 5 and isinstance(hubs[0], Hub)


# ------------------------------------------------------------------ stateless detectors


@pytest.mark.parametrize("prev,curr,expected", [(350, 10, 20), (10, 350, 20), (90, 270, 180), (0, 0, 0), (45, 90, 45)])
def test_heading_delta_wraps_shortest_angle(prev, curr, expected):
    assert heading_delta_deg(prev, curr) == pytest.approx(expected)


def test_rapid_descent_threshold():
    assert is_rapid_descent(-15.1)
    assert not is_rapid_descent(-15.0)
    assert not is_rapid_descent(-3.0)
    assert not is_rapid_descent(None)


@pytest.mark.parametrize("code,expected", [("7500", True), ("7600", True), ("7700", True), ("2145", False),
                                           (None, False), (" 7700 ", True)])
def test_emergency_squawk(code, expected):
    assert is_emergency_squawk(code) is expected


def test_severity_rules():
    assert anomaly_severity(ANOMALY_SQUAWK, squawk="7700") == "CRITICAL"
    assert anomaly_severity(ANOMALY_SQUAWK, squawk="7600") == "HIGH"
    assert anomaly_severity(ANOMALY_RAPID_DESCENT, vertical_rate_ms=-30.0) == "HIGH"
    assert anomaly_severity(ANOMALY_RAPID_DESCENT, vertical_rate_ms=-16.0) == "MEDIUM"
    assert anomaly_severity(ANOMALY_HOLDING, holding_duration_min=16.0) == "HIGH"
    assert anomaly_severity(ANOMALY_HOLDING, holding_duration_min=3.0) == "MEDIUM"


# ------------------------------------------------------------------ holding pattern (360° / 10 min)


def feed_turn(tracker, icao="8a01b2", start=0.0, step_s=10.0, step_deg=30.0, n=13, zone=True, alt=3000.0,
              on_ground=False):
    result = None
    for i in range(n):
        result = tracker.update(icao, start + i * step_s, (i * step_deg) % 360, zone, on_ground, alt)
    return result


def test_holding_detected_after_full_circle():
    # 12 turns of 30° = 360° in 2 minutes inside CGK approach zone below 6,500 m
    result = feed_turn(HoldingTracker(), n=13)
    assert result.is_holding
    assert result.cumulative_turn_deg == pytest.approx(360.0)


def test_not_holding_before_full_circle():
    assert not feed_turn(HoldingTracker(), n=12).is_holding  # 330°


def test_straight_flight_with_jitter_is_not_holding():
    tracker = HoldingTracker()
    result = None
    for i in range(60):  # 10 minutes, heading jitter ±2°
        result = tracker.update("abc123", i * 10.0, 248.0 + (2 if i % 2 else -2), True, False, 3000.0)
    assert not result.is_holding


def test_holding_requires_approach_zone_altitude_and_airborne():
    assert not feed_turn(HoldingTracker(), zone=False).is_holding
    assert not feed_turn(HoldingTracker(), alt=7000.0).is_holding
    assert not feed_turn(HoldingTracker(), on_ground=True).is_holding


def test_turns_spread_beyond_ten_minutes_do_not_count():
    # 30° every 60 s: a full circle needs 12 min, the 10-minute window only ever holds 300°
    result = feed_turn(HoldingTracker(), step_s=60.0, n=16)
    assert not result.is_holding


def test_out_of_order_points_are_sorted():
    tracker = HoldingTracker()
    order = list(range(13))
    order[3], order[7] = order[7], order[3]
    result = None
    for i in order:
        result = tracker.update("x", i * 10.0, (i * 30.0) % 360, True, False, 3000.0)
    assert result.is_holding and result.cumulative_turn_deg == pytest.approx(360.0)


def test_holding_duration_grows_and_resets_when_leaving_zone():
    tracker = HoldingTracker()
    first = feed_turn(tracker, n=13)
    later = feed_turn(tracker, start=130.0, n=30)  # keep circling for 5 more minutes
    assert first.is_holding and later.is_holding
    assert later.holding_duration_min > first.holding_duration_min
    assert not tracker.update("8a01b2", 500.0, 0.0, False, False, 3000.0).is_holding
    assert not tracker.update("8a01b2", 510.0, 30.0, True, False, 3000.0).is_holding


def test_tracker_state_roundtrip():
    tracker = HoldingTracker()
    feed_turn(tracker, n=10)
    clone = HoldingTracker()
    clone.load_dict(tracker.to_dict())
    assert feed_turn(clone, start=100.0, n=4).is_holding == feed_turn(tracker, start=100.0, n=4).is_holding


# ------------------------------------------------------------------ airspace state -> Gold rows


def _row(icao, t, track, *, hub="CGK", zone=True, alt=3000.0, vr=-2.0, squawk="2145", rapid=False, emg=False):
    return {
        "icao24": icao, "callsign": icao.upper(), "epoch_s": t, "true_track_deg": track, "in_approach_zone": zone,
        "on_ground": False, "baro_altitude_m": alt, "velocity_ms": 120.0, "vertical_rate_ms": vr, "squawk": squawk,
        "nearest_hub": hub, "latitude": -6.1, "longitude": 106.6, "is_rapid_descent": rapid,
        "is_emergency_squawk": emg,
    }


def test_airspace_state_kpis_and_anomalies():
    state = AirspaceState()
    for i in range(13):  # holder circles over CGK
        state.observe(_row("hold01", i * 10.0, (i * 30) % 360))
    state.observe(_row("drop01", 120.0, 90.0, vr=-20.0, rapid=True))
    state.observe(_row("emg001", 120.0, 90.0, squawk="7700", emg=True, hub="SIN"))
    state.observe(_row("cruise", 120.0, 90.0, zone=False, hub="KUL", alt=11000.0))
    state.prune()

    kpis = {r["hub_code"]: r for r in state.hub_kpis(["CGK", "SIN", "KUL", "DPS", "SUB"],
                                                     {"CGK": {"wind_speed_kmh": 20.0, "precipitation_mm": 1.0,
                                                              "visibility_m": 8000.0}})}
    assert kpis["CGK"]["active_aircraft_80km"] == 2
    assert kpis["CGK"]["holding_count"] == 1
    assert kpis["CGK"]["rapid_descent_count"] == 1
    assert kpis["CGK"]["wind_speed_kmh"] == 20.0
    assert kpis["SIN"]["active_aircraft_80km"] == 1
    assert kpis["KUL"]["active_aircraft_80km"] == 0  # en-route traffic does not count
    assert kpis["DPS"]["avg_altitude_m"] is None

    anomalies = state.active_anomalies()
    types = {(a["icao24"], a["anomaly_type"]) for a in anomalies}
    assert types == {("hold01", ANOMALY_HOLDING), ("drop01", ANOMALY_RAPID_DESCENT), ("emg001", ANOMALY_SQUAWK)}
    assert anomalies[0]["severity"] == "CRITICAL"  # sorted most severe first


def test_anomalies_expire_after_ttl():
    state = AirspaceState(anomaly_ttl_sec=600.0)
    state.observe(_row("drop01", 0.0, 90.0, vr=-20.0, rapid=True))
    state.observe(_row("other1", 700.0, 90.0))
    state.prune()
    assert state.active_anomalies() == []
    assert "drop01" not in state.aircraft  # older than the 5-minute active window


def test_airspace_state_snapshot_roundtrip():
    state = AirspaceState()
    for i in range(13):
        state.observe(_row("hold01", i * 10.0, (i * 30) % 360))
    clone = AirspaceState()
    clone.load_dict(state.to_dict())
    assert clone.clock == state.clock
    assert clone.active_anomalies() == state.active_anomalies()
