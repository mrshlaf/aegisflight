"""Serving layer + dashboard helpers: path guard (NFR-05), Gold snapshot reads, aircraft_live rows,
HBase lookup through the SQLite mirror, and the radar deck builder. No Spark or Docker needed."""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

from processing.streaming.anomaly_detector import AirspaceState
from processing.streaming.geofence import haversine_km
from serving.hbase_client import HBaseLookupClient
from serving.serving_repo import ServingPathError, ServingRepository
from storage.hbase_writer import HBaseTelemetryStore, row_prefix

HUB_LAT, HUB_LON = -6.125556, 106.655833


def _repo(tmp_path: Path) -> ServingRepository:
    (tmp_path / "data" / "gold").mkdir(parents=True)
    (tmp_path / "benchmarks" / "results").mkdir(parents=True)
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "hubs.json").write_text(json.dumps({"hubs": [{"hub_code": "CGK"}]}), encoding="utf-8")
    return ServingRepository(root=tmp_path, hbase=HBaseLookupClient(backend="sqlite"))


def _write_snapshot(path: Path, df: pd.DataFrame) -> None:
    path.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path / "part-00000.snappy.parquet", index=False)


def test_guard_rejects_silver_and_seed(tmp_path):
    repo = _repo(tmp_path)
    for forbidden in ("data/silver/telemetry", "data/replay_seed/opensky_sea_seed.jsonl", "data/gold/../silver"):
        with pytest.raises(ServingPathError):
            repo._guard(tmp_path / forbidden)
    assert repo._guard(tmp_path / "data" / "gold" / "hub_kpi_live.parquet")
    assert repo.hubs() == [{"hub_code": "CGK"}]


def test_reads_gold_snapshot_with_utc_times(tmp_path):
    repo = _repo(tmp_path)
    ts = datetime(2026, 12, 5, 13, 0, tzinfo=timezone.utc)
    _write_snapshot(tmp_path / "data/gold/hub_kpi_live.parquet",
                    pd.DataFrame({"hub_code": ["CGK"], "window_end": [ts], "active_aircraft_80km": [12],
                                  "holding_count": [2]}))
    df = repo.hub_kpis()
    assert df.loc[0, "active_aircraft_80km"] == 12
    assert str(df["window_end"].dt.tz) == "UTC"


def test_missing_snapshot_returns_contract_columns(tmp_path):
    repo = _repo(tmp_path)
    df = repo.anomalies()
    assert df.empty and "anomaly_type" in df.columns


def test_snapshot_swap_falls_back_to_last_good(tmp_path):
    repo = _repo(tmp_path)
    target = tmp_path / "data/gold/aircraft_live.parquet"
    _write_snapshot(target, pd.DataFrame({"icao24": ["8a01b2"], "latitude": [-6.1], "longitude": [106.6]}))
    assert len(repo.aircraft()) == 1
    target.rename(tmp_path / "data/gold/aircraft_live.parquet._old_x")
    assert len(repo.aircraft()) == 1


def test_live_aircraft_rows_carry_positions():
    state = AirspaceState()
    state.observe({"icao24": "8a01b2", "epoch_s": 1_796_475_909.0, "callsign": "GIA402", "latitude": -6.2,
                   "longitude": 106.7, "baro_altitude_m": 2450.0, "velocity_ms": 142.5, "true_track_deg": 248.0,
                   "vertical_rate_ms": -6.4, "squawk": "2145", "nearest_hub": "CGK", "distance_km": 9.8,
                   "in_approach_zone": True, "on_ground": False, "is_rapid_descent": False,
                   "is_emergency_squawk": False})
    rows = state.live_aircraft()
    assert len(rows) == 1
    row = rows[0]
    assert (row["latitude"], row["longitude"], row["true_track_deg"]) == (-6.2, 106.7, 248.0)
    assert row["last_seen"].tzinfo is not None


def test_live_aircraft_skips_state_restored_without_positions():
    state = AirspaceState()
    state.load_dict({"clock": 100.0, "aircraft": {"abc123": {"epoch_s": 100.0, "nearest_hub": "SIN",
                                                             "in_approach_zone": False, "on_ground": False,
                                                             "baro_altitude_m": 9000.0, "velocity_ms": 220.0,
                                                             "is_holding": False, "is_rapid_descent": False}}})
    assert state.live_aircraft() == []


def test_hbase_lookup_newest_first_via_sqlite_mirror(tmp_path, monkeypatch):
    db = tmp_path / "mirror.sqlite3"
    monkeypatch.setenv("HBASE_SQLITE_PATH", str(db))
    base = 1_796_475_909_000
    with HBaseTelemetryStore(backend="sqlite", sqlite_path=db) as store:
        store.put_records({"icao24": "8a01b2", "epoch_ms": base + i * 10_000, "latitude": -6.0 - i * 0.01,
                           "longitude": 106.5, "baro_altitude_m": 3000.0 - i * 100, "callsign": "GIA402"}
                          for i in range(30))
        store.put_records([{"icao24": "8a01b3", "epoch_ms": base, "latitude": 1.0, "longitude": 104.0}])
    result = HBaseLookupClient(backend="sqlite").history("8A01B2", limit=20)
    assert result.error is None and result.backend == "sqlite"
    assert len(result.rows) == 20
    assert result.row_prefix == row_prefix("8a01b2")
    times = [r["epoch_ms"] for r in result.rows]
    assert times == sorted(times, reverse=True) and times[0] == base + 29 * 10_000
    assert {r["icao24"] for r in result.rows} == {"8a01b2"}


def test_geofence_ring_radius():
    from dashboard.components.radar_map import ring

    pts = ring(HUB_LAT, HUB_LON, 80.0)
    assert pts[0] == pytest.approx(pts[-1])
    for lon, lat in pts[::8]:
        assert haversine_km(HUB_LAT, HUB_LON, lat, lon) == pytest.approx(80.0, abs=0.05)


def test_radar_deck_layers_and_status_colors():
    from dashboard.components.radar_map import aircraft_status, build_radar

    hubs = [{"hub_code": "CGK", "name": "Soekarno-Hatta", "latitude": HUB_LAT, "longitude": HUB_LON,
             "approach_radius_km": 80.0, "inner_terminal_radius_km": 30.0}]
    aircraft = pd.DataFrame([
        {"icao24": "a", "callsign": "X1", "latitude": -6.3, "longitude": 106.8, "baro_altitude_m": 3000.0,
         "in_approach_zone": True, "on_ground": False, "nearest_hub": "CGK", "is_holding": True,
         "is_rapid_descent": False, "is_emergency_squawk": False, "distance_km": 25.0},
        {"icao24": "b", "callsign": None, "latitude": 1.0, "longitude": 110.0, "baro_altitude_m": float("nan"),
         "in_approach_zone": False, "on_ground": False, "nearest_hub": "ENROUTE", "is_holding": False,
         "is_rapid_descent": False, "is_emergency_squawk": True, "distance_km": 600.0},
    ])
    deck = build_radar(aircraft, hubs, {"CGK": {"congestion_score": 64, "tier": "HOLD_ADVISORY"}}, {})
    ids = [layer.id for layer in deck.layers]
    for expected in ("geofence-80", "hub-columns", "approach-arcs", "aircraft", "hub-labels"):
        assert expected in ids
    arcs = next(layer for layer in deck.layers if layer.id == "approach-arcs")
    assert len(arcs.data) == 1
    assert aircraft_status({"is_emergency_squawk": True, "is_holding": True}) == "emergency"
    assert aircraft_status({"in_approach_zone": True}) == "approach"
    assert not math.isnan(deck.initial_view_state.zoom)


def test_radar_missing_unknown_and_zero_advice_are_distinct():
    from dashboard.components.radar_map import build_radar

    codes = ["MISSING", "UNKNOWN", "ZERO", "HOLD", "CRITICAL"]
    hubs = [{"hub_code": code, "latitude": HUB_LAT, "longitude": HUB_LON} for code in codes]
    advice = {
        "UNKNOWN": {"tier": "FUTURE", "congestion_score": 42},
        "ZERO": {"tier": "NORMAL", "congestion_score": 0},
        "HOLD": {"tier": "HOLD_ADVISORY", "congestion_score": 64},
        "CRITICAL": {"tier": "CRITICAL", "congestion_score": 94},
    }
    deck = build_radar(pd.DataFrame(), hubs, advice, {})
    layers = {layer.id: layer for layer in deck.layers}
    rows = {row["hub_code"]: row for row in layers["hub-columns"].data}
    assert rows["MISSING"]["label"] == "MISSING –"
    assert rows["MISSING"]["t2"] == "Congestion score – (NO DATA)"
    assert rows["UNKNOWN"]["t2"] == "Congestion score 42 (UNKNOWN)"
    assert rows["ZERO"]["t2"] == "Congestion score 0 (NORMAL)"
    assert rows["UNKNOWN"]["color"] == rows["MISSING"]["color"]
    assert len({tuple(rows[c]["color"]) for c in ("MISSING", "ZERO", "HOLD", "CRITICAL")}) == 4
    assert layers["aircraft"].data == []
    assert "hub-labels" in layers
    assert "approach-arcs" not in layers and "altitude-stems" not in layers
