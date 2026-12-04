"""Unit and contract tests for AegisFlight infrastructure, schemas, and ingestion producers."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import yaml

from ingestion.common import (
    BoundingBox,
    HubConfig,
    IngestionConfig,
    MessagePublisher,
    load_hubs_and_bbox,
    map_opensky_state_vector,
    validate_telemetry_record,
)
from ingestion.opensky_producer import OpenSkyProducer
from ingestion.replay_producer import resolve_source_mode, run_replay
from ingestion.weather_producer import (
    WeatherProducer,
    compute_weather_severity_idx,
    map_openmeteo_response,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _make_config(tmp_path: Path, seed_path: Path | None = None) -> IngestionConfig:
    hubs, bbox = load_hubs_and_bbox(REPO_ROOT / "config" / "hubs.json")
    return IngestionConfig(
        opensky_username=None,
        opensky_password=None,
        bounding_box=bbox,
        hubs=hubs,
        poll_interval_seconds=10,
        weather_interval_seconds=300,
        kafka_bootstrap_servers="localhost:9092",
        kafka_topic_telemetry="flight-telemetry",
        kafka_topic_weather="airport-weather",
        kafka_topic_dlq="flight-dlq",
        seed_path=seed_path or (tmp_path / "seed.jsonl"),
        local_sink_dir=tmp_path / "local_sink",
    )


def _sample_state_vector(
    icao24: str = "8a01b2",
    lat: float | None = -6.1256,
    lon: float | None = 106.6558,
) -> list[Any]:
    return [
        icao24,         # 0 icao24
        "GIA402  ",     # 1 callsign
        "Indonesia",    # 2 origin_country
        1795936510,     # 3 time_position
        1795936510,     # 4 last_contact
        lon,            # 5 longitude
        lat,            # 6 latitude
        2450.0,         # 7 baro_altitude
        False,          # 8 on_ground
        142.5,          # 9 velocity
        248.0,          # 10 true_track
        -6.4,           # 11 vertical_rate
        None,           # 12 sensors
        2510.0,         # 13 geo_altitude
        "2145",         # 14 squawk
        False,          # 15 spi
        0,              # 16 position_source
    ]


def test_hubs_config_matches_prd_contract(tmp_path: Path) -> None:
    hubs, bbox = load_hubs_and_bbox(REPO_ROOT / "config" / "hubs.json")
    assert {h.hub_code for h in hubs} == {"CGK", "SIN", "KUL", "DPS", "SUB"}
    assert all(h.approach_radius_km == 80.0 for h in hubs)
    assert bbox == BoundingBox(lamin=-11.0, lomin=95.0, lamax=8.0, lomax=141.0)

    # Fallback when hubs.json does not exist must stay identical
    fb_hubs, fb_bbox = load_hubs_and_bbox(tmp_path / "missing_hubs.json")
    assert {h.hub_code for h in fb_hubs} == {"CGK", "SIN", "KUL", "DPS", "SUB"}
    assert fb_bbox == bbox


def test_docker_compose_and_kafka_init_contracts() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    expected = {"kafka", "kafka-init", "kafka-ui", "spark-master", "spark-worker", "hbase", "dashboard"}
    assert expected.issubset(services.keys())
    assert "zookeeper" not in services
    assert "profiles" not in services["dashboard"]

    assert 'entrypoint: ["/bin/sh", "/scripts/init_kafka_topics.sh"]' in (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    init_bytes = (REPO_ROOT / "scripts" / "init_kafka_topics.sh").read_bytes()
    assert b"\r\n" not in init_bytes
    init_text = init_bytes.decode("utf-8")
    assert init_text.startswith("#!/bin/sh\n")
    assert "--if-not-exists" in init_text
    assert 'create_topic "flight-telemetry" 6 604800000' in init_text
    assert 'create_topic "airport-weather" 1 604800000' in init_text
    assert 'create_topic "flight-dlq" 1 1209600000' in init_text


def test_map_opensky_state_vector_prd_8_1() -> None:
    rec = map_opensky_state_vector(_sample_state_vector(), snapshot_time=1795936510, ingest_ts_ms=1795936510420)
    assert rec["icao24"] == "8a01b2"
    assert rec["callsign"] == "GIA402"
    assert rec["origin_country"] == "Indonesia"
    assert rec["event_time"].endswith("Z")
    assert rec["ingest_ts"] == 1795936510420
    assert rec["latitude"] == -6.1256
    assert rec["longitude"] == 106.6558
    assert rec["baro_altitude_m"] == 2450.0
    assert rec["geo_altitude_m"] == 2510.0
    assert rec["on_ground"] is False
    assert rec["velocity_ms"] == 142.5
    assert rec["true_track_deg"] == 248.0
    assert rec["vertical_rate_ms"] == -6.4
    assert rec["squawk"] == "2145"
    assert rec["source_mode"] == "live"


@pytest.mark.parametrize(
    ("record", "expected_valid"),
    [
        ({"icao24": "8a01b2", "latitude": -6.12, "longitude": 106.65, "event_time": "2026-12-04T10:00:00Z"}, True),
        ({"icao24": "", "latitude": -6.12, "longitude": 106.65, "event_time": "2026-12-04T10:00:00Z"}, False),
        ({"icao24": "8a01b2", "latitude": None, "longitude": 106.65, "event_time": "2026-12-04T10:00:00Z"}, False),
        ({"icao24": "8a01b2", "latitude": 95.0, "longitude": 106.65, "event_time": "2026-12-04T10:00:00Z"}, False),
        ({"icao24": "8a01b2", "latitude": -6.12, "longitude": 185.0, "event_time": "2026-12-04T10:00:00Z"}, False),
    ],
)
def test_validate_telemetry_record(record: dict[str, Any], expected_valid: bool) -> None:
    valid, _ = validate_telemetry_record(record)
    assert valid is expected_valid


def test_weather_severity_idx_formula_prd_9_3() -> None:
    # Clear weather -> 0.0
    assert compute_weather_severity_idx(0.0, 0.0, 10000.0) == 0.0
    # Severe visibility=200m -> 0.40 + 0.35 + 0.25*0.98 = 0.995
    assert compute_weather_severity_idx(30.0, 80.0, 200.0) == 0.995
    # Extreme zero visibility storm -> clamped at 1.0
    assert compute_weather_severity_idx(30.0, 80.0, 0.0) == 1.0
    # Moderate case: precip=7.5 (0.20), gusts=27.5 (0.175), vis=5000 (0.125) => 0.5
    assert compute_weather_severity_idx(7.5, 27.5, 5000.0) == 0.5

    hub = HubConfig("CGK", "WIII", "Soekarno-Hatta", "Indonesia", -6.125556, 106.655833)
    mapped = map_openmeteo_response(
        hub,
        {
            "current": {
                "time": "2026-12-04T16:00",
                "wind_speed_10m": 18.2,
                "wind_gusts_10m": 27.5,
                "precipitation": 7.5,
                "visibility": 5000.0,
                "weather_code": 63,
            }
        },
    )
    assert mapped["hub_code"] == "CGK"
    assert mapped["weather_severity_idx"] == 0.5
    assert mapped["event_time"] == "2026-12-04T16:00:00Z"


def test_opensky_http_429_triggers_replay_fallback_local_sink(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    seed_path = tmp_path / "seed.jsonl"
    seed_rows = [
        {
            "icao24": "8a01b2",
            "callsign": "GIA402",
            "origin_country": "Indonesia",
            "event_time": "2026-12-04T15:00:00Z",
            "ingest_ts": 1796396400000,
            "latitude": -6.12,
            "longitude": 106.65,
            "baro_altitude_m": 2500.0,
            "geo_altitude_m": 2550.0,
            "on_ground": False,
            "velocity_ms": 140.0,
            "true_track_deg": 240.0,
            "vertical_rate_ms": -5.0,
            "squawk": "2145",
            "source_mode": "replay_seed",
        },
        {
            "icao24": "8a0999",
            "callsign": "INVALID",
            "origin_country": "Indonesia",
            "event_time": "2026-12-04T15:00:00Z",
            "ingest_ts": 1796396400000,
            "latitude": None,
            "longitude": 106.65,
            "source_mode": "replay_seed",
        },
    ]
    seed_path.write_text("\n".join(json.dumps(r) for r in seed_rows) + "\n", encoding="utf-8")
    cfg = _make_config(tmp_path, seed_path=seed_path)

    resp_429 = MagicMock()
    resp_429.status_code = 429
    resp_429.headers = {"Retry-After": "0"}
    resp_429.text = "Rate limited"
    session = MagicMock()
    session.get.return_value = resp_429
    monkeypatch.setattr("ingestion.common.time.sleep", lambda _s: None)

    with MessagePublisher(mode="local_sink", local_sink_dir=cfg.local_sink_dir) as pub:
        producer = OpenSkyProducer(config=cfg, publisher=pub, session=session)
        summary = producer.run_once()

    assert summary["used_fallback"] == 1
    assert summary["published"] == 1
    assert summary["skipped_invalid"] == 1
    sink_file = cfg.local_sink_dir / "flight-telemetry.jsonl"
    lines = sink_file.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    assert json.loads(lines[0])["source_mode"] == "replay_fallback"


def test_weather_producer_emits_all_5_hubs(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    resp_ok = MagicMock()
    resp_ok.status_code = 200
    resp_ok.json.return_value = {
        "current": {
            "time": "2026-12-04T16:00",
            "wind_speed_10m": 10.0,
            "wind_gusts_10m": 20.0,
            "precipitation": 1.2,
            "visibility": 9000.0,
            "weather_code": 3,
        }
    }
    session = MagicMock()
    session.get.return_value = resp_ok

    with MessagePublisher(mode="local_sink", local_sink_dir=cfg.local_sink_dir) as pub:
        wp = WeatherProducer(config=cfg, publisher=pub, session=session)
        summary = wp.run_once()

    assert summary == {"hubs": 5, "published": 5, "failed": 0}
    weather_file = cfg.local_sink_dir / "airport-weather.jsonl"
    records = [json.loads(line) for line in weather_file.read_text(encoding="utf-8").splitlines()]
    assert {r["hub_code"] for r in records} == {"CGK", "SIN", "KUL", "DPS", "SUB"}


def test_replay_producer_rate_modes_and_kafka_key(tmp_path: Path) -> None:
    assert resolve_source_mode(100) == "replay_1x"
    assert resolve_source_mode(1000) == "replay_1000eps"

    seed_path = tmp_path / "seed.jsonl"
    base_row = {
        "icao24": "76cc11",
        "callsign": "SIA204",
        "origin_country": "Singapore",
        "event_time": "2026-12-04T10:00:00Z",
        "ingest_ts": 1796378400000,
        "latitude": 1.35,
        "longitude": 103.99,
        "baro_altitude_m": 1500.0,
        "geo_altitude_m": 1540.0,
        "on_ground": False,
        "velocity_ms": 135.0,
        "true_track_deg": 180.0,
        "vertical_rate_ms": -4.0,
        "squawk": "1200",
        "source_mode": "replay_seed",
    }
    seed_path.write_text("\n".join(json.dumps(base_row) for _ in range(5)) + "\n", encoding="utf-8")
    cfg = _make_config(tmp_path, seed_path=seed_path)

    mock_kafka = MagicMock()
    with MessagePublisher(mode="kafka", kafka_producer_factory=lambda **_kw: mock_kafka) as pub:
        metrics = run_replay(
            config=cfg,
            publisher=pub,
            rate=1000,
            max_events=12,
            preserve_timestamps=True,
            sleep_fn=lambda _s: None,
        )

    assert metrics["total_events_sent"] == 12
    assert metrics["source_mode"] == "replay_1000eps"
    assert mock_kafka.send.call_count == 12
    _, kwargs = mock_kafka.send.call_args
    assert kwargs["key"] == b"76cc11"


def test_no_hardcoded_secrets_in_env_and_code() -> None:
    env_text = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    assert "OPENSKY_USERNAME=\n" in env_text
    assert "OPENSKY_PASSWORD=\n" in env_text

    for py_file in (REPO_ROOT / "ingestion").glob("*.py"):
        src = py_file.read_text(encoding="utf-8")
        assert "BEGIN RSA PRIVATE KEY" not in src
        assert "sk-" not in src
