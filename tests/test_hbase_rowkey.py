"""Unit tests for the HBase anti-hotspot row key and the aircraft_telemetry store (FR-08)."""

from __future__ import annotations

from collections import Counter
import hashlib

import pytest

from storage.hbase_writer import (
    MAX_TS,
    HBaseTelemetryStore,
    build_row_key,
    cells_to_record,
    parse_row_key,
    record_to_cells,
    row_prefix,
    salt_prefix,
)

EPOCH_MS = 1_795_936_510_420  # 2026-11-29T07:15:10.420Z


def _record(icao="8a01b2", epoch_ms=EPOCH_MS, **overrides):
    rec = {
        "icao24": icao, "epoch_ms": epoch_ms, "callsign": "GIA402", "latitude": -6.1256, "longitude": 106.6558,
        "baro_altitude_m": 2450.0, "velocity_ms": 142.5, "true_track_deg": 248.0, "vertical_rate_ms": -6.4,
        "nearest_hub": "CGK", "distance_km": 0.02, "squawk": "2145", "on_ground": False, "is_holding": True,
        "is_rapid_descent": False, "is_emergency_squawk": False,
    }
    rec.update(overrides)
    return rec


def test_row_key_format_matches_contract():
    key = build_row_key("8a01b2", EPOCH_MS)
    salt, icao, rev = key.split("#")
    assert salt == hashlib.sha1(b"8a01b2").hexdigest()[:2]
    assert icao == "8a01b2"
    assert rev == str(MAX_TS - EPOCH_MS) == "8204063489579"
    assert len(rev) == 13


def test_row_key_normalises_case_and_whitespace():
    assert build_row_key(" 8A01B2 ", EPOCH_MS) == build_row_key("8a01b2", EPOCH_MS)


def test_parse_row_key_roundtrip():
    assert parse_row_key(build_row_key("76cd0a", EPOCH_MS)) == (salt_prefix("76cd0a"), "76cd0a", EPOCH_MS)


def test_newer_positions_sort_first():
    keys = [build_row_key("8a01b2", EPOCH_MS + i * 10_000) for i in range(50)]
    assert sorted(keys) == list(reversed(keys))


def test_salt_spreads_aircraft_over_buckets():
    icaos = [f"{i:06x}" for i in range(0x8a0000, 0x8a0000 + 4096)]
    first_digit = Counter(salt_prefix(i)[0] for i in icaos)
    assert len(first_digit) == 16  # every pre-split region receives writes
    assert max(first_digit.values()) < 2 * (4096 / 16)  # no region gets more than 2x its fair share
    assert len({salt_prefix(i) for i in icaos}) == 256


def test_prefix_is_exact_per_aircraft():
    assert build_row_key("8a01b2", EPOCH_MS).startswith(row_prefix("8a01b2"))
    assert not build_row_key("8a01b20", EPOCH_MS).startswith(row_prefix("8a01b2"))


def test_cells_use_two_column_families():
    _, cells = record_to_cells(_record())
    families = {c.split(":")[0] for c in cells}
    assert families == {"pos", "status"}
    assert cells["pos:ts"] == "2026-11-29T07:15:10Z"
    assert cells["status:holding"] == "true"
    assert cells["pos:hub"] == "CGK"


def test_cells_roundtrip_to_record():
    key, cells = record_to_cells(_record())
    back = cells_to_record(key, cells)
    assert back["icao24"] == "8a01b2" and back["epoch_ms"] == EPOCH_MS
    assert back["latitude"] == pytest.approx(-6.1256)
    assert back["is_holding"] is True and back["on_ground"] is False


def test_null_fields_are_not_written():
    _, cells = record_to_cells(_record(squawk=None, baro_altitude_m=None))
    assert "status:squawk" not in cells and "pos:alt" not in cells


@pytest.fixture()
def store(tmp_path):
    with HBaseTelemetryStore(backend="sqlite", sqlite_path=tmp_path / "hb.sqlite3") as s:
        yield s


def test_history_newest_first_with_limit(store):
    store.put_records([_record(epoch_ms=EPOCH_MS + i * 10_000, baro_altitude_m=1000.0 + i) for i in range(40)])
    store.put_records([_record(icao="76cd0a", epoch_ms=EPOCH_MS + i * 10_000) for i in range(5)])
    history = store.history("8a01b2", limit=20)
    assert len(history) == 20
    assert [h["epoch_ms"] for h in history] == [EPOCH_MS + i * 10_000 for i in range(39, 19, -1)]
    assert history[0]["baro_altitude_m"] == pytest.approx(1039.0)
    assert {h["icao24"] for h in history} == {"8a01b2"}
    assert len(store.history("76cd0a", limit=20)) == 5
    assert store.history("ffffff") == []


def test_put_is_idempotent(store):
    recs = [_record(epoch_ms=EPOCH_MS + i * 10_000) for i in range(10)]
    store.put_records(recs)
    store.put_records(recs)  # replayed micro-batch
    assert store.count_rows() == 10


def test_unknown_backend_rejected(tmp_path):
    with pytest.raises(ValueError):
        HBaseTelemetryStore(backend="cassandra", sqlite_path=tmp_path / "x.sqlite3")
