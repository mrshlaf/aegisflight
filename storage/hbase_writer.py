"""Apache HBase writer for table ``aircraft_telemetry`` (PRD §8.5, FR-08).

Row key (anti-hotspot):  ``<sha1_2(icao24)>#<icao24>#<9999999999999 - epoch_ms>``

* ``sha1_2`` – first 2 hex chars of SHA-1(icao24) → 256 salt buckets, writes spread evenly over the
  regions pre-split by ``storage/init_hbase.sh`` (no RegionServer hotspot on monotonically
  increasing keys).
* reverse timestamp – the newest position of an aircraft sorts first, so "last N positions" is a
  narrow prefix scan with ``limit=N`` instead of a full scan.

Column families: ``pos`` (lat, lon, alt, vel, trk, vrate, hub, dist_km, ts) and
``status`` (callsign, squawk, on_ground, holding, rapid_desc, emg_sqk).

Backends
--------
``thrift``  – real HBase through the Thrift server (``happybase``, port 9090).
``sqlite``  – local mirror with the *identical* row-key layout and column names (PRD §12 risk
              mitigation for laptops where the HBase container is too heavy, and for unit tests).
``auto``    – try Thrift first, fall back to the SQLite mirror with a warning.

CLI:  ``python -m storage.hbase_writer --lookup 8a01b2 --limit 20``
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable

MAX_TS = 9_999_999_999_999
TABLE_NAME = "aircraft_telemetry"
CF_POS = "pos"
CF_STATUS = "status"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SQLITE_PATH = PROJECT_ROOT / "data" / "hbase_mirror" / "aircraft_telemetry.sqlite3"

POS_QUALIFIERS = ("lat", "lon", "alt", "vel", "trk", "vrate", "hub", "dist_km", "ts")
STATUS_QUALIFIERS = ("callsign", "squawk", "on_ground", "holding", "rapid_desc", "emg_sqk")

log = logging.getLogger("aegisflight.hbase")


# --------------------------------------------------------------------------------------------
# Row key
# --------------------------------------------------------------------------------------------


def salt_prefix(icao24: str) -> str:
    """First 2 hex characters of SHA-1(icao24) (256 buckets)."""
    return hashlib.sha1(icao24.strip().lower().encode("utf-8")).hexdigest()[:2]


def reverse_ts(epoch_ms: int) -> str:
    return f"{MAX_TS - int(epoch_ms):013d}"


def build_row_key(icao24: str, epoch_ms: int) -> str:
    icao = icao24.strip().lower()
    return f"{salt_prefix(icao)}#{icao}#{reverse_ts(epoch_ms)}"


def row_prefix(icao24: str) -> str:
    icao = icao24.strip().lower()
    return f"{salt_prefix(icao)}#{icao}#"


def parse_row_key(row_key: str) -> tuple[str, str, int]:
    """Return (salt, icao24, epoch_ms)."""
    salt, icao, rev = row_key.split("#")
    return salt, icao, MAX_TS - int(rev)


# --------------------------------------------------------------------------------------------
# Record -> cells
# --------------------------------------------------------------------------------------------


def _fmt(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(round(value, 6))
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(value)


def record_to_cells(record: dict[str, Any]) -> tuple[str, dict[str, str]]:
    """Map one enriched telemetry record (Silver field names + ``epoch_ms``) to (row_key, cells)."""
    epoch_ms = int(record["epoch_ms"])
    ts_iso = datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    values = {
        f"{CF_POS}:lat": record.get("latitude"),
        f"{CF_POS}:lon": record.get("longitude"),
        f"{CF_POS}:alt": record.get("baro_altitude_m"),
        f"{CF_POS}:vel": record.get("velocity_ms"),
        f"{CF_POS}:trk": record.get("true_track_deg"),
        f"{CF_POS}:vrate": record.get("vertical_rate_ms"),
        f"{CF_POS}:hub": record.get("nearest_hub"),
        f"{CF_POS}:dist_km": record.get("distance_km"),
        f"{CF_POS}:ts": ts_iso,
        f"{CF_STATUS}:callsign": record.get("callsign"),
        f"{CF_STATUS}:squawk": record.get("squawk"),
        f"{CF_STATUS}:on_ground": bool(record.get("on_ground")),
        f"{CF_STATUS}:holding": bool(record.get("is_holding")),
        f"{CF_STATUS}:rapid_desc": bool(record.get("is_rapid_descent")),
        f"{CF_STATUS}:emg_sqk": bool(record.get("is_emergency_squawk")),
    }
    cells = {k: s for k, v in values.items() if (s := _fmt(v)) is not None}
    return build_row_key(record["icao24"], epoch_ms), cells


def cells_to_record(row_key: str, cells: dict[str, str]) -> dict[str, Any]:
    """Inverse of ``record_to_cells`` for lookups (strings converted back to typed values)."""
    _, icao, epoch_ms = parse_row_key(row_key)

    def num(key: str) -> float | None:
        raw = cells.get(key)
        return float(raw) if raw not in (None, "") else None

    def flag(key: str) -> bool:
        return cells.get(key) == "true"

    return {
        "row_key": row_key,
        "icao24": icao,
        "epoch_ms": epoch_ms,
        "ts": cells.get(f"{CF_POS}:ts"),
        "latitude": num(f"{CF_POS}:lat"),
        "longitude": num(f"{CF_POS}:lon"),
        "baro_altitude_m": num(f"{CF_POS}:alt"),
        "velocity_ms": num(f"{CF_POS}:vel"),
        "true_track_deg": num(f"{CF_POS}:trk"),
        "vertical_rate_ms": num(f"{CF_POS}:vrate"),
        "nearest_hub": cells.get(f"{CF_POS}:hub"),
        "distance_km": num(f"{CF_POS}:dist_km"),
        "callsign": cells.get(f"{CF_STATUS}:callsign"),
        "squawk": cells.get(f"{CF_STATUS}:squawk"),
        "on_ground": flag(f"{CF_STATUS}:on_ground"),
        "is_holding": flag(f"{CF_STATUS}:holding"),
        "is_rapid_descent": flag(f"{CF_STATUS}:rapid_desc"),
        "is_emergency_squawk": flag(f"{CF_STATUS}:emg_sqk"),
    }


# --------------------------------------------------------------------------------------------
# Backends
# --------------------------------------------------------------------------------------------


class SqliteMirrorBackend:
    """Wide-column mirror: one SQLite row per (row_key, 'cf:qualifier') cell, ordered by row_key."""

    name = "sqlite"

    def __init__(self, path: Path | str = DEFAULT_SQLITE_PATH) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path), timeout=30, check_same_thread=False)
        self._conn.execute(
            f"CREATE TABLE IF NOT EXISTS {TABLE_NAME} ("
            "row_key TEXT NOT NULL, col TEXT NOT NULL, val TEXT, "
            "PRIMARY KEY (row_key, col)) WITHOUT ROWID"
        )
        self._conn.commit()

    def put_many(self, items: list[tuple[str, dict[str, str]]]) -> None:
        self._conn.executemany(
            f"INSERT OR REPLACE INTO {TABLE_NAME}(row_key, col, val) VALUES (?, ?, ?)",
            [(rk, col, val) for rk, cells in items for col, val in cells.items()],
        )
        self._conn.commit()

    def scan_prefix(self, prefix: str, limit: int) -> list[tuple[str, dict[str, str]]]:
        upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        keys = [
            r[0]
            for r in self._conn.execute(
                f"SELECT DISTINCT row_key FROM {TABLE_NAME} WHERE row_key >= ? AND row_key < ? "
                "ORDER BY row_key LIMIT ?",
                (prefix, upper, int(limit)),
            )
        ]
        out: list[tuple[str, dict[str, str]]] = []
        for key in keys:
            cells = dict(self._conn.execute(f"SELECT col, val FROM {TABLE_NAME} WHERE row_key = ?", (key,)))
            out.append((key, cells))
        return out

    def count_rows(self) -> int:
        return int(self._conn.execute(f"SELECT COUNT(DISTINCT row_key) FROM {TABLE_NAME}").fetchone()[0])

    def close(self) -> None:
        self._conn.close()


class ThriftBackend:
    """Real Apache HBase via the Thrift gateway (happybase)."""

    name = "thrift"

    def __init__(self, host: str, port: int, table: str = TABLE_NAME, timeout_ms: int = 20000) -> None:
        import happybase  # imported lazily: optional dependency

        self._conn = happybase.Connection(host=host, port=int(port), timeout=timeout_ms, autoconnect=True)
        existing = {t.decode() if isinstance(t, bytes) else t for t in self._conn.tables()}
        if table not in existing:
            log.warning("HBase table %s missing; creating it without pre-splits (run storage/init_hbase.sh "
                        "for the 16-region pre-split layout)", table)
            self._conn.create_table(table, {CF_POS: dict(max_versions=1), CF_STATUS: dict(max_versions=1)})
        self._table = self._conn.table(table)

    def put_many(self, items: list[tuple[str, dict[str, str]]]) -> None:
        with self._table.batch(batch_size=1000) as batch:
            for row_key, cells in items:
                batch.put(row_key.encode(), {k.encode(): v.encode() for k, v in cells.items()})

    def scan_prefix(self, prefix: str, limit: int) -> list[tuple[str, dict[str, str]]]:
        return [
            (key.decode(), {k.decode(): v.decode() for k, v in data.items()})
            for key, data in self._table.scan(row_prefix=prefix.encode(), limit=int(limit))
        ]

    def count_rows(self) -> int:
        return sum(1 for _ in self._table.scan(filter=b"FirstKeyOnlyFilter() AND KeyOnlyFilter()"))

    def close(self) -> None:
        self._conn.close()


class HBaseTelemetryStore:
    """Facade used by the streaming job (writes) and by tests / CLI (narrow scans)."""

    def __init__(self, backend: str | None = None, host: str | None = None, port: int | None = None,
                 table: str | None = None, sqlite_path: Path | str | None = None) -> None:
        requested = (backend or os.getenv("HBASE_BACKEND", "auto")).lower()
        host = host or os.getenv("HBASE_HOST", "localhost")
        port = int(port or os.getenv("HBASE_PORT", "9090"))
        table = table or os.getenv("HBASE_TABLE", TABLE_NAME)
        sqlite_path = sqlite_path or os.getenv("HBASE_SQLITE_PATH") or DEFAULT_SQLITE_PATH

        self.backend: SqliteMirrorBackend | ThriftBackend
        if requested in ("thrift", "auto"):
            # On a fresh `docker compose up` HBase needs ~30-60 s before Thrift answers: keep retrying
            # for HBASE_CONNECT_RETRY_S seconds before giving up / falling back.
            # (0 s by default for localhost so CLI lookups and tests fail over immediately).
            default_retry = "0" if host in ("localhost", "127.0.0.1") else "120"
            deadline = time.monotonic() + float(os.getenv("HBASE_CONNECT_RETRY_S", default_retry))
            while True:
                try:
                    self.backend = ThriftBackend(host, port, table)
                    break
                except ImportError as exc:
                    if requested == "thrift":
                        raise
                    log.warning("happybase not installed (%s); using SQLite row-key mirror at %s", exc, sqlite_path)
                    self.backend = SqliteMirrorBackend(sqlite_path)
                    break
                except Exception as exc:  # TTransportException, socket errors, master not ready
                    if time.monotonic() < deadline:
                        log.info("HBase Thrift %s:%s not ready (%s); retrying in 5 s", host, port, exc)
                        time.sleep(5)
                        continue
                    if requested == "thrift":
                        raise
                    log.warning("HBase Thrift %s:%s unavailable (%s); using SQLite row-key mirror at %s",
                                host, port, exc, sqlite_path)
                    self.backend = SqliteMirrorBackend(sqlite_path)
                    break
        elif requested == "sqlite":
            self.backend = SqliteMirrorBackend(sqlite_path)
        else:
            raise ValueError(f"Unknown HBASE_BACKEND={requested!r} (use auto|thrift|sqlite)")

    @property
    def backend_name(self) -> str:
        return self.backend.name

    def put_records(self, records: Iterable[dict[str, Any]], chunk_size: int = 2000) -> int:
        written = 0
        chunk: list[tuple[str, dict[str, str]]] = []
        for record in records:
            chunk.append(record_to_cells(record))
            if len(chunk) >= chunk_size:
                self.backend.put_many(chunk)
                written += len(chunk)
                chunk = []
        if chunk:
            self.backend.put_many(chunk)
            written += len(chunk)
        return written

    def history(self, icao24: str, limit: int = 20) -> list[dict[str, Any]]:
        """Latest ``limit`` positions of one aircraft, newest first (narrow prefix scan)."""
        return [cells_to_record(k, c) for k, c in self.backend.scan_prefix(row_prefix(icao24), limit)]

    def count_rows(self) -> int:
        return self.backend.count_rows()

    def close(self) -> None:
        self.backend.close()

    def __enter__(self) -> "HBaseTelemetryStore":
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Query aircraft_telemetry by icao24 (newest first).")
    parser.add_argument("--lookup", required=True, help="icao24 hex id, e.g. 8a01b2")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--backend", default=None, help="auto | thrift | sqlite (default: $HBASE_BACKEND or auto)")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    with HBaseTelemetryStore(backend=args.backend, host=args.host, port=args.port) as store:
        started = time.perf_counter()
        rows = store.history(args.lookup, args.limit)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        print(f"backend={store.backend_name} icao24={args.lookup} rows={len(rows)} scan_ms={elapsed_ms:.2f}")
        for row in rows:
            print(json.dumps(row, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
