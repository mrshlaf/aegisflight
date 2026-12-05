"""Read-only HBase client for the serving layer (PRD §8.5, FR-08, FR-12).

The dashboard only ever needs one access pattern from HBase: the latest N positions of one
aircraft. With the row key ``<sha1_2(icao24)>#<icao24>#<reverse_ts>`` that is a narrow prefix
scan, so this module exposes exactly that and nothing that could turn into a full-table scan.

Thrift connections are pooled (happybase.ConnectionPool) because Streamlit reruns the script on
every interaction. When Thrift is unreachable the client uses the SQLite mirror written by the
speed layer, which has the same row keys and column names.
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
import time
from typing import Any

from storage.hbase_writer import (
    DEFAULT_SQLITE_PATH,
    TABLE_NAME,
    SqliteMirrorBackend,
    cells_to_record,
    row_prefix,
)

log = logging.getLogger("aegisflight.serving.hbase")

MAX_LIMIT = 200


@dataclass
class LookupResult:
    icao24: str
    row_prefix: str
    rows: list[dict[str, Any]]
    backend: str
    latency_ms: float
    error: str | None = None


class HBaseLookupClient:
    def __init__(self, host: str | None = None, port: int | None = None, table: str | None = None,
                 backend: str | None = None, pool_size: int = 3, timeout_ms: int = 5000) -> None:
        self.host = host or os.getenv("HBASE_HOST", "localhost")
        self.port = int(port or os.getenv("HBASE_PORT", "9090"))
        self.table = table or os.getenv("HBASE_TABLE", TABLE_NAME)
        self.requested = (backend or os.getenv("HBASE_BACKEND", "auto")).lower()
        self.pool_size = pool_size
        self.timeout_ms = timeout_ms
        self._pool = None
        self._sqlite: SqliteMirrorBackend | None = None
        self._last_thrift_failure = 0.0

    def _thrift_pool(self):
        if self._pool is None:
            import happybase

            self._pool = happybase.ConnectionPool(
                size=self.pool_size, host=self.host, port=self.port, timeout=self.timeout_ms, autoconnect=True,
            )
        return self._pool

    def _sqlite_backend(self) -> SqliteMirrorBackend:
        if self._sqlite is None:
            self._sqlite = SqliteMirrorBackend(os.getenv("HBASE_SQLITE_PATH") or DEFAULT_SQLITE_PATH)
        return self._sqlite

    def _scan_thrift(self, prefix: str, limit: int) -> list[tuple[str, dict[str, str]]]:
        with self._thrift_pool().connection() as conn:
            table = conn.table(self.table)
            return [
                (key.decode(), {k.decode(): v.decode() for k, v in data.items()})
                for key, data in table.scan(row_prefix=prefix.encode(), limit=limit)
            ]

    def history(self, icao24: str, limit: int = 20) -> LookupResult:
        icao = (icao24 or "").strip().lower()
        limit = max(1, min(int(limit), MAX_LIMIT))
        prefix = row_prefix(icao)
        started = time.perf_counter()

        use_thrift = self.requested in ("auto", "thrift") and (
            self.requested == "thrift" or time.monotonic() - self._last_thrift_failure > 30
        )
        if use_thrift:
            try:
                cells = self._scan_thrift(prefix, limit)
                rows = [cells_to_record(k, c) for k, c in cells]
                return LookupResult(icao, prefix, rows, "thrift", (time.perf_counter() - started) * 1000.0)
            except Exception as exc:
                self._pool = None
                self._last_thrift_failure = time.monotonic()
                if self.requested == "thrift":
                    return LookupResult(icao, prefix, [], "thrift", (time.perf_counter() - started) * 1000.0,
                                        error=str(exc))
                log.warning("HBase Thrift %s:%s unavailable (%s); using SQLite mirror", self.host, self.port, exc)

        started = time.perf_counter()
        try:
            cells = self._sqlite_backend().scan_prefix(prefix, limit)
            rows = [cells_to_record(k, c) for k, c in cells]
            return LookupResult(icao, prefix, rows, "sqlite", (time.perf_counter() - started) * 1000.0)
        except Exception as exc:
            return LookupResult(icao, prefix, [], "sqlite", (time.perf_counter() - started) * 1000.0, error=str(exc))
