"""Serving repository: the only data access path of the dashboard (PRD §5 layer 4, NFR-05).

Reads
  * Gold snapshots written by the speed layer (``hub_kpi_live``, ``anomalies_live``,
    ``aircraft_live``, ``weather_latest``, ``pipeline_metrics.json``, ``stream_batch_log.jsonl``)
  * Gold tables written by the batch layer (``prescriptive_advice.json``, ``hourly_hub_stats``,
    ``weather_holding_corr``, ``weather_holding_windows``)
  * benchmark results (``benchmarks/results``) and hub metadata (``config/hubs.json``)
  * HBase ``aircraft_telemetry`` through ``serving.hbase_client`` (narrow prefix scans only)

Every file path goes through ``_guard``: anything outside the Gold store, the benchmark results
and the config folder raises, so the dashboard cannot read Bronze/Silver/raw replay files even by
mistake (NFR-05 "0 raw scan").

Gold snapshots are replaced with a rename swap every micro-batch, so a read can land in the few
milliseconds where the directory is missing. Reads retry briefly and otherwise fall back to the
last frame that loaded.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any

import pandas as pd

from serving.hbase_client import HBaseLookupClient, LookupResult

log = logging.getLogger("aegisflight.serving")

PROJECT_ROOT = Path(__file__).resolve().parents[1]

HUB_KPI_COLUMNS = [
    "hub_code", "window_end", "active_aircraft_80km", "holding_count", "rapid_descent_count",
    "avg_altitude_m", "avg_velocity_ms", "wind_speed_kmh", "precipitation_mm", "visibility_m",
]
ANOMALY_COLUMNS = [
    "icao24", "callsign", "nearest_hub", "anomaly_type", "severity", "detected_at",
    "holding_duration_min", "latitude", "longitude", "baro_altitude_m",
]
AIRCRAFT_COLUMNS = [
    "icao24", "callsign", "nearest_hub", "distance_km", "in_approach_zone", "on_ground", "latitude",
    "longitude", "baro_altitude_m", "velocity_ms", "true_track_deg", "vertical_rate_ms", "squawk",
    "is_holding", "is_rapid_descent", "is_emergency_squawk", "last_seen",
]
WEATHER_COLUMNS = [
    "hub_code", "event_time", "wind_speed_kmh", "wind_gusts_kmh", "precipitation_mm", "visibility_m",
    "weather_code", "weather_severity_idx",
]
TIME_COLUMNS = ("window_end", "detected_at", "last_seen", "event_time")


class ServingPathError(PermissionError):
    pass


@dataclass
class LiveSnapshot:
    hub_kpis: pd.DataFrame
    anomalies: pd.DataFrame
    aircraft: pd.DataFrame
    weather: pd.DataFrame
    advice: dict[str, Any]
    metrics: dict[str, Any]
    load_ms: float
    loaded_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def data_time(self) -> datetime | None:
        if not self.hub_kpis.empty and self.hub_kpis["window_end"].notna().any():
            return self.hub_kpis["window_end"].max().to_pydatetime()
        return None


class ServingRepository:
    def __init__(self, root: Path | str = PROJECT_ROOT, gold_path: str | None = None,
                 results_path: str = "benchmarks/results", config_path: str = "config",
                 hbase: HBaseLookupClient | None = None) -> None:
        self.root = Path(root).resolve()
        self.gold = self._resolve(gold_path or os.getenv("GOLD_BASE_PATH", "data/gold"))
        self.results = self._resolve(results_path)
        self.config = self._resolve(config_path)
        self.allowed_roots = (self.gold, self.results, self.config)
        self.hbase = hbase or HBaseLookupClient()
        self._last_good: dict[str, Any] = {}
        self.read_ms: deque[tuple[str, float]] = deque(maxlen=500)

    def _resolve(self, path: str) -> Path:
        p = Path(path)
        return (p if p.is_absolute() else self.root / p).resolve()

    def _guard(self, path: Path) -> Path:
        resolved = path.resolve()
        if not any(resolved == root or root in resolved.parents for root in self.allowed_roots):
            raise ServingPathError(f"serving layer may not read {resolved}")
        return resolved

    def _timed(self, name: str, started: float) -> None:
        self.read_ms.append((name, (time.perf_counter() - started) * 1000.0))

    def _read_parquet(self, name: str, columns: list[str], retries: int = 3) -> pd.DataFrame:
        path = self._guard(self.gold / f"{name}.parquet")
        started = time.perf_counter()
        for attempt in range(retries):
            try:
                df = pd.read_parquet(path)
                for col in TIME_COLUMNS:
                    if col in df.columns:
                        df[col] = pd.to_datetime(df[col], utc=True)
                self._last_good[name] = df
                self._timed(name, started)
                return df
            except (FileNotFoundError, OSError, ValueError):
                if not path.exists() and attempt == 0 and name not in self._last_good:
                    break
                time.sleep(0.15)
        self._timed(name, started)
        return self._last_good.get(name, pd.DataFrame(columns=columns))

    def _read_json(self, path: Path, default: Any) -> Any:
        path = self._guard(path)
        started = time.perf_counter()
        for _ in range(3):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                self._last_good[str(path)] = data
                self._timed(path.name, started)
                return data
            except FileNotFoundError:
                break
            except (OSError, ValueError):
                time.sleep(0.1)
        self._timed(path.name, started)
        return self._last_good.get(str(path), default)

    def hubs(self) -> list[dict[str, Any]]:
        return self._read_json(self.config / "hubs.json", {"hubs": []}).get("hubs", [])

    def hub_kpis(self) -> pd.DataFrame:
        return self._read_parquet("hub_kpi_live", HUB_KPI_COLUMNS)

    def anomalies(self) -> pd.DataFrame:
        return self._read_parquet("anomalies_live", ANOMALY_COLUMNS)

    def aircraft(self) -> pd.DataFrame:
        return self._read_parquet("aircraft_live", AIRCRAFT_COLUMNS)

    def weather(self) -> pd.DataFrame:
        return self._read_parquet("weather_latest", WEATHER_COLUMNS)

    def prescriptive_advice(self) -> dict[str, Any]:
        return self._read_json(self.gold / "prescriptive_advice.json", {"generated_at": None, "hubs": []})

    def pipeline_metrics(self) -> dict[str, Any]:
        return self._read_json(self.gold / "pipeline_metrics.json", {})

    def batch_log(self, last_n: int = 120, query: str = "telemetry") -> pd.DataFrame:
        path = self._guard(self.gold / "stream_batch_log.jsonl")
        started = time.perf_counter()
        if not path.exists():
            return pd.DataFrame()
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - 400_000))
            lines = fh.read().decode("utf-8", errors="ignore").splitlines()
        rows = []
        for line in lines:
            try:
                row = json.loads(line)
            except ValueError:
                continue
            if row.get("query") == query:
                rows.append(row)
        df = pd.DataFrame(rows[-last_n:])
        if "processed_at" in df.columns:
            df["processed_at"] = pd.to_datetime(df["processed_at"], utc=True)
        self._timed("stream_batch_log", started)
        return df

    def hourly_hub_stats(self) -> pd.DataFrame:
        return self._read_parquet("hourly_hub_stats", [])

    def weather_holding_corr(self) -> pd.DataFrame:
        return self._read_parquet("weather_holding_corr", [])

    def weather_holding_windows(self) -> pd.DataFrame:
        return self._read_parquet("weather_holding_windows", [])

    def benchmark(self, name: str) -> dict[str, Any]:
        return self._read_json(self.results / f"{name}.json", {})

    def benchmark_chart(self, name: str) -> Path | None:
        path = self._guard(self.results / f"{name}.png")
        return path if path.exists() else None

    def live_snapshot(self) -> LiveSnapshot:
        started = time.perf_counter()
        snap = LiveSnapshot(
            hub_kpis=self.hub_kpis(),
            anomalies=self.anomalies(),
            aircraft=self.aircraft(),
            weather=self.weather(),
            advice=self.prescriptive_advice(),
            metrics=self.pipeline_metrics(),
            load_ms=0.0,
        )
        snap.load_ms = (time.perf_counter() - started) * 1000.0
        return snap

    def aircraft_history(self, icao24: str, limit: int = 20) -> LookupResult:
        return self.hbase.history(icao24, limit)
