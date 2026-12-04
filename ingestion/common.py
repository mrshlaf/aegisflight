"""Shared configuration, validation, HTTP retry, and publishing utilities for AegisFlight ingestion."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import threading
import time
from typing import Any, Callable, Iterator, Sequence

from dotenv import load_dotenv
import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_HUBS_PATH = PROJECT_ROOT / "config" / "hubs.json"
DEFAULT_SEED_PATH = PROJECT_ROOT / "data" / "replay_seed" / "opensky_sea_seed.jsonl"
DEFAULT_LOCAL_SINK_DIR = PROJECT_ROOT / "data" / "local_sink"

DEFAULT_BOUNDING_BOX: dict[str, float] = {
    "lamin": -11.0,
    "lomin": 95.0,
    "lamax": 8.0,
    "lomax": 141.0,
}

DEFAULT_HUBS: tuple[dict[str, Any], ...] = (
    {
        "hub_code": "CGK",
        "icao": "WIII",
        "name": "Soekarno-Hatta International Airport",
        "country": "Indonesia",
        "latitude": -6.125556,
        "longitude": 106.655833,
        "approach_radius_km": 80.0,
        "inner_radius_km": 30.0,
    },
    {
        "hub_code": "SIN",
        "icao": "WSSS",
        "name": "Singapore Changi Airport",
        "country": "Singapura",
        "latitude": 1.350189,
        "longitude": 103.994433,
        "approach_radius_km": 80.0,
        "inner_radius_km": 30.0,
    },
    {
        "hub_code": "KUL",
        "icao": "WMKK",
        "name": "Kuala Lumpur International Airport",
        "country": "Malaysia",
        "latitude": 2.745578,
        "longitude": 101.709917,
        "approach_radius_km": 80.0,
        "inner_radius_km": 30.0,
    },
    {
        "hub_code": "DPS",
        "icao": "WADD",
        "name": "I Gusti Ngurah Rai International Airport",
        "country": "Indonesia",
        "latitude": -8.748169,
        "longitude": 115.167172,
        "approach_radius_km": 80.0,
        "inner_radius_km": 30.0,
    },
    {
        "hub_code": "SUB",
        "icao": "WARR",
        "name": "Juanda International Airport",
        "country": "Indonesia",
        "latitude": -7.379831,
        "longitude": 112.786858,
        "approach_radius_km": 80.0,
        "inner_radius_km": 30.0,
    },
)

TELEMETRY_FIELDS: tuple[str, ...] = (
    "icao24",
    "callsign",
    "origin_country",
    "event_time",
    "ingest_ts",
    "latitude",
    "longitude",
    "baro_altitude_m",
    "geo_altitude_m",
    "on_ground",
    "velocity_ms",
    "true_track_deg",
    "vertical_rate_ms",
    "squawk",
    "source_mode",
)


@dataclass(frozen=True)
class BoundingBox:
    lamin: float
    lomin: float
    lamax: float
    lomax: float

    def to_params(self) -> dict[str, float]:
        return {
            "lamin": self.lamin,
            "lomin": self.lomin,
            "lamax": self.lamax,
            "lomax": self.lomax,
        }


@dataclass(frozen=True)
class HubConfig:
    hub_code: str
    icao: str
    name: str
    country: str
    latitude: float
    longitude: float
    approach_radius_km: float = 80.0
    inner_radius_km: float = 30.0


@dataclass(frozen=True)
class IngestionConfig:
    opensky_username: str | None
    opensky_password: str | None
    bounding_box: BoundingBox
    hubs: list[HubConfig]
    poll_interval_seconds: int
    weather_interval_seconds: int
    kafka_bootstrap_servers: str
    kafka_topic_telemetry: str
    kafka_topic_weather: str
    kafka_topic_dlq: str
    seed_path: Path
    local_sink_dir: Path


class HttpFetchError(RuntimeError):
    """Raised when an HTTP JSON request fails after configured retries."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


def setup_logging(name: str, level: str | None = None) -> logging.Logger:
    """Configure and return a structured logger without duplicating handlers."""
    logger = logging.getLogger(name)
    resolved_level = getattr(
        logging,
        (level or os.getenv("LOG_LEVEL", "INFO")).upper(),
        logging.INFO,
    )
    logger.setLevel(resolved_level)
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%SZ",
        )
        formatter.converter = time.gmtime
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.propagate = False
    return logger


def utc_now_ms() -> int:
    """Return current UTC epoch timestamp in milliseconds."""
    return int(time.time() * 1000)


def utc_now_iso() -> str:
    """Return current UTC timestamp formatted as YYYY-MM-DDTHH:MM:SSZ."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def epoch_to_iso_utc(epoch_seconds: float | int) -> str:
    """Convert Unix epoch seconds to ISO-8601 UTC string."""
    dt = datetime.fromtimestamp(float(epoch_seconds), tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_iso_utc(value: str | None) -> str:
    """Normalize an ISO-8601 timestamp string to YYYY-MM-DDTHH:MM:SSZ."""
    if not value or not isinstance(value, str):
        return utc_now_iso()
    cleaned = value.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError:
        return utc_now_iso()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_hub_entry(raw: dict[str, Any], code_hint: str | None = None) -> HubConfig:
    hub_code = str(
        raw.get("hub_code") or raw.get("iata") or raw.get("code") or code_hint or ""
    ).strip().upper()
    if not hub_code:
        raise ValueError("Hub entry missing hub_code/iata")
    return HubConfig(
        hub_code=hub_code,
        icao=str(raw.get("icao") or "").strip().upper(),
        name=str(raw.get("name") or hub_code).strip(),
        country=str(raw.get("country") or "").strip(),
        latitude=float(raw.get("latitude", raw.get("lat"))),
        longitude=float(raw.get("longitude", raw.get("lon"))),
        approach_radius_km=float(raw.get("approach_radius_km", raw.get("radius_km", 80.0))),
        inner_radius_km=float(raw.get("inner_radius_km", 30.0)),
    )


def load_hubs_and_bbox(hubs_path: Path | None = None) -> tuple[list[HubConfig], BoundingBox]:
    """Load 5 hub configs and SEA bounding box from config/hubs.json with built-in fallback."""
    target = hubs_path or DEFAULT_HUBS_PATH
    bbox_data = dict(DEFAULT_BOUNDING_BOX)
    hubs: list[HubConfig] = []

    if target.is_file():
        try:
            data = json.loads(target.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                raw_bbox = data.get("bounding_box") or data.get("airspace_bbox")
                if isinstance(raw_bbox, dict):
                    for key in ("lamin", "lomin", "lamax", "lomax"):
                        if key in raw_bbox and raw_bbox[key] is not None:
                            bbox_data[key] = float(raw_bbox[key])

                raw_hubs = data.get("hubs")
                if isinstance(raw_hubs, list):
                    hubs = [_parse_hub_entry(item) for item in raw_hubs if isinstance(item, dict)]
                elif isinstance(raw_hubs, dict):
                    hubs = [
                        _parse_hub_entry(item, code_hint=code)
                        for code, item in raw_hubs.items()
                        if isinstance(item, dict)
                    ]
                elif all(k in data for k in ("CGK", "SIN", "KUL", "DPS", "SUB")):
                    hubs = [
                        _parse_hub_entry(item, code_hint=code)
                        for code, item in data.items()
                        if isinstance(item, dict)
                    ]
            elif isinstance(data, list):
                hubs = [_parse_hub_entry(item) for item in data if isinstance(item, dict)]
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            hubs = []

    if not hubs:
        hubs = [_parse_hub_entry(item) for item in DEFAULT_HUBS]

    bbox = BoundingBox(
        lamin=float(bbox_data["lamin"]),
        lomin=float(bbox_data["lomin"]),
        lamax=float(bbox_data["lamax"]),
        lomax=float(bbox_data["lomax"]),
    )
    return hubs, bbox


def _optional_env(name: str) -> str | None:
    val = os.getenv(name)
    if val is None:
        return None
    stripped = val.strip()
    return stripped if stripped else None


def _float_env(name: str, default: float) -> float:
    raw = _optional_env(name)
    return float(raw) if raw is not None else default


def _int_env(name: str, default: int) -> int:
    raw = _optional_env(name)
    return int(raw) if raw is not None else default


def load_config(
    env_path: Path | None = None,
    hubs_path: Path | None = None,
    bootstrap_servers: str | None = None,
    seed_path: Path | None = None,
) -> IngestionConfig:
    """Load ingestion configuration from .env, environment variables, and config/hubs.json."""
    load_dotenv(dotenv_path=env_path or (PROJECT_ROOT / ".env"), override=False)
    hubs, file_bbox = load_hubs_and_bbox(hubs_path)

    bbox = BoundingBox(
        lamin=_float_env("AIRSPACE_LAMIN", file_bbox.lamin),
        lomin=_float_env("AIRSPACE_LOMIN", file_bbox.lomin),
        lamax=_float_env("AIRSPACE_LAMAX", file_bbox.lamax),
        lomax=_float_env("AIRSPACE_LOMAX", file_bbox.lomax),
    )

    resolved_seed = seed_path or Path(_optional_env("REPLAY_SEED_PATH") or DEFAULT_SEED_PATH)
    if not resolved_seed.is_absolute():
        resolved_seed = PROJECT_ROOT / resolved_seed

    resolved_sink = Path(_optional_env("LOCAL_SINK_DIR") or DEFAULT_LOCAL_SINK_DIR)
    if not resolved_sink.is_absolute():
        resolved_sink = PROJECT_ROOT / resolved_sink

    resolved_bootstrap = (
        bootstrap_servers.strip()
        if bootstrap_servers and bootstrap_servers.strip()
        else (_optional_env("KAFKA_BOOTSTRAP_SERVERS") or "localhost:9092")
    )

    return IngestionConfig(
        opensky_username=_optional_env("OPENSKY_USERNAME"),
        opensky_password=_optional_env("OPENSKY_PASSWORD"),
        bounding_box=bbox,
        hubs=hubs,
        poll_interval_seconds=_int_env("POLL_INTERVAL_SECONDS", 10),
        weather_interval_seconds=_int_env("WEATHER_POLL_INTERVAL_SECONDS", 300),
        kafka_bootstrap_servers=resolved_bootstrap,
        kafka_topic_telemetry=_optional_env("KAFKA_TOPIC_TELEMETRY") or "flight-telemetry",
        kafka_topic_weather=_optional_env("KAFKA_TOPIC_WEATHER") or "airport-weather",
        kafka_topic_dlq=_optional_env("KAFKA_TOPIC_DLQ") or "flight-dlq",
        seed_path=resolved_seed,
        local_sink_dir=resolved_sink,
    )


def resolve_sink_mode(local_sink: bool = False, dry_run: bool = False) -> str:
    """Return 'local_sink' when either --local-sink or --dry-run is active, else 'kafka'."""
    return "local_sink" if (local_sink or dry_run) else "kafka"


def _is_valid_finite_number(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(float(value))


def validate_telemetry_record(record: dict[str, Any]) -> tuple[bool, str | None]:
    """Validate PRD §6 FR-04 / §8.1 telemetry contract fields."""
    if not isinstance(record, dict):
        return False, "INVALID_PAYLOAD_TYPE"

    icao24 = record.get("icao24")
    if not isinstance(icao24, str) or not icao24.strip():
        return False, "MISSING_ICAO24"

    lat = record.get("latitude")
    lon = record.get("longitude")
    if lat is None or lon is None:
        return False, "NULL_COORDINATES"
    if not _is_valid_finite_number(lat) or not _is_valid_finite_number(lon):
        return False, "NON_NUMERIC_COORDINATES"

    lat_f = float(lat)
    lon_f = float(lon)
    if not (-90.0 <= lat_f <= 90.0) or not (-180.0 <= lon_f <= 180.0):
        return False, "OUT_OF_RANGE_COORDINATES"

    event_time = record.get("event_time")
    if not isinstance(event_time, str) or not event_time.strip():
        return False, "MISSING_EVENT_TIME"
    cleaned = event_time.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        datetime.fromisoformat(cleaned)
    except ValueError:
        return False, "INVALID_EVENT_TIME"

    return True, None


def _to_optional_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def map_opensky_state_vector(
    state: Sequence[Any],
    snapshot_time: int | float | None = None,
    ingest_ts_ms: int | None = None,
    source_mode: str = "live",
) -> dict[str, Any]:
    """Map an OpenSky 17-element state vector array to the PRD §8.1 JSON schema."""
    def _at(idx: int) -> Any:
        return state[idx] if idx < len(state) else None

    raw_icao = _at(0)
    icao24 = str(raw_icao).strip().lower() if raw_icao is not None else ""

    raw_callsign = _at(1)
    callsign = str(raw_callsign).strip() if raw_callsign is not None else ""
    if not callsign:
        callsign = "UNKNOWN"

    raw_country = _at(2)
    origin_country = str(raw_country).strip() if raw_country is not None else ""
    if not origin_country:
        origin_country = "UNKNOWN"

    pos_ts = _to_optional_float(_at(3))
    contact_ts = _to_optional_float(_at(4))
    fallback_ts = _to_optional_float(snapshot_time)
    chosen_ts = pos_ts if pos_ts is not None else (contact_ts if contact_ts is not None else fallback_ts)
    event_time = epoch_to_iso_utc(chosen_ts) if chosen_ts is not None else utc_now_iso()

    raw_squawk = _at(14)
    squawk = str(raw_squawk).strip() if raw_squawk is not None and str(raw_squawk).strip() else None

    raw_on_ground = _at(8)
    on_ground = bool(raw_on_ground) if raw_on_ground is not None else False

    return {
        "icao24": icao24 or None,
        "callsign": callsign,
        "origin_country": origin_country,
        "event_time": event_time,
        "ingest_ts": int(ingest_ts_ms if ingest_ts_ms is not None else utc_now_ms()),
        "latitude": _to_optional_float(_at(6)),
        "longitude": _to_optional_float(_at(5)),
        "baro_altitude_m": _to_optional_float(_at(7)),
        "geo_altitude_m": _to_optional_float(_at(13)),
        "on_ground": on_ground,
        "velocity_ms": _to_optional_float(_at(9)),
        "true_track_deg": _to_optional_float(_at(10)),
        "vertical_rate_ms": _to_optional_float(_at(11)),
        "squawk": squawk,
        "source_mode": source_mode,
    }


def normalize_seed_record(
    raw_obj: Any,
    source_mode: str,
    ingest_ts_ms: int | None = None,
    preserve_timestamps: bool = False,
) -> dict[str, Any] | None:
    """Normalize a seed line (PRD §8.1 dict or raw OpenSky 17-element list) for emission."""
    now_ms = int(ingest_ts_ms if ingest_ts_ms is not None else utc_now_ms())
    now_iso = utc_now_iso()

    if isinstance(raw_obj, (list, tuple)):
        record = map_opensky_state_vector(
            raw_obj,
            ingest_ts_ms=now_ms,
            source_mode=source_mode,
        )
        if not preserve_timestamps:
            record["event_time"] = now_iso
        return record

    if not isinstance(raw_obj, dict):
        return None

    raw_icao = raw_obj.get("icao24")
    icao24 = str(raw_icao).strip().lower() if isinstance(raw_icao, str) and raw_icao.strip() else None

    raw_callsign = raw_obj.get("callsign")
    callsign = str(raw_callsign).strip() if raw_callsign is not None else ""
    if not callsign:
        callsign = "UNKNOWN"

    raw_country = raw_obj.get("origin_country")
    origin_country = str(raw_country).strip() if raw_country is not None else ""
    if not origin_country:
        origin_country = "UNKNOWN"

    if preserve_timestamps and isinstance(raw_obj.get("event_time"), str) and raw_obj["event_time"].strip():
        event_time = normalize_iso_utc(raw_obj["event_time"])
    else:
        event_time = now_iso

    raw_squawk = raw_obj.get("squawk")
    squawk = str(raw_squawk).strip() if raw_squawk is not None and str(raw_squawk).strip() else None

    return {
        "icao24": icao24,
        "callsign": callsign,
        "origin_country": origin_country,
        "event_time": event_time,
        "ingest_ts": now_ms,
        "latitude": _to_optional_float(raw_obj.get("latitude")),
        "longitude": _to_optional_float(raw_obj.get("longitude")),
        "baro_altitude_m": _to_optional_float(raw_obj.get("baro_altitude_m")),
        "geo_altitude_m": _to_optional_float(raw_obj.get("geo_altitude_m")),
        "on_ground": bool(raw_obj.get("on_ground", False)),
        "velocity_ms": _to_optional_float(raw_obj.get("velocity_ms")),
        "true_track_deg": _to_optional_float(raw_obj.get("true_track_deg")),
        "vertical_rate_ms": _to_optional_float(raw_obj.get("vertical_rate_ms")),
        "squawk": squawk,
        "source_mode": source_mode,
    }


def iter_seed_records(seed_path: Path, loop: bool = False) -> Iterator[Any]:
    """Stream parsed JSON lines from seed_path without loading the full file into memory."""
    if not seed_path.is_file():
        return
    while True:
        emitted_in_pass = 0
        with seed_path.open("r", encoding="utf-8") as handle:
            for line in handle:
                text = line.strip()
                if not text:
                    continue
                try:
                    yield json.loads(text)
                    emitted_in_pass += 1
                except json.JSONDecodeError:
                    continue
        if not loop or emitted_in_pass == 0:
            break


def read_seed_batch(
    seed_path: Path,
    offset: int = 0,
    limit: int = 200,
) -> tuple[list[Any], int]:
    """Read up to `limit` JSONL records starting at `offset`, wrapping to 0 at EOF."""
    if not seed_path.is_file() or limit <= 0:
        return [], 0

    lines: list[Any] = []
    with seed_path.open("r", encoding="utf-8") as handle:
        all_valid: list[str] = [ln.strip() for ln in handle if ln.strip()]

    total = len(all_valid)
    if total == 0:
        return [], 0

    idx = offset % total
    steps = 0
    while len(lines) < limit and steps < total:
        raw_line = all_valid[(idx + steps) % total]
        steps += 1
        try:
            lines.append(json.loads(raw_line))
        except json.JSONDecodeError:
            continue

    next_offset = (idx + steps) % total
    return lines, next_offset


def fetch_json_with_retry(
    url: str,
    params: dict[str, Any] | None = None,
    auth: tuple[str, str] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 15.0,
    max_retries: int = 3,
    base_backoff: float = 1.0,
    max_backoff: float = 10.0,
    session: requests.Session | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Fetch JSON over HTTP GET with exponential backoff on 429/5xx/timeouts."""
    client = session or requests
    last_error: HttpFetchError | None = None
    retryable_statuses = {429, 500, 502, 503, 504}

    for attempt in range(max_retries + 1):
        try:
            response = client.get(
                url,
                params=params,
                auth=auth,
                headers=headers,
                timeout=timeout,
            )
            status = response.status_code
            if status in retryable_statuses:
                last_error = HttpFetchError(
                    f"HTTP {status} from {url}",
                    status_code=status,
                )
                if attempt < max_retries:
                    delay = min(max_backoff, base_backoff * (2**attempt))
                    retry_after = response.headers.get("Retry-After") if hasattr(response, "headers") else None
                    if retry_after is not None:
                        try:
                            delay = min(max_backoff, max(0.0, float(retry_after)))
                        except ValueError:
                            pass
                    if delay > 0:
                        sleep_fn(delay)
                    continue
                raise last_error

            if status >= 400:
                raise HttpFetchError(f"HTTP {status} from {url}", status_code=status)

            payload = response.json()
            if not isinstance(payload, dict):
                raise HttpFetchError(f"Expected JSON object from {url}", status_code=status)
            return payload

        except HttpFetchError:
            raise
        except (requests.RequestException, ValueError) as exc:
            last_error = HttpFetchError(f"Request failed for {url}: {exc}")
            if attempt < max_retries:
                delay = min(max_backoff, base_backoff * (2**attempt))
                if delay > 0:
                    sleep_fn(delay)
                continue
            raise last_error from exc

    raise last_error or HttpFetchError(f"Request failed for {url}")


class MessagePublisher:
    """Unified publisher supporting Apache Kafka (kafka-python-ng) and local JSONL sink."""

    def __init__(
        self,
        mode: str = "kafka",
        bootstrap_servers: str = "localhost:9092",
        local_sink_dir: Path | str = DEFAULT_LOCAL_SINK_DIR,
        acks: int | str = 1,
        linger_ms: int = 10,
        batch_size: int = 32768,
        kafka_producer_factory: Callable[..., Any] | None = None,
    ) -> None:
        if mode not in {"kafka", "local_sink"}:
            raise ValueError(f"Unsupported publisher mode: {mode}")
        self.mode = mode
        self.bootstrap_servers = bootstrap_servers
        self.local_sink_dir = Path(local_sink_dir)
        self.acks = acks
        self.linger_ms = linger_ms
        self.batch_size = batch_size
        self._kafka_producer_factory = kafka_producer_factory

        self._producer: Any = None
        self._sink_handles: dict[str, Any] = {}
        self._lock = threading.Lock()
        self.published_count = 0
        self.failed_count = 0

    def _ensure_kafka_producer(self) -> Any:
        if self._producer is None:
            factory = self._kafka_producer_factory
            if factory is None:
                from kafka import KafkaProducer

                factory = KafkaProducer

            servers = [s.strip() for s in self.bootstrap_servers.split(",") if s.strip()]
            self._producer = factory(
                bootstrap_servers=servers or ["localhost:9092"],
                acks=self.acks,
                linger_ms=self.linger_ms,
                batch_size=self.batch_size,
                retries=3,
            )
        return self._producer

    def _get_sink_handle(self, topic: str) -> Any:
        handle = self._sink_handles.get(topic)
        if handle is None:
            self.local_sink_dir.mkdir(parents=True, exist_ok=True)
            safe_topic = Path(topic).name
            target = self.local_sink_dir / f"{safe_topic}.jsonl"
            handle = target.open("ab")
            self._sink_handles[topic] = handle
        return handle

    def _on_kafka_success(self, _metadata: Any) -> None:
        with self._lock:
            self.published_count += 1

    def _on_kafka_error(self, _exc: BaseException) -> None:
        with self._lock:
            self.failed_count += 1

    def publish(
        self,
        topic: str,
        payload: dict[str, Any],
        key: str | None = None,
        sync: bool = False,
    ) -> bool:
        """Publish a JSON-serializable payload to Kafka or local_sink/<topic>.jsonl."""
        raw_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

        if self.mode == "local_sink":
            line_bytes = raw_bytes + b"\n"
            try:
                with self._lock:
                    handle = self._get_sink_handle(topic)
                    handle.write(line_bytes)
                    if sync:
                        handle.flush()
                    self.published_count += 1
                return True
            except OSError:
                with self._lock:
                    self.failed_count += 1
                return False

        key_bytes = key.encode("utf-8") if key is not None else None
        try:
            producer = self._ensure_kafka_producer()
            future = producer.send(topic, key=key_bytes, value=raw_bytes)
            if sync:
                future.get(timeout=15)
                with self._lock:
                    self.published_count += 1
            else:
                if hasattr(future, "add_callback") and hasattr(future, "add_errback"):
                    future.add_callback(self._on_kafka_success)
                    future.add_errback(self._on_kafka_error)
                else:
                    with self._lock:
                        self.published_count += 1
            return True
        except Exception:
            with self._lock:
                self.failed_count += 1
            return False

    def flush(self, timeout: float | None = None) -> None:
        """Flush buffered messages to the active sink."""
        if self.mode == "local_sink":
            with self._lock:
                for handle in self._sink_handles.values():
                    handle.flush()
            return

        if self._producer is not None:
            if timeout is not None:
                self._producer.flush(timeout=timeout)
            else:
                self._producer.flush()

    def close(self) -> None:
        """Flush and release underlying sink resources."""
        try:
            self.flush()
        finally:
            if self.mode == "local_sink":
                with self._lock:
                    for handle in self._sink_handles.values():
                        handle.close()
                    self._sink_handles.clear()
            elif self._producer is not None:
                self._producer.close()
                self._producer = None

    def __enter__(self) -> MessagePublisher:
        return self

    def __exit__(self, _exc_type: Any, _exc_val: Any, _exc_tb: Any) -> None:
        self.close()


def add_common_cli_args(
    parser: argparse.ArgumentParser,
    default_interval: int | None = None,
    include_polling: bool = True,
) -> None:
    """Attach standard CLI flags shared across AegisFlight producers."""
    parser.add_argument(
        "--local-sink",
        action="store_true",
        help="Write JSONL records to data/local_sink/<topic>.jsonl instead of Kafka.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Alias for --local-sink to test without Docker/Kafka.",
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=None,
        help="Override KAFKA_BOOTSTRAP_SERVERS (e.g. localhost:9092).",
    )
    if include_polling:
        parser.add_argument(
            "--once",
            action="store_true",
            help="Execute a single polling cycle and exit.",
        )
        parser.add_argument(
            "--interval",
            type=float,
            default=default_interval,
            help="Polling interval in seconds.",
        )


def run_polling_loop(
    poll_fn: Callable[[], Any],
    interval_seconds: float,
    once: bool = False,
    logger: logging.Logger | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Run poll_fn once or repeatedly every interval_seconds until interrupted."""
    try:
        while True:
            cycle_start = time.monotonic()
            poll_fn()
            if once:
                break
            elapsed = time.monotonic() - cycle_start
            remaining = max(0.0, float(interval_seconds) - elapsed)
            if remaining > 0:
                sleep_fn(remaining)
    except KeyboardInterrupt:
        if logger is not None:
            logger.info("Polling interrupted by user; shutting down cleanly.")
