"""AegisFlight Ingestion Layer.

Provides shared configuration/publishing primitives and producers for:
- Live OpenSky ADS-B telemetry with automatic replay fallback
- Live Open-Meteo airport weather with PRD severity index scoring
- Controlled-rate historical replay stress generator (1x / 10x)
"""

from ingestion.common import (
    BoundingBox,
    HubConfig,
    HttpFetchError,
    IngestionConfig,
    MessagePublisher,
    fetch_json_with_retry,
    load_config,
    load_hubs_and_bbox,
    map_opensky_state_vector,
    normalize_seed_record,
    resolve_sink_mode,
    validate_telemetry_record,
)

__all__ = [
    "BoundingBox",
    "HubConfig",
    "HttpFetchError",
    "IngestionConfig",
    "MessagePublisher",
    "fetch_json_with_retry",
    "load_config",
    "load_hubs_and_bbox",
    "map_opensky_state_vector",
    "normalize_seed_record",
    "resolve_sink_mode",
    "validate_telemetry_record",
]
