"""Open-Meteo weather producer for AegisFlight's 5 strategic SEA hub airports."""

from __future__ import annotations

import argparse
from typing import Any

import requests

from ingestion.common import (
    HubConfig,
    HttpFetchError,
    IngestionConfig,
    MessagePublisher,
    add_common_cli_args,
    fetch_json_with_retry,
    load_config,
    normalize_iso_utc,
    resolve_sink_mode,
    run_polling_loop,
    setup_logging,
)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_CURRENT_VARS = "wind_speed_10m,wind_gusts_10m,precipitation,visibility,weather_code"


def compute_weather_severity_idx(
    precipitation_mm: float,
    wind_gusts_kmh: float,
    visibility_m: float,
) -> float:
    """Compute weather_severity_idx in [0, 1] per PRD §9.3, rounded to 4 decimals."""
    precip_term = 0.40 * min(max(float(precipitation_mm), 0.0) / 15.0, 1.0)
    gust_term = 0.35 * min(max(float(wind_gusts_kmh), 0.0) / 55.0, 1.0)
    vis_term = 0.25 * max(0.0, 1.0 - max(float(visibility_m), 0.0) / 10000.0)
    return round(min(1.0, precip_term + gust_term + vis_term), 4)


def map_openmeteo_response(hub: HubConfig, raw_response: dict[str, Any]) -> dict[str, Any]:
    """Map an Open-Meteo current-weather response to the PRD §8.2 JSON contract."""
    current = raw_response.get("current") or {}
    wind_speed_kmh = float(current.get("wind_speed_10m") if current.get("wind_speed_10m") is not None else 0.0)
    wind_gusts_kmh = float(current.get("wind_gusts_10m") if current.get("wind_gusts_10m") is not None else 0.0)
    precipitation_mm = float(current.get("precipitation") if current.get("precipitation") is not None else 0.0)
    visibility_m = float(current.get("visibility") if current.get("visibility") is not None else 10000.0)
    weather_code = int(current.get("weather_code") if current.get("weather_code") is not None else 0)

    severity_idx = compute_weather_severity_idx(
        precipitation_mm=precipitation_mm,
        wind_gusts_kmh=wind_gusts_kmh,
        visibility_m=visibility_m,
    )

    return {
        "hub_code": hub.hub_code,
        "event_time": normalize_iso_utc(current.get("time")),
        "wind_speed_kmh": round(wind_speed_kmh, 2),
        "wind_gusts_kmh": round(wind_gusts_kmh, 2),
        "precipitation_mm": round(precipitation_mm, 2),
        "visibility_m": round(visibility_m, 1),
        "weather_code": weather_code,
        "weather_severity_idx": severity_idx,
    }


class WeatherProducer:
    """Polls Open-Meteo current conditions for all 5 SEA hubs and emits PRD §8.2 records."""

    def __init__(
        self,
        config: IngestionConfig,
        publisher: MessagePublisher,
        session: requests.Session | None = None,
        logger: Any = None,
    ) -> None:
        self.config = config
        self.publisher = publisher
        self.session = session or requests.Session()
        self.logger = logger or setup_logging("aegisflight.weather")

    def fetch_hub_weather(self, hub: HubConfig) -> dict[str, Any]:
        """Fetch and map current weather for a single airport hub."""
        raw = fetch_json_with_retry(
            url=OPEN_METEO_URL,
            params={
                "latitude": hub.latitude,
                "longitude": hub.longitude,
                "current": OPEN_METEO_CURRENT_VARS,
                "timezone": "UTC",
            },
            timeout=15.0,
            max_retries=2,
            base_backoff=1.0,
            max_backoff=5.0,
            session=self.session,
        )
        return map_openmeteo_response(hub, raw)

    def run_once(self) -> dict[str, int]:
        """Poll all configured hubs once and publish valid weather snapshots."""
        published = 0
        failed = 0

        for hub in self.config.hubs:
            try:
                record = self.fetch_hub_weather(hub)
                ok = self.publisher.publish(
                    topic=self.config.kafka_topic_weather,
                    payload=record,
                    key=hub.hub_code,
                    sync=False,
                )
                if ok:
                    published += 1
                else:
                    failed += 1
            except (HttpFetchError, Exception) as exc:
                failed += 1
                self.logger.warning("Weather fetch failed for hub %s: %s", hub.hub_code, exc)

        self.publisher.flush()
        self.logger.info(
            "Weather cycle completed: hubs=%d published=%d failed=%d mode=%s",
            len(self.config.hubs),
            published,
            failed,
            self.publisher.mode,
        )
        return {
            "hubs": len(self.config.hubs),
            "published": published,
            "failed": failed,
        }


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="AegisFlight Open-Meteo weather producer for CGK, SIN, KUL, DPS, SUB.",
    )
    add_common_cli_args(parser, default_interval=300, include_polling=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    config = load_config(bootstrap_servers=args.bootstrap_servers)
    interval = args.interval if args.interval is not None else config.weather_interval_seconds
    sink_mode = resolve_sink_mode(local_sink=args.local_sink, dry_run=args.dry_run)
    logger = setup_logging("aegisflight.weather")

    with MessagePublisher(
        mode=sink_mode,
        bootstrap_servers=config.kafka_bootstrap_servers,
        local_sink_dir=config.local_sink_dir,
    ) as publisher:
        producer = WeatherProducer(
            config=config,
            publisher=publisher,
            logger=logger,
        )
        run_polling_loop(
            poll_fn=producer.run_once,
            interval_seconds=interval,
            once=args.once,
            logger=logger,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
