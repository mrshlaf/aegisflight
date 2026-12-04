"""OpenSky Network live ADS-B producer with automatic replay fallback."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import requests

from ingestion.common import (
    HttpFetchError,
    IngestionConfig,
    MessagePublisher,
    add_common_cli_args,
    fetch_json_with_retry,
    load_config,
    map_opensky_state_vector,
    normalize_seed_record,
    read_seed_batch,
    resolve_sink_mode,
    run_polling_loop,
    setup_logging,
    utc_now_ms,
    validate_telemetry_record,
)

OPENSKY_STATES_URL = "https://opensky-network.org/api/states/all"


class OpenSkyProducer:
    """Polls OpenSky SEA airspace states and publishes PRD §8.1 events with replay fallback."""

    def __init__(
        self,
        config: IngestionConfig,
        publisher: MessagePublisher,
        keep_invalid: bool = False,
        fallback_batch_size: int = 200,
        session: requests.Session | None = None,
        logger: Any = None,
    ) -> None:
        self.config = config
        self.publisher = publisher
        self.keep_invalid = keep_invalid
        self.fallback_batch_size = fallback_batch_size
        self.session = session or requests.Session()
        self.logger = logger or setup_logging("aegisflight.opensky")
        self._seed_offset = 0

    def _auth_tuple(self) -> tuple[str, str] | None:
        if self.config.opensky_username and self.config.opensky_password:
            return (self.config.opensky_username, self.config.opensky_password)
        return None

    def fetch_live_payload(self) -> dict[str, Any]:
        """Fetch live OpenSky state vectors for the configured SEA bounding box."""
        return fetch_json_with_retry(
            url=OPENSKY_STATES_URL,
            params=self.config.bounding_box.to_params(),
            auth=self._auth_tuple(),
            timeout=15.0,
            max_retries=2,
            base_backoff=1.0,
            max_backoff=5.0,
            session=self.session,
        )

    def _emit_records(self, records: list[dict[str, Any]]) -> tuple[int, int, int]:
        published = 0
        skipped_invalid = 0
        failed = 0

        for record in records:
            is_valid, reason = validate_telemetry_record(record)
            if not is_valid and not self.keep_invalid:
                skipped_invalid += 1
                self.logger.debug("Skipping invalid telemetry record (%s): %s", reason, record.get("icao24"))
                continue

            key = record.get("icao24") or "unknown"
            ok = self.publisher.publish(
                topic=self.config.kafka_topic_telemetry,
                payload=record,
                key=str(key),
                sync=False,
            )
            if ok:
                published += 1
            else:
                failed += 1

        self.publisher.flush()
        return published, skipped_invalid, failed

    def publish_fallback_batch(self) -> dict[str, int]:
        """Read a batch from opensky_sea_seed.jsonl and emit with source_mode='replay_fallback'."""
        raw_batch, next_offset = read_seed_batch(
            seed_path=self.config.seed_path,
            offset=self._seed_offset,
            limit=self.fallback_batch_size,
        )
        self._seed_offset = next_offset

        if not raw_batch:
            self.logger.warning(
                "Fallback requested but replay seed unavailable or empty at %s",
                self.config.seed_path,
            )
            return {
                "fetched": 0,
                "published": 0,
                "skipped_invalid": 0,
                "failed": 0,
                "used_fallback": 1,
            }

        now_ms = utc_now_ms()
        records: list[dict[str, Any]] = []
        for item in raw_batch:
            normalized = normalize_seed_record(
                item,
                source_mode="replay_fallback",
                ingest_ts_ms=now_ms,
                preserve_timestamps=False,
            )
            if normalized is not None:
                records.append(normalized)

        published, skipped_invalid, failed = self._emit_records(records)
        self.logger.info(
            "Fallback batch emitted: fetched=%d published=%d skipped_invalid=%d failed=%d mode=%s",
            len(raw_batch),
            published,
            skipped_invalid,
            failed,
            self.publisher.mode,
        )
        return {
            "fetched": len(raw_batch),
            "published": published,
            "skipped_invalid": skipped_invalid,
            "failed": failed,
            "used_fallback": 1,
        }

    def run_once(self) -> dict[str, int]:
        """Execute one OpenSky polling cycle, falling back automatically on HTTP/network failure."""
        try:
            payload = self.fetch_live_payload()
            states = payload.get("states") or []
            snapshot_time = payload.get("time")
            now_ms = utc_now_ms()
            records = [
                map_opensky_state_vector(
                    state,
                    snapshot_time=snapshot_time,
                    ingest_ts_ms=now_ms,
                    source_mode="live",
                )
                for state in states
                if isinstance(state, (list, tuple))
            ]
            published, skipped_invalid, failed = self._emit_records(records)
            self.logger.info(
                "OpenSky live cycle: fetched=%d published=%d skipped_invalid=%d failed=%d mode=%s",
                len(states),
                published,
                skipped_invalid,
                failed,
                self.publisher.mode,
            )
            return {
                "fetched": len(states),
                "published": published,
                "skipped_invalid": skipped_invalid,
                "failed": failed,
                "used_fallback": 0,
            }
        except (HttpFetchError, Exception) as exc:
            self.logger.warning(
                "OpenSky live API unavailable (%s); activating replay_fallback from %s",
                exc,
                self.config.seed_path,
            )
            return self.publish_fallback_batch()


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="AegisFlight OpenSky Network live ADS-B producer with replay fallback.",
    )
    add_common_cli_args(parser, default_interval=None, include_polling=True)
    parser.add_argument(
        "--keep-invalid",
        action="store_true",
        help="Publish records with missing icao24 or null coordinates (for DLQ testing).",
    )
    parser.add_argument(
        "--seed-path",
        type=Path,
        default=None,
        help="Override fallback replay seed JSONL path.",
    )
    parser.add_argument(
        "--fallback-batch-size",
        type=int,
        default=200,
        help="Number of seed events emitted per cycle when in replay_fallback mode.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    config = load_config(
        bootstrap_servers=args.bootstrap_servers,
        seed_path=args.seed_path,
    )
    interval = args.interval if args.interval is not None else config.poll_interval_seconds
    sink_mode = resolve_sink_mode(local_sink=args.local_sink, dry_run=args.dry_run)
    logger = setup_logging("aegisflight.opensky")

    with MessagePublisher(
        mode=sink_mode,
        bootstrap_servers=config.kafka_bootstrap_servers,
        local_sink_dir=config.local_sink_dir,
    ) as publisher:
        producer = OpenSkyProducer(
            config=config,
            publisher=publisher,
            keep_invalid=args.keep_invalid,
            fallback_batch_size=args.fallback_batch_size,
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
