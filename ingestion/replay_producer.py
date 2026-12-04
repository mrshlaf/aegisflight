"""Controlled-rate replay stress generator (1x = 100 ev/s, 10x = 1000 ev/s) for AegisFlight."""

from __future__ import annotations

import argparse
from pathlib import Path
import time
from typing import Any, Callable

from ingestion.common import (
    IngestionConfig,
    MessagePublisher,
    add_common_cli_args,
    iter_seed_records,
    load_config,
    normalize_seed_record,
    resolve_sink_mode,
    setup_logging,
    utc_now_ms,
    validate_telemetry_record,
)


def resolve_source_mode(rate: float) -> str:
    """Return 'replay_1x' for rate==100 else 'replay_<rate>eps'."""
    if abs(float(rate) - 100.0) < 1e-9:
        return "replay_1x"
    rate_label = int(rate) if float(rate).is_integer() else rate
    return f"replay_{rate_label}eps"


def run_replay(
    config: IngestionConfig,
    publisher: MessagePublisher,
    rate: float = 100.0,
    max_events: int | None = None,
    duration_seconds: float | None = None,
    preserve_timestamps: bool = False,
    keep_invalid: bool = False,
    logger: Any = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Replay events from seed_path to flight-telemetry at the target rate."""
    if rate <= 0:
        raise ValueError("--rate must be > 0")
    if max_events is not None and max_events <= 0:
        raise ValueError("--max-events must be > 0")
    if duration_seconds is not None and duration_seconds <= 0:
        raise ValueError("--duration-seconds must be > 0")

    log = logger or setup_logging("aegisflight.replay")
    if not config.seed_path.is_file():
        raise FileNotFoundError(f"Replay seed file not found: {config.seed_path}")

    source_mode = resolve_source_mode(rate)
    loop_seed = max_events is not None or duration_seconds is not None

    # Pace in ~50ms windows so Windows ~15.6ms timer granularity does not cap throughput at ~64 ev/s.
    pacing_batch_size = max(1, min(100, int(round(rate / 20.0))))

    sent_accepted = 0
    skipped_invalid = 0
    enqueue_failed = 0
    start_pub = publisher.published_count
    start_fail = publisher.failed_count
    start_perf = time.perf_counter()

    try:
        for raw_item in iter_seed_records(config.seed_path, loop=loop_seed):
            if max_events is not None and sent_accepted >= max_events:
                break
            if duration_seconds is not None and (time.perf_counter() - start_perf) >= duration_seconds:
                break

            record = normalize_seed_record(
                raw_item,
                source_mode=source_mode,
                ingest_ts_ms=utc_now_ms(),
                preserve_timestamps=preserve_timestamps,
            )
            if record is None:
                skipped_invalid += 1
                continue

            is_valid, _ = validate_telemetry_record(record)
            if not is_valid and not keep_invalid:
                skipped_invalid += 1
                continue

            key = record.get("icao24") or "unknown"
            ok = publisher.publish(
                topic=config.kafka_topic_telemetry,
                payload=record,
                key=str(key),
                sync=False,
            )
            if ok:
                sent_accepted += 1
            else:
                enqueue_failed += 1

            if sent_accepted > 0 and sent_accepted % pacing_batch_size == 0:
                if max_events is not None and sent_accepted >= max_events:
                    break
                expected_elapsed = sent_accepted / float(rate)
                actual_elapsed = time.perf_counter() - start_perf
                if duration_seconds is not None and actual_elapsed >= duration_seconds:
                    break
                sleep_for = expected_elapsed - actual_elapsed
                if duration_seconds is not None:
                    sleep_for = min(sleep_for, max(0.0, duration_seconds - actual_elapsed))
                if sleep_for >= 0.015:
                    sleep_fn(sleep_for)
    except KeyboardInterrupt:
        log.info("Replay interrupted by user; flushing buffered messages.")

    publisher.flush()
    elapsed_seconds = max(time.perf_counter() - start_perf, 1e-6)

    delta_pub = publisher.published_count - start_pub
    delta_fail = publisher.failed_count - start_fail
    if (delta_pub + delta_fail) > 0:
        total_sent = delta_pub
        failed_count = delta_fail
    else:
        total_sent = sent_accepted
        failed_count = enqueue_failed
    actual_eps = total_sent / elapsed_seconds

    metrics = {
        "total_events_sent": total_sent,
        "elapsed_seconds": round(elapsed_seconds, 4),
        "actual_events_per_sec": round(actual_eps, 2),
        "failed_count": failed_count,
        "skipped_invalid": skipped_invalid,
        "target_rate": float(rate),
        "source_mode": source_mode,
        "sink_mode": publisher.mode,
    }
    log.info(
        "Replay summary: sent=%d elapsed=%.3fs actual_rate=%.2f ev/s target_rate=%.1f failed=%d skipped=%d source_mode=%s sink=%s",
        metrics["total_events_sent"],
        metrics["elapsed_seconds"],
        metrics["actual_events_per_sec"],
        metrics["target_rate"],
        metrics["failed_count"],
        metrics["skipped_invalid"],
        metrics["source_mode"],
        metrics["sink_mode"],
    )
    print(
        f"REPLAY_SUMMARY total_events_sent={metrics['total_events_sent']} "
        f"elapsed_seconds={metrics['elapsed_seconds']} "
        f"actual_events_per_sec={metrics['actual_events_per_sec']} "
        f"failed_count={metrics['failed_count']} "
        f"skipped_invalid={metrics['skipped_invalid']} "
        f"source_mode={metrics['source_mode']}"
    )
    return metrics


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="AegisFlight controlled-rate ADS-B replay stress generator (1x=100, 10x=1000).",
    )
    add_common_cli_args(parser, include_polling=False)
    parser.add_argument(
        "--rate",
        type=float,
        default=100.0,
        help="Target emission rate in events/sec (100 for 1x, 1000 for 10x).",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Optional maximum number of events to emit.",
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=None,
        help="Optional maximum replay duration in seconds.",
    )
    parser.add_argument(
        "--preserve-timestamps",
        action="store_true",
        help="Preserve original event_time from seed records instead of updating to current UTC.",
    )
    parser.add_argument(
        "--seed-path",
        type=Path,
        default=None,
        help="Override replay seed JSONL path (default: data/replay_seed/opensky_sea_seed.jsonl).",
    )
    parser.add_argument(
        "--keep-invalid",
        action="store_true",
        help="Emit invalid seed records instead of filtering them out.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    config = load_config(
        bootstrap_servers=args.bootstrap_servers,
        seed_path=args.seed_path,
    )
    sink_mode = resolve_sink_mode(local_sink=args.local_sink, dry_run=args.dry_run)
    logger = setup_logging("aegisflight.replay")

    with MessagePublisher(
        mode=sink_mode,
        bootstrap_servers=config.kafka_bootstrap_servers,
        local_sink_dir=config.local_sink_dir,
    ) as publisher:
        run_replay(
            config=config,
            publisher=publisher,
            rate=args.rate,
            max_events=args.max_events,
            duration_seconds=args.duration_seconds,
            preserve_timestamps=args.preserve_timestamps,
            keep_invalid=args.keep_invalid,
            logger=logger,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
