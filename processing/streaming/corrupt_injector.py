"""Inject a controlled share of corrupt telemetry into Kafka to prove the DLQ path (FR-04 / DoD).

Sends ``--total`` messages to ``flight-telemetry``; ``--corrupt-pct`` of them are broken in one of six
ways (malformed JSON, missing icao24, null coordinates, out-of-range coordinates, missing and
invalid event_time). The expected per-reason counts are printed so they can be compared with
``data/gold/pipeline_metrics.json`` -> ``dlq.by_reason`` and with the ``flight-dlq`` topic.

    python -m processing.streaming.corrupt_injector --total 2000 --corrupt-pct 5
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
import random
import time

CORRUPTIONS = (
    "MALFORMED_JSON",
    "MISSING_ICAO24",
    "NULL_COORDINATES",
    "OUT_OF_RANGE_COORDINATES",
    "MISSING_EVENT_TIME",
    "INVALID_EVENT_TIME",
)


def valid_record(i: int, now: datetime, rng: random.Random) -> dict:
    return {
        "icao24": f"c0{i % 4096:04x}",
        "callsign": f"TST{i % 4096:04d}",
        "origin_country": "Indonesia",
        "event_time": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "ingest_ts": int(time.time() * 1000),
        "latitude": round(rng.uniform(-10.0, 7.0), 5),
        "longitude": round(rng.uniform(96.0, 140.0), 5),
        "baro_altitude_m": round(rng.uniform(1000, 11000), 1),
        "geo_altitude_m": None,
        "on_ground": False,
        "velocity_ms": round(rng.uniform(120, 260), 1),
        "true_track_deg": round(rng.uniform(0, 360), 1),
        "vertical_rate_ms": round(rng.uniform(-8, 8), 2),
        "squawk": "2000",
        "source_mode": "corrupt_injector",
    }


def corrupt(record: dict, kind: str) -> bytes:
    rec = dict(record)
    if kind == "MALFORMED_JSON":
        return json.dumps(rec)[:-7].encode()  # truncated payload
    if kind == "MISSING_ICAO24":
        rec["icao24"] = ""
    elif kind == "NULL_COORDINATES":
        rec["latitude"] = None
    elif kind == "OUT_OF_RANGE_COORDINATES":
        rec["longitude"] = 512.0
    elif kind == "MISSING_EVENT_TIME":
        rec.pop("event_time")
    elif kind == "INVALID_EVENT_TIME":
        rec["event_time"] = "29/11/2026 7:15"
    return json.dumps(rec).encode()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_TELEMETRY", "flight-telemetry"))
    p.add_argument("--total", type=int, default=2000)
    p.add_argument("--corrupt-pct", type=float, default=5.0)
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args(argv)

    from kafka import KafkaProducer

    rng = random.Random(args.seed)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap_servers.split(","), linger_ms=10)
    n_corrupt = round(args.total * args.corrupt_pct / 100.0)
    corrupt_idx = set(rng.sample(range(args.total), n_corrupt))
    expected: Counter[str] = Counter()
    now = datetime.now(timezone.utc)
    for i in range(args.total):
        rec = valid_record(i, now, rng)
        if i in corrupt_idx:
            kind = CORRUPTIONS[sum(expected.values()) % len(CORRUPTIONS)]  # round-robin over the 6 kinds
            expected[kind] += 1
            value = corrupt(rec, kind)
        else:
            value = json.dumps(rec).encode()
        producer.send(args.topic, key=rec["icao24"].encode(), value=value)
    producer.flush()
    producer.close()
    print(json.dumps({"sent_total": args.total, "sent_valid": args.total - n_corrupt,
                      "sent_corrupt": n_corrupt, "expected_dlq_by_reason": dict(expected)}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
