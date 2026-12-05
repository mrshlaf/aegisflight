"""Batch recompute of Silver from the immutable replay seed (Lambda batch layer, no Kafka needed).

The speed layer fills ``data/silver`` from Kafka. This job rebuilds the same tables straight from
``data/replay_seed/opensky_sea_seed.jsonl`` with the *speed-layer code itself*, so batch analytics,
MLlib training and the storage benchmark can run on a laptop without the Docker stack:

1. ``stream_job.parse_telemetry`` validation (invalid rows are counted per DLQ reason and dropped);
2. ``dropDuplicates(icao24, event_time)`` — the streaming dedup key;
3. ``stream_job.enrich_batch`` — broadcast Haversine geofence, rapid-descent / squawk flags, ``tgl``;
4. ``HoldingTracker`` (PRD §9.2) replayed per aircraft in event-time order on the executors;
5. Silver telemetry ``tgl/region`` through ``append_partitioned_idempotent``.

Weather: Open-Meteo 15-minute data for every hub over the seed's time span → Silver weather
``tgl/hub_code`` (mapped with ``ingestion.weather_producer.map_openmeteo_response``).

Files are committed under batch id ``REBUILD_BATCH_ID``, a value the streaming query never
reaches, so a re-run replaces its own files and never touches files written by the speed layer.

    python -m processing.batch.rebuild_silver [--seed data/replay_seed/opensky_sea_seed.jsonl]
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
from typing import Any, Iterable

from processing.batch.common import HUBS_PATH, SILVER_TELEMETRY_PATH, SILVER_WEATHER_PATH, build_spark, resolve

log = logging.getLogger("aegisflight.batch.rebuild_silver")

REBUILD_BATCH_ID = 9_999_999_999
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_15MIN_VARS = "wind_speed_10m,wind_gusts_10m,precipitation,visibility,weather_code"
DEFAULT_SEED = "data/replay_seed/opensky_sea_seed.jsonl"


def holding_rows_for_aircraft(item: tuple[str, Iterable[tuple[Any, ...]]]) -> list[tuple[str, int]]:
    """Run the PRD §9.2 tracker over one aircraft's positions; return (icao24, epoch_ms) of holding rows."""
    from processing.streaming.anomaly_detector import HoldingTracker

    icao24, points = item
    tracker = HoldingTracker()
    out = []
    for epoch_ms, track, in_zone, on_ground, altitude in sorted(points, key=lambda p: p[0]):
        if tracker.update(icao24, epoch_ms / 1000.0, track, bool(in_zone), bool(on_ground), altitude).is_holding:
            out.append((icao24, int(epoch_ms)))
    return out


def rebuild_telemetry(spark, seed_path: str, silver_path: str, hubs_path: str) -> dict[str, Any]:
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

    from processing.streaming.geofence import hubs_dataframe, load_hubs
    from processing.streaming.stream_job import enrich_batch, parse_telemetry
    from storage import parquet_schema as ps
    from storage.parquet_sink import append_partitioned_idempotent

    raw = spark.read.text(seed_path).select(F.lit(None).cast("binary").alias("key"), F.col("value"))
    parsed = parse_telemetry(raw).persist()
    rejected = {r["error_reason"]: r["count"]
                for r in parsed.where(F.col("error_reason").isNotNull()).groupBy("error_reason").count().collect()}
    valid = (
        parsed.where(F.col("error_reason").isNull())
        .drop("raw_payload", "kafka_key", "error_reason")
        .dropDuplicates(["icao24", "event_time"])
    )
    enriched = enrich_batch(valid, hubs_dataframe(spark, load_hubs(hubs_path))).persist()

    holding_schema = StructType([
        StructField("icao24", StringType(), False),
        StructField("epoch_ms", LongType(), False),
        StructField("_holding", BooleanType(), False),
    ])
    holding_keys = (
        enriched.select("icao24", "epoch_ms", "true_track_deg", "in_approach_zone", "on_ground", "baro_altitude_m")
        .rdd.map(lambda r: (r[0], (r[1], r[2], r[3], r[4], r[5])))
        .groupByKey()
        .flatMap(holding_rows_for_aircraft)
        .map(lambda k: (k[0], k[1], True))
    )
    holding_df = spark.createDataFrame(holding_keys, holding_schema)
    silver = (
        enriched.join(holding_df, ["icao24", "epoch_ms"], "left")
        .withColumn("is_holding", F.coalesce(F.col("_holding"), F.lit(False)))
        .select(*ps.SILVER_TELEMETRY_COLUMNS, *ps.SILVER_PARTITION_COLUMNS)
        .persist()
    )
    stats = silver.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("icao24").alias("aircraft"),
        F.sum(F.col("is_holding").cast("int")).alias("holding_rows"),
        F.min(F.unix_timestamp("event_time")).alias("first_epoch_s"),
        F.max(F.unix_timestamp("event_time")).alias("last_epoch_s"),
    ).first().asDict()
    staging = silver_path.rstrip("/").rsplit("/", 1)[0] + "/_staging/rebuild_telemetry"
    files = append_partitioned_idempotent(silver, silver_path, staging, REBUILD_BATCH_ID, ps.SILVER_PARTITION_COLUMNS)
    for df in (silver, enriched, parsed):
        df.unpersist()
    stats.update({"rejected_by_reason": rejected, "silver_files": files})
    return stats


def fetch_weather_15min(start: datetime, end: datetime, hubs_path: str) -> list[dict[str, Any]]:
    """Open-Meteo 15-minute rows for every hub covering [start, end], mapped to the PRD §8.2 contract."""
    from ingestion.common import fetch_json_with_retry, load_hubs_and_bbox
    from ingestion.weather_producer import map_openmeteo_response

    hubs, _bbox = load_hubs_and_bbox(Path(hubs_path))
    lo = start.replace(minute=start.minute - start.minute % 15, second=0, microsecond=0)
    hi = end + timedelta(minutes=15)
    rows: list[dict[str, Any]] = []
    for hub in hubs:
        payload = fetch_json_with_retry(OPEN_METEO_URL, params={
            "latitude": hub.latitude,
            "longitude": hub.longitude,
            "minutely_15": OPEN_METEO_15MIN_VARS,
            "start_minutely_15": lo.strftime("%Y-%m-%dT%H:%M"),
            "end_minutely_15": hi.strftime("%Y-%m-%dT%H:%M"),
            "timezone": "UTC",
        })
        series = payload["minutely_15"]
        variables = [v for v in series if v != "time"]
        for i, slot_time in enumerate(series["time"]):
            current = {v: series[v][i] for v in variables}
            current["time"] = slot_time
            row = map_openmeteo_response(hub, {"current": current})
            row["event_time"] = datetime.strptime(row["event_time"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            rows.append(row)
    return rows


def rebuild_weather(spark, rows: list[dict[str, Any]], weather_path: str) -> int:
    from pyspark.sql import functions as F

    from storage import parquet_schema as ps
    from storage.parquet_sink import append_partitioned_idempotent

    weather = spark.createDataFrame(
        [tuple(r[c] for c in ps.SILVER_WEATHER_COLUMNS) for r in rows], ps.weather_latest_schema()
    ).withColumn("tgl", F.date_format("event_time", "yyyy-MM-dd"))
    staging = weather_path.rstrip("/").rsplit("/", 1)[0] + "/_staging/rebuild_weather"
    return append_partitioned_idempotent(weather, weather_path, staging, REBUILD_BATCH_ID,
                                         ps.SILVER_WEATHER_PARTITION_COLUMNS)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rebuild Silver telemetry + weather from the replay seed")
    parser.add_argument("--seed", default=DEFAULT_SEED, help="Replay seed JSONL (PRD §8.1 records)")
    parser.add_argument("--silver-path", default=SILVER_TELEMETRY_PATH)
    parser.add_argument("--silver-weather-path", default=SILVER_WEATHER_PATH)
    parser.add_argument("--hubs-path", default=HUBS_PATH)
    parser.add_argument("--skip-weather", action="store_true", help="Do not call Open-Meteo")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    spark = build_spark("AegisFlight-RebuildSilver")
    try:
        stats = rebuild_telemetry(spark, resolve(args.seed), resolve(args.silver_path), resolve(args.hubs_path))
        log.info("Silver telemetry: %s", stats)
        if not args.skip_weather:
            start = datetime.fromtimestamp(stats["first_epoch_s"], tz=timezone.utc)
            end = datetime.fromtimestamp(stats["last_epoch_s"], tz=timezone.utc)
            rows = fetch_weather_15min(start, end, resolve(args.hubs_path))
            files = rebuild_weather(spark, rows, resolve(args.silver_weather_path))
            log.info("Silver weather: %d Open-Meteo 15-min rows (%s .. %s), %d files", len(rows), start, end, files)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
