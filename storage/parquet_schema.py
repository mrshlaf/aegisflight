"""Spark schemas for every data contract the speed layer reads or writes (PRD §8).

* ``TELEMETRY_KAFKA_SCHEMA``  – JSON value of Kafka topic ``flight-telemetry`` (§8.1)
* ``WEATHER_KAFKA_SCHEMA``    – JSON value of Kafka topic ``airport-weather`` (§8.2)
* ``DLQ_COLUMNS``             – JSON value written to ``flight-dlq`` (§8.3)
* ``SILVER_TELEMETRY_SCHEMA`` – /silver/telemetry/tgl=YYYY-MM-DD/region=<HUB|ENROUTE>/ (§8.4)
* ``SILVER_WEATHER_SCHEMA``   – /silver/weather/tgl=YYYY-MM-DD/hub_code=<HUB>/ (input for the
                                telemetry × weather join in Spark SQL batch analytics)
* ``HUB_KPI_LIVE_SCHEMA`` / ``ANOMALIES_LIVE_SCHEMA`` / ``WEATHER_LATEST_SCHEMA`` – Gold (§8.6)

Readers (batch analytics, serving) should import the column lists from here instead of
re-typing names, so a contract change is a one-file change.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql.types import StructType

SILVER_TELEMETRY_COLUMNS: tuple[str, ...] = (
    "icao24",
    "callsign",
    "origin_country",
    "event_time",
    "latitude",
    "longitude",
    "baro_altitude_m",
    "velocity_ms",
    "true_track_deg",
    "vertical_rate_ms",
    "squawk",
    "on_ground",
    "nearest_hub",
    "distance_km",
    "in_approach_zone",
    "is_holding",
    "is_rapid_descent",
    "is_emergency_squawk",
)
SILVER_PARTITION_COLUMNS: tuple[str, ...] = ("tgl", "region")

SILVER_WEATHER_COLUMNS: tuple[str, ...] = (
    "hub_code",
    "event_time",
    "wind_speed_kmh",
    "wind_gusts_kmh",
    "precipitation_mm",
    "visibility_m",
    "weather_code",
    "weather_severity_idx",
)
SILVER_WEATHER_PARTITION_COLUMNS: tuple[str, ...] = ("tgl", "hub_code")

HUB_KPI_LIVE_COLUMNS: tuple[str, ...] = (
    "hub_code",
    "window_end",
    "active_aircraft_80km",
    "holding_count",
    "rapid_descent_count",
    "avg_altitude_m",
    "avg_velocity_ms",
    "wind_speed_kmh",
    "precipitation_mm",
    "visibility_m",
)

ANOMALIES_LIVE_COLUMNS: tuple[str, ...] = (
    "icao24",
    "callsign",
    "nearest_hub",
    "anomaly_type",
    "severity",
    "detected_at",
    "holding_duration_min",
    "latitude",
    "longitude",
    "baro_altitude_m",
)

AIRCRAFT_LIVE_COLUMNS: tuple[str, ...] = (
    "icao24",
    "callsign",
    "nearest_hub",
    "distance_km",
    "in_approach_zone",
    "on_ground",
    "latitude",
    "longitude",
    "baro_altitude_m",
    "velocity_ms",
    "true_track_deg",
    "vertical_rate_ms",
    "squawk",
    "is_holding",
    "is_rapid_descent",
    "is_emergency_squawk",
    "last_seen",
)

DLQ_COLUMNS: tuple[str, ...] = ("raw_payload", "error_reason", "failed_at", "pipeline_stage")

DLQ_REASONS: tuple[str, ...] = (
    "MALFORMED_JSON",
    "MISSING_ICAO24",
    "NULL_COORDINATES",
    "OUT_OF_RANGE_COORDINATES",
    "MISSING_EVENT_TIME",
    "INVALID_EVENT_TIME",
)


def telemetry_kafka_schema() -> "StructType":
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("icao24", StringType()),
            StructField("callsign", StringType()),
            StructField("origin_country", StringType()),
            StructField("event_time", StringType()),
            StructField("ingest_ts", LongType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("baro_altitude_m", DoubleType()),
            StructField("geo_altitude_m", DoubleType()),
            StructField("on_ground", BooleanType()),
            StructField("velocity_ms", DoubleType()),
            StructField("true_track_deg", DoubleType()),
            StructField("vertical_rate_ms", DoubleType()),
            StructField("squawk", StringType()),
            StructField("source_mode", StringType()),
        ]
    )


def weather_kafka_schema() -> "StructType":
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType(
        [
            StructField("hub_code", StringType()),
            StructField("event_time", StringType()),
            StructField("wind_speed_kmh", DoubleType()),
            StructField("wind_gusts_kmh", DoubleType()),
            StructField("precipitation_mm", DoubleType()),
            StructField("visibility_m", DoubleType()),
            StructField("weather_code", IntegerType()),
            StructField("weather_severity_idx", DoubleType()),
        ]
    )


def silver_telemetry_schema(include_partitions: bool = True) -> "StructType":
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    fields = [
        StructField("icao24", StringType(), False),
        StructField("callsign", StringType()),
        StructField("origin_country", StringType()),
        StructField("event_time", TimestampType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("baro_altitude_m", DoubleType()),
        StructField("velocity_ms", DoubleType()),
        StructField("true_track_deg", DoubleType()),
        StructField("vertical_rate_ms", DoubleType()),
        StructField("squawk", StringType()),
        StructField("on_ground", BooleanType()),
        StructField("nearest_hub", StringType()),
        StructField("distance_km", DoubleType()),
        StructField("in_approach_zone", BooleanType()),
        StructField("is_holding", BooleanType()),
        StructField("is_rapid_descent", BooleanType()),
        StructField("is_emergency_squawk", BooleanType()),
    ]
    if include_partitions:
        fields += [StructField("tgl", StringType()), StructField("region", StringType())]
    return StructType(fields)


def hub_kpi_live_schema() -> "StructType":
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("hub_code", StringType(), False),
            StructField("window_end", TimestampType()),
            StructField("active_aircraft_80km", IntegerType()),
            StructField("holding_count", IntegerType()),
            StructField("rapid_descent_count", IntegerType()),
            StructField("avg_altitude_m", DoubleType()),
            StructField("avg_velocity_ms", DoubleType()),
            StructField("wind_speed_kmh", DoubleType()),
            StructField("precipitation_mm", DoubleType()),
            StructField("visibility_m", DoubleType()),
        ]
    )


def anomalies_live_schema() -> "StructType":
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("icao24", StringType(), False),
            StructField("callsign", StringType()),
            StructField("nearest_hub", StringType()),
            StructField("anomaly_type", StringType(), False),
            StructField("severity", StringType()),
            StructField("detected_at", TimestampType()),
            StructField("holding_duration_min", DoubleType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("baro_altitude_m", DoubleType()),
        ]
    )


def aircraft_live_schema() -> "StructType":
    from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("icao24", StringType(), False),
            StructField("callsign", StringType()),
            StructField("nearest_hub", StringType()),
            StructField("distance_km", DoubleType()),
            StructField("in_approach_zone", BooleanType()),
            StructField("on_ground", BooleanType()),
            StructField("latitude", DoubleType(), False),
            StructField("longitude", DoubleType(), False),
            StructField("baro_altitude_m", DoubleType()),
            StructField("velocity_ms", DoubleType()),
            StructField("true_track_deg", DoubleType()),
            StructField("vertical_rate_ms", DoubleType()),
            StructField("squawk", StringType()),
            StructField("is_holding", BooleanType()),
            StructField("is_rapid_descent", BooleanType()),
            StructField("is_emergency_squawk", BooleanType()),
            StructField("last_seen", TimestampType()),
        ]
    )


def weather_latest_schema() -> "StructType":
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("hub_code", StringType(), False),
            StructField("event_time", TimestampType()),
            StructField("wind_speed_kmh", DoubleType()),
            StructField("wind_gusts_kmh", DoubleType()),
            StructField("precipitation_mm", DoubleType()),
            StructField("visibility_m", DoubleType()),
            StructField("weather_code", IntegerType()),
            StructField("weather_severity_idx", DoubleType()),
        ]
    )


def read_silver_telemetry(spark, path: str = "data/silver/telemetry"):
    """Read Silver telemetry with the contract schema (keeps ``tgl`` as STRING instead of the DATE
    type Spark would infer from ``tgl=YYYY-MM-DD``); filters on tgl/region still prune partitions."""
    return spark.read.schema(silver_telemetry_schema()).parquet(path)


def read_silver_weather(spark, path: str = "data/silver/weather"):
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType(
        [f for f in weather_latest_schema().fields]
        + [StructField("tgl", StringType())]
    )
    return spark.read.schema(schema).parquet(path)
