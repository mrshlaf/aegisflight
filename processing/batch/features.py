"""Hub × minute feature table shared by batch analytics, the MLlib model and the prescriptive engine.

One row per (hub_code, window_start) on a complete 1-minute grid (minutes without traffic are
zeros, not missing rows), built from Silver telemetry and the as-of latest Silver weather:

* traffic: distinct airborne aircraft inside the 80 km approach zone, holding / rapid-descent /
  emergency aircraft, inbound aircraft 80–250 km out, mean altitude and speed in the zone;
* trend:   15-minute rolling mean/max and 10-minute deltas;
* weather: latest observation at or before the end of the minute (PRD §9.3 severity index);
* label:   1 when the peak ``pressure_idx`` (PRD §9.4 score without the ML term) in the window
           [t+30 min, t+60 min] reaches ``LABEL_PRESSURE_THRESHOLD`` — "congested 30–60 min ahead".
"""

from __future__ import annotations

import logging
from typing import Sequence

from processing.batch import scoring
from processing.batch.common import path_exists
from storage.parquet_schema import read_silver_telemetry, read_silver_weather

log = logging.getLogger("aegisflight.batch.features")

INBOUND_RING_KM = 250.0
HORIZON_START_MIN = 30
HORIZON_END_MIN = 60
ROLLING_MIN = 15
DELTA_MIN = 10
LABEL_PRESSURE_THRESHOLD = 0.40

COUNT_COLUMNS = (
    "active_aircraft_80km",
    "holding_count",
    "rapid_descent_count",
    "emergency_count",
    "inbound_aircraft_250km",
)
WEATHER_COLUMNS = ("wind_speed_kmh", "wind_gusts_kmh", "precipitation_mm", "visibility_m", "weather_severity_idx")
# Clear-sky values for minutes before the first weather observation of a hub (or no weather feed).
WEATHER_DEFAULTS = {
    "wind_speed_kmh": 0.0,
    "wind_gusts_kmh": 0.0,
    "precipitation_mm": 0.0,
    "visibility_m": 10000.0,
    "weather_severity_idx": 0.0,
}
FEATURE_COLUMNS = (
    "active_aircraft_80km",
    "holding_count",
    "rapid_descent_count",
    "inbound_aircraft_250km",
    "avg_altitude_m",
    "avg_velocity_ms",
    "active_avg_15m",
    "holding_max_15m",
    "active_delta_10m",
    "holding_delta_10m",
    "inbound_delta_10m",
    "precipitation_mm",
    "wind_gusts_kmh",
    "visibility_m",
    "pressure_idx",
    "recent_peak_pressure_30m",
)
LABEL_COLUMN = "label_congested_60m"


def pressure_index_col(active, holding, weather_idx):
    """Spark Column twin of ``scoring.pressure_index``."""
    from pyspark.sql import functions as F

    t = F.least(F.lit(1.0), active / F.lit(scoring.TRAFFIC_CAP))
    h = F.least(F.lit(1.0), holding / F.lit(scoring.HOLDING_CAP))
    w = F.least(F.lit(1.0), F.greatest(F.lit(0.0), weather_idx))
    total = scoring.W_TRAFFIC + scoring.W_HOLDING + scoring.W_WEATHER
    return (F.lit(scoring.W_TRAFFIC) * t + F.lit(scoring.W_HOLDING) * h + F.lit(scoring.W_WEATHER) * w) / F.lit(total)


def hub_minute_traffic(silver):
    """Aggregate Silver positions into per-hub, per-minute traffic counts."""
    from pyspark.sql import functions as F

    icao = F.col("icao24")
    airborne_zone = F.col("in_approach_zone") & ~F.col("on_ground")
    inbound = ~F.col("in_approach_zone") & ~F.col("on_ground") & (F.col("distance_km") <= INBOUND_RING_KM)
    return (
        silver.withColumn("window_start", F.date_trunc("minute", "event_time"))
        .groupBy(F.col("nearest_hub").alias("hub_code"), "window_start")
        .agg(
            F.countDistinct(F.when(airborne_zone, icao)).alias("active_aircraft_80km"),
            F.countDistinct(F.when(airborne_zone & F.col("is_holding"), icao)).alias("holding_count"),
            F.countDistinct(F.when(airborne_zone & F.col("is_rapid_descent"), icao)).alias("rapid_descent_count"),
            F.countDistinct(F.when(F.col("is_emergency_squawk"), icao)).alias("emergency_count"),
            F.countDistinct(F.when(inbound, icao)).alias("inbound_aircraft_250km"),
            F.avg(F.when(airborne_zone, F.col("baro_altitude_m"))).alias("avg_altitude_m"),
            F.avg(F.when(airborne_zone, F.col("velocity_ms"))).alias("avg_velocity_ms"),
        )
    )


def minute_grid(spark, traffic, hub_codes: Sequence[str]):
    """Every hub × every minute between the first and last minute present in ``traffic``."""
    from pyspark.sql import functions as F

    minutes = traffic.agg(F.min("window_start").alias("lo"), F.max("window_start").alias("hi")).select(
        F.explode(F.sequence("lo", "hi", F.expr("INTERVAL 1 MINUTE"))).alias("window_start")
    )
    hubs = spark.createDataFrame([(h,) for h in hub_codes], "hub_code string")
    return hubs.crossJoin(minutes)


def attach_weather_asof(frame, weather, time_col: str = "window_end"):
    """Join the latest weather observation at or before ``time_col`` per hub.

    Rows older than a hub's first observation take that first observation; hubs without any
    weather keep NULLs (filled with ``WEATHER_DEFAULTS`` by the callers).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = weather.select(
        F.col("hub_code").alias("_w_hub"),
        F.col("event_time").alias("weather_time"),
        *[F.col(c) for c in WEATHER_COLUMNS],
    )
    keys = list(frame.columns)
    prior = F.col("weather_time") <= F.col(time_col)
    w_ts = F.unix_timestamp("weather_time")
    pick = Window.partitionBy("hub_code", time_col).orderBy(
        F.when(prior, 0).otherwise(1), F.when(prior, -w_ts).otherwise(w_ts)
    )
    return (
        frame.join(w, frame["hub_code"] == w["_w_hub"], "left")
        .withColumn("_rank", F.row_number().over(pick))
        .where(F.col("_rank") == 1)
        .select(*keys, "weather_time", *WEATHER_COLUMNS)
    )


def load_weather(spark, weather_path: str):
    """Silver weather, or an empty frame (with a warning) when the weather feed never ran."""
    if path_exists(spark, weather_path):
        return read_silver_weather(spark, weather_path)
    log.warning("No Silver weather at %s: weather features use clear-sky defaults", weather_path)
    from storage.parquet_schema import weather_latest_schema

    return spark.createDataFrame([], weather_latest_schema())


def build_feature_table(spark, silver, weather, hub_codes: Sequence[str]):
    """Complete hub × minute feature table with the 30–60 min look-ahead label (NULL where unknown)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    traffic = hub_minute_traffic(silver.where(F.col("nearest_hub").isin(*hub_codes)))
    frame = (
        minute_grid(spark, traffic, hub_codes)
        .join(traffic, ["hub_code", "window_start"], "left")
        .fillna(0, subset=list(COUNT_COLUMNS))
        .fillna(0.0, subset=["avg_altitude_m", "avg_velocity_ms"])
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 MINUTE"))
    )
    frame = attach_weather_asof(frame, weather).fillna(WEATHER_DEFAULTS)

    by_hub = Window.partitionBy("hub_code").orderBy("ts")
    rolling = by_hub.rangeBetween(-(ROLLING_MIN - 1) * 60, 0)
    recent = by_hub.rangeBetween(-(HORIZON_END_MIN - HORIZON_START_MIN) * 60, 0)
    ahead = by_hub.rangeBetween(HORIZON_START_MIN * 60, HORIZON_END_MIN * 60)
    whole = Window.partitionBy("hub_code")

    def delta(col: str):
        return F.col(col) - F.coalesce(F.lag(col, DELTA_MIN).over(by_hub), F.col(col))

    frame = (
        frame.withColumn("ts", F.unix_timestamp("window_start"))
        .withColumn("pressure_idx", pressure_index_col(
            F.col("active_aircraft_80km"), F.col("holding_count"), F.col("weather_severity_idx")))
        .withColumn("active_avg_15m", F.avg("active_aircraft_80km").over(rolling))
        .withColumn("holding_max_15m", F.max("holding_count").over(rolling))
        .withColumn("active_delta_10m", delta("active_aircraft_80km"))
        .withColumn("holding_delta_10m", delta("holding_count"))
        .withColumn("inbound_delta_10m", delta("inbound_aircraft_250km"))
        .withColumn("recent_peak_pressure_30m", F.max("pressure_idx").over(recent))
        .withColumn("future_peak_pressure", F.max("pressure_idx").over(ahead))
        .withColumn("_last_ts", F.max("ts").over(whole))
        .withColumn(
            LABEL_COLUMN,
            F.when(
                F.col("ts") + F.lit(HORIZON_END_MIN * 60) <= F.col("_last_ts"),
                (F.col("future_peak_pressure") >= F.lit(LABEL_PRESSURE_THRESHOLD)).cast("double"),
            ),
        )
        .drop("_last_ts")
    )
    for col in FEATURE_COLUMNS:
        frame = frame.withColumn(col, F.col(col).cast("double"))
    return frame


def load_feature_table(spark, silver_path: str, weather_path: str, hub_codes: Sequence[str]):
    return build_feature_table(spark, read_silver_telemetry(spark, silver_path), load_weather(spark, weather_path),
                               hub_codes)
