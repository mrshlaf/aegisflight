"""Batch analytics on Silver (Spark SQL, descriptive + diagnostic) → Gold tables for the dashboard.

Outputs (``data/gold/``, atomically replaced Parquet directories):

* ``hourly_hub_stats.parquet``      – busy-hour profile per hub, date and UTC hour (plus local hour);
* ``weather_holding_corr.parquet``  – Pearson r between holding aircraft and each weather variable,
                                      per hub and over all hubs (``ALL``), on 15-minute windows;
* ``weather_holding_windows.parquet`` – the 15-minute points behind the correlation (scatter chart).

    python -m processing.batch.batch_analytics
"""

from __future__ import annotations

import argparse
import logging

from processing.batch.common import (
    GOLD_PATH,
    HUB_UTC_OFFSET_HOURS,
    HUBS_PATH,
    SILVER_TELEMETRY_PATH,
    SILVER_WEATHER_PATH,
    build_spark,
    resolve,
)

log = logging.getLogger("aegisflight.batch.analytics")

ARRIVAL_RADIUS_KM = 30.0  # config/hubs.json inner_terminal_radius_km
ARRIVAL_MAX_ALT_M = 1000.0
CORR_WINDOW_MIN = 15  # Open-Meteo 15-minute resolution
CORR_WEATHER_VARIABLES = ("precipitation_mm", "wind_gusts_kmh", "wind_speed_kmh", "visibility_m",
                          "weather_severity_idx")
ALL_HUBS = "ALL"


def hourly_hub_stats(silver, minute_features, hub_codes):
    """One row per (hub_code, tgl, hour_utc) with distinct-aircraft counts and minute-level peaks."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    icao = F.col("icao24")
    airborne_zone = F.col("in_approach_zone") & ~F.col("on_ground")
    arrival = F.col("in_approach_zone") & (F.col("distance_km") <= ARRIVAL_RADIUS_KM) & (
        F.col("on_ground") | (F.col("baro_altitude_m") < ARRIVAL_MAX_ALT_M))
    hour_keys = [F.col("nearest_hub").alias("hub_code"), F.date_format("event_time", "yyyy-MM-dd").alias("tgl"),
                 F.hour("event_time").alias("hour_utc")]
    traffic = (
        silver.where(F.col("in_approach_zone") & F.col("nearest_hub").isin(*hub_codes))
        .groupBy(*hour_keys)
        .agg(
            F.count(F.lit(1)).alias("positions"),
            F.countDistinct(F.when(airborne_zone, icao)).alias("approach_aircraft"),
            F.countDistinct(F.when(arrival, icao)).alias("arrival_aircraft"),
            F.countDistinct(F.when(airborne_zone & F.col("is_holding"), icao)).alias("holding_aircraft"),
            F.countDistinct(F.when(F.col("is_rapid_descent"), icao)).alias("rapid_descent_aircraft"),
            F.countDistinct(F.when(F.col("is_emergency_squawk"), icao)).alias("emergency_aircraft"),
            F.round(F.avg(F.when(airborne_zone, F.col("baro_altitude_m"))), 1).alias("avg_altitude_m"),
            F.round(F.avg(F.when(airborne_zone, F.col("velocity_ms"))), 2).alias("avg_velocity_ms"),
        )
    )
    minute = (
        minute_features.groupBy(
            "hub_code", F.date_format("window_start", "yyyy-MM-dd").alias("tgl"),
            F.hour("window_start").alias("hour_utc"))
        .agg(
            F.round(F.avg("active_aircraft_80km"), 2).alias("avg_active_80km"),
            F.max("active_aircraft_80km").cast("int").alias("peak_active_80km"),
            F.max("holding_count").cast("int").alias("peak_holding_count"),
            F.round(F.avg("weather_severity_idx"), 4).alias("avg_weather_severity_idx"),
            F.count(F.lit(1)).alias("minutes_observed"),
        )
    )
    offset = F.coalesce(*[F.when(F.col("hub_code") == h, F.lit(o)) for h, o in HUB_UTC_OFFSET_HOURS.items()],
                        F.lit(0))
    busiest = Window.partitionBy("hub_code").orderBy(F.col("approach_aircraft").desc(), F.col("tgl"), F.col("hour_utc"))
    return (
        minute.join(traffic, ["hub_code", "tgl", "hour_utc"], "left")
        .fillna(0, subset=["positions", "approach_aircraft", "arrival_aircraft", "holding_aircraft",
                           "rapid_descent_aircraft", "emergency_aircraft"])
        .withColumn("hour_local", ((F.col("hour_utc") + offset) % 24).cast("int"))
        .withColumn("is_peak_hour", F.row_number().over(busiest) == 1)
        .select("hub_code", "tgl", "hour_utc", "hour_local", "minutes_observed", "positions", "approach_aircraft",
                "arrival_aircraft", "holding_aircraft", "rapid_descent_aircraft", "emergency_aircraft",
                "avg_active_80km", "peak_active_80km", "peak_holding_count", "avg_altitude_m", "avg_velocity_ms",
                "avg_weather_severity_idx", "is_peak_hour")
        .orderBy("hub_code", "tgl", "hour_utc")
    )


def weather_holding_windows(silver, weather, hub_codes):
    """15-minute windows per hub: distinct holding / active aircraft + the as-of weather observation."""
    from pyspark.sql import functions as F

    from processing.batch.features import WEATHER_DEFAULTS, attach_weather_asof

    airborne_zone = F.col("in_approach_zone") & ~F.col("on_ground")
    windows = (
        silver.where(F.col("nearest_hub").isin(*hub_codes) & airborne_zone)
        .groupBy(F.col("nearest_hub").alias("hub_code"),
                 F.window("event_time", f"{CORR_WINDOW_MIN} minutes").alias("w"))
        .agg(
            F.countDistinct(F.when(F.col("is_holding"), F.col("icao24"))).alias("holding_aircraft"),
            F.countDistinct("icao24").alias("active_aircraft_80km"),
        )
        .select("hub_code", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                "holding_aircraft", "active_aircraft_80km")
    )
    return attach_weather_asof(windows, weather).fillna(WEATHER_DEFAULTS).orderBy("hub_code", "window_start")


def weather_holding_corr(windows):
    """Long table: (hub_code, weather_variable) → Pearson r with holding_aircraft (NULL if a side is constant)."""
    from pyspark.sql import functions as F

    def summarize(frame, hub_col):
        parts = []
        for var in CORR_WEATHER_VARIABLES:
            parts.append(
                frame.groupBy(hub_col.alias("hub_code")).agg(
                    F.lit(var).alias("weather_variable"),
                    F.corr("holding_aircraft", var).alias("pearson_r"),
                    F.count(F.lit(1)).alias("n_windows"),
                    F.min(var).alias("weather_min"),
                    F.max(var).alias("weather_max"),
                    F.avg("holding_aircraft").alias("holding_mean"),
                )
            )
        out = parts[0]
        for p in parts[1:]:
            out = out.unionByName(p)
        return out

    both = summarize(windows, F.col("hub_code")).unionByName(summarize(windows, F.lit(ALL_HUBS)))
    return (
        both.withColumn("pearson_r", F.when(F.isnan("pearson_r"), F.lit(None)).otherwise(F.round("pearson_r", 4)))
        .withColumn("holding_mean", F.round("holding_mean", 3))
        .orderBy("hub_code", "weather_variable")
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="AegisFlight batch analytics (Silver -> Gold)")
    parser.add_argument("--silver-path", default=SILVER_TELEMETRY_PATH)
    parser.add_argument("--silver-weather-path", default=SILVER_WEATHER_PATH)
    parser.add_argument("--gold-path", default=GOLD_PATH)
    parser.add_argument("--hubs-path", default=HUBS_PATH)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    from processing.batch.features import build_feature_table, load_weather
    from processing.streaming.geofence import load_hubs
    from storage.parquet_schema import read_silver_telemetry
    from storage.parquet_sink import publish_snapshot_df

    spark = build_spark("AegisFlight-BatchAnalytics")
    try:
        hub_codes = [h.hub_code for h in load_hubs(resolve(args.hubs_path))]
        silver = read_silver_telemetry(spark, resolve(args.silver_path)).cache()
        weather = load_weather(spark, resolve(args.silver_weather_path)).cache()
        minute = build_feature_table(spark, silver, weather, hub_codes)
        gold = resolve(args.gold_path).rstrip("/")

        hourly = hourly_hub_stats(silver, minute, hub_codes).cache()
        publish_snapshot_df(spark, hourly, f"{gold}/hourly_hub_stats.parquet")
        log.info("hourly_hub_stats: %d rows; peak hours: %s", hourly.count(),
                 [(r["hub_code"], r["tgl"], r["hour_local"], r["approach_aircraft"])
                  for r in hourly.where("is_peak_hour").collect()])

        windows = weather_holding_windows(silver, weather, hub_codes).cache()
        publish_snapshot_df(spark, windows, f"{gold}/weather_holding_windows.parquet")
        corr = weather_holding_corr(windows).cache()
        publish_snapshot_df(spark, corr, f"{gold}/weather_holding_corr.parquet")
        log.info("weather_holding_corr (ALL): %s", [(r["weather_variable"], r["pearson_r"], r["n_windows"])
                                                   for r in corr.where(f"hub_code = '{ALL_HUBS}'").collect()])
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
