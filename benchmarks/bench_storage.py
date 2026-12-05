"""Benchmark 1 (PRD §11): CSV vs Parquet vs Parquet partitioned by tgl/region (Snappy).

The identical dataset (Silver telemetry + Silver weather) is written in three layouts under
``benchmarks/data/``, then three representative queries run on each:

* Q1 – approach-zone density per hub (scan + aggregate);
* Q2 – telemetry × weather join per date and hub;
* Q3 – one hub on one date (filter; partition pruning on the partitioned layout).

Fairness: every format is read with the same explicit schema (no CSV schema inference), every
run builds a fresh DataFrame with Spark's cache cleared, each query gets one untimed warm-up
run, then ``--runs`` timed runs (default 3); the median is reported with the on-disk size.

    python -m benchmarks.bench_storage            # → benchmarks/results/storage_benchmark.{json,csv}
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import statistics
import sys
import time
from typing import Any, Callable, Dict, List

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.batch.common import (  # noqa: E402
    RESULTS_PATH,
    SILVER_TELEMETRY_PATH,
    SILVER_WEATHER_PATH,
    build_spark,
    resolve,
    write_json_atomic,
)

log = logging.getLogger("aegisflight.bench.storage")

FORMATS = ("csv", "parquet", "parquet_partitioned")
DATA_DIR = "benchmarks/data"
FILES_PER_LAYOUT = 8  # same file count for the unpartitioned layouts


def dir_size_mb(path: str) -> float:
    total = 0
    for root, _dirs, files in os.walk(path):
        total += sum(os.path.getsize(os.path.join(root, f)) for f in files if not f.startswith((".", "_")))
    return round(total / (1024 * 1024), 2)


def prepare(spark, silver_path: str, weather_path: str, out_dir: str) -> Dict[str, Any]:
    """Write the same telemetry/weather rows in the three layouts; return row counts."""
    from storage.parquet_schema import read_silver_telemetry, read_silver_weather

    telemetry = read_silver_telemetry(spark, silver_path).cache()
    weather = read_silver_weather(spark, weather_path).cache()
    for name, df, parts in (("telemetry", telemetry, ["tgl", "region"]), ("weather", weather, ["tgl", "hub_code"])):
        base = f"{out_dir}/{name}"
        df.repartition(FILES_PER_LAYOUT).write.mode("overwrite").option("header", "true").csv(f"{base}_csv")
        df.repartition(FILES_PER_LAYOUT).write.mode("overwrite").option("compression", "snappy").parquet(
            f"{base}_parquet")
        df.repartition(*parts).write.mode("overwrite").partitionBy(*parts).option("compression", "snappy").parquet(
            f"{base}_parquet_partitioned")
    counts = {"telemetry_rows": telemetry.count(), "weather_rows": weather.count()}
    telemetry.unpersist()
    weather.unpersist()
    return counts


def reader(spark, fmt: str, out_dir: str, name: str):
    """Fresh DataFrame over one layout, always with the contract schema."""
    from storage.parquet_schema import silver_telemetry_schema, weather_latest_schema
    from pyspark.sql.types import StringType, StructField, StructType

    if name == "telemetry":
        schema = silver_telemetry_schema()
    else:
        schema = StructType(list(weather_latest_schema().fields) + [StructField("tgl", StringType())])
    path = f"{out_dir}/{name}_{fmt}"
    if fmt == "csv":
        return spark.read.schema(schema).option("header", "true").csv(path)
    return spark.read.schema(schema).parquet(path)


def queries(sample_hub: str, sample_date: str) -> Dict[str, Callable[[Any, Any], List[Any]]]:
    from pyspark.sql import functions as F

    def q1(tel, _wx):
        return (tel.where(F.col("in_approach_zone") & ~F.col("on_ground"))
                .groupBy("nearest_hub")
                .agg(F.countDistinct("icao24"), F.count(F.lit(1)), F.avg("baro_altitude_m"))
                .collect())

    def q2(tel, wx):
        traffic = (tel.where(F.col("in_approach_zone"))
                   .groupBy("tgl", F.col("nearest_hub").alias("hub_code"))
                   .agg(F.sum(F.col("is_holding").cast("int")).alias("holding_rows"),
                        F.countDistinct("icao24").alias("aircraft")))
        weather = wx.groupBy("tgl", "hub_code").agg(F.avg("weather_severity_idx").alias("severity"),
                                                    F.max("precipitation_mm").alias("max_precip"))
        return traffic.join(weather, ["tgl", "hub_code"]).collect()

    def q3(tel, _wx):
        return (tel.where((F.col("tgl") == sample_date) & (F.col("region") == sample_hub))
                .agg(F.count(F.lit(1)), F.avg("velocity_ms"), F.sum(F.col("is_holding").cast("int")))
                .collect())

    return {
        "Q1_density_per_hub": q1,
        "Q2_join_telemetry_weather": q2,
        f"Q3_filter_{sample_hub}_{sample_date}": q3,
    }


def run(spark, out_dir: str, runs: int, sample_hub: str, sample_date: str) -> List[Dict[str, Any]]:
    results = []
    for qname, q in queries(sample_hub, sample_date).items():
        for fmt in FORMATS:
            timings = []
            for i in range(runs + 1):  # first run = warm-up, not recorded
                spark.catalog.clearCache()
                started = time.perf_counter()
                q(reader(spark, fmt, out_dir, "telemetry"), reader(spark, fmt, out_dir, "weather"))
                elapsed = time.perf_counter() - started
                if i:
                    timings.append(elapsed)
            results.append({"query": qname, "format": fmt, "runs_s": [round(t, 4) for t in timings],
                            "median_s": round(statistics.median(timings), 4)})
            log.info("%-36s %-20s median %.3f s  runs %s", qname, fmt, results[-1]["median_s"], results[-1]["runs_s"])
    csv_median = {r["query"]: r["median_s"] for r in results if r["format"] == "csv"}
    for r in results:
        r["speedup_vs_csv"] = round(csv_median[r["query"]] / r["median_s"], 2)
    return results


def main(argv: List[str] = None) -> int:
    parser = argparse.ArgumentParser(description="Storage benchmark: CSV vs Parquet vs partitioned Parquet")
    parser.add_argument("--silver-path", default=SILVER_TELEMETRY_PATH)
    parser.add_argument("--silver-weather-path", default=SILVER_WEATHER_PATH)
    parser.add_argument("--data-dir", default=DATA_DIR)
    parser.add_argument("--results-path", default=RESULTS_PATH)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--hub", default="CGK", help="Hub for Q3")
    parser.add_argument("--date", default=None, help="tgl for Q3 (default: the date with most rows)")
    parser.add_argument("--skip-prepare", action="store_true", help="Reuse layouts already in --data-dir")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")

    out_dir = resolve(args.data_dir)
    spark = build_spark("AegisFlight-BenchStorage")
    try:
        counts = {} if args.skip_prepare else prepare(spark, resolve(args.silver_path),
                                                       resolve(args.silver_weather_path), out_dir)
        sample_date = args.date or (
            reader(spark, "parquet", out_dir, "telemetry").groupBy("tgl").count().orderBy("count", ascending=False)
            .first()["tgl"])
        results = run(spark, out_dir, args.runs, args.hub, sample_date)
        sizes = {fmt: {name: dir_size_mb(f"{out_dir}/{name}_{fmt}") for name in ("telemetry", "weather")}
                 for fmt in FORMATS}
        report = {
            "benchmark": "storage_format",
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "spark_version": spark.version,
            "spark_master": spark.sparkContext.master,
            "runs_per_query": args.runs,
            "warmup_runs": 1,
            **counts,
            "size_mb": sizes,
            "results": results,
        }
        results_dir = resolve(args.results_path)
        write_json_atomic(f"{results_dir}/storage_benchmark.json", report)
        with open(f"{results_dir}/storage_benchmark.csv", "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(["query", "format", "median_s", "speedup_vs_csv", "run1_s", "run2_s", "run3_s",
                             "telemetry_size_mb"])
            for r in results:
                writer.writerow([r["query"], r["format"], r["median_s"], r["speedup_vs_csv"], *r["runs_s"][:3],
                                 sizes[r["format"]]["telemetry"]])
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
