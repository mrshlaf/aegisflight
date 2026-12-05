"""Shared configuration, paths and SparkSession factory for the batch layer.

Every batch job runs both ways:

* on the host:            ``python -m processing.batch.<job>`` (local[*], needs Java 17 + pyspark 3.5);
* in the Spark container: ``sh processing/batch/run_batch.sh <job>`` (``spark-submit``, Python 3.8).

The code therefore stays Python 3.8 compatible (no ``zoneinfo``, no PEP 604 unions at runtime).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

SILVER_TELEMETRY_PATH = os.environ.get("PARQUET_BASE_PATH", "data/silver/telemetry")
SILVER_WEATHER_PATH = os.environ.get("PARQUET_WEATHER_PATH", "data/silver/weather")
GOLD_PATH = os.environ.get("GOLD_BASE_PATH", "data/gold")
HUBS_PATH = os.environ.get("HUBS_CONFIG_PATH", "config/hubs.json")
MODELS_PATH = "models"
RESULTS_PATH = "benchmarks/results"

# Local clock of each hub (hubs.json carries no time zone; none of these observe DST).
HUB_UTC_OFFSET_HOURS = {"CGK": 7, "SUB": 7, "DPS": 8, "SIN": 8, "KUL": 8}


def resolve(path: str) -> str:
    """Keep URIs (hdfs://, file://) as-is; resolve plain relative paths against the repo root."""
    if "://" in path:
        return path
    p = Path(path)
    return str(p if p.is_absolute() else (PROJECT_ROOT / p).resolve())


def build_spark(app_name: str, shuffle_partitions: int = 8):
    """SparkSession in UTC with Snappy Parquet. ``spark-submit --master`` wins; plain Python runs local[*]."""
    from pyspark.sql import SparkSession

    # Python workers (RDD functions) import project modules: inherit the repo root on PYTHONPATH.
    paths = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if str(PROJECT_ROOT) not in paths:
        os.environ["PYTHONPATH"] = os.pathsep.join([str(PROJECT_ROOT), *paths])
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Only takes effect when this call starts the JVM (plain `python -m ...`).
        .config("spark.driver.memory", os.environ.get("BATCH_DRIVER_MEMORY", "2g"))
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def write_json_atomic(path: str, payload: Any) -> None:
    """Write JSON through a temp file + rename so readers never see a half-written file."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")
    os.replace(str(tmp), str(target))


def path_exists(spark, path: str) -> bool:
    """True when ``path`` exists on the Hadoop FileSystem (works for file:// and hdfs://)."""
    jvm = spark.sparkContext._jvm  # type: ignore[attr-defined]
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    return hpath.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(hpath)  # type: ignore[attr-defined]
