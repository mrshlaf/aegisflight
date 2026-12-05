"""PySpark integration tests for the speed layer (validation/DLQ, geofence, idempotent Silver sink).

Skipped automatically when pyspark/Java are not available. Run inside the Spark image:

    docker run --rm -v "$PWD":/app -w /app -e HOME=/tmp apache/spark:3.5.3 \
        sh -c "python3 -m pip install -q --target /tmp/d pytest && \
               PYTHONPATH=/tmp/d:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
               python3 -m pytest -q tests/test_stream_spark.py"
"""

from __future__ import annotations

import json

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from processing.streaming.geofence import hubs_dataframe, load_hubs, nearest_hub  # noqa: E402
from processing.streaming.stream_job import dlq_payload, enrich_batch, parse_telemetry  # noqa: E402
from storage import parquet_schema as ps  # noqa: E402
from storage.parquet_schema import read_silver_telemetry  # noqa: E402
from storage.parquet_sink import append_partitioned_idempotent, replace_snapshot  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("aegisflight-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


GOOD = {
    "icao24": "8A01B2", "callsign": " GIA402 ", "origin_country": "Indonesia", "event_time": "2026-11-29T07:15:10Z",
    "ingest_ts": 1795936510420, "latitude": -6.20, "longitude": 106.70, "baro_altitude_m": 2450.0,
    "geo_altitude_m": 2510.0, "on_ground": False, "velocity_ms": 142.5, "true_track_deg": 248.0,
    "vertical_rate_ms": -16.4, "squawk": "7700", "source_mode": "live",
}


def _kafka_df(spark, payloads):
    rows = [(p if isinstance(p, str) else json.dumps(p)).encode() for p in payloads]
    return spark.createDataFrame([(b"k", v) for v in rows], "key binary, value binary")


def test_validation_routes_every_corrupt_shape(spark):
    payloads = [
        GOOD,
        {**GOOD, "icao24": ""},
        {**GOOD, "icao24": None},
        {**GOOD, "latitude": None},
        {**GOOD, "longitude": 200.0},
        {**GOOD, "latitude": -91.0},
        {**GOOD, "event_time": None},
        {**GOOD, "event_time": "not-a-time"},
        "{this is not json",
    ]
    out = parse_telemetry(_kafka_df(spark, payloads)).collect()
    reasons = [r["error_reason"] for r in out]
    assert reasons == [
        None, "MISSING_ICAO24", "MISSING_ICAO24", "NULL_COORDINATES", "OUT_OF_RANGE_COORDINATES",
        "OUT_OF_RANGE_COORDINATES", "MISSING_EVENT_TIME", "INVALID_EVENT_TIME", "MALFORMED_JSON",
    ]
    good = out[0]
    assert good["icao24"] == "8a01b2" and good["callsign"] == "GIA402"

    dlq = [json.loads(r["value"]) for r in dlq_payload(
        parse_telemetry(_kafka_df(spark, payloads)).where(F.col("error_reason").isNotNull())).collect()]
    assert len(dlq) == 8
    assert set(dlq[0]) == set(ps.DLQ_COLUMNS)
    assert all(d["pipeline_stage"] == "spark_schema_validator" for d in dlq)


def test_geofence_matches_python_and_flags(spark):
    hubs = load_hubs()
    points = [(-6.20, 106.70), (1.30, 103.90), (-2.0, 110.0), (-8.70, 115.20)]
    payloads = [{**GOOD, "icao24": f"a{i:05d}", "latitude": la, "longitude": lo} for i, (la, lo) in enumerate(points)]
    parsed = parse_telemetry(_kafka_df(spark, payloads)).drop("raw_payload", "kafka_key", "error_reason")
    rows = {r["icao24"]: r for r in enrich_batch(parsed, hubs_dataframe(spark, hubs)).collect()}
    for i, (la, lo) in enumerate(points):
        hub, dist, zone = nearest_hub(la, lo, hubs)
        r = rows[f"a{i:05d}"]
        assert r["nearest_hub"] == hub
        assert r["distance_km"] == pytest.approx(dist, abs=0.001)
        assert r["in_approach_zone"] == zone
        assert r["region"] == (hub if zone else "ENROUTE")
        assert r["is_rapid_descent"] and r["is_emergency_squawk"]
        assert r["tgl"] == "2026-11-29"
        assert r["epoch_ms"] == 1795936510000


def _silver_df(spark, n=30):
    payloads = [{**GOOD, "icao24": f"b{i:05d}", "latitude": -6.2 if i % 2 else -2.0,
                 "longitude": 106.7 if i % 2 else 110.0} for i in range(n)]
    parsed = parse_telemetry(_kafka_df(spark, payloads)).drop("raw_payload", "kafka_key", "error_reason")
    return (enrich_batch(parsed, hubs_dataframe(spark, load_hubs()))
            .withColumn("is_holding", F.lit(False))
            .select(*ps.SILVER_TELEMETRY_COLUMNS, *ps.SILVER_PARTITION_COLUMNS))


def test_silver_append_is_idempotent_per_batch(spark, tmp_path):
    target, staging = str(tmp_path / "silver" / "telemetry"), str(tmp_path / "silver" / "_staging")
    df = _silver_df(spark)
    assert append_partitioned_idempotent(df, target, staging, 7, ps.SILVER_PARTITION_COLUMNS) == 2
    append_partitioned_idempotent(df, target, staging, 7, ps.SILVER_PARTITION_COLUMNS)  # replay of batch 7
    assert spark.read.parquet(target).count() == 30
    append_partitioned_idempotent(df, target, staging, 8, ps.SILVER_PARTITION_COLUMNS)  # a new batch
    back = spark.read.parquet(target)
    assert back.count() == 60
    assert {r["region"] for r in back.select("region").distinct().collect()} == {"CGK", "ENROUTE"}
    assert (tmp_path / "silver" / "telemetry" / "tgl=2026-11-29" / "region=CGK"
            / "part-b0000000007-000.snappy.parquet").is_file()
    # partition pruning: the filter on region becomes a PartitionFilter in the physical plan
    plan = back.where("tgl = '2026-11-29' AND region = 'CGK'")._jdf.queryExecution().executedPlan().toString()
    assert "PartitionFilters" in plan and "region" in plan
    assert set(back.columns) == set(ps.SILVER_TELEMETRY_COLUMNS) | {"tgl", "region"}
    typed = read_silver_telemetry(spark, target)
    assert dict(typed.dtypes)["tgl"] == "string" and typed.where("region = 'CGK'").count() == 30


def test_gold_snapshot_replace(spark, tmp_path):
    target = str(tmp_path / "gold" / "hub_kpi_live.parquet")
    rows = [{"hub_code": h, "active_aircraft_80km": i} for i, h in enumerate(["CGK", "SIN"])]
    replace_snapshot(spark, rows, ps.hub_kpi_live_schema(), target, ps.HUB_KPI_LIVE_COLUMNS)
    replace_snapshot(spark, rows[:1], ps.hub_kpi_live_schema(), target, ps.HUB_KPI_LIVE_COLUMNS)
    back = spark.read.parquet(target)
    assert back.count() == 1 and back.columns == list(ps.HUB_KPI_LIVE_COLUMNS)
