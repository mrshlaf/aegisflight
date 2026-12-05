"""AegisFlight speed layer: Kafka -> Spark Structured Streaming -> DLQ / Silver Parquet / HBase / Gold.

Three streaming queries share one SparkSession:

``dlq``        flight-telemetry  -> schema validation failures -> Kafka ``flight-dlq`` (FR-04)
``telemetry``  flight-telemetry  -> valid rows -> withWatermark(2 min) + dropDuplicates(icao24, event_time)
               -> foreachBatch: broadcast-join Haversine geofence (FR-05), rapid-descent / squawk flags,
               stateful holding detector (FR-06), Silver Parquet tgl/region (FR-07), HBase (FR-08),
               Gold ``hub_kpi_live`` + ``anomalies_live`` + ``pipeline_metrics.json``
``weather``    airport-weather   -> Silver weather tgl/hub_code + Gold ``weather_latest`` and the
               in-memory weather used by hub KPIs

Every query has its own ``checkpointLocation``; Silver writes are idempotent per batch id and the
driver-side anomaly state is snapshotted per batch id, so a killed job restarts without data loss
or duplicates (NFR-03).

Run inside the Spark container (see processing/streaming/run_stream_job.sh):

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        processing/streaming/stream_job.py --starting-offsets latest
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from processing.streaming.anomaly_detector import (  # noqa: E402
    AirspaceState,
    emergency_squawk_col,
    rapid_descent_col,
)
from processing.streaming.geofence import add_geofence_columns, hubs_dataframe, load_hubs  # noqa: E402
from storage import parquet_schema as ps  # noqa: E402
from storage.parquet_sink import append_partitioned_idempotent, replace_snapshot  # noqa: E402

log = logging.getLogger("aegisflight.stream")


# --------------------------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------------------------


def _abs_path(value: str) -> str:
    """Keep URIs (hdfs://, file://) as-is; resolve plain relative paths against the repo root."""
    if "://" in value:
        return value
    path = Path(value)
    return str(path if path.is_absolute() else (PROJECT_ROOT / path).resolve())


@dataclass
class StreamConfig:
    bootstrap_servers: str = "kafka:29092"
    topic_telemetry: str = "flight-telemetry"
    topic_weather: str = "airport-weather"
    topic_dlq: str = "flight-dlq"
    starting_offsets: str = "latest"
    max_offsets_per_trigger: int | None = None
    trigger_seconds: int = 10
    watermark: str = "2 minutes"
    silver_telemetry_path: str = "data/silver/telemetry"
    silver_weather_path: str = "data/silver/weather"
    gold_path: str = "data/gold"
    checkpoint_path: str = "checkpoints/aegisflight"
    hubs_path: str = "config/hubs.json"
    hbase_backend: str = "auto"
    shuffle_partitions: int = 6
    queries: tuple[str, ...] = ("telemetry", "dlq", "weather")
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def staging_root(self) -> str:
        return self.silver_telemetry_path.rstrip("/").rsplit("/", 1)[0] + "/_staging"

    @classmethod
    def from_env_and_args(cls, argv: list[str] | None = None) -> "StreamConfig":
        env = os.environ
        p = argparse.ArgumentParser(description="AegisFlight Spark Structured Streaming job")
        p.add_argument("--bootstrap-servers", default=env.get("KAFKA_INTERNAL_BOOTSTRAP_SERVERS", "kafka:29092"))
        p.add_argument("--starting-offsets", default=env.get("STREAM_STARTING_OFFSETS", "latest"),
                       help="latest | earliest (only used on the very first start; afterwards the checkpoint wins)")
        p.add_argument("--max-offsets-per-trigger", type=int, default=None,
                       help="Cap records per micro-batch (back-pressure for replay 10x)")
        p.add_argument("--trigger-seconds", type=int, default=int(env.get("STREAM_TRIGGER_SECONDS", "10")))
        p.add_argument("--silver-path", default=env.get("PARQUET_BASE_PATH", "data/silver/telemetry"))
        p.add_argument("--silver-weather-path", default=env.get("PARQUET_WEATHER_PATH", "data/silver/weather"))
        p.add_argument("--gold-path", default=env.get("GOLD_BASE_PATH", "data/gold"))
        p.add_argument("--checkpoint-path", default=env.get("CHECKPOINT_PATH", "checkpoints/aegisflight"))
        p.add_argument("--hubs-path", default=env.get("HUBS_CONFIG_PATH", "config/hubs.json"))
        p.add_argument("--hbase-backend", default=env.get("HBASE_BACKEND", "auto"), help="auto | thrift | sqlite")
        p.add_argument("--queries", default="telemetry,dlq,weather", help="Comma list of queries to start")
        a = p.parse_args(argv)
        return cls(
            bootstrap_servers=a.bootstrap_servers,
            topic_telemetry=env.get("KAFKA_TOPIC_TELEMETRY", "flight-telemetry"),
            topic_weather=env.get("KAFKA_TOPIC_WEATHER", "airport-weather"),
            topic_dlq=env.get("KAFKA_TOPIC_DLQ", "flight-dlq"),
            starting_offsets=a.starting_offsets,
            max_offsets_per_trigger=a.max_offsets_per_trigger,
            trigger_seconds=a.trigger_seconds,
            silver_telemetry_path=_abs_path(a.silver_path),
            silver_weather_path=_abs_path(a.silver_weather_path),
            gold_path=_abs_path(a.gold_path),
            checkpoint_path=_abs_path(a.checkpoint_path),
            hubs_path=_abs_path(a.hubs_path),
            hbase_backend=a.hbase_backend,
            queries=tuple(q.strip() for q in a.queries.split(",") if q.strip()),
        )


# --------------------------------------------------------------------------------------------
# Parsing & validation (FR-04)
# --------------------------------------------------------------------------------------------


def parse_telemetry(raw_df):
    """Kafka rows -> typed columns + ``error_reason`` (NULL when the record is valid)."""
    from pyspark.sql import functions as F

    parsed = raw_df.select(
        F.col("value").cast("string").alias("raw_payload"),
        F.col("key").cast("string").alias("kafka_key"),
    ).withColumn("j", F.from_json("raw_payload", ps.telemetry_kafka_schema(), {"mode": "PERMISSIVE"}))

    lat, lon = F.col("j.latitude"), F.col("j.longitude")
    icao = F.lower(F.trim(F.col("j.icao24")))
    event_ts = F.to_timestamp(F.col("j.event_time"))
    error_reason = (
        F.when(
            F.col("j").isNull() | F.get_json_object(F.col("raw_payload"), "$").isNull(),
            F.lit("MALFORMED_JSON"),
        )
        .when(icao.isNull() | (icao == ""), F.lit("MISSING_ICAO24"))
        .when(lat.isNull() | lon.isNull(), F.lit("NULL_COORDINATES"))
        .when(F.isnan(lat) | F.isnan(lon) | ~lat.between(-90.0, 90.0) | ~lon.between(-180.0, 180.0),
              F.lit("OUT_OF_RANGE_COORDINATES"))
        .when(F.col("j.event_time").isNull() | (F.trim(F.col("j.event_time")) == ""), F.lit("MISSING_EVENT_TIME"))
        .when(event_ts.isNull(), F.lit("INVALID_EVENT_TIME"))
    )
    callsign = F.trim(F.col("j.callsign"))
    squawk = F.trim(F.col("j.squawk"))
    return parsed.select(
        "raw_payload",
        "kafka_key",
        error_reason.alias("error_reason"),
        icao.alias("icao24"),
        F.when(callsign.isNull() | (callsign == ""), F.lit("UNKNOWN")).otherwise(callsign).alias("callsign"),
        F.coalesce(F.col("j.origin_country"), F.lit("UNKNOWN")).alias("origin_country"),
        event_ts.alias("event_time"),
        F.col("j.ingest_ts").alias("ingest_ts"),
        lat.alias("latitude"),
        lon.alias("longitude"),
        F.col("j.baro_altitude_m").alias("baro_altitude_m"),
        F.col("j.velocity_ms").alias("velocity_ms"),
        F.col("j.true_track_deg").alias("true_track_deg"),
        F.col("j.vertical_rate_ms").alias("vertical_rate_ms"),
        F.when(squawk == "", F.lit(None)).otherwise(squawk).alias("squawk"),
        F.coalesce(F.col("j.on_ground"), F.lit(False)).alias("on_ground"),
    )


def dlq_payload(invalid_df):
    """Shape invalid rows as the PRD §8.3 DLQ JSON (key = icao24 when present)."""
    from pyspark.sql import functions as F

    return invalid_df.select(
        F.col("kafka_key").alias("key"),
        F.to_json(
            F.struct(
                F.col("raw_payload"),
                F.col("error_reason"),
                F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("failed_at"),
                F.lit("spark_schema_validator").alias("pipeline_stage"),
            )
        ).alias("value"),
    )


def enrich_batch(valid_df, hubs_df):
    """Geofence + stateless anomaly flags + partition columns (executor side)."""
    from pyspark.sql import functions as F

    return (
        add_geofence_columns(valid_df, hubs_df)
        .withColumn("is_rapid_descent", rapid_descent_col(F.col("vertical_rate_ms")))
        .withColumn("is_emergency_squawk", emergency_squawk_col(F.col("squawk")))
        .withColumn("epoch_ms", F.expr("unix_millis(event_time)"))
        .withColumn("tgl", F.date_format("event_time", "yyyy-MM-dd"))
    )


# --------------------------------------------------------------------------------------------
# Driver-side shared state
# --------------------------------------------------------------------------------------------


class MetricsRegistry:
    """Thread-safe counters written to ``data/gold/pipeline_metrics.json`` (pipeline health tab)."""

    def __init__(self, gold_path: str) -> None:
        self.path = Path(gold_path) / "pipeline_metrics.json"
        self.batch_log = Path(gold_path) / "stream_batch_log.jsonl"
        self._lock = threading.Lock()
        self.data: dict[str, Any] = {
            "telemetry": {"total_valid_rows": 0, "batches": 0},
            "dlq": {"total": 0, "by_reason": {}},
            "weather": {"total_rows": 0, "batches": 0},
        }
        if self.path.is_file():
            try:
                stored = json.loads(self.path.read_text(encoding="utf-8"))
                for section in self.data:
                    self.data[section].update(stored.get(section, {}))
            except (OSError, ValueError):
                pass

    def update(self, section: str, values: dict[str, Any], log_line: dict[str, Any] | None = None) -> None:
        with self._lock:
            self.data.setdefault(section, {}).update(values)
            self.data["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self.data, indent=2, default=str), encoding="utf-8")
            os.replace(tmp, self.path)
            if log_line is not None:
                with self.batch_log.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(log_line, default=str) + "\n")

    def add_dlq(self, counts: dict[str, int], batch_id: int) -> None:
        with self._lock:
            dlq = self.data["dlq"]
            if batch_id <= dlq.get("last_batch_id", -1):
                return  # replayed batch: already counted
            for reason, n in counts.items():
                dlq["by_reason"][reason] = dlq["by_reason"].get(reason, 0) + n
            dlq["total"] = sum(dlq["by_reason"].values())
            dlq["last_batch_id"] = batch_id
        self.update("dlq", {})


class StateSnapshotStore:
    """Persists ``AirspaceState`` after every committed batch (``state-<batch_id>.json``).

    On a replay or a restart Spark re-runs batch N; we then restore the snapshot of batch N-1,
    so the holding windows and anomaly registry are rebuilt exactly as in the first run.
    """

    def __init__(self, checkpoint_path: str, keep: int = 5) -> None:
        self.dir = Path(checkpoint_path) / "driver_state"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.keep = keep

    def _file(self, batch_id: int) -> Path:
        return self.dir / f"state-{batch_id:010d}.json"

    def save(self, batch_id: int, state: AirspaceState) -> None:
        tmp = self._file(batch_id).with_suffix(".tmp")
        tmp.write_text(json.dumps(state.to_dict()), encoding="utf-8")
        os.replace(tmp, self._file(batch_id))
        snapshots = sorted(self.dir.glob("state-*.json"))
        for old in snapshots[: -self.keep]:
            old.unlink(missing_ok=True)

    def restore_before(self, batch_id: int, state: AirspaceState) -> int | None:
        candidates = [p for p in sorted(self.dir.glob("state-*.json")) if int(p.stem.split("-")[1]) < batch_id]
        if not candidates:
            state.load_dict({})
            return None
        state.load_dict(json.loads(candidates[-1].read_text(encoding="utf-8")))
        return int(candidates[-1].stem.split("-")[1])


# --------------------------------------------------------------------------------------------
# foreachBatch processors
# --------------------------------------------------------------------------------------------


class TelemetryBatchProcessor:
    COLLECT_COLS = (
        "icao24", "callsign", "epoch_ms", "ingest_ts", "latitude", "longitude", "baro_altitude_m",
        "velocity_ms", "true_track_deg", "vertical_rate_ms", "squawk", "on_ground", "nearest_hub",
        "distance_km", "in_approach_zone", "is_rapid_descent", "is_emergency_squawk",
    )

    def __init__(self, spark, cfg: StreamConfig, metrics: MetricsRegistry, weather: "WeatherCache") -> None:
        from pyspark.sql import functions as F  # noqa: F401  (fail fast if pyspark missing)
        from storage.hbase_writer import HBaseTelemetryStore

        self.spark = spark
        self.cfg = cfg
        self.metrics = metrics
        self.weather = weather
        self.hubs = load_hubs(cfg.hubs_path)
        self.hub_codes = [h.hub_code for h in self.hubs]
        self.hubs_df = hubs_dataframe(spark, self.hubs).cache()
        self.state = AirspaceState()
        self.snapshots = StateSnapshotStore(cfg.checkpoint_path)
        self.last_batch_id: int | None = None
        self.hbase = HBaseTelemetryStore(backend=cfg.hbase_backend)
        log.info("HBase backend: %s", self.hbase.backend_name)

    def __call__(self, batch_df, batch_id: int) -> None:
        from pyspark.sql import functions as F
        from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

        started = time.monotonic()
        if self.last_batch_id is None or batch_id != self.last_batch_id + 1:
            restored = self.snapshots.restore_before(batch_id, self.state)
            log.info("Batch %d: restored driver state from snapshot %s", batch_id, restored)

        enriched = enrich_batch(batch_df, self.hubs_df).persist()
        try:
            rows = [r.asDict() for r in enriched.select(*self.COLLECT_COLS).collect()]
            if not rows:
                self.last_batch_id = batch_id
                self.snapshots.save(batch_id, self.state)
                return

            # 1) Stateful holding detection on the driver, in event-time order
            rows.sort(key=lambda r: (r["epoch_ms"], r["icao24"]))
            holding_keys: list[tuple[str, int]] = []
            for r in rows:
                r["epoch_s"] = r["epoch_ms"] / 1000.0
                result = self.state.observe(r)
                r["is_holding"] = result.is_holding
                if result.is_holding:
                    holding_keys.append((r["icao24"], r["epoch_ms"]))
            self.state.prune()

            # 2) Silver Parquet (tgl / region), exactly-once per batch id
            holding_schema = StructType([
                StructField("icao24", StringType(), False),
                StructField("epoch_ms", LongType(), False),
                StructField("_holding", BooleanType(), False),
            ])
            holding_df = self.spark.createDataFrame([(k, t, True) for k, t in holding_keys], holding_schema)
            silver = (
                enriched.join(F.broadcast(holding_df), ["icao24", "epoch_ms"], "left")
                .withColumn("is_holding", F.coalesce(F.col("_holding"), F.lit(False)))
                .select(*ps.SILVER_TELEMETRY_COLUMNS, *ps.SILVER_PARTITION_COLUMNS)
            )
            t_silver = time.monotonic()
            files = append_partitioned_idempotent(
                silver, self.cfg.silver_telemetry_path, self.cfg.staging_root + "/telemetry", batch_id,
                ps.SILVER_PARTITION_COLUMNS,
            )
            silver_s = time.monotonic() - t_silver

            # 3) HBase aircraft_telemetry (puts are idempotent: same row key overwrites)
            t_hbase = time.monotonic()
            hbase_rows = self.hbase.put_records(rows)
            hbase_s = time.monotonic() - t_hbase

            # 4) Gold live sinks
            t_gold = time.monotonic()
            gold = self.cfg.gold_path.rstrip("/")
            replace_snapshot(self.spark, self.state.hub_kpis(self.hub_codes, self.weather.snapshot()),
                             ps.hub_kpi_live_schema(), f"{gold}/hub_kpi_live.parquet", ps.HUB_KPI_LIVE_COLUMNS)
            anomalies = self.state.active_anomalies()
            replace_snapshot(self.spark, anomalies, ps.anomalies_live_schema(),
                             f"{gold}/anomalies_live.parquet", ps.ANOMALIES_LIVE_COLUMNS)
            replace_snapshot(self.spark, self.state.live_aircraft(), ps.aircraft_live_schema(),
                             f"{gold}/aircraft_live.parquet", ps.AIRCRAFT_LIVE_COLUMNS)
            gold_s = time.monotonic() - t_gold

            # 5) Commit driver state for this batch id, then metrics
            self.snapshots.save(batch_id, self.state)
            self.last_batch_id = batch_id

            done_ms = int(time.time() * 1000)
            latencies = sorted(done_ms - r["ingest_ts"] for r in rows if r.get("ingest_ts"))
            p95 = latencies[min(len(latencies) - 1, int(0.95 * len(latencies)))] if latencies else None
            in_zone = sum(1 for r in rows if r["in_approach_zone"])
            batch_info = {
                "batch_id": batch_id,
                "rows": len(rows),
                "rows_in_approach_zone": in_zone,
                "holding_rows": len(holding_keys),
                "silver_files": files,
                "hbase_rows": hbase_rows,
                "hbase_backend": self.hbase.backend_name,
                "active_anomalies": len(anomalies),
                "tracked_aircraft": len(self.state.aircraft),
                "duration_s": round(time.monotonic() - started, 3),
                "silver_write_s": round(silver_s, 3),
                "hbase_write_s": round(hbase_s, 3),
                "gold_write_s": round(gold_s, 3),
                "e2e_latency_ms_avg": round(sum(latencies) / len(latencies)) if latencies else None,
                "e2e_latency_ms_p95": p95,
                "processed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            total = self.metrics.data["telemetry"].get("total_valid_rows", 0)
            last = self.metrics.data["telemetry"].get("last_batch_id", -1)
            self.metrics.update(
                "telemetry",
                {**batch_info, "last_batch_id": batch_id,
                 "total_valid_rows": total + (len(rows) if batch_id > last else 0),
                 "batches": self.metrics.data["telemetry"].get("batches", 0) + (1 if batch_id > last else 0)},
                log_line={"query": "telemetry", **batch_info},
            )
            log.info(
                "telemetry batch=%d rows=%d zone=%d holding=%d anomalies=%d files=%d hbase=%d(%s) "
                "dur=%.2fs latency_avg=%sms",
                batch_id, len(rows), in_zone, len(holding_keys), len(anomalies), files, hbase_rows,
                self.hbase.backend_name, batch_info["duration_s"], batch_info["e2e_latency_ms_avg"],
            )
        finally:
            enriched.unpersist()


class DlqBatchProcessor:
    def __init__(self, cfg: StreamConfig, metrics: MetricsRegistry) -> None:
        self.cfg = cfg
        self.metrics = metrics

    def __call__(self, batch_df, batch_id: int) -> None:
        invalid = batch_df.persist()
        try:
            counts = {r["error_reason"]: r["count"] for r in invalid.groupBy("error_reason").count().collect()}
            if not counts:
                return
            (
                dlq_payload(invalid)
                .write.format("kafka")
                .option("kafka.bootstrap.servers", self.cfg.bootstrap_servers)
                .option("topic", self.cfg.topic_dlq)
                .save()
            )
            self.metrics.add_dlq(counts, batch_id)
            log.warning("dlq batch=%d routed=%d reasons=%s", batch_id, sum(counts.values()), counts)
        finally:
            invalid.unpersist()


class WeatherCache:
    """Latest weather per hub, shared between the weather and telemetry queries."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._latest: dict[str, dict[str, Any]] = {}

    def snapshot(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {k: dict(v) for k, v in self._latest.items()}

    def update(self, rows: list[dict[str, Any]]) -> None:
        with self._lock:
            for r in rows:
                current = self._latest.get(r["hub_code"])
                if current is None or r["event_time"] >= current["event_time"]:
                    self._latest[r["hub_code"]] = r


class WeatherBatchProcessor:
    def __init__(self, spark, cfg: StreamConfig, metrics: MetricsRegistry, cache: WeatherCache) -> None:
        self.spark = spark
        self.cfg = cfg
        self.metrics = metrics
        self.cache = cache
        latest = f"{cfg.gold_path.rstrip('/')}/weather_latest.parquet"
        try:  # warm start so hub KPIs have weather right after a restart
            self.cache.update([r.asDict() for r in spark.read.parquet(latest).collect()])
        except Exception:  # noqa: BLE001 - first run, nothing to restore
            pass

    def __call__(self, batch_df, batch_id: int) -> None:
        from pyspark.sql import functions as F

        weather = batch_df.withColumn("tgl", F.date_format("event_time", "yyyy-MM-dd")).persist()
        try:
            rows = [r.asDict() for r in weather.select(*ps.SILVER_WEATHER_COLUMNS).collect()]
            if not rows:
                return
            append_partitioned_idempotent(
                weather.select(*ps.SILVER_WEATHER_COLUMNS, "tgl"), self.cfg.silver_weather_path,
                self.cfg.staging_root + "/weather", batch_id, ps.SILVER_WEATHER_PARTITION_COLUMNS,
            )
            self.cache.update(rows)
            latest = sorted(self.cache.snapshot().values(), key=lambda r: r["hub_code"])
            replace_snapshot(self.spark, latest, ps.weather_latest_schema(),
                             f"{self.cfg.gold_path.rstrip('/')}/weather_latest.parquet", ps.SILVER_WEATHER_COLUMNS)
            last = self.metrics.data["weather"].get("last_batch_id", -1)
            self.metrics.update("weather", {
                "last_batch_id": batch_id,
                "total_rows": self.metrics.data["weather"].get("total_rows", 0) + (len(rows) if batch_id > last else 0),
                "batches": self.metrics.data["weather"].get("batches", 0) + (1 if batch_id > last else 0),
                "hubs_with_weather": [r["hub_code"] for r in latest],
            })
            log.info("weather batch=%d rows=%d hubs=%s", batch_id, len(rows), [r["hub_code"] for r in latest])
        finally:
            weather.unpersist()


# --------------------------------------------------------------------------------------------
# Wiring
# --------------------------------------------------------------------------------------------


def build_spark(cfg: StreamConfig):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName("AegisFlight-SpeedLayer")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(cfg.shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "false")  # AQE is ignored by streaming; avoids per-query warnings
    )
    # The master URL comes from spark-submit (--master); a plain `python stream_job.py` runs local[*].
    return builder.getOrCreate()


def kafka_stream(spark, cfg: StreamConfig, topic: str):
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("failOnDataLoss", "false")
    )
    if cfg.max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(cfg.max_offsets_per_trigger))
    return reader.load()


def start_queries(spark, cfg: StreamConfig) -> list[Any]:
    from pyspark.sql import functions as F

    metrics = MetricsRegistry(cfg.gold_path)
    weather_cache = WeatherCache()
    trigger = f"{cfg.trigger_seconds} seconds"
    cp = cfg.checkpoint_path.rstrip("/")
    queries = []

    if "telemetry" in cfg.queries or "dlq" in cfg.queries:
        parsed = parse_telemetry(kafka_stream(spark, cfg, cfg.topic_telemetry))

        if "dlq" in cfg.queries:
            queries.append(
                parsed.where(F.col("error_reason").isNotNull())
                .writeStream.queryName("dlq")
                .foreachBatch(DlqBatchProcessor(cfg, metrics))
                .option("checkpointLocation", f"{cp}/dlq")
                .trigger(processingTime=trigger)
                .start()
            )

        if "weather" in cfg.queries:
            weather_q = _weather_query(spark, cfg, metrics, weather_cache, trigger, cp)
            queries.append(weather_q)

        if "telemetry" in cfg.queries:
            valid = (
                parsed.where(F.col("error_reason").isNull())
                .drop("raw_payload", "kafka_key", "error_reason")
                .withWatermark("event_time", cfg.watermark)
                .dropDuplicates(["icao24", "event_time"])
            )
            queries.append(
                valid.writeStream.queryName("telemetry")
                .foreachBatch(TelemetryBatchProcessor(spark, cfg, metrics, weather_cache))
                .option("checkpointLocation", f"{cp}/telemetry")
                .trigger(processingTime=trigger)
                .start()
            )
    elif "weather" in cfg.queries:
        queries.append(_weather_query(spark, cfg, metrics, weather_cache, trigger, cp))
    return queries


def _weather_query(spark, cfg, metrics, cache, trigger, cp):
    from pyspark.sql import functions as F

    weather = (
        kafka_stream(spark, cfg, cfg.topic_weather)
        .select(F.from_json(F.col("value").cast("string"), ps.weather_kafka_schema()).alias("w"))
        .select("w.*")
        .withColumn("hub_code", F.upper(F.trim("hub_code")))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .where(F.col("hub_code").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", "30 minutes")
        .dropDuplicates(["hub_code", "event_time"])
    )
    return (
        weather.writeStream.queryName("weather")
        .foreachBatch(WeatherBatchProcessor(spark, cfg, metrics, cache))
        .option("checkpointLocation", f"{cp}/weather")
        .trigger(processingTime=trigger)
        .start()
    )


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    cfg = StreamConfig.from_env_and_args(argv)
    log.info("Starting AegisFlight speed layer: %s", cfg)
    spark = build_spark(cfg)
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    queries = start_queries(spark, cfg)
    log.info("Started queries: %s", [q.name for q in queries])
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        log.info("Stopping queries...")
    finally:
        for q in spark.streams.active:
            q.stop()
        for q in queries:
            if q.exception():
                log.error("Query %s failed: %s", q.name, q.exception())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
