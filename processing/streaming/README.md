# Speed Layer — Spark Structured Streaming & Polyglot Storage

Owner: **Nicholas Edmund Tanaka** (`feat/nicholas-spark-storage`) · PRD FR-04 → FR-08, NFR-01 → NFR-03

```
flight-telemetry ──► parse + validate ──┬─► error_reason ≠ NULL ──► Kafka flight-dlq          (query "dlq")
 (Kafka, 6 part.)                        └─► withWatermark(event_time, 2 min)
                                             dropDuplicates(icao24, event_time)
                                             foreachBatch (query "telemetry", trigger 10 s):
                                               1. broadcast join hubs.json → Haversine → nearest_hub,
                                                  distance_km, in_approach_zone (≤ 80 km), region
                                               2. is_rapid_descent (< −15 m/s), is_emergency_squawk (7500/7600/7700)
                                               3. holding detector (Σ|Δtrack| ≥ 360° in 10 min, < 6,500 m, in zone)
                                               4. Silver Parquet  data/silver/telemetry/tgl=…/region=…/  (Snappy, exactly-once)
                                               5. HBase aircraft_telemetry  (salted reverse-ts row key)
                                               6. Gold  hub_kpi_live.parquet · anomalies_live.parquet · pipeline_metrics.json
airport-weather ──► parse ──► Silver weather tgl=…/hub_code=…  +  Gold weather_latest.parquet   (query "weather")
```

## Files

| File | What it does |
| :--- | :--- |
| `processing/streaming/stream_job.py` | The Spark job: 3 queries, validation/DLQ, foreachBatch pipeline, metrics |
| `processing/streaming/geofence.py` | Haversine (Python + native Spark expression) and the broadcast-join geofence |
| `processing/streaming/anomaly_detector.py` | Rapid descent / squawk detectors, `HoldingTracker`, `AirspaceState` (Gold KPI + anomaly feed) |
| `storage/parquet_schema.py` | Every schema of PRD §8 + `read_silver_telemetry()` / `read_silver_weather()` for readers |
| `storage/parquet_sink.py` | Idempotent partitioned append (per batch id) and atomic Gold snapshot swap |
| `storage/hbase_writer.py` | Row key, `pos`/`status` cells, Thrift (happybase) and SQLite-mirror backends, `--lookup` CLI |
| `storage/init_hbase.sh` | Creates `aircraft_telemetry` with 2 CFs and 16 pre-split regions |
| `processing/streaming/docker-compose.streaming.yml` | Adds the `spark-streaming` service (driver, Spark UI on :4040) |
| `processing/streaming/run_stream_job.sh` | Container entrypoint: installs happybase, `spark-submit --packages spark-sql-kafka` |
| `processing/streaming/corrupt_injector.py` | Sends N messages with X % corrupt ones (6 kinds) to prove the DLQ |
| `processing/streaming/reset_stream_state.sh` | Clears checkpoints + Silver + Gold for a clean benchmark run |
| `tests/test_geofence_anomaly.py`, `tests/test_hbase_rowkey.py` | Pure-Python unit tests (no Spark needed) |
| `tests/test_stream_spark.py` | PySpark tests: DLQ reasons, geofence vs Python, idempotent Silver, partition pruning, Gold swap |

## Run

```bash
docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml up -d
sh storage/init_hbase.sh                     # once: table + 16 pre-split regions
docker logs -f aegis-spark-streaming         # "telemetry batch=… rows=… hbase=…(thrift)"

python -m ingestion.weather_producer --once
python -m ingestion.replay_producer --rate 100 --duration-seconds 180                       # 1x
python -m ingestion.replay_producer --rate 1000 --duration-seconds 180 --preserve-timestamps  # 10x
python -m processing.streaming.corrupt_injector --total 2000 --corrupt-pct 5               # DLQ proof

python -m storage.hbase_writer --lookup <icao24> --limit 20       # needs `pip install happybase`
echo "scan 'aircraft_telemetry', {ROWPREFIXFILTER => '<salt>#<icao24>#', LIMIT => 5}" | docker exec -i aegis-hbase /hbase/bin/hbase shell -n
```

Useful env vars of the `spark-streaming` service: `STREAM_STARTING_OFFSETS` (`latest`/`earliest`, first start only),
`STREAM_TRIGGER_SECONDS` (10), `HBASE_BACKEND` (`auto`/`thrift`/`sqlite`), `STREAM_SPARK_MASTER_URL`
(`local[2]` by default; `spark://spark-master:7077` runs the executors on the cluster with `spark.cores.max=1`).

## Handoff contracts

**Tubagus (batch / ML / benchmark)**
- Read Silver with `storage.parquet_schema.read_silver_telemetry(spark, "data/silver/telemetry")`: it keeps `tgl` as
  STRING (plain `spark.read.parquet` infers DATE from `tgl=2026-12-05`). Filters on `tgl`/`region` prune partitions.
- Weather for the telemetry × weather join: `read_silver_weather(spark, "data/silver/weather")` (partitioned `tgl/hub_code`).
- Per-batch numbers for the 1x/10x benchmark are appended to `data/gold/stream_batch_log.jsonl`
  (`rows`, `duration_s`, `e2e_latency_ms_avg/p95`, write times per sink).
- **Replay at 10x must use `--preserve-timestamps`.** Without it the replay overwrites `event_time` with the current
  second, and bursts create identical `(icao24, event_time)` keys that the PRD dedup rule correctly drops
  (observed: 10,000 sent → 9,464 unique keys).
- Before each benchmark run do `sh processing/streaming/reset_stream_state.sh`: a `--preserve-timestamps` replay moves the
  event-time watermark to the seed's clock, after which events stamped "now" can be older than the watermark and get
  dropped as late data.

**David (serving / dashboard)**
- `data/gold/hub_kpi_live.parquet`, `anomalies_live.parquet`, `weather_latest.parquet` are Parquet **directories**
  (one file inside), replaced atomically every micro-batch; `pandas.read_parquet(path)` reads them directly.
- `data/gold/pipeline_metrics.json`: totals, DLQ `by_reason`, last batch latency/duration, HBase backend in use.
- HBase lookup: `from storage.hbase_writer import HBaseTelemetryStore` → `store.history(icao24, limit=20)` returns typed
  dicts, newest first. `row_prefix(icao24)` gives the scan prefix if you use happybase directly.
  Note: the PRD §8.5 example `a4#8a01b2#…` is illustrative; the real SHA-1 salt of `8a01b2` is `c5`.

## Verified results (WSL2 Docker, 5 Dec 2026)

| Check | Result |
| :--- | :--- |
| Tests (`apache/spark:3.5.3`, Python 3.8) | 70 passed (`test_geofence_anomaly`, `test_hbase_rowkey`, `test_stream_spark`) |
| DLQ, 2,000 msgs with 5 % corrupt | 100/100 routed to `flight-dlq`, per-reason counts identical to injector, job kept running |
| Replay 1x (100 ev/s) | micro-batch 1.6–2.6 s, end-to-end latency avg 4.8–7.7 s |
| Replay 10x (40,000 events at 999.9 ev/s) | micro-batch 3.1–5.6 s (< 10 s trigger), latency avg 7.0–10.0 s, p95 12.9 s (NFR-01 ≤ 15 s) |
| Fault tolerance: `docker kill` mid-replay of 10,000 events, restart | Silver = **10,000 rows, 0 duplicate keys**; batch 5 replayed from driver snapshot 4 |
| Silver layout | `tgl=2026-12-05/region={CGK,SIN,KUL,DPS,SUB,ENROUTE}/part-b<batch>-000.snappy.parquet`, `PartitionFilters` in plan |
| HBase | 16 regions; `--lookup` returns newest-first history, 5 rows in 48.5 ms over Thrift |
| Holding detector on replay seed | 67 holding aircraft in the 210k-row seed; 322 holding rows in the first 10x batch |
