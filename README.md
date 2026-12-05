# AegisFlight

**Real-Time Southeast Asia Airspace Telemetry, Anomaly Detection & Runway Congestion Advisor**

[![Stack](https://img.shields.io/badge/Stack-Kafka%20%7C%20Spark%20%7C%20HBase%20%7C%20Parquet%20%7C%20PyDeck-0f4c81)](#architecture)
[![Region](https://img.shields.io/badge/Airspace-Indonesia%20%26%20SEA%20(CGK%20%7C%20SIN%20%7C%20KUL%20%7C%20DPS%20%7C%20SUB)-1b7f5c)](#target-airspace)
[![Course](https://img.shields.io/badge/FTUI-Teknologi%20Big%20Data%20(ENCE607044)-c89b3c)](#team)

AegisFlight is an end-to-end **5-layer Big Data platform (Geospatial Lambda Architecture)** that ingests live ADS-B aircraft telemetry across Indonesia and Southeast Asia, enriches it with live airport weather, detects airspace anomalies (holding patterns, rapid descents, emergency squawks), and produces **prescriptive runway/slot priority recommendations** on an interactive 3D radar dashboard.

---

## Why This Is a Big Data Problem (4V)

| Dimension | Real-World Evidence | Architectural Response |
| :--- | :--- | :--- |
| **Volume** | 600–1,500 concurrent aircraft across SEA polled every 10s → **5–13M state vectors/day** (~0.6–1.5 GB/day JSON; >30 GB/month); >100M/day globally. | Columnar **Parquet** partitioned by `tgl/region` on HDFS + horizontal storage scaling. |
| **Velocity** | Aircraft cruise at 750–900 km/h; holding-pattern and congestion alerts require second-to-minute detection. | **Apache Kafka (KRaft)** buffer + **Spark Structured Streaming** (10s micro-batches). |
| **Variety** | Live ADS-B vector arrays + nested Open-Meteo weather JSON + GeoJSON airport geofences + historical Parquet tables. | Unified Spark SQL/Streaming transformations + polyglot storage (**Parquet** + **HBase**). |
| **Veracity** | ADS-B feeds contain `null` coordinates/altitudes, transponder dropouts, GPS jitter, and out-of-order timestamps. | Schema validation, **Dead-Letter Queue (`flight-dlq`)**, deduplication, and 2-minute **watermarks**. |

---

## Architecture

```mermaid
flowchart LR
    S1["OpenSky Live ADS-B API"] --> I1["Python Ingestion Collectors"]
    S2["Open-Meteo Weather API"] --> I1
    I1 -->|"6 Partitions (key: icao24)"| K1["Apache Kafka KRaft: flight-telemetry"]
    I1 -->|"1 Partition (key: hub_code)"| K2["Apache Kafka KRaft: airport-weather"]
    K1 --> SP1["Spark Structured Streaming"]
    K2 --> SP1
    SP1 -->|"Malformed Events"| DLQ["Kafka DLQ: flight-dlq"]
    SP1 -->|"Live State & Anomalies"| HB["Apache HBase (salted icao24#reverse_ts)"]
    SP1 -->|"Watermark 2m + Checkpoint"| PQ["HDFS / Parquet (Partition: tgl/region)"]
    PQ --> SP2["Spark SQL & MLlib (Batch + Risk Model)"]
    SP2 --> GD["Gold Serving Tables"]
    HB --> SV["Serving Layer"]
    GD --> SV
    SV --> V["3D Radar & Prescriptive Dashboard (Streamlit + PyDeck)"]
```

### Target Airspace
- **Bounding Box:** Indonesia & Southeast Asia (`lamin=-11.0, lomin=95.0, lamax=8.0, lomax=141.0`)
- **Primary Hub Airports (`config/hubs.json`):** `CGK` (Jakarta), `SIN` (Singapore), `KUL` (Kuala Lumpur), `DPS` (Bali), `SUB` (Surabaya) — each with `80 km` approach geofence radius.

---

## Quick Start

### 1. Environment & Python Dependencies
```bash
cp .env.example .env
pip install -r requirements.txt
```

### 2. Build Replay Seed (Live OpenSky + Open-Meteo Snapshot → ≥200k Rows)
```bash
python scripts/build_replay_seed.py
```

### 3. Option A — Full Docker Stack (Kafka KRaft, Spark, HBase, Dashboard)
```bash
docker compose up -d
python scripts/healthcheck.py --stack
```
Start live ingestion & stress replay against Kafka:
```bash
python -m ingestion.opensky_producer --interval 10
python -m ingestion.weather_producer --interval 300
python -m ingestion.replay_producer --rate 100     # 1x stress test
python -m ingestion.replay_producer --rate 1000    # 10x stress test
```

### 4. Option B — Local Dry-Run & Verification (No Docker Required)
Every producer supports `--local-sink` (writes validated JSONL to `data/local_sink/<topic>.jsonl`):
```bash
python scripts/healthcheck.py --local
python -m ingestion.opensky_producer --once --local-sink
python -m ingestion.weather_producer --once --local-sink
python -m ingestion.replay_producer --rate 1000 --max-events 2000 --local-sink
pytest -v tests/test_ingestion.py
```

### 5. Batch Layer, MLlib & Prescriptive Advisor (Spark SQL / MLlib)
Requires Java 17 on the host (`pip install -r processing/batch/requirements-batch.txt`), or run inside the stack with `docker compose exec spark-master sh processing/batch/run_batch.sh all`:
```bash
python -m processing.batch.rebuild_silver           # Silver from the replay seed when the speed layer has not filled it
python -m processing.batch.batch_analytics          # hourly_hub_stats + weather_holding_corr (Gold)
python -m processing.batch.train_congestion_model   # RandomForest vs GBT -> models/congestion_rf_v1/
python -m processing.batch.prescriptive_engine      # data/gold/prescriptive_advice.json
python -m benchmarks.bench_storage                  # Benchmark 1; see processing/batch/README.md for 2-4
```

### 6. Full Live Demo: Speed Layer + Advisor + 3D Dashboard
One command runs the whole pipeline with producers, the prescriptive advisor and the dashboard (details and Windows notes in `serving/README.md`):
```bash
docker compose -f docker-compose.yml -f processing/streaming/docker-compose.streaming.yml \
               -f serving/docker-compose.runtime.yml up -d
sh storage/init_hbase.sh                            # once
# open http://localhost:8501
```

---

## Repository Structure

```text
AegisFlight/
├── README.md
├── docker-compose.yml              # 7-service stack (Kafka KRaft, Spark, HBase, Dashboard)
├── requirements.txt
├── .env.example
├── .gitignore
├── config/
│   └── hubs.json                   # 5 SEA hub metadata & bounding box
├── scripts/
│   ├── init_kafka_topics.sh        # Idempotent 3-topic Kafka initializer (LF)
│   ├── build_replay_seed.py        # Live API snapshot + >=200k row replay seed builder
│   └── healthcheck.py              # --local config audit & --stack TCP endpoint checks
├── docs/
│   ├── PRD.md                      # Complete Product Requirements Document (v2.0)
│   ├── JOBDESK_KELOMPOK_9.md       # Detailed RACI, module ownership & 7-day sprint plan
│   └── screenshots/                # Pipeline, Spark UI, HBase, and 3D Radar captures
├── ingestion/
│   ├── common.py                   # Config loader, HTTP retry, validation, Kafka/local-sink
│   ├── opensky_producer.py         # Live OpenSky ADS-B poller + auto replay_fallback
│   ├── weather_producer.py         # Open-Meteo 5-hub poller + weather_severity_idx
│   └── replay_producer.py          # Controlled-rate replay stress generator (1x / 10x)
├── processing/
│   ├── streaming/                  # Spark Structured Streaming speed layer (see its README)
│   └── batch/                      # Spark SQL analytics, MLlib risk model, prescriptive engine (see its README)
├── storage/                        # HBase DDL scripts & Parquet/Hive definitions
├── serving/                        # Read-only serving repo (Gold + HBase lookup) + runtime compose override (see its README)
├── dashboard/                      # Streamlit + PyDeck 3D radar, anomaly lookup, prescriptive panel, pipeline health
├── benchmarks/                     # 4 PRD §11 benchmarks + results/ (CSV/JSON/PNG for the report)
└── tests/
    ├── test_ingestion.py           # Unit & schema contract tests for ingestion & infra
    ├── test_geofence_anomaly.py, test_hbase_rowkey.py, test_stream_spark.py   # speed layer
    ├── test_prescriptive.py        # PRD §9.4 scoring, §8.6 advice contract, feature table
    └── test_serving.py             # serving path guard, Gold reads, HBase lookup, radar layers
```

---

## Team — Group 9 (Computer Engineering, Universitas Indonesia)

| Member | NPM | Role & Ownership |
| :--- | :--- | :--- |
| **Marshal Aufa Diliyana** | `2406346913` | Project Lead, Docker Infra, Kafka KRaft & Ingestion (`ingestion/`, `config/`, `scripts/`) |
| **Nicholas Edmund Tanaka** | `2406352986` | Spark Structured Streaming, DLQ, Geofencing & Polyglot Storage (`processing/streaming/`, `storage/`) |
| **Tubagus Dafa Izza Fariz** | `2406350122` | Batch Analytics, Spark MLlib, Prescriptive Engine & Benchmarks (`processing/batch/`, `benchmarks/`) |
| **David Alexander** | `2406351592` | Serving Layer, 3D PyDeck Dashboard, Final Report & Demo (`serving/`, `dashboard/`, `docs/`) |

*Course: Teknologi Big Data (`ENCE607044`), Department of Electrical Engineering, Faculty of Engineering, Universitas Indonesia (2026).*
