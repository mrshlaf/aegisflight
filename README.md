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
    S1["OpenSky Live ADS-B API"] --> I1["Python Async Collector"]
    S2["Open-Meteo Weather API"] --> I1
    I1 -->|"6 Partitions (key: icao24)"| K1["Apache Kafka KRaft: flight-telemetry"]
    I1 --> K2["Apache Kafka KRaft: airport-weather"]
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
- **Primary Hub Airports:** `CGK` (Jakarta), `SIN` (Singapore), `KUL` (Kuala Lumpur), `DPS` (Bali), `SUB` (Surabaya)

---

## Core Engineering Highlights

- **Kafka Partitioning & Replay:** 6 partitions keyed by `icao24` to preserve per-aircraft trajectory ordering with 7-day retention.
- **Anti-Hotspot HBase Row Key:** `<sha1_2(icao24)>#<icao24>#<MAX_LONG - epoch_ms>` for uniform RegionServer write distribution and sub-10 ms latest-trajectory lookup.
- **Columnar Partition Pruning:** Parquet partitioned by `tgl` and `region` with Snappy compression and Broadcast Join for hub metadata.
- **Fault-Tolerant Streaming:** Stateful geofencing & holding-pattern detection protected by `withWatermark("event_time", "2 minutes")` and `checkpointLocation`.
- **4-Level Analytics (Up to Prescriptive):** Descriptive density → Diagnostic weather correlation → Predictive congestion risk (Spark MLlib) → **Prescriptive Runway/Slot Priority Advisor**.

---

## Repository Structure

```text
aegisflight/
├── README.md
├── .env.example
├── .gitignore
├── docs/
│   ├── PRD.md                    # Complete Product Requirements Document
│   └── screenshots/              # Pipeline, Spark UI, HBase, and 3D Radar captures
├── ingestion/                    # OpenSky & Open-Meteo async Kafka producers + DLQ schema
├── processing/                   # Spark Structured Streaming, Spark SQL ETL & MLlib pipeline
├── storage/                      # HBase DDL scripts & Parquet/Hive table definitions
├── serving/                      # Read-only repository layer (HBase + Gold Parquet/SQLite)
├── dashboard/                    # Streamlit + PyDeck 3D interactive radar & prescriptive panel
├── benchmarks/                   # 3x median benchmarks (CSV vs Parquet, 1x vs 10x, checkpoint)
└── tests/                        # Unit tests for geofencing, row keys, and prescriptive rules
```

---

## Documentation

- Full Product Requirements & Architecture Specification: [docs/PRD.md](docs/PRD.md)

---

## Team — Group 9 (Computer Engineering, Universitas Indonesia)

- **Marshal Aufa Diliyana** (`2406346913`)
- **Nicholas Edmund Tanaka** (`2406352986`)
- **Tubagus Dafa Izza Fariz** (`2406350122`)
- **David Alexander** (`2406351592`)

*Course: Teknologi Big Data (`ENCE607044`), Department of Electrical Engineering, Faculty of Engineering, Universitas Indonesia (2026).*
