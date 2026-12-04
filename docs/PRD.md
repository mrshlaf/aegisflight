# Product Requirements Document (PRD) — AegisFlight (v2.0 Detailed Engineering Spec)

**Nama Sistem:** AegisFlight — *Real-Time Southeast Asia Airspace Telemetry, Anomaly Detection & Runway Congestion Advisor*  
**Versi Dokumen:** 2.0 (Detailed Implementation Specification)  
**Tanggal:** 29 November 2026  
**Mata Kuliah:** Teknologi Big Data (`ENCE607044`) — Departemen Teknik Elektro, FTUI  
**Dosen Pengampu:** I Gde Dharma Nugraha, Ph.D.  
**Repository Resmi:** `https://github.com/mrshlaf/aegisflight`  
**Target Milestone:**
- **Topic 14 (Progress Report):** Minggu, 29 November 2026 pukul 23.59 WIB
- **Topic 15 (Final Project / UAS):** Minggu, 6 Desember 2026 pukul 23.59 WIB

**Tim Penyusun — Kelompok 9 (Teknik Komputer FTUI):**
1. **Marshal Aufa Diliyana** (`2406346913`) — Project Lead, DevOps/Infra & Ingestion Engineer
2. **Nicholas Edmund Tanaka** (`2406352986`) — Stream Processing & Polyglot Storage Engineer
3. **Tubagus Dafa Izza Fariz** (`2406350122`) — Batch Analytics, MLlib, Prescriptive & Benchmark Engineer
4. **David Alexander** (`2406351592`) — Serving Layer, 3D Dashboard UI, Final Report & Demo Lead

---

## 1. Ringkasan Eksekutif & Tujuan Produk

### 1.1 Latar Belakang Masalah
Koridor udara Indonesia dan Asia Tenggara — khususnya rute Jakarta–Singapura (`CGK–SIN`) dan Jakarta–Kuala Lumpur (`CGK–KUL`) — secara konsisten termasuk dalam 10 besar rute internasional tersibuk di dunia. Karakteristik iklim tropis memicu badai konvektif cepat, curah hujan tinggi, penurunan visibilitas, dan *crosswind* di sekitar bandara utama. Saat gangguan cuaca bertemu gelombang kedatangan puncak (*peak arrival wave*), pesawat terpaksa memasuki pola tunggu berputar di udara (*holding pattern*) yang berdampak langsung pada:
1. **Pemborosan bahan bakar (avtur) dan emisi karbon** akibat durasi *airborne delay* yang tidak terdeteksi secara dini.
2. **Efek domino keterlambatan (*cascading delay*)** lintas 5 bandara hub regional (`CGK ↔ SIN ↔ KUL ↔ DPS ↔ SUB`).
3. **Keterbatasan radar posisi statis konvensional** yang hanya menampilkan titik lokasi pesawat tanpa menghubungkan telemetri *live* dengan cuaca bandara, histori trajektori, maupun rekomendasi prioritas slot pendaratan (*runway/gate*).

### 1.2 Visi & Tujuan Produk
**AegisFlight** adalah platform **Big Data 5 Layer berpola Lambda Geospasial** yang:
1. Menelan aliran telemetri ADS-B pesawat wilayah Asia Tenggara secara *real-time* (interval 10 detik) dan memperkayanya dengan data cuaca *live* 5 bandara hub.
2. Mendeteksi anomali penerbangan secara otomatis (*holding pattern*, *rapid descent*, dan kode *emergency squawk*) dalam latensi detik.
3. Menyimpan data secara *polyglot* (Parquet berpartisi di HDFS untuk analitik kolumnar + Apache HBase anti-*hotspot* untuk *point lookup* trajektori per `icao24`).
4. Melaksanakan siklus analitik 4 tingkat lengkap (**Deskriptif → Diagnostik → Prediktif MLlib → Preskriptif Congestion Score 0–100**).
5. Menyajikan *insight* operasional melalui dashboard radar 3D interaktif (`Streamlit + PyDeck`) dengan waktu muat cepat (`p95 ≤ 2 detik`) tanpa memindai berkas mentah.

### 1.3 Ruang Lingkup (*In-Scope* & *Out-of-Scope*)
- **In-Scope:**
  - Pemantauan ruang udara Asia Tenggara (`lamin=-11.0, lomin=95.0, lamax=8.0, lomax=141.0`) dengan 5 hub strategis (`CGK`, `SIN`, `KUL`, `DPS`, `SUB`).
  - Pipeline *end-to-end* terkontainerisasi (`Docker Compose`): Kafka KRaft, Spark Structured Streaming + SQL/MLlib, HDFS/Parquet, HBase (atau fallback lokal yang teruji apabila RAM laptop terbatas, tetap mempertahankan kontrak skema Row Key HBase), Serving Gold Snapshot, dan Streamlit + PyDeck 3D.
  - Uji beban *replay* 1× dan 10×, uji *fault tolerance* (`checkpoint`), dan *benchmark* adil CSV vs Parquet vs Parquet Partisi.
- **Out-of-Scope:**
  - Integrasi langsung ke sistem kontrol lalu lintas udara riil (AirNav/ATC *safety-critical*), karena AegisFlight adalah sistem analitik dan *decision support* akademik berbasis data publik.
  - Autentikasi multi-tenant produksi (sistem berjalan di lingkungan lokal/Docker demo).

---

## 2. Wilayah Ruang Udara & Koordinat 5 Bandara Hub

### 2.1 Bounding Box OpenSky Network
| Parameter | Nilai | Keterangan |
| :--- | :--- | :--- |
| `lamin` | `-11.0` | Batas selatan (Samudra Hindia / selatan Nusa Tenggara) |
| `lomin` | `95.0` | Batas barat (ujung utara Sumatra / Aceh) |
| `lamax` | `8.0` | Batas utara (Semenanjung Malaya / Laut Natuna Utara) |
| `lomax` | `141.0` | Batas timur (Papua / perbatasan timur Indonesia) |

### 2.2 Master Metadata 5 Bandara Hub (`config/hubs.json`)
Setiap hub memiliki radius *geofence approach zone* sebesar **`80.0 km`** (dan *inner terminal zone* `30.0 km`).

| Hub IATA | ICAO | Nama Bandara | Negara | Latitude | Longitude | Approach Radius |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: |
| **CGK** | `WIII` | Soekarno-Hatta International Airport | Indonesia | `-6.125556` | `106.655833` | `80.0 km` |
| **SIN** | `WSSS` | Singapore Changi Airport | Singapura | `1.350189` | `103.994433` | `80.0 km` |
| **KUL** | `WMKK` | Kuala Lumpur International Airport | Malaysia | `2.745578` | `101.709917` | `80.0 km` |
| **DPS** | `WADD` | I Gusti Ngurah Rai International Airport | Indonesia | `-8.748169` | `115.167172` | `80.0 km` |
| **SUB** | `WARR` | Juanda International Airport | Indonesia | `-7.379831` | `112.786858` | `80.0 km` |

---

## 3. Pengguna Sasaran, Persona & User Stories

| Persona | Peran | User Story Utama |
| :--- | :--- | :--- |
| **Airspace Operations Analyst** | Memantau trafik & anomali koridor SEA | *"Sebagai analis ruang udara, saya ingin melihat posisi 3D pesawat live beserta alert holding pattern dalam ≤ 15 detik, dan mengklik satu `icao24` untuk melihat riwayat trajektorinya dari HBase."* |
| **Airport Slot & Runway Planner** | Mengatur prioritas slot & kesiapan gate | *"Sebagai perencana slot bandara, saya ingin melihat Congestion Score (0–100) per hub beserta alasan cuaca/kepadatan dan rekomendasi aksi (Normal / Hold Advisory / Critical Slot Priority)."* |
| **Aviation Data Engineer** | Menjaga reliabilitas pipeline Big Data | *"Sebagai data engineer, saya ingin memantau consumer lag Kafka, rasio event korup yang masuk DLQ, checkpoint recovery Spark, dan efisiensi partisi Parquet."* |

---

## 4. Sumber Data Riil & Justifikasi 4V Big Data

### 4.1 Sumber Data Publik (100% Legal & Gratis)
1. **OpenSky Network Live ADS-B API**
   - URL: `https://opensky-network.org/api/states/all?lamin=-11.0&lomin=95.0&lamax=8.0&lomax=141.0`
   - Mode: Anonim (gratis, interval aman 10–15 dtk) atau OAuth2/Basic (opsional via `.env`, tanpa hardcode).
   - Fallback Resilience: Apabila API *rate-limited* (`HTTP 429`) atau *offline* saat demo, *collector* otomatis beralih mulus ke **Recorded Replay Mode** memakai rekaman data OpenSky asli yang sudah disimpan sebelumnya di `data/replay_seed/` sehingga demo tidak pernah gagal.
2. **Open-Meteo Weather Forecast API**
   - URL: `https://api.open-meteo.com/v1/forecast?latitude={lat}&longitude={lon}&current=wind_speed_10m,wind_gusts_10m,precipitation,visibility,weather_code&timezone=UTC`
   - Gratis tanpa *API key*; ditarik berkala tiap **5 menit** (300 detik) untuk kelima hub.
3. **Historical & Replay Dataset**
   - Rekaman telemetri ADS-B asli selama beberapa jam (minimal 100.000–500.000 baris bersih) yang dikonversi ke CSV, Parquet standar, dan Parquet berpartisi untuk: (a) pelatihan model MLlib, (b) benchmark storage, dan (c) *replay stress-test* 1× (100 ev/dtk) & 10× (1.000 ev/dtk).

### 4.2 Justifikasi 4V Big Data Terukur
| Dimensi | Bukti Kuantitatif | Implikasi Arsitektur |
| :--- | :--- | :--- |
| **Volume** | 600–1.500 pesawat aktif SEA × 8.640 siklus/hari = **5–13 juta baris/hari** (~0,6–1,5 GB JSON/hari; >30 GB/bln SEA; >110 juta baris/hari skala global). | Wajib menggunakan format kolumnar terkompresi & terpartisi (**Parquet + Snappy** di HDFS `tgl/region`). |
| **Velocity** | Kecepatan pesawat 750–900 km/jam (≈2,5 km per 10 dtk). Deteksi *holding pattern* & *rapid descent* wajib berjalan *near real-time*. | Membutuhkan *message broker* (**Kafka KRaft**) + *stream processor* (**Spark Structured Streaming**, micro-batch 10 dtk). |
| **Variety** | 4 bentuk data berbeda: (1) Array vektor ADS-B 17 kolom, (2) JSON bersarang cuaca Open-Meteo, (3) Poligon/radius GeoJSON 5 hub, (4) Parquet historis kolumnar. | Menerapkan *schema-on-read* di Spark dan *polyglot storage* (Parquet + HBase). |
| **Veracity** | Receiver ADS-B komunitas sering menghasilkan `latitude`/`longitude`/`altitude` bernilai `null`, *transponder dropout*, lonjakan GPS, dan *timestamp* *out-of-order*. | Validasi skema ketat, routing ke **Kafka DLQ (`flight-dlq`)**, deduplikasi, dan `withWatermark("event_time", "2 minutes")`. |

### 4.3 Mengapa RDBMS Tradisional (MySQL/PostgreSQL) Tidak Efisien
1. **Write Contention & Lock:** Penulisan ribuan baris posisi per detik sembari melayani kueri agregasi dashboard memicu *B-Tree index lock* dan degradasi latensi.
2. **Skema Relasional Kaku:** Menyimpan payload JSON cuaca bersarang dan vektor ADS-B yang sering *sparse/null* memaksa banyak normalisasi dan `JOIN` mahal.
3. **Full Table Scan Lambat:** Agregasi historis puluhan juta baris di satu node RDBMS memicu *disk I/O bottleneck*.
4. **Batas Scale-Up Vertikal:** Ekspansi 10×–100× pada satu server RDBMS mahal secara eksponensial dan menciptakan *single point of failure*.

---

## 5. Arsitektur 5 Layer (Lambda Geospasial)

```mermaid
flowchart TB
    subgraph L0["0. Sumber Data Publik"]
        S1["OpenSky Network REST API (Live ADS-B)"]
        S2["Open-Meteo Weather API (5 Hub JSON)"]
        S3["Historical / Replay ADS-B Seed"]
    end

    subgraph L1["1. Layer Ingestion (Apache Kafka 4.x KRaft)"]
        P1["opensky_producer.py (10s poll + Replay 1x/10x)"]
        P2["weather_producer.py (5m poll)"]
        K1["Topic: flight-telemetry (6 Partisi, Key: icao24, Retention 7d)"]
        K2["Topic: airport-weather (1 Partisi, Key: hub_code)"]
        K3["Topic: flight-dlq (Invalid / Null Coords)"]
    end

    subgraph L2["2. Layer Processing (Apache Spark 4.x)"]
        SP1["Speed Layer: Spark Structured Streaming (Micro-batch 10s, Watermark 2m, Checkpoint)"]
        SP2["Batch Layer: Spark SQL (Aggregations) + Spark MLlib (RF/GBT Risk Model)"]
        PR["Prescriptive Engine (Congestion Score 0-100 + Slot Rules)"]
    end

    subgraph L3["3. Layer Polyglot Storage"]
        PQ["HDFS / Parquet Lake (/silver/telemetry/tgl=.../region=...)"]
        HB["Apache HBase (Table: aircraft_telemetry, RowKey Anti-Hotspot)"]
    end

    subgraph L4["4. Layer Serving (0 Raw Scan)"]
        GD["Gold Serving Store (hub_kpi_live.parquet, anomalies_live.parquet, prescriptive_advice.json)"]
        SV["serving_repo.py (Unified Reader: HBase Point-Get + Gold Cache)"]
    end

    subgraph L5["5. Layer Visualisasi"]
        UI["Streamlit + PyDeck 3D Radar Console (p95 <= 2s)"]
    end

    S1 --> P1
    S3 --> P1
    S2 --> P2
    P1 --> K1
    P2 --> K2
    K1 --> SP1
    K2 --> SP1
    SP1 -->|"Corrupt/Null"| K3
    SP1 -->|"Append Partitioned"| PQ
    SP1 -->|"Upsert Live State"| HB
    SP1 -->|"Live Window KPI"| GD
    PQ --> SP2
    SP2 --> PR
    PR --> GD
    HB --> SV
    GD --> SV
    SV --> UI
```

---

## 6. Spesifikasi Kebutuhan Fungsional (`FR-01` s.d. `FR-12`)

| ID | Nama Fitur | Spesifikasi Detail | Kriteria Penerimaan (*Acceptance Criteria*) |
| :--- | :--- | :--- | :--- |
| **FR-01** | **Live ADS-B Collector** | Menarik data OpenSky bounding box SEA tiap 10 dtk, memetakan 17 field ke JSON terstruktur, mengirim ke `flight-telemetry` dengan key `icao24`. | ≥ 95% siklus polling sukses menerbitkan event ke Kafka; otomatis *fallback* ke *replay* bila API terkena rate-limit. |
| **FR-02** | **Replay Stress Generator** | Skrip CLI untuk mengirim ulang log ADS-B historis ke Kafka pada kecepatan terukur `1x` (100 ev/dtk) dan `10x` (1.000 ev/dtk). | Mampu mempertahankan target *rate* ±5% selama minimal 3 menit pengujian. |
| **FR-03** | **Weather Collector** | Menarik cuaca Open-Meteo untuk 5 hub (`CGK`, `SIN`, `KUL`, `DPS`, `SUB`) tiap 5 menit dan menerbitkan ke `airport-weather`. | Seluruh 5 hub selalu memiliki record cuaca valid terbaru di Kafka & cache serving. |
| **FR-04** | **Schema Validation & DLQ** | Memvalidasi setiap pesan masuk: `icao24` tidak kosong, `-90 ≤ lat ≤ 90`, `-180 ≤ lon ≤ 180`, `event_time` valid. Pesan gagal diarahkan ke `flight-dlq` lengkap dengan `error_reason`. | 0 *job crash* saat disuntikkan 5% pesan rusak buatan; seluruh pesan rusak tercatat di `flight-dlq`. |
| **FR-05** | **Haversine Geofencing** | Menghitung jarak Haversine pesawat ke 5 hub menggunakan *Broadcast Join* terhadap `hubs.json`, menetapkan `nearest_hub`, `distance_km`, dan `in_approach_zone` (`distance_km <= 80.0`). | Akurasi jarak ±0,5 km dibanding perhitungan geodetik referensi; *region* terisi hub terdekat atau `ENROUTE`. |
| **FR-06** | **Holding & Anomaly Engine** | Mendeteksi: (a) **Holding Pattern**: akumulasi `|Δtrue_track|` ≥ 360° dalam *sliding window* 10 menit pada `in_approach_zone = true` & `on_ground = false`; (b) **Rapid Descent**: `vertical_rate_ms < -15.0`; (c) **Emergency Squawk**: `squawk IN ('7500','7600','7700')`. | Teruji lulus pada unit test sintetis untuk ketiga jenis anomali dengan 0 *false negative*. |
| **FR-07** | **Partitioned Parquet Sink** | Menulis data telemetri bersih ke `/silver/telemetry/tgl=YYYY-MM-DD/region=<HUB|ENROUTE>/` dengan kompresi Snappy dan `withWatermark("event_time", "2 minutes")` + `checkpointLocation`. | Struktur folder partisi terbentuk otomatis dan dapat dibaca Spark SQL dengan *partition pruning*. |
| **FR-08** | **HBase Anti-Hotspot Store** | Menulis posisi & status terbaru per pesawat ke tabel HBase `aircraft_telemetry` dengan Row Key `<sha1_2(icao24)>#<icao24>#<MAX_LONG - epoch_ms>`. | Pencarian 1 `icao24` mengembalikan 10–50 riwayat posisi terbaru terurut dari yang paling baru dalam < 50 ms. |
| **FR-09** | **Batch Analytics (Spark SQL)** | Menghitung tren kepadatan per jam/hub, durasi rata-rata *holding*, dan korelasi *holding* vs curah hujan/angin/visibilitas. | Menghasilkan tabel Gold `hourly_hub_stats.parquet` dan `weather_holding_corr.parquet`. |
| **FR-10** | **MLlib Predictive Risk Model** | Melatih *Spark MLlib Pipeline* (`VectorAssembler` + `RandomForestClassifier` / `GBTClassifier`) untuk memprediksi probabilitas kongesti (`congestion_risk_prob` 0.0–1.0) dalam 30–60 menit ke depan. | Model tersimpan di `models/congestion_rf_v1/` dengan metrik F1-Score & PR-AUC lebih baik dari *baseline* naif. |
| **FR-11** | **Prescriptive Congestion Advisor** | Menghitung **Congestion Score (0–100)** per hub dan mengeluarkan status (`NORMAL` / `HOLD ADVISORY` / `CRITICAL`) beserta daftar rekomendasi aksi prioritas *runway*. | Output `prescriptive_advice.json` selalu memuat skor 0–100, komponen penyebab, dan minimal 1 rekomendasi aksi konkret per hub. |
| **FR-12** | **Interactive 3D Radar Dashboard** | Aplikasi `Streamlit + PyDeck` menampilkan: (1) Peta Radar 3D SEA (layer pesawat, arc, ring geofence 80 km), (2) Filter 5 Hub & Pencarian `icao24` (HBase), (3) *Live Anomaly Feed*, (4) Panel Preskriptif & Grafik Tren, (5) Tab Pipeline Health & Benchmark. | Seluruh widget berjalan tanpa error, waktu muat halaman `p95 ≤ 2 detik`, 0 pembacaan raw file. |

---

## 7. Spesifikasi Kebutuhan Non-Fungsional (`NFR-01` s.d. `NFR-08`)

| ID | Kategori | Target Terukur | Metode Verifikasi |
| :--- | :--- | :--- | :--- |
| **NFR-01** | **Streaming Latency** | *End-to-end micro-batch latency* ≤ **15 detik** (dari `ingest_ts` Kafka hingga tertulis di Gold/HBase). | Pengukuran selisih timestamp pada 20 micro-batch berturut-turut di Spark UI. |
| **NFR-02** | **Throughput & Scalability** | Stabil pada beban **1× (100 ev/dtk)** dan **10× (1.000 ev/dtk)** dengan *Kafka consumer lag* tidak tumbuh tak terbatas. | Log `kafka-consumer-groups --describe` selama 3 menit *replay* 10×. |
| **NFR-03** | **Fault Tolerance** | Pemulihan *job* Spark Streaming setelah *forced kill* melalui `checkpointLocation` dengan **0 data hilang & 0 duplikasi agregat**. | Simulasi `docker restart spark-streaming` di tengah *replay* 10.000 event, bandingkan total akhir. |
| **NFR-04** | **Storage Optimization** | Kueri analitik pada **Parquet Partisi ≥ 3× lebih cepat** dibanding CSV mentah (median dari 3 eksekusi per kueri). | Skrip `benchmarks/bench_storage.py` mencatat tabel median waktu & ukuran disk (MB). |
| **NFR-05** | **Serving Isolation** | Waktu muat dashboard **p95 ≤ 2,0 detik**; **0** pembacaan langsung ke file mentah/Bronze. | Logging durasi muat Streamlit + inspeksi kode `dashboard/` dan `serving/`. |
| **NFR-06** | **Reproducibility** | Seluruh infrastruktur dapat dijalankan dengan satu perintah `docker compose up -d` + panduan `README.md`. | Uji *fresh boot* dari nol di mesin bersih. |
| **NFR-07** | **Security & Clean Code** | **0** kredensial/API key *hardcoded* di git; konfigurasi sensitif hanya via `.env` (`.gitignore`); *structured logging*. | Audit `git log` dan grep pola rahasia sebelum submit. |
| **NFR-08** | **Resource Budget (Laptop)** | Seluruh stack Docker berjalan lancar pada mesin pengembangan **16 GB RAM** (alokasi container terukur ≤ 10 GB total). | Pantau `docker stats` saat pipeline aktif penuh. |

---

## 8. Kontrak Data & Skema Lengkap (*Data Contracts*)

### 8.1 Kafka Topic 1: `flight-telemetry` (6 Partisi, Key: `icao24`, Retention: 7 Hari)
```json
{
  "icao24": "8a01b2",
  "callsign": "GIA402",
  "origin_country": "Indonesia",
  "event_time": "2026-11-29T07:15:10Z",
  "ingest_ts": 1795936510420,
  "latitude": -6.1256,
  "longitude": 106.6558,
  "baro_altitude_m": 2450.0,
  "geo_altitude_m": 2510.0,
  "on_ground": false,
  "velocity_ms": 142.5,
  "true_track_deg": 248.0,
  "vertical_rate_ms": -6.4,
  "squawk": "2145",
  "source_mode": "live"
}
```

### 8.2 Kafka Topic 2: `airport-weather` (1 Partisi, Key: `hub_code`, Retention: 7 Hari)
```json
{
  "hub_code": "CGK",
  "event_time": "2026-11-29T07:15:00Z",
  "wind_speed_kmh": 28.4,
  "wind_gusts_kmh": 42.1,
  "precipitation_mm": 6.8,
  "visibility_m": 3200.0,
  "weather_code": 95,
  "weather_severity_idx": 0.72
}
```

### 8.3 Kafka Topic 3: `flight-dlq` (1 Partisi, Retention: 14 Hari)
```json
{
  "raw_payload": "{...}",
  "error_reason": "NULL_COORDINATES",
  "failed_at": "2026-11-29T07:15:11Z",
  "pipeline_stage": "spark_schema_validator"
}
```

### 8.4 Silver Layer Parquet Schema (`/silver/telemetry/tgl=YYYY-MM-DD/region=<HUB|ENROUTE>/`)
| Kolom | Tipe Spark | Keterangan |
| :--- | :--- | :--- |
| `icao24` | `STRING` | ID unik transponder hex 24-bit |
| `callsign` | `STRING` | Kode penerbangan dibersihkan (`trim`, default `"UNKNOWN"`) |
| `origin_country` | `STRING` | Negara registrasi pesawat |
| `event_time` | `TIMESTAMP` | Waktu posisi UTC (basis `withWatermark`) |
| `latitude`, `longitude` | `DOUBLE` | Koordinat tervalidasi |
| `baro_altitude_m` | `DOUBLE` | Ketinggian barometrik (meter) |
| `velocity_ms` | `DOUBLE` | Kecepatan darat (m/s) |
| `true_track_deg` | `DOUBLE` | Arah gerak 0–360° |
| `vertical_rate_ms` | `DOUBLE` | Laju naik/turun (m/s) |
| `squawk` | `STRING` | Kode transponder 4 digit |
| `on_ground` | `BOOLEAN` | Status di darat / terbang |
| `nearest_hub` | `STRING` | `CGK`, `SIN`, `KUL`, `DPS`, `SUB` |
| `distance_km` | `DOUBLE` | Jarak Haversine ke `nearest_hub` |
| `in_approach_zone` | `BOOLEAN` | `distance_km <= 80.0` |
| `is_holding` | `BOOLEAN` | Hasil deteksi `cumulative_heading_change >= 360°` (window 10 mnt) |
| `is_rapid_descent` | `BOOLEAN` | `vertical_rate_ms < -15.0` |
| `is_emergency_squawk` | `BOOLEAN` | `squawk IN ('7500','7600','7700')` |
| `tgl` *(partisi)* | `STRING` | Format `YYYY-MM-DD` |
| `region` *(partisi)* | `STRING` | `CGK` / `SIN` / `KUL` / `DPS` / `SUB` / `ENROUTE` |

### 8.5 Apache HBase Table Spec (`aircraft_telemetry`)
- **Row Key Anti-Hotspot:** `<sha1_2(icao24)>#<icao24>#<9999999999999 - epoch_ms>`
  - Contoh: `a4#8a01b2#8204063489580`
  - **Alasan:** `sha1_2` menyebar penulisan merata ke 256 bucket *prefix* (nol *RegionServer hotspot*); *reverse timestamp* membuat baris terbaru selalu berada di posisi paling atas untuk *narrow scan* (`limit=20`).
- **Column Families (maksimal 2 CF sesuai praktik terbaik HBase):**
  - `pos`: `lat`, `lon`, `alt`, `vel`, `trk`, `vrate`, `hub`, `dist_km`, `ts`
  - `status`: `callsign`, `squawk`, `on_ground`, `holding`, `rapid_desc`, `emg_sqk`

### 8.6 Gold Serving Contracts (`data/gold/`)
1. `hub_kpi_live.parquet`: `hub_code`, `window_end`, `active_aircraft_80km`, `holding_count`, `rapid_descent_count`, `avg_altitude_m`, `avg_velocity_ms`, `wind_speed_kmh`, `precipitation_mm`, `visibility_m`.
2. `anomalies_live.parquet`: `icao24`, `callsign`, `nearest_hub`, `anomaly_type`, `severity`, `detected_at`, `holding_duration_min`, `latitude`, `longitude`, `baro_altitude_m`.
3. `prescriptive_advice.json`:
```json
{
  "generated_at": "2026-11-29T07:20:00Z",
  "hubs": [
    {
      "hub_code": "CGK",
      "congestion_score": 64,
      "tier": "HOLD_ADVISORY",
      "ml_risk_prob_60m": 0.68,
      "active_aircraft_80km": 22,
      "holding_count": 4,
      "weather_severity_idx": 0.55,
      "recommended_actions": [
        "Aktifkan arrival metering jarak jauh (radius >120 km) untuk kedatangan CGK.",
        "Siapkan runway cadangan dan koordinasikan kesiapan gate terminal 3.",
        "Pantau pesawat holding GIA402 (durasi 11 menit) untuk eskalasi prioritas."
      ]
    }
  ]
}
```

---

## 9. Spesifikasi Algoritma Inti (Geofencing, Anomali, MLlib & Preskriptif)

### 9.1 Rumus Haversine
$$d = 2R \cdot \arcsin\left(\sqrt{\sin^2\left(\frac{\Delta\phi}{2}\right) + \cos\phi_1 \cos\phi_2 \sin^2\left(\frac{\Delta\lambda}{2}\right)}\right), \quad R = 6371\text{ km}$$

### 9.2 Algoritma Deteksi Holding Pattern
Untuk setiap pesawat (`icao24`) pada `in_approach_zone = true` dan `on_ground = false` dalam *sliding window* **10 menit** (geser tiap 1 menit):
1. Hitung selisih sudut terpendek antar dua titik berurutan:
   $$\Delta\theta_t = \left| \left( (\theta_t - \theta_{t-1} + 180) \bmod 360 \right) - 180 \right|$$
2. Akumulasikan total belokan: $\Theta_{\text{cum}} = \sum \Delta\theta_t$.
3. Pesawat ditandai `is_holding = true` apabila $\Theta_{\text{cum}} \ge 360^\circ$ dan `baro_altitude_m < 6500.0`.

### 9.3 Rumus Indeks Cuaca Buruk (`weather_severity_idx` ∈ `[0, 1]`)
$$\text{weather\_severity\_idx} = \min\left(1.0,\; 0.40 \cdot \min\left(\frac{\text{precip\_mm}}{15}, 1\right) + 0.35 \cdot \min\left(\frac{\text{wind\_gusts\_kmh}}{55}, 1\right) + 0.25 \cdot \max\left(0, 1 - \frac{\text{visibility\_m}}{10000}\right)\right)$$

### 9.4 Rumus Congestion Score (0–100) & Aturan Preskriptif
$$\text{Congestion Score} = \text{round}\Big(100 \times \big(0.30 \cdot T_{\text{norm}} + 0.30 \cdot H_{\text{norm}} + 0.20 \cdot W_{\text{idx}} + 0.20 \cdot P_{\text{ML}}\big)\Big)$$
Di mana:
- $T_{\text{norm}} = \min(\text{active\_aircraft\_80km} / 35,\; 1.0)$ (rasio kepadatan zona pendekatan),
- $H_{\text{norm}} = \min(\text{holding\_count} / 8,\; 1.0)$ (rasio intensitas antrean *holding*),
- $W_{\text{idx}} = \text{weather\_severity\_idx} \in [0, 1]$,
- $P_{\text{ML}} \in [0, 1]$ adalah probabilitas kongesti 30–60 menit ke depan dari model Spark MLlib.

| Rentang Skor | Status Tier | Kebijakan Aksi Preskriptif Otomatis |
| :--- | :--- | :--- |
| **`0 – 39`** | `NORMAL` | Operasi pendaratan standar (FCFS); tidak diperlukan pembatasan slot. |
| **`40 – 69`** | `HOLD_ADVISORY` | Aktifkan *arrival metering* jarak jauh, siapkan *runway* cadangan, dan kirim peringatan dini ke *gate planner*. |
| **`70 – 100`** | `CRITICAL` | Prioritaskan pendaratan pesawat yang telah *holding* > 15 menit, tunda *departure release* rute pendek, dan siapkan opsi diversi hub terdekat. |

---

## 10. Spesifikasi Infrastruktur Docker Compose & Anggaran Resource

| Service Container | Image / Base | Port Utama | Batas RAM | Peran |
| :--- | :--- | :--- | :--- | :--- |
| `kafka` | `apache/kafka:4.0.0` (KRaft) | `9092`, `9094` | `1.5 GB` | Message broker 3 topik tanpa ZooKeeper |
| `kafka-ui` *(opsional)* | `provectuslabs/kafka-ui` | `8080` | `512 MB` | Inspeksi visual topik, partisi & consumer lag |
| `spark-master` | `apache/spark:3.5 / 4.0` | `7077`, `8081` | `1.5 GB` | Koordinator Spark Streaming, SQL & MLlib |
| `spark-worker` | `apache/spark:3.5 / 4.0` | `8082` | `2.5 GB` | Eksekutor paralel micro-batch & batch |
| `hbase` | `harisekhon/hbase` / standalone | `16010`, `9090` | `1.5 GB` | Wide-column store lookup `icao24` (Thrift `9090`) |
| `dashboard` | Python 3.12 (`Streamlit + PyDeck`) | `8501` | `1.0 GB` | Antarmuka Radar 3D & Panel Preskriptif |
| **Total Estimasi** | — | — | **~8.5 GB** | Aman dijalankan di laptop 16 GB RAM |

---

## 11. Protokol Pengujian & Benchmark Adil (Bukti Laporan Final UAS)

1. **Benchmark 1 — Storage Format (`benchmarks/bench_storage.py`):**
   - Dataset identik (≥ 200.000 baris) disimpan dalam 3 format: `CSV`, `Parquet (Unpartitioned)`, dan `Parquet (Partitioned by tgl/region + Snappy)`.
   - Jalankan 3 kueri representatif (Q1: agregasi kepadatan per hub, Q2: join telemetri × cuaca per tanggal, Q3: filter 1 hub + 1 tanggal).
   - Tiap kueri dijalankan **3 kali**, dicatat **nilai median** (detik) dan ukuran file (MB). Target: Parquet Partisi ≥ **3× lebih cepat** dari CSV.
2. **Benchmark 2 — Streaming Throughput 1× vs 10× (`benchmarks/bench_streaming.py`):**
   - Uji beban `1x` (100 ev/dtk) vs `10x` (1.000 ev/dtk) selama 3 menit; catat rata-rata durasi *micro-batch* Spark dan puncak *consumer lag* Kafka.
3. **Benchmark 3 — Fault Tolerance & Recovery (`benchmarks/test_fault_tolerance.py`):**
   - Hentikan kontainer Spark di tengah *replay* 10.000 event, nyalakan kembali dari `checkpointLocation`, buktikan total baris akhir tepat 10.000 tanpa duplikasi.
4. **Benchmark 4 — HBase Lookup Latency (`benchmarks/bench_hbase.py`):**
   - Jalankan 100 *point/narrow scan* acak per `icao24`, catat latensi median & `p95` (ms).

---

## 12. Manajemen Risiko & Mitigasi

| Risiko | Dampak | Mitigasi Teknis |
| :--- | :--- | :--- |
| OpenSky API *rate-limit* (`HTTP 429`) saat demo | Aliran live terhenti | Mekanisme *auto-fallback* ke rekaman data OpenSky asli (`replay_seed`) + *exponential backoff*. |
| RAM laptop penuh saat jalankan seluruh container | Container OOM-killed | Tetapkan `mem_limit` ketat di `docker-compose.yml` + jalankan Batch MLlib secara terjadwal/on-demand, bukan paralel dengan uji 10×. |
| Konflik kode Git antar 4 anggota | Integrasi terlambat | Kepemilikan folder terpisah penuh per anggota + kontrak skema JSON/Parquet baku (§8) + PR review harian. |
| HBase Thrift container lambat di Windows | Lookup UI tertunda | Gunakan *connection pooling* di `serving/hbase_client.py` + sediakan *mock/SQLite index mirror* dengan pola Row Key identik untuk *unit test* lokal. |

---

## 13. Definition of Done (DoD) — Final Project UAS (6 Desember 2026)

Proyek dinyatakan **SELESAI & SIAP KUMPUL** apabila seluruh butir berikut terverifikasi:
- [ ] `docker compose up -d` menyalakan seluruh layanan tanpa error.
- [ ] Pipeline live + replay 1×/10× berjalan end-to-end dari Kafka → Spark → Parquet & HBase → Gold → Dashboard 3D.
- [ ] Seluruh 4 protokol benchmark tereksekusi dengan log angka asli & grafik perbandingan.
- [ ] Laporan Final PDF (Bab 1–5) lengkap dengan arsitektur, screenshot bukti eksekusi, hasil benchmark, dan analisis.
- [ ] Presentasi Final PPTX + Video Demo Live YouTube (link aktif di slide terakhir PPT).
- [ ] Paket kode (`.zip`/`.rar`) + repository GitHub publik + Form Kontribusi Kelompok diunggah ke EMAS3 sebelum **6 Desember 2026 pukul 23.59 WIB**.
