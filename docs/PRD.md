# Product Requirements Document (PRD) — AegisFlight

**Nama Sistem:** AegisFlight — Real-Time Southeast Asia Airspace Telemetry, Anomaly Detection & Runway Congestion Advisor  
**Versi:** 1.0  
**Tanggal:** 29 November 2026  
**Tim Penyusun:** Kelompok 9 — Teknologi Big Data (`ENCE607044`), Teknik Komputer FTUI  
- Marshal Aufa Diliyana (`2406346913`)  
- Nicholas Edmund Tanaka (`2406352986`)  
- Tubagus Dafa Izza Fariz (`2406350122`)  
- David Alexander (`2406351592`)  

**Repository:** `https://github.com/mrshlaf/aegisflight`  
**Target Wilayah Ruang Udara:** Indonesia & Asia Tenggara (`lamin=-11.0, lomin=95.0, lamax=8.0, lomax=141.0`) dengan 5 bandara hub utama: **CGK (Soekarno-Hatta)**, **SIN (Changi)**, **KUL (Kuala Lumpur)**, **DPS (Ngurah Rai)**, dan **SUB (Juanda)**.

---

## 1. Ringkasan Eksekutif & Latar Belakang Masalah

Koridor udara Indonesia dan Asia Tenggara merupakan salah satu ruang udara tersibuk di dunia, dengan rute Jakarta–Singapura (`CGK–SIN`) dan Jakarta–Kuala Lumpur (`CGK–KUL`) secara konsisten masuk dalam jajaran rute internasional terpadat secara global. Saat terjadi cuaca buruk tropis (badai konvektif, angin silang tinggi, visibilitas rendah) atau kepadatan jadwal puncak (*peak arrival wave*), pesawat yang mendekati bandara sering kali harus memasuki pola tunggu melingkar (*holding pattern*).

Keterlambatan mendeteksi anomali kepadatan ruang udara menyebabkan:
1. **Pemborosan bahan bakar dan emisi** akibat pesawat berputar terlalu lama di sekitar terminal.
2. **Efek domino keterlambatan (*cascading delay*)** antar bandara hub regional (`CGK ↔ SIN ↔ KUL ↔ DPS ↔ SUB`).
3. **Keterbatasan alat pemantauan tradisional** yang hanya menampilkan titik posisi statis tanpa menggabungkan data cuaca real-time, histori penerbangan, maupun rekomendasi tindakan prioritas slot.

**AegisFlight** menyelesaikan masalah ini dengan membangun platform **Big Data 5-Layer (Arsitektur Lambda Geospasial)** yang menelan telemetri ADS-B pesawat secara langsung (*live*), menggabungkannya dengan data cuaca bandara, mendeteksi anomali penerbangan (*holding pattern*, penurunan ketinggian mendadak, *squawk* darurat), dan menghasilkan **rekomendasi preskriptif prioritas slot runway/gate** melalui dashboard radar 3D interaktif.

---

## 2. Pengguna Sasaran & Persona

| Persona | Peran | Kebutuhan Utama |
| :--- | :--- | :--- |
| **Airspace Operations Analyst** | Memantau kepadatan koridor & anomali lalu lintas udara regional | Melihat sebaran pesawat live 3D, mendeteksi *holding pattern* dalam hitungan detik, dan menelusuri riwayat trajektori per `icao24`. |
| **Airport Slot & Runway Planner** | Mengatur prioritas pendaratan & kesiapan gate saat cuaca buruk | Mendapatkan skor risiko kongesti per bandara (`CGK`, `SIN`, `KUL`, `DPS`, `SUB`) serta rekomendasi aksi prioritas (*Normal / Hold Advisory / Slot Priority*). |
| **Aviation Data Engineer** | Menjaga keandalan pipeline, kualitas data, dan skalabilitas sistem | Memantau *throughput* Kafka, *watermark/checkpoint* Spark, rasio pesan rusak di DLQ, serta efisiensi baca Parquet & HBase. |

---

## 3. Sumber Data Riil & Justifikasi 4V Big Data

### 3.1 Sumber Data Publik (100% Gratis & Legal)
1. **OpenSky Network REST API (`GET /api/states/all`)** — Telemetri ADS-B live (17 atribut per pesawat: `icao24`, `callsign`, `origin_country`, `time_position`, `last_contact`, `longitude`, `latitude`, `baro_altitude`, `on_ground`, `velocity`, `true_track`, `vertical_rate`, `geo_altitude`, `squawk`, dll.) difilter pada bounding box Asia Tenggara.
2. **Open-Meteo Weather API (`GET /v1/forecast`)** — Kondisi cuaca per jam & real-time di koordinat 5 bandara hub (`wind_speed_10m`, `wind_gusts_10m`, `precipitation`, `visibility`, `weather_code`).
3. **Dataset Historis Penerbangan & Replay Benchmark** — Kumpulan log telemetri ADS-B historis yang direkam/di-replay untuk pengujian skala batch (`1x`, `10x`, `100x`) dan pelatihan model prediktif.

### 3.2 Justifikasi 4V Terukur

| Dimensi | Bukti Terukur pada Kasus AegisFlight | Implikasi Desain Arsitektur |
| :--- | :--- | :--- |
| **Volume** | 1 kali polling global OpenSky memuat ~8.000–14.000 pesawat aktif; pada koridor Asia Tenggara (~600–1.500 pesawat aktif serentak) dengan interval 10 detik menghasilkan **5–13 juta baris state vector per hari** (~600 MB–1,5 GB JSON/hari; >30 GB/bulan), dan mencapai **>100 juta baris/hari** pada skala global penuh. | Penyimpanan historis harus kolumnar dan terpartisi (**Parquet** `tgl/region`) di atas **HDFS**, bukan tabel relasional tunggal. |
| **Velocity** | Posisi pesawat berubah setiap detik dengan kecepatan jelajah 750–900 km/jam; deteksi *holding pattern* dan anomali membutuhkan latensi pemrosesan detik–menit (*near real-time*). | Membutuhkan message broker (**Apache Kafka KRaft**) sebagai penyangga lonjakan dan **Spark Structured Streaming** (*micro-batch* 10 detik). |
| **Variety** | Tiga bentuk data berbeda: (1) array vektor telemetri ADS-B semi-terstruktur, (2) payload JSON bersarang cuaca bandara (Open-Meteo), dan (3) poligon/radius geospasial bandara (GeoJSON) + tabel Parquet historis. | Membutuhkan *schema-on-read* & transformasi terdistribusi di Spark serta *polyglot storage* (Parquet untuk analitik + HBase untuk lookup key cepat). |
| **Veracity** | Sinyal ADS-B dari receiver komunitas sering mengandung koordinat/ketinggian `null`, *transponder dropout*, `callsign` kosong, lonjakan GPS (*jitter*), dan timestamp tidak berurutan (*out-of-order*). | Wajib menerapkan validasi skema, **Dead-Letter Queue (DLQ)** untuk data korup, deduplikasi, dan `withWatermark("event_time", "2 minutes")`. |

### 3.3 Mengapa RDBMS Tradisional Tidak Efisien
- **Bottleneck Penulisan & Penguncian (*Write Contention*):** Menelan ratusan hingga ribuan pembaruan koordinat per detik sambil melayani kueri agregasi historis jutaan baris menyebabkan *lock contention* dan penurunan performa indeks B-Tree di RDBMS.
- **Skema Kaku untuk Multi-Format:** Menggabungkan JSON cuaca bersarang, metadata geofence, dan telemetri ADS-B dengan field yang sering `null` membutuhkan banyak normalisasi tabel dan `JOIN` mahal.
- **Skalabilitas Vertikal Terbatas (*Scale-Up*):** Menangani lonjakan skala 10×–100× (mis. ekspansi dari Asia Tenggara ke Asia-Pasifik/Global) pada satu server RDBMS membutuhkan biaya perangkat keras eksponensial dan menciptakan *single point of failure*.

---

## 4. Arsitektur Sistem 5 Layer (Lambda Geospasial)

```mermaid
flowchart LR
    S1["OpenSky Live ADS-B API"] --> I1["Python Async Collector"]
    S2["Open-Meteo Weather API"] --> I1
    S3["Replay / Historical ADS-B"] --> I1
    I1 -->|"Key: icao24 (6 Partisi)"| K1["Apache Kafka KRaft: flight-telemetry"]
    I1 -->|"Weather JSON"| K2["Apache Kafka KRaft: airport-weather"]
    K1 --> SP1["Spark Structured Streaming (Speed Layer)"]
    K2 --> SP1
    SP1 -->|"Invalid / Null Coords"| DLQ["Kafka Topic: flight-dlq"]
    SP1 -->|"State & Anomali Live"| HB["Apache HBase (icao24#reverse_ts)"]
    SP1 -->|"Append + Watermark 2m"| PQ["HDFS / Parquet Lake (Partisi: tgl/region)"]
    PQ --> SP2["Spark SQL & MLlib (Batch Layer)"]
    SP2 --> GD["Gold Serving Tables (Parquet / SQLite)"]
    HB --> SV["Serving API / Repository"]
    GD --> SV
    SV --> V["Dashboard Radar 3D (Streamlit + PyDeck)"]
```

### Matriks Pemilihan Teknologi & Alternatif yang Ditolak

| Layer | Teknologi Dipilih | Alternatif Ditolak | Alasan Teknis Pemilihan |
| :--- | :--- | :--- | :--- |
| **1. Ingestion** | **Apache Kafka 4.x (KRaft)** + Python Async Collector | Upload CSV berkala / RabbitMQ | Mendukung *replay* via retention, partisi paralel per `icao24`, tanpa ZooKeeper (KRaft), dan tahan lonjakan saat uji beban 10×. |
| **2. Storage** | **Parquet (di HDFS)** + **Apache HBase** | MySQL / PostgreSQL tunggal | *Polyglot persistence*: Parquet optimal untuk scan agregasi jutaan baris kolumnar; HBase optimal untuk *point lookup* & *range scan* trajektori per `icao24` dalam milidetik. |
| **3. Processing** | **Spark Structured Streaming** + **Spark SQL / MLlib** | Hadoop MapReduce / Apache Pig | Satu engine terpadu (*unified*) untuk streaming, SQL batch, dan MLlib in-memory dengan Catalyst Optimizer; jauh lebih cepat dari MapReduce disk-based. |
| **4. Serving** | **HBase + Gold Parquet/SQLite Snapshot** | Query dashboard langsung ke raw data | Memisahkan komputasi berat di layer processing agar dashboard membaca tabel ringkasan ringan dengan latensi <2 detik. |
| **5. Visualisasi** | **Streamlit + PyDeck (3D Geospatial)** | Matplotlib statis / Superset penuh | Ringan dijalankan via Docker/lokal, mendukung peta radar 3D interaktif, filter real-time, dan panel aksi preskriptif. |

---

## 5. Kebutuhan Fungsional (`FR`)

| ID | Kebutuhan Fungsional | Kriteria Penerimaan (*Acceptance Criteria*) |
| :--- | :--- | :--- |
| **FR-01** | **Live ADS-B Ingestion** | Collector menarik data OpenSky wilayah Asia Tenggara tiap 10–15 detik dan menerbitkannya ke Kafka topic `flight-telemetry` dalam format JSON tervalidasi. |
| **FR-02** | **Weather Enrichment Ingestion** | Collector menarik cuaca terbaru 5 bandara hub (`CGK`, `SIN`, `KUL`, `DPS`, `SUB`) dari Open-Meteo dan menerbitkannya ke `airport-weather`. |
| **FR-03** | **Schema Validation & DLQ Routing** | Event tanpa `icao24`, `latitude`, atau `longitude` valid dialihkan otomatis ke `flight-dlq` tanpa menghentikan streaming job. |
| **FR-04** | **Geofencing & Hub Assignment** | Spark Streaming menghitung jarak Haversine setiap pesawat terhadap 5 bandara hub dan menandai pesawat dalam radius pendekatan (*approach zone* ≤ 80 km). |
| **FR-05** | **Anomaly & Holding-Pattern Detection** | Mendeteksi pesawat yang berputar (*cumulative heading change* ≥ 360° dalam window 10 menit di dekat bandara), *rapid descent* (`vertical_rate < -15 m/s`), atau `squawk` darurat (`7500/7600/7700`). |
| **FR-06** | **Partitioned Parquet Storage** | Seluruh telemetri bersih tersimpan otomatis ke Parquet berpartisi `tgl` dan `region` (hub terdekat / `ENROUTE`). |
| **FR-07** | **Fast Aircraft History Lookup (HBase)** | Pengguna dapat mencari satu `icao24` dan memperoleh riwayat posisi & status terbarunya melalui Row Key HBase anti-hotspot. |
| **FR-08** | **Batch Analytics & Predictive Risk** | Spark SQL menghitung tren kepadatan per jam/bandara; model MLlib (GBT/Random Forest) memprediksi skor risiko kongesti bandara. |
| **FR-09** | **Prescriptive Slot & Congestion Advisor** | Sistem menghasilkan rekomendasi aksi konkret per bandara (*Normal / Hold Advisory / Prioritas Slot Runway*) berdasarkan gabungan jumlah pesawat di *approach zone*, jumlah *holding pattern*, dan indeks cuaca buruk. |
| **FR-10** | **Interactive 3D Radar Dashboard** | Dashboard menampilkan peta 3D pesawat live, filter bandara hub, daftar anomali aktif, grafik tren kepadatan, dan panel rekomendasi preskriptif. |

---

## 6. Kebutuhan Non-Fungsional (`NFR`)

| ID | Kategori | Target Terukur | Metode Verifikasi |
| :--- | :--- | :--- | :--- |
| **NFR-01** | **Streaming Latency** | *End-to-end micro-batch latency* ≤ 15 detik dari Kafka ke tabel serving. | Catat selisih `ingest_ts` dan `processed_ts` di log Spark UI. |
| **NFR-02** | **Throughput & Scale** | Pipeline stabil pada beban **1×** (~100 event/dtk) dan uji skala **10×** (~1.000 event/dtk) tanpa lag consumer menumpuk. | Jalankan replay generator 10× dan ukur *consumer lag* Kafka. |
| **NFR-03** | **Fault Tolerance** | Job Spark Streaming dapat dihentikan paksa lalu dilanjutkan dari `checkpointLocation` tanpa duplikasi agregat. | Simulasi kill & restart container Spark, bandingkan total record. |
| **NFR-04** | **Query Optimization** | Pembacaan Parquet berpartisi minimal **3× lebih cepat** dibanding CSV/teks mentah pada query filter tanggal & bandara. | Benchmark median 3 kali eksekusi (Teks vs Parquet vs Parquet Partisi). |
| **NFR-05** | **Dashboard Responsiveness** | Waktu muat halaman & filter dashboard p95 ≤ 2 detik (0 pembacaan raw data). | Uji 20 permintaan filter dan cek log akses dashboard. |
| **NFR-06** | **Security & Hygiene** | 0 kredensial *hardcoded* di kode/repo; seluruh konfigurasi via `.env`. | Audit repositori sebelum commit/push. |
| **NFR-07** | **Reproducibility** | Seluruh stack dapat dijalankan di laptop tim melalui `docker compose up -d`. | Uji instalasi bersih di mesin anggota kelompok lain. |

---

## 7. Skema Data & Strategi Optimasi Penyimpanan

### 7.1 Skema Event Kafka (`flight-telemetry`)
- **Partisi:** 6 partisi, partition key = `icao24` (menjaga urutan trajektori per pesawat).
- **Retention:** 7 hari (memungkinkan *replay* penuh bila logika deteksi diperbarui).
```json
{
  "icao24": "8a01b2",
  "callsign": "GIA402",
  "origin_country": "Indonesia",
  "event_time": "2026-11-29T07:15:10Z",
  "longitude": 106.6558,
  "latitude": -6.1256,
  "baro_altitude_m": 2450.0,
  "velocity_ms": 142.5,
  "true_track_deg": 248.0,
  "vertical_rate_ms": -6.4,
  "on_ground": false,
  "squawk": "2145",
  "nearest_hub": "CGK"
}
```

### 7.2 Desain Skema HBase (Anti-Hotspot)
- **Nama Tabel:** `aircraft_telemetry`
- **Column Families:**
  - `pos` (`lat`, `lon`, `alt`, `vel`, `track`, `vrate`, `hub`)
  - `status` (`callsign`, `on_ground`, `squawk`, `holding_flag`, `anomaly_type`)
- **Row Key Design:** `<2-char-sha1(icao24)>#<icao24>#<MAX_LONG - epoch_ms>`
  - *Mengapa:* Prefix hash 2 karakter menyebar penulisan merata lintas RegionServer (mencegah hotspot), sedangkan timestamp terbalik membuat `scan` 10 posisi terakhir satu pesawat sangat cepat.

### 7.3 Partisi Parquet (Batch & Analytical Store)
- **Path:** `/data/aegisflight/silver/telemetry/tgl=YYYY-MM-DD/region=<HUB>/`
- **Optimasi:** Kompresi Snappy, *partition pruning* pada filter `WHERE tgl = '...' AND region = 'CGK'`, serta *Broadcast Join* untuk tabel dimensi 5 bandara hub.

---

## 8. Empat Tingkatan Analitik & Aturan Preskriptif

| Tingkat | Pertanyaan Bisnis | Implementasi di AegisFlight |
| :--- | :--- | :--- |
| **Deskriptif** | Berapa kepadatan pesawat aktif dan distribusi ketinggian di 5 hub SEA saat ini? | Agregasi window 1 menit Spark Streaming + ringkasan harian Spark SQL. |
| **Diagnostik** | Mengapa terjadi penumpukan pesawat di `CGK` pada jam tertentu? | Join data *holding pattern* dengan curah hujan, kecepatan angin, dan visibilitas dari Open-Meteo. |
| **Prediktif** | Bandara mana yang berisiko mengalami kongesti berat 30–60 menit ke depan? | Model **Random Forest / GBT** (Spark MLlib) dengan fitur jumlah pesawat di radius 80 km, laju kedatangan, dan cuaca. |
| **Preskriptif** | Tindakan operasional apa yang harus diambil pengatur slot/bandara? | **Congestion Score Engine (0–100):**<br>• `0–39 (NORMAL)`: Operasi standar.<br>• `40–69 (HOLD ADVISORY)`: Aktifkan *metering* kedatangan & siapkan runway cadangan.<br>• `70–100 (CRITICAL SLOT PRIORITY)`: Prioritaskan pendaratan pesawat dengan durasi *holding* >15 menit, tunda *departure release* rute pendek, dan siapkan alternatif diversi ke hub terdekat. |

---

## 9. Rencana Benchmark & Skenario Beban (1× / 10× / 100×)

1. **Benchmark Format & Partisi (Topic 10 Standard):** Bandingkan waktu median 3× percobaan untuk 3 query (agregasi hub/jam, join cuaca, filter partisi tanggal) pada format CSV vs Parquet vs Parquet Berpartisi.
2. **Uji Laju Streaming (Topic 11 Standard):** Replay producer pada `100 event/dtk` (1×) dan `1.000 event/dtk` (10×); verifikasi *consumer lag* Kafka dan durasi proses micro-batch Spark.
3. **Uji Pemulihan Kegagalan:** Hentikan paksa Spark Streaming job di tengah replay, nyalakan kembali, dan verifikasi kelanjutan dari `checkpointLocation`.
4. **Analisis Kapasitas 100×:** Dokumentasikan bottleneck pertama (CPU parsing/shuffle & kapasitas disk staging) serta strategi mitigasi horizontal (tambah broker Kafka, partisi, dan worker Spark).

---

## 10. Roadmap Pengerjaan & Pembagian Peran Kelompok 9

| Periode | Target Deliverable | Pembagian Tugas Utama |
| :--- | :--- | :--- |
| **29 Nov 2026 (Malam Ini)** | **Topic 14 — Progress Report:** PPT + Video YouTube presentasi topik & justifikasi 4V (`Due: 23.59 WIB`) | Seluruh tim (Marshal: arsitektur & repo/PRD; Nicholas, Tubagus, David: review konten, pembagian segmen rekaman video YouTube). |
| **30 Nov – 2 Des 2026** | **Core Pipeline:** `docker-compose.yml`, OpenSky & Open-Meteo Producer, Kafka KRaft, Spark Structured Streaming + DLQ + Parquet | Ingestion & Kafka + Streaming & Geofencing/Anomaly Logic. |
| **3 – 4 Des 2026** | **Storage, ML & Dashboard:** HBase schema & lookup, Spark SQL + MLlib risk score, Prescriptive Engine, Streamlit + PyDeck 3D Radar | Storage/HBase + ML/Prescriptive + Dashboard UI. |
| **5 Des 2026** | **Benchmark & Laporan PDF:** Uji 1×/10×, CSV vs Parquet, checkpoint recovery, screenshot bukti, susun Laporan PDF (Bab 1–5) & PPT Final | Seluruh tim (verifikasi end-to-end & penulisan laporan). |
| **6 Des 2026** | **Topic 15 — Final Project (UAS):** Upload `.zip`/`.rar` (Laporan PDF + PPT + link YouTube di slide terakhir) + Form Kontribusi (`Due: 23.59 WIB`) | Final check & submit EMAS3 sebelum 20.00 WIB (buffer aman). |
