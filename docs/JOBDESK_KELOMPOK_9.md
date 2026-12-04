# Jobdesk & Pembagian Tugas Lengkap — Kelompok 9 (AegisFlight)

**Proyek:** AegisFlight — *Real-Time Southeast Asia Airspace Telemetry, Anomaly Detection & Runway Congestion Advisor*  
**Mata Kuliah:** Teknologi Big Data (`ENCE607044`) — Teknik Komputer FTUI  
**Repository:** `https://github.com/mrshlaf/aegisflight`  
**Periode Sprint Implementasi:** Senin, 30 November 2026 – Minggu, 6 Desember 2026 (7 Hari)  
**Target Selesai Internal (Buffer Aman):** Minggu, 6 Desember 2026 pukul 20.00 WIB *(Deadline EMAS3: 23.59 WIB)*

---

## 1. Ringkasan Peran & Proporsi Kontribusi (Adil 25% × 4)

| No | Nama & NPM | Peran Utama (*Role*) | Area Kepemilikan (*Ownership*) | Branch Git | Bobot |
| :---: | :--- | :--- | :--- | :--- | :---: |
| **1** | **Marshal Aufa Diliyana** (`2406346913`) | **Project Lead, DevOps/Infra & Ingestion Engineer** | Docker Compose, Kafka KRaft (3 topik), OpenSky & Open-Meteo Producers, Replay Stress Generator (`1x`/`10x`), Integrasi Akhir & GitHub Maintainer | `feat/marshal-ingestion` | **25%** |
| **2** | **Nicholas Edmund Tanaka** (`2406352986`) | **Stream Processing & Polyglot Storage Engineer** | Spark Structured Streaming, Schema Validation + DLQ, Haversine Geofencing, Holding/Anomaly Engine, Watermark/Checkpoint, HDFS Parquet Partisi & HBase Anti-Hotspot | `feat/nicholas-spark-storage` | **25%** |
| **3** | **Tubagus Dafa Izza Fariz** (`2406350122`) | **Batch Analytics, MLlib, Prescriptive & Benchmark Lead** | Spark SQL Batch Analytics, Spark MLlib Predictive Model (RF/GBT), Prescriptive Congestion Engine (Score 0–100), Seluruh 4 Protokol Benchmark & Uji Fault Tolerance | `feat/tubagus-analytics-bench` | **25%** |
| **4** | **David Alexander** (`2406351592`) | **Serving Layer, 3D Dashboard UI, Report & Demo Lead** | Serving Repository (`serving_repo.py` + HBase lookup client), Dashboard 3D Streamlit + PyDeck, Penyusunan Laporan Final PDF (Bab 1–5), Final PPTX & Editing Video Demo YouTube | `feat/david-serving-ui-report` | **25%** |

---

## 2. Matriks RACI (Tanggung Jawab Lintas Modul)

> **R** = *Responsible* (eksekutor utama) · **A** = *Accountable* (penanggung jawab akhir) · **C** = *Consulted* (dimintai masukan/review) · **I** = *Informed* (mendapat update)

| Modul / Deliverable | Marshal | Nicholas | Tubagus | David |
| :--- | :---: | :---: | :---: | :---: |
| `docker-compose.yml` & Infrastruktur Kafka/Spark/HBase | **R / A** | C | C | I |
| OpenSky, Open-Meteo & Replay Producers (`ingestion/`) | **R / A** | C | I | I |
| Spark Streaming, Geofencing, Anomaly & DLQ (`processing/streaming/`) | C | **R / A** | C | I |
| Parquet Partisi HDFS & HBase Row Key (`storage/`) | I | **R / A** | C | C |
| Spark SQL Batch, MLlib & Prescriptive Engine (`processing/batch/`) | I | C | **R / A** | C |
| Benchmark 4 Protokol & Fault Tolerance (`benchmarks/`) | C | C | **R / A** | I |
| Serving Repo & Dashboard 3D PyDeck (`serving/`, `dashboard/`) | I | C | C | **R / A** |
| Laporan Final PDF (Bab 1–5), Final PPTX & Video Demo | C | C | C | **R / A** |
| Final Merge, Packaging `.zip` & Submit EMAS3 Topic 15 | **R / A** | I | I | C |

---

## 3. Jobdesk Ultra-Detail per Anggota

---

### A. Pembicara & Anggota 1 — Marshal Aufa Diliyana (`2406346913`)
**Peran:** *Project Lead, DevOps/Infra & Ingestion Engineer*

#### 1. Tanggung Jawab Utama
1. **Orkestrasi Infrastruktur (`docker-compose.yml`):**
   - Menyiapkan `docker-compose.yml` lengkap untuk `kafka` (mode KRaft tanpa ZooKeeper), `kafka-ui`, `spark-master`, `spark-worker`, `hbase`, dan `dashboard` dengan batas RAM aman (`≤ 8.5 GB` total untuk laptop 16 GB).
   - Menyiapkan skrip inisialisasi topik Kafka (`scripts/init_kafka_topics.sh`) otomatis: `flight-telemetry` (6 partisi, retention 7 hari), `airport-weather` (1 partisi), `flight-dlq` (1 partisi, retention 14 hari).
2. **Collector Live & Fallback (`ingestion/`):**
   - Membangun `opensky_producer.py` (polling bounding box SEA tiap 10 dtk, mapping 17 field ke kontrak JSON PRD §8.1, key = `icao24`, *auto-fallback* ke `replay_seed` bila HTTP 429).
   - Membangun `weather_producer.py` (polling Open-Meteo tiap 5 menit untuk `CGK`, `SIN`, `KUL`, `DPS`, `SUB`, menghitung `weather_severity_idx` sesuai PRD §9.3, kirim ke `airport-weather`).
   - Mengumpulkan rekaman data asli OpenSky (`data/replay_seed/opensky_sea_seed.jsonl`, minimal 200.000 baris) sebagai bahan uji *replay* & *benchmark*.
3. **Replay Stress Generator:**
   - Membangun `replay_producer.py --rate 100` (`1x`) dan `--rate 1000` (`10x`) untuk uji beban streaming Tubagus & Nicholas.
4. **Project Lead & Integrasi Akhir:**
   - Menjaga kualitas branch `main` (review PR harian), menulis `README.md` final (*quick-start* 1 perintah), memverifikasi `0` secret hardcoded, dan mengemas paket final `.zip` ke EMAS3.

#### 2. Folder & File yang Dimiliki (Zero Merge Conflict)
- `docker-compose.yml`, `.env.example`, `config/hubs.json`
- `scripts/init_kafka_topics.sh`, `scripts/healthcheck.py`
- `ingestion/opensky_producer.py`, `ingestion/weather_producer.py`, `ingestion/replay_producer.py`
- `tests/test_ingestion.py`, `README.md`

#### 3. Kontrak Serah Terima (*Handoff*)
- **Ke Nicholas:** Kafka broker aktif di `kafka:9092` dengan 3 topik sudah terbuat dan payload JSON 100% sesuai PRD §8.1–§8.2.
- **Ke Tubagus:** `replay_producer.py` siap dipanggil untuk uji beban `1x` & `10x` serta `opensky_sea_seed.jsonl` siap untuk *benchmark storage*.

#### 4. Checklist Definition of Done (Marshal)
- [ ] `docker compose up -d` menyalakan semua container dengan status `healthy/running`.
- [ ] `opensky_producer.py` & `weather_producer.py` terverifikasi menerbitkan pesan ke Kafka UI.
- [ ] `replay_producer.py --rate 1000` berhasil mengirim ≥ 1.000 event/detik stabil selama 3 menit.
- [ ] Unit test `pytest tests/test_ingestion.py` lulus 100%.

---

### B. Pembicara & Anggota 2 — Nicholas Edmund Tanaka (`2406352986`)
**Peran:** *Stream Processing & Polyglot Storage Engineer*

#### 1. Tanggung Jawab Utama
1. **Spark Structured Streaming Pipeline (`processing/streaming/`):**
   - Membaca stream dari `flight-telemetry` dan `airport-weather` di Kafka dengan *micro-batch* 10 detik.
   - Menerapkan validasi skema ketat: pesan tanpa `icao24` atau koordinat `lat/lon` di luar rentang valid diarahkan otomatis ke topik `flight-dlq` (FR-04) tanpa menghentikan *job*.
   - Mengaktifkan `withWatermark("event_time", "2 minutes")` + `dropDuplicates(["icao24", "event_time"])` + `checkpointLocation` untuk toleransi gagal *exactly-once*.
2. **Geofencing Haversine & Anomaly Detection Engine:**
   - Menghitung jarak Haversine pesawat ke 5 hub (`Broadcast Join` dengan `config/hubs.json`) dan menetapkan `nearest_hub`, `distance_km`, serta `in_approach_zone` (`<= 80.0 km`).
   - Mengimplementasikan 3 detektor anomali live (PRD §9.2):
     1. *Holding Pattern* (`cumulative_heading_change >= 360°` dalam window 10 menit pada `in_approach_zone = true`).
     2. *Rapid Descent* (`vertical_rate_ms < -15.0`).
     3. *Emergency Squawk* (`7500`, `7600`, `7700`).
3. **Polyglot Storage (`storage/`):**
   - Menulis stream bersih ke **Parquet berpartisi** (`/silver/telemetry/tgl=YYYY-MM-DD/region=<HUB|ENROUTE>/`) dengan kompresi Snappy.
   - Membangun modul penulis **Apache HBase** (`storage/hbase_writer.py` + `storage/init_hbase.sh`) untuk tabel `aircraft_telemetry` dengan Row Key anti-*hotspot* `<sha1_2(icao24)>#<icao24>#<9999999999999 - epoch_ms>` dan 2 *Column Family* (`pos`, `status`).
   - Menyediakan *live sink* ringan `data/gold/anomalies_live.parquet` dan `data/gold/hub_kpi_live.parquet` per *micro-batch*.

#### 2. Folder & File yang Dimiliki (Zero Merge Conflict)
- `processing/streaming/stream_job.py`
- `processing/streaming/geofence.py`, `processing/streaming/anomaly_detector.py`
- `storage/init_hbase.sh`, `storage/hbase_writer.py`, `storage/parquet_schema.py`
- `tests/test_geofence_anomaly.py`, `tests/test_hbase_rowkey.py`

#### 3. Kontrak Serah Terima (*Handoff*)
- **Dari Marshal:** Menerima aliran JSON Kafka `flight-telemetry` & `airport-weather`.
- **Ke Tubagus:** Menghasilkan Silver Parquet terpartisi (`tgl/region`) sesuai skema PRD §8.4 untuk Spark SQL & MLlib.
- **Ke David:** Menghasilkan tabel HBase `aircraft_telemetry` terisi + file Gold live (`hub_kpi_live.parquet`, `anomalies_live.parquet`).

#### 4. Checklist Definition of Done (Nicholas)
- [ ] Spark Streaming berjalan stabil tanpa crash saat 5% pesan korup disuntikkan (semua pesan korup masuk `flight-dlq`).
- [ ] Struktur direktori `/silver/telemetry/tgl=.../region=CGK/` terbentuk otomatis dengan file `.snappy.parquet`.
- [ ] Tabel HBase `aircraft_telemetry` terisi dan query satu `icao24` mengembalikan riwayat terurut dari terbaru.
- [ ] Unit test Haversine, Holding Pattern (360°), Rapid Descent, dan HBase Row Key lulus 100%.

---

### C. Pembicara & Anggota 3 — Tubagus Dafa Izza Fariz (`2406350122`)
**Peran:** *Batch Analytics, MLlib, Prescriptive & Benchmark Lead*

#### 1. Tanggung Jawab Utama
1. **Batch Analytics (Spark SQL — Deskriptif & Diagnostik):**
   - Membangun `processing/batch/batch_analytics.py` yang membaca Silver Parquet untuk menghasilkan:
     - `data/gold/hourly_hub_stats.parquet` (profil jam sibuk kedatangan per 5 hub).
     - `data/gold/weather_holding_corr.parquet` (korelasi kejadian *holding pattern* vs curah hujan, *wind gusts*, dan visibilitas).
2. **Predictive Risk Model (Spark MLlib):**
   - Membangun `processing/batch/train_congestion_model.py` memakai *Spark MLlib Pipeline* (`VectorAssembler` + `RandomForestClassifier` / `GBTClassifier`) untuk memprediksi probabilitas kongesti 30–60 menit ke depan (`ml_risk_prob_60m`).
   - Mencatat evaluasi model (*F1-Score*, *PR-AUC*, *Confusion Matrix*) dibanding *baseline* naif, dan menyimpan model ke `models/congestion_rf_v1/`.
3. **Prescriptive Congestion Advisor Engine:**
   - Membangun `processing/batch/prescriptive_engine.py` yang mengimplementasikan rumus **Congestion Score (0–100)** (PRD §9.4) dan menghasilkan `data/gold/prescriptive_advice.json` lengkap dengan status (`NORMAL`, `HOLD_ADVISORY`, `CRITICAL`) dan rekomendasi aksi prioritas *runway* per hub.
4. **Eksekusi 4 Protokol Benchmark & Bukti Ilmiah (`benchmarks/`):**
   - Menjalankan & mencatat seluruh 4 benchmark (PRD §11):
     1. `bench_storage.py`: CSV vs Parquet vs Parquet Partisi (3 query × 3 run → median + ukuran disk).
     2. `bench_streaming.py`: Replay `1x` (100 ev/dtk) vs `10x` (1.000 ev/dtk) → latensi micro-batch & consumer lag.
     3. `test_fault_tolerance.py`: Kill & restart Spark Streaming → buktikan 0 data hilang & 0 duplikasi.
     4. `bench_hbase.py`: 100 lookup acak `icao24` → median & `p95` (ms).
   - Menyimpan hasil tabel CSV/JSON & grafik perbandingan ke `benchmarks/results/` untuk dipakai David di Laporan Final PDF & Dashboard.

#### 2. Folder & File yang Dimiliki (Zero Merge Conflict)
- `processing/batch/batch_analytics.py`
- `processing/batch/train_congestion_model.py`
- `processing/batch/prescriptive_engine.py`
- `benchmarks/bench_storage.py`, `benchmarks/bench_streaming.py`, `benchmarks/test_fault_tolerance.py`, `benchmarks/bench_hbase.py`
- `benchmarks/results/` & `tests/test_prescriptive.py`

#### 3. Kontrak Serah Terima (*Handoff*)
- **Dari Nicholas:** Membaca Silver Parquet (`tgl/region`) & Gold live KPI.
- **Ke David:** Menghasilkan `prescriptive_advice.json`, `hourly_hub_stats.parquet`, `weather_holding_corr.parquet`, serta seluruh angka & grafik hasil benchmark untuk ditampilkan di Dashboard dan Laporan Final PDF.

#### 4. Checklist Definition of Done (Tubagus)
- [ ] `prescriptive_advice.json` valid sesuai skema PRD §8.6 untuk kelima hub (`CGK`, `SIN`, `KUL`, `DPS`, `SUB`).
- [ ] Model MLlib tersimpan dengan nilai F1-Score & PR-AUC terdokumentasi melampaui *baseline*.
- [ ] Benchmark storage membuktikan Parquet Partisi ≥ 3× lebih cepat dari CSV (median 3 run).
- [ ] Uji *fault tolerance* dan uji beban `10x` memiliki bukti log terminal & screenshot Spark/Kafka UI.

---

### D. Pembicara & Anggota 4 — David Alexander (`2406351592`)
**Peran:** *Serving Layer, 3D Dashboard UI, Final Report & Demo Lead*

#### 1. Tanggung Jawab Utama
1. **Serving Layer Isolation (`serving/`):**
   - Membangun `serving/serving_repo.py` dan `serving/hbase_client.py` sebagai satu-satunya pintu akses data bagi dashboard (membaca Gold Parquet/JSON + *point-get* HBase, **0 pembacaan raw file**).
   - Menerapkan *caching* TTL pendek (`@st.cache_data(ttl=5)`) agar waktu muat dashboard memenuhi `p95 ≤ 2,0 detik` (NFR-05).
2. **Dashboard Radar 3D Interaktif (`dashboard/`):**
   - Membangun aplikasi `Streamlit + PyDeck` (`dashboard/app.py`) dengan palet bersih konsisten (Hitam-Biru-Putih) yang memuat 4 halaman/tab:
     1. **Live 3D Airspace Radar:** Peta PyDeck 3D posisi/ketinggian pesawat, *flight arcs*, lingkaran *geofence* 80 km pada 5 hub, dan filter bandara.
     2. **Anomaly Feed & Aircraft Lookup (HBase):** Tabel *holding pattern* / *rapid descent* / *emergency squawk* aktif + kolom pencarian `icao24` yang menarik riwayat trajektori langsung dari HBase.
     3. **Prescriptive Runway Advisor:** Gauge *Congestion Score* (0–100) per hub, status tier (`NORMAL` / `HOLD ADVISORY` / `CRITICAL`), daftar rekomendasi aksi konkret, serta grafik korelasi cuaca vs *holding*.
     4. **Pipeline Health & Benchmarks:** Menampilkan metrik DLQ, hasil benchmark CSV vs Parquet, dan uji 1× vs 10×.
3. **Laporan Final PDF, Final PPTX & Video Demo YouTube:**
   - Mengoordinasi penyusunan **Laporan Final PDF (Bab 1–5)** sesuai format akademik FTUI dengan menggabungkan screenshot bukti eksekusi dari Marshal, Nicholas, dan Tubagus.
   - Memperbarui deck Presentasi Final UAS (memasukkan hasil riil benchmark, screenshot dashboard live, dan link YouTube Demo di slide terakhir).
   - Memimpin perekaman & editing **Video Demo Live YouTube** (menampilkan sistem berjalan nyata + presentasi 4 anggota).

#### 2. Folder & File yang Dimiliki (Zero Merge Conflict)
- `serving/serving_repo.py`, `serving/hbase_client.py`
- `dashboard/app.py`, `dashboard/components/` (`radar_map.py`, `prescriptive_panel.py`, `benchmark_view.py`)
- `docs/screenshots/`, `docs/Laporan_Final_AegisFlight.pdf` (atau `.docx`/`.tex`)

#### 3. Kontrak Serah Terima (*Handoff*)
- **Dari Nicholas & Tubagus:** Membaca Gold Parquet/JSON (`data/gold/`) dan tabel HBase `aircraft_telemetry`.
- **Ke Marshal:** Menyerahkan `dashboard/` yang lulus uji Docker + Laporan Final PDF & link YouTube untuk dikemas dalam paket submit EMAS3.

#### 4. Checklist Definition of Done (David)
- [ ] Dashboard berjalan mulus di `http://localhost:8501` dengan waktu muat `p95 ≤ 2 detik` dan 0 error konsol.
- [ ] Fitur klik/cari `icao24` benar-benar menampilkan riwayat trajektori dari HBase.
- [ ] Laporan Final PDF lengkap (Bab 1–5) memuat seluruh bukti screenshot, skema, dan tabel benchmark asli.
- [ ] Video Demo Live YouTube telah diunggah (*Unlisted/Public*) dan link-nya terpasang di slide terakhir PPTX.

---

## 4. Jadwal Sprint Harian 7 Hari (30 Nov – 6 Des 2026)

| Hari & Tanggal | Marshal (Infra & Ingestion) | Nicholas (Spark & Storage) | Tubagus (Batch, ML & Bench) | David (Serving, UI & Report) | Sinkronisasi Harian |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Hari 1** (Sen, 30 Nov) | Setup `docker-compose.yml` (Kafka KRaft, Spark, HBase) + `config/hubs.json` + init 3 topik Kafka | Setup skeleton `stream_job.py` + unit test Haversine & skema validasi | Siapkan skrip `batch_analytics.py` & kerangka pipeline MLlib dengan data sampel | Buat `serving_repo.py` + kerangka UI `Streamlit` + peta dasar `PyDeck` 5 hub | **21.00 WIB:** Pastikan `docker compose up -d` jalan di semua laptop |
| **Hari 2** (Sel, 1 Des) | Selesaikan `opensky_producer.py`, `weather_producer.py`, & rekam `opensky_sea_seed.jsonl` (≥200k baris) | Integrasi Kafka → Spark Streaming + routing `flight-dlq` + detektor *holding*, *rapid descent*, *squawk* | Mulai jalankan `bench_storage.py` (CSV vs Parquet) memakai seed data Marshal | Hubungkan peta 3D PyDeck ke mock/live Gold Parquet + panel filter 5 hub | **21.00 WIB:** Demo aliran Kafka → Spark → DLQ berfungsi |
| **Hari 3** (Rab, 2 Des) | Selesaikan `replay_producer.py` (`1x` & `10x`) + healthcheck container + PR review | Selesaikan sink Parquet Partisi (`tgl/region`) + `hbase_writer.py` anti-*hotspot* + Watermark/Checkpoint | Latih model MLlib (`RF/GBT`) di atas Silver Parquet Nicholas + evaluasi F1/PR-AUC | Implementasi halaman Lookup `icao24` via `hbase_client.py` + Panel Anomali | **21.00 WIB:** *Code Freeze* Core Pipeline (Kafka → Spark → Parquet & HBase) |
| **Hari 4** (Kam, 3 Des) | Bantu optimasi memori Docker & uji kestabilan *replay* 10× bersama Tubagus | Uji *fault tolerance* checkpoint bersama Tubagus + rapikan unit test | Selesaikan `prescriptive_engine.py` (`prescriptive_advice.json` 0–100) + integrasi Gold | Integrasi Panel Preskriptif (Congestion Score 0–100) + Tab Korelasi Cuaca | **21.00 WIB:** Demo *End-to-End* pertama dari Kafka sampai Dashboard 3D |
| **Hari 5** (Jum, 4 Des) | Audit keamanan (0 secrets), lengkapi `README.md` + panduan reproducibility | Kumpulkan screenshot Spark UI, direktori Parquet, & HBase shell untuk Laporan | Eksekusi final seluruh 4 benchmark (`storage`, `1x/10x`, `checkpoint`, `hbase`) + ekspor grafik | Polish tampilan Dashboard (uji `p95 ≤ 2s`) + mulai susun Laporan Final Bab 1–3 | **21.00 WIB:** *Feature Freeze* seluruh kode; fokus pengujian & dokumentasi |
| **Hari 6** (Sab, 5 Des) | Uji *fresh boot* `docker compose up -d` dari nol + review Bab 2–3 Laporan | Review Bab 3–4 Laporan + lengkapi bukti DLQ & Row Key | Isi Bab 4–5 Laporan (hasil benchmark, MLlib, analisis 100×) + verifikasi angka | Selesaikan Laporan Final PDF (Bab 1–5) + perbarui Final PPTX UAS dengan screenshot asli | **21.00 WIB:** *Dry-run* demo live + cek kelengkapan Laporan PDF |
| **Hari 7** (Min, 6 Des) | Merge semua PR ke `main`, kemas paket `.zip/.rar`, & **upload EMAS3 sebelum 20.00 WIB** | Ikut rekam demo live + isi Form Kontribusi | Ikut rekam demo live + cek ulang tabel benchmark di PPT | Rekam, edit, upload **Video Demo YouTube**, tempel link di slide terakhir PPTX | **20.00 WIB:** Submit lengkap di EMAS3 (buffer 4 jam sebelum 23.59 WIB) |

---

## 5. Aturan Git Workflow & Anti-Bentrok

1. **Jangan pernah `git push` langsung ke `main` tanpa konfirmasi tim.**
2. Setiap anggota bekerja di branch masing-masing:
   - `feat/marshal-ingestion`
   - `feat/nicholas-spark-storage`
   - `feat/tubagus-analytics-bench`
   - `feat/david-serving-ui-report`
3. Gunakan format *Conventional Commits*:
   - `feat(ingestion): add opensky live producer with replay fallback`
   - `feat(streaming): implement 360-deg holding detector and dlq routing`
   - `feat(ml): train gbt congestion risk model and prescriptive scorer`
   - `feat(dashboard): add 3d pydeck radar and hbase icao24 lookup`
4. **Wajib patuhi kontrak data pada `docs/PRD.md` §8.** Jika ada perubahan nama kolom/JSON, umumkan di grup sebelum *commit* agar tidak mematahkan modul anggota lain.
5. **Larangan Keras:** Jangan pernah *commit* file `.env`, dataset mentah berukuran ratusan MB, atau API key ke GitHub (pastikan masuk `.gitignore`).

---

## 6. Template Form Kontribusi Kelompok (Siap Pakai untuk UAS Topic 15)

| No | Nama Mahasiswa | NPM | Peran & Kontribusi Nyata | Persentase | Paraf |
| :---: | :--- | :--- | :--- | :---: | :---: |
| 1 | Marshal Aufa Diliyana | `2406346913` | Orkestrasi Docker Compose, konfigurasi Kafka KRaft 3 topik, OpenSky & Open-Meteo Producers, Replay Stress Generator (`1x`/`10x`), integrasi GitHub & packaging akhir. | 25% | *(ttd)* |
| 2 | Nicholas Edmund Tanaka | `2406352986` | Spark Structured Streaming, validasi skema & DLQ, geofencing Haversine 80 km, detektor anomali (*holding*, *rapid descent*, *squawk*), Parquet berpartisi HDFS & HBase anti-*hotspot*. | 25% | *(ttd)* |
| 3 | Tubagus Dafa Izza Fariz | `2406350122` | Analitik batch Spark SQL, pelatihan model prediktif Spark MLlib (RF/GBT), mesin preskriptif *Congestion Score* 0–100, serta eksekusi 4 protokol benchmark & uji *fault tolerance*. | 25% | *(ttd)* |
| 4 | David Alexander | `2406351592` | Lapisan Serving terisolasi (`serving_repo` + klien HBase), Dashboard Radar 3D `Streamlit + PyDeck`, penyusunan Laporan Final PDF, Final PPTX, dan produksi Video Demo YouTube. | 25% | *(ttd)* |
| **Total** | | | | **100%** | |
