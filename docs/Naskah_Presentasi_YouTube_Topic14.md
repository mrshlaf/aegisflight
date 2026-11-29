# Naskah Presentasi Video YouTube — Topic 14 Progress Report Final Project

**Proyek:** AegisFlight — Real-Time Southeast Asia Airspace Telemetry, Anomaly Detection & Runway Congestion Advisor  
**Durasi Target:** 5–6 menit (bisa dibagi merata untuk 4 anggota Kelompok 9: ~1,5 menit per orang)  
**Deadline EMAS3:** Minggu, 29 November 2026 pukul 23.59 WIB

---

## Pembagian Pembicara (Rekomendasi)
- **Pembicara 1 (Marshal Aufa Diliyana):** Slide 1–3 (Pembukaan, Latar Belakang Masalah, Sumber Data)
- **Pembicara 2 (Nicholas Edmund Tanaka):** Slide 4–5 (Analisis 4V Big Data & Mengapa RDBMS Tidak Efisien)
- **Pembicara 3 (Tubagus Dafa Izza Fariz):** Slide 6–7 (Arsitektur 5 Layer Lambda Geospasial & Optimasi Teknis)
- **Pembicara 4 (David Alexander):** Slide 8–10 (4 Tingkat Analitik hingga Preskriptif, Progres & Roadmap UAS, Penutup)

---

## Naskah Per Slide

### Slide 1 — Cover (~20 detik)
> "Selamat pagi/siang/malam Pak Gde dan teman-teman. Kami dari Kelompok 9 — terdiri dari Marshal, Nicholas, Tubagus, dan David — mempresentasikan Progress Report Final Project Teknologi Big Data kami yang berjudul **AegisFlight**: sistem pemantauan telemetri ruang udara Asia Tenggara secara real-time, deteksi anomali penerbangan, dan pemberi rekomendasi prioritas slot runway."

### Slide 2 — Latar Belakang & Rumusan Masalah (~40 detik)
> "Koridor udara Indonesia dan Asia Tenggara, khususnya rute Jakarta–Singapura dan Jakarta–Kuala Lumpur, termasuk rute tersibuk di dunia. Saat terjadi cuaca tropis buruk atau jadwal kedatangan puncak, pesawat yang mendekati bandara sering harus masuk *holding pattern* atau berputar menunggu giliran mendarat. Ini memboroskan bahan bakar dan memicu *cascading delay* antar hub seperti CGK, SIN, KUL, DPS, dan SUB. Alat radar biasa hanya menampilkan titik posisi statis. Melalui AegisFlight, kami ingin menggabungkan data penerbangan live dan cuaca bandara untuk mendeteksi anomali secara real-time sekaligus memberi saran prioritas slot pendaratan."

### Slide 3 — Sumber & Karakteristik Data (~40 detik)
> "Kami menggunakan tiga sumber data publik gratis yang 100% riil. Pertama, **OpenSky Network API** yang menyediakan 17 atribut telemetri ADS-B live seperti `icao24`, koordinat, ketinggian, kecepatan, dan `squawk`, difilter pada wilayah Indonesia dan Asia Tenggara. Kedua, **Open-Meteo Weather API** berformat JSON untuk kondisi angin, hujan, dan visibilitas di lima bandara hub. Ketiga, data historis ADS-B untuk pelatihan model dan uji *replay* beban 1× hingga 10×. Karena membutuhkan respons cepat sekaligus analisis historis, kami menerapkan pemrosesan **Hybrid (Lambda)**."

### Slide 4 — Justifikasi 4V Big Data (~50 detik)
> "Mengapa kasus ini benar-benar tergolong Big Data? Mari kita lihat keempat dimensi V secara terukur.  
> Dari sisi **Volume**, 600 sampai 1.500 pesawat aktif di Asia Tenggara yang dipantau tiap 10 detik menghasilkan **5 hingga 13 juta baris per hari**, atau lebih dari 30 GB per bulan — dan mencapai lebih dari 100 juta baris per hari pada skala global.  
> Dari sisi **Velocity**, pesawat bergerak 750–900 km/jam sehingga deteksi *holding pattern* harus berjalan dalam hitungan detik melalui Kafka dan Spark Structured Streaming.  
> Dari sisi **Variety**, data datang dalam empat bentuk berbeda: array vektor ADS-B, JSON cuaca bersarang, GeoJSON geofence bandara, dan Parquet historis.  
> Dari sisi **Veracity**, sinyal ADS-B komunitas sering memuat koordinat `null`, *dropout*, dan timestamp terlambat, yang kami tangani lewat validasi skema, Dead-Letter Queue, dan watermark 2 menit."

### Slide 5 — Mengapa RDBMS Tradisional Tidak Efisien (~40 detik)
> "Jika kasus ini dipaksakan memakai RDBMS seperti MySQL atau PostgreSQL, ada empat hambatan utama. Pertama, *write contention* dan penguncian indeks B-Tree saat menelan ratusan hingga ribuan pembaruan posisi per detik sambil dibaca dashboard. Kedua, skema relasional kaku tidak efisien untuk JSON cuaca bersarang dan field ADS-B yang *sparse*. Ketiga, agregasi puluhan juta baris historis memicu *full table scan* yang lambat. Keempat, RDBMS bergantung pada *scale-up* satu server, berbeda dengan arsitektur Big Data kami yang mendukung *scale-out* horizontal."

### Slide 6 — Arsitektur Solusi 5 Layer (~45 detik)
> "Berikut rancangan arsitektur 5 layer AegisFlight berpola Lambda Geospasial. Di layer **Ingestion**, collector menarik data OpenSky dan Open-Meteo ke **Apache Kafka KRaft**. Di layer **Processing**, **Spark Structured Streaming** menangani geofencing 80 km dan deteksi *holding pattern*, sementara **Spark SQL dan MLlib** menangani agregasi batch dan prediksi risiko. Di layer **Storage**, kami memakai *polyglot storage*: **Parquet di HDFS** untuk analitik historis dan **HBase** untuk lookup cepat per pesawat. Layer **Serving** menyiapkan tabel ringkasan agar layer **Visualisasi** — dashboard radar 3D berbasis Streamlit dan PyDeck — tetap responsif tanpa memindai data mentah."

### Slide 7 — Tech Stack & Optimasi Teknis (~45 detik)
> "Untuk memenuhi standar performa, kami menerapkan empat optimasi utama. Pertama, topik Kafka `flight-telemetry` dibagi **6 partisi** dengan key `icao24` agar urutan trajektori tiap pesawat terjaga. Kedua, Row Key HBase memakai pola `sha1_2(icao24)#icao24#(MAX_LONG - epoch_ms)` untuk mencegah *hotspot* sekaligus mempercepat lookup posisi terbaru. Ketiga, penyimpanan Parquet dipartisi berdasarkan tanggal dan wilayah hub dengan *Broadcast Join* untuk menghindari *shuffle*. Keempat, *watermark* 2 menit, *checkpoint*, dan topik `flight-dlq` memastikan pipeline tahan gagal dan bersih dari data korup."

### Slide 8 — Rencana 4 Tingkat Analitik (~45 detik)
> "Analitik AegisFlight mencakup empat tingkatan lengkap. Di level **Deskriptif**, kami memantau kepadatan dan ketinggian pesawat per hub. Di level **Diagnostik**, kami mengkorelasikan kejadian *holding pattern* dengan hujan, angin, dan visibilitas. Di level **Prediktif**, model Random Forest atau GBT di Spark MLlib memprediksi risiko kongesti 30–60 menit ke depan. Terakhir di level **Preskriptif**, sistem menghitung *Congestion Score* 0 sampai 100 dan mengeluarkan rekomendasi aksi konkret: *Normal*, *Hold Advisory*, hingga *Critical Slot Priority* untuk memprioritaskan pesawat yang sudah berputar lebih dari 15 menit."

### Slide 9 — Progres Saat Ini & Roadmap UAS (~35 detik)
> "Hingga hari ini, 29 November 2026, kami telah menuntaskan pemilihan topik, menyusun **PRD lengkap v1.0**, serta menginisialisasi repository GitHub publik di `github.com/mrshlaf/aegisflight`. Dalam 7 hari ke depan menuju deadline UAS 6 Desember, kami akan menyelesaikan pipeline Kafka–Spark pada 30 November sampai 2 Desember, HBase, MLlib, dan dashboard radar 3D pada 3 sampai 4 Desember, serta benchmark performa dan laporan akhir pada 5 Desember."

### Slide 10 — Penutup (~15 detik)
> "Demikian progress report Final Project AegisFlight dari Kelompok 9. Seluruh dokumentasi PRD dan struktur proyek dapat diakses pada repository GitHub kami. Terima kasih atas perhatiannya."

---

## Checklist Sebelum Submit EMAS3 (Malam Ini, 29 Nov 23.59 WIB)
1. Rekam layar saat menampilkan `Group 9 - Progress Report Final Project (AegisFlight).pptx` (OBS / Zoom / PowerPoint Record).
2. Upload video ke YouTube dengan visibility **Unlisted** (atau **Public**).
3. Buka Slide 10 pada file `.pptx`, ganti teks `[ISI LINK YOUTUBE DI SINI SETELAH UPLOAD]` dengan URL YouTube asli, lalu Save.
4. Upload file `.pptx` ke EMAS3 Topic 14 + cantumkan juga link YouTube di kolom submission/komentar jika tersedia.
