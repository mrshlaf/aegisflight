# Skrip Presentasi Lengkap (20 Slide) — AegisFlight (Kelompok 9)

**Mata Kuliah:** Teknologi Big Data (`ENCE607044`) — DTE FTUI  
**Dosen Pengampu:** I Gde Dharma Nugraha, Ph.D.  
**Tugas:** Topic 14 — Progress Report Final Project  
**File Slide Acuan:** `Group_9_AegisFlight_Topic14_Final.pptx` (20 Slide)  
**Estimasi Total Durasi:** ~11–12 menit (~2,5–3 menit per anggota)

---

## Pembagian Pembicara (Sesuai Slide 02)

| Pembicara | Nama & NPM | Bagian | Slide | Estimasi Durasi |
| :--- | :--- | :--- | :--- | :--- |
| **Pembicara 1** | **Marshal Aufa Diliyana** (`2406346913`) | Konteks, Masalah, Wilayah & Persona | Slide 01 – 04 | ~2 menit 30 detik |
| **Pembicara 2** | **Nicholas Edmund Tanaka** (`2406352986`) | Sumber Data, Bukti 4V, Batas RDBMS & Transisi | Slide 05 – 09 | ~3 menit 00 detik |
| **Pembicara 3** | **Tubagus Dafa Izza Fariz** (`2406350122`) | Arsitektur 5 Layer Lambda, Kafka, Spark, Storage & Trade-Off | Slide 10 – 14 | ~3 menit 15 detik |
| **Pembicara 4** | **David Alexander** (`2406351592`) | Analitik 4 Tingkat, Dashboard 3D, Benchmark, Roadmap & Penutup | Slide 15 – 20 | ~3 menit 15 detik |

> **Tips Rekaman Agar Terdengar Natural:**
> - Jangan terburu-buru; beri jeda setengah detik setiap pindah slide.
> - Gunakan kursor/pointer untuk menunjuk bagian diagram, tabel, atau angka kunci sesuai **[Cue Visual]**.
> - Pelafalan istilah teknis: `ADS-B` (*A-D-S-B*), `icao24` (*I-C-A-O dua empat*), `KRaft` (*kei-raft*), `Parquet` (*par-kei*), `Haversine` (*ha-ver-sain*), `PyDeck` (*pai-dek*), `p95` (*persentil sembilan puluh lima*).

---

# BAGIAN 1 — PEMBICARA 1: MARSHAL AUFA DILIYANA (SLIDE 01 – 04)

---

### Slide 01 — Cover: AegisFlight (~30 detik)
**[Cue Visual]:** Tampilkan Slide 01 penuh. Saat menyebut lima bandara hub, arahkan kursor sebentar ke peta koridor SEA di sebelah kanan.

> "Selamat malam Pak Gde dan teman-teman semua. Kami dari **Kelompok 9** Teknik Komputer FTUI — yang beranggotakan saya sendiri **Marshal Aufa Diliyana**, bersama **Nicholas Edmund Tanaka**, **Tubagus Dafa Izza Fariz**, dan **David Alexander**.
>
> Pada kesempatan ini, kami mempresentasikan *Progress Report Final Project* mata kuliah Teknologi Big Data dengan topik studi kasus berjudul **AegisFlight**: *Real-Time Southeast Asia Airspace Telemetry, Anomaly Detection, and Runway Congestion Advisor*.
>
> Secara singkat, AegisFlight adalah rancangan sistem Big Data yang mengolah **5 hingga 13 juta sinyal pesawat per hari** di ruang udara Asia Tenggara — mentransformasi pemantauan radar yang selama ini bersifat statis menjadi sistem deteksi anomali dan rekomendasi prioritas slot *runway* secara *real-time*."

---

### Slide 02 — Ringkasan & Agenda (~30 detik)
**[Cue Visual]:** Arahkan kursor melintasi empat kartu agenda dari kiri ke kanan (01 ke 04).

> "Fokus utama presentasi hari ini adalah membuktikan kelayakan kasus studi AegisFlight sebagai permasalahan Big Data secara terukur berdasarkan empat dimensi V, sekaligus memaparkan kesiapan arsitektur lima layer sebelum tahap implementasi penuh menuju UAS pada 6 Desember 2026.
>
> Presentasi ini dibagi ke dalam empat pilar utama. Pertama, saya akan memaparkan konteks masalah operasional, cakupan wilayah, dan persona pengguna. Kedua, **Nicholas** akan membedah sumber data publik riil, bukti 4V, serta keterbatasan RDBMS tradisional. Ketiga, **Tubagus** akan menjelaskan arsitektur lima layer Lambda Geospasial beserta keputusan *trade-off* teknologinya. Dan keempat, **David** akan menutup dengan rencana analitik empat tingkat hingga level preskriptif, rancangan dashboard 3D, protokol *benchmark*, dan *roadmap* pengerjaan tujuh hari ke depan."

---

### Slide 03 — Masalah Operasional: Cuaca Tropis & Holding Pattern (~45 detik)
**[Cue Visual]:** Tunjuk ilustrasi *holding pattern* di sisi kanan saat menjelaskan pola berputar pesawat di atas *runway*.

> "Mengapa ruang udara Asia Tenggara menjadi studi kasus yang sangat krusial? Pertama, koridor **Jakarta–Singapura (CGK–SIN)** dan **Jakarta–Kuala Lumpur (CGK–KUL)** secara rutin masuk dalam jajaran sepuluh besar rute internasional tersibuk di dunia, dengan ratusan pesawat bergerak serentak setiap saat.
>
> Kedua, kondisi geografis kita yang berada di wilayah tropis sering memicu badai konvektif mendadak dan angin silang (*crosswind*) di sekitar bandara. Saat cuaca memburuk atau terjadi gelombang kedatangan puncak, pesawat tidak bisa langsung mendarat dan terpaksa berputar di udara dalam pola ***holding pattern*** seperti yang terlihat pada ilustrasi di kanan. Setiap menit tambahan di *holding pattern* memboroskan avtur dalam jumlah besar dan memicu efek domino keterlambatan (*cascading delay*) ke bandara hub lainnya.
>
> Ketiga, di sinilah kesenjangannya: radar posisi konvensional umumnya hanya menampilkan titik pesawat secara statis. Belum ada penggabungan otomatis antara telemetri pesawat *live*, kondisi cuaca bandara, riwayat trajektori, serta rekomendasi konkret mengenai pesawat mana yang perlu diprioritaskan slot *runway*-nya."

---

### Slide 04 — Wilayah Cakupan & Tiga Persona Pengguna (~45 detik)
**[Cue Visual]:** Tunjuk bar *bounding box* di atas, lalu sapukan pointer ke lima kartu hub (`CGK`, `SIN`, `KUL`, `DPS`, `SUB`) dan tiga kartu persona di bawah.

> "Agar ruang lingkup rekayasa terfokus namun tetap mencerminkan dinamika lalu lintas udara lintas batas, kami menetapkan *bounding box* wilayah Indonesia dan Asia Tenggara pada koordinat lintang minus sebelas hingga delapan derajat, dan bujur sembilan puluh lima hingga seratus empat puluh satu derajat.
>
> Di dalam wilayah tersebut, kami memantau lima bandara hub strategis: **Soekarno-Hatta (CGK)** di Jakarta, **Changi (SIN)** di Singapura, **Kuala Lumpur (KUL)** di Malaysia, **Ngurah Rai (DPS)** di Bali, dan **Juanda (SUB)** di Surabaya — masing-masing dengan radius *geofence approach zone* sebesar **80 kilometer**.
>
> Sistem AegisFlight dirancang untuk melayani tiga persona pengguna. Pertama, **Airspace Operations Analyst** yang memantau peta radar 3D *live*, mendeteksi *holding pattern* dalam hitungan detik, dan memeriksa riwayat trajektori per kode pesawat `icao24`. Kedua, **Airport Slot Planner** yang membaca *Congestion Score* 0 sampai 100 untuk mengambil keputusan prioritas pendaratan dan kesiapan *gate*. Ketiga, **Aviation Data Engineer** yang memantau kesehatan *pipeline*, *throughput* Kafka, *checkpoint* Spark, dan pesan rusak pada *Dead-Letter Queue*.
>
> Selanjutnya, dari mana data ini berasal dan mengapa kasus ini benar-benar termasuk Big Data akan dijelaskan oleh **Nicholas**. Silakan, Nic."

---

# BAGIAN 2 — PEMBICARA 2: NICHOLAS EDMUND TANAKA (SLIDE 05 – 09)

---

### Slide 05 — Tiga Sumber Data Publik Gratis (~40 detik)
**[Cue Visual]:** Tunjuk ketiga kartu sumber data secara berurutan, lalu tunjuk banner `HYBRID LAMBDA` di bagian bawah.

> "Terima kasih, Marshal. Seluruh data yang digunakan AegisFlight bersumber dari data publik yang 100 persen riil, legal, dan gratis — tanpa memerlukan data fiktif.
>
> Sumber pertama adalah **OpenSky Network API** melalui *endpoint* `/api/states/all`. API ini menyuplai **17 atribut telemetri ADS-B** secara langsung — meliputi `icao24`, *callsign*, koordinat lintang dan bujur, ketinggian barometrik, kecepatan, arah gerak (*true track*), laju vertikal, hingga kode darurat `squawk`. Data ini kami tarik setiap **10 detik** ke topik Kafka `flight-telemetry`.
>
> Sumber kedua adalah **Open-Meteo Weather API** tanpa *API key*, yang menyuplai data JSON cuaca *live* di lima hub utama — meliputi kecepatan angin, embusan angin (*wind gusts*), curah hujan, dan jarak pandang (*visibility*) — ke topik Kafka `airport-weather`.
>
> Sumber ketiga adalah **rekaman historis dan *replay log*** berformat Parquet untuk melatih model *machine learning* serta melakukan simulasi uji beban *replay* satu kali hingga sepuluh kali lipat. Kombinasi pemrosesan *real-time* dan historis ini secara alami membentuk beban kerja **Hybrid Lambda**."

---

### Slide 06 — Justifikasi 4V: Volume & Velocity (~45 detik)
**[Cue Visual]:** Tunjuk dua kartu KPI di kiri, lalu arahkan kursor ke grafik batang di kanan (`1.8 Jt` → `10.5 Jt` → `110 Jt+`).

> "Sekarang kita masuk ke inti analisis: **mengapa AegisFlight sah digolongkan sebagai studi kasus Big Data?** Kita buktikan secara kuantitatif melalui empat dimensi V.
>
> Pertama, dari dimensi **Volume**. Di langit Asia Tenggara, rata-rata terdapat **600 hingga 1.500 pesawat aktif serentak**. Dengan interval pemantauan 10 detik — atau 8.640 siklus per hari — sistem menerima **5 hingga 13 juta baris data telemetri per hari**, setara sekitar **0,6 hingga 1,5 gigabyte per hari** atau lebih dari **30 gigabyte per bulan** hanya untuk wilayah SEA. Seperti tampak pada grafik di kanan, apabila cakupan diperluas ke skala global, volumenya menembus lebih dari **110 juta baris per hari**.
>
> Kedua, dari dimensi **Velocity**. Pesawat komersial melaju pada kecepatan **750 hingga 900 kilometer per jam**, artinya setiap 10 detik pesawat berpindah sekitar **2,5 kilometer**. Untuk mendeteksi *holding pattern* atau penurunan ketinggian drastis secara tepat waktu, pemrosesan tidak bisa menunggu *batch* harian — sistem menuntut pemrosesan *micro-batch* dalam hitungan detik melalui Kafka dan Spark Structured Streaming."

---

### Slide 07 — Justifikasi 4V: Variety & Veracity (~40 detik)
**[Cue Visual]:** Tunjuk kartu kiri (`VARIETY`) lalu kartu kanan (`VERACITY`) dan pill solusi di bagian bawah masing-masing kartu.

> "Ketiga, dari dimensi **Variety**. AegisFlight harus menyatukan empat format data yang heterogen: array vektor ADS-B dengan 17 kolom, payload JSON bersarang dari Open-Meteo, poligon serta radius *geofence* GeoJSON sebesar 80 kilometer di setiap hub, dan tabel kolumnar Parquet untuk arsip historis. Pendekatan *schema-on-read* di Spark dipadukan dengan Parquet dan HBase mengatasi keragaman ini.
>
> Keempat, dari dimensi **Veracity**. Karena jaringan OpenSky berasal dari ribuan *receiver* komunitas, data mentah sering mengandung koordinat atau ketinggian `null`, *transponder dropout*, lonjakan posisi yang tidak wajar, serta *timestamp* yang datang tidak berurutan (*out-of-order*) akibat perbedaan latensi stasiun bumi. Untuk menjaga keandalan data, kami menerapkan validasi skema yang mengisolasi pesan korup ke Kafka *Dead-Letter Queue* (`flight-dlq`), deduplikasi, serta mekanisme **`withWatermark` dua menit** di Spark untuk menangani data yang datang terlambat."

---

### Slide 08 — Mengapa RDBMS Tradisional Tidak Efisien (~40 detik)
**[Cue Visual]:** Sapukan pointer dari atas ke bawah mengikuti empat baris tabel perbandingan (`Write Contention`, `Skema Multi-Format`, `Analitik Jutaan Baris`, `Skalabilitas`).

> "Pertanyaan berikutnya: *mengapa tidak cukup memakai database relasional seperti MySQL atau PostgreSQL saja?* Tabel ini merangkum empat hambatan struktural RDBMS tradisional.
>
> Pertama, **Write Contention dan Lock**. Menulis ratusan hingga ribuan pembaruan posisi per detik sambil dibaca dashboard secara bersamaan membuat indeks B-Tree dan penguncian tabel RDBMS melambat drastis. Sebaliknya, Kafka menyangga lonjakan aliran dan HBase menulis secara *append-only* melalui WAL dan MemStore tanpa *lock* berat.
>
> Kedua, **Skema Multi-Format**. Skema relasional yang kaku memaksa banyak operasi *JOIN* mahal untuk menyatukan JSON cuaca bersarang dan vektor ADS-B yang banyak field kosongnya.
>
> Ketiga, **Analitik Jutaan Baris**. Agregasi puluhan juta baris historis memicu *full table scan* lambat pada disk satu server, sedangkan Spark SQL *in-memory* dengan *Catalyst Optimizer* dan *partition pruning* Parquet jauh lebih efisien.
>
> Keempat, **Skalabilitas dan Keandalan**. RDBMS mengandalkan *scale-up* vertikal yang mahal dan menjadi *single point of failure*, sedangkan arsitektur Big Data kami dirancang untuk *scale-out* horizontal lintas node."

---

### Slide 09 — Pembatas Bagian 03: Arsitektur 5 Layer (~15 detik)
**[Cue Visual]:** Tampilkan Slide 09 sebentar sebagai jeda transisi sebelum berpindah pembicara.

> "Setelah membuktikan kebutuhan 4V dan batas struktural RDBMS secara terukur, bagian ketiga ini akan membedah rancangan **Arsitektur 5 Layer Lambda Geospasial** — di mana setiap keputusan teknologi diturunkan langsung dari pola akses data. Bagian ini akan dipaparkan oleh **Tubagus**. Silakan, Gus."

---

# BAGIAN 3 — PEMBICARA 3: TUBAGUS DAFA IZZA FARIZ (SLIDE 10 – 14)

---

### Slide 10 — Arsitektur End-to-End 5 Layer Lambda (~40 detik)
**[Cue Visual]:** Tunjuk diagram alir di kiri dari atas ke bawah — sorot percabangan panah dari Layer 1 ke `2A. Speed Layer` dan `2B. Batch Layer` yang kemudian bertemu lagi di `3. Polyglot Storage`.

> "Terima kasih, Nicholas. Slide 10 memperlihatkan arsitektur *end-to-end* AegisFlight yang mengadopsi pola **Lambda 5 Layer** untuk memisahkan jalur pemrosesan *real-time* dan *batch* secara longgar.
>
> Aliran dimulai dari **Layer 1: Ingestion** menggunakan Apache Kafka KRaft yang menerima data OpenSky dan Open-Meteo. Dari Kafka, aliran bercabang ke **Layer 2: Processing**: jalur **2A Speed Layer** memakai Spark Structured Streaming dengan interval 10 detik untuk *geofencing* dan deteksi *holding pattern*, sementara jalur **2B Batch Layer** memakai Spark SQL dan MLlib untuk agregasi historis serta pelatihan model risiko.
>
> Keduanya bermuara di **Layer 3: Polyglot Storage** yang memadukan Parquet berpartisi di HDFS dan Apache HBase. Selanjutnya, **Layer 4: Serving** menyiapkan *Gold Snapshot* dan akses *point-get* HBase, sehingga **Layer 5: Visualisasi 3D** berbasis Streamlit dan PyDeck dapat merender peta radar dan rekomendasi preskriptif tanpa pernah memindai data mentah secara langsung."

---

### Slide 11 — Layer Ingestion: Apache Kafka KRaft (~40 detik)
**[Cue Visual]:** Tunjuk tiga kartu topik di kiri (`flight-telemetry`, `airport-weather`, `flight-dlq`) lalu tunjuk kotak gelap skema JSON di kanan.

> "Masuk lebih detail ke **Layer 1: Ingestion**. Kami memilih **Apache Kafka versi 4 mode KRaft** tanpa ZooKeeper agar operasional di Docker lebih ringkas dan siap menyerap lonjakan beban uji hingga sepuluh kali lipat atau 1.000 *event* per detik.
>
> Kami merancang tiga topik spesifik. Pertama, **`flight-telemetry`** dibagi menjadi **6 partisi** dengan *partition key* berupa **`icao24`**. Pemilihan kunci ini krusial: seluruh sinyal dari satu pesawat yang sama dijamin selalu masuk ke partisi yang sama secara berurutan, sehingga kronologi trajektori tidak pernah tertukar, dengan *retention* tujuh hari untuk kebutuhan *replay*.
>
> Kedua, **`airport-weather`** dengan satu partisi dan kunci kode bandara hub untuk pembaruan cuaca Open-Meteo. Ketiga, **`flight-dlq`** sebagai *Dead-Letter Queue* yang otomatis mengisolasi pesan rusak atau koordinat `null` agar *pipeline* utama tetap berjalan mulus tanpa *crash*. Di sebelah kanan dapat dilihat contoh struktur JSON terstandar yang masuk ke topik utama."

---

### Slide 12 — Layer Processing: Spark Structured Streaming (~45 detik)
**[Cue Visual]:** Tunjuk empat kotak alur di baris atas, lalu tunjuk kotak 3 aturan anomali di kiri bawah dan rumus Haversine di kanan.

> "Pada **Layer 2: Processing**, Spark Structured Streaming menjalankan empat tahapan beruntun di setiap *micro-batch* 10 detik: membaca aliran JSON dari Kafka, menghitung *geofencing* menggunakan **rumus Haversine** secara tervektorisasi terhadap lima koordinat hub untuk menandai pesawat dalam radius kurang dari atau sama dengan 80 kilometer, menjalankan mesin deteksi anomali, dan menulis ke dua *sink* penyimpanan.
>
> Mesin anomali kami mendeteksi tiga kondisi kritis secara *live*. Pertama, **Holding Pattern Detector**, yang aktif bila akumulasi perubahan arah (*cumulative heading change*) suatu pesawat mencapai **360 derajat atau lebih dalam jendela waktu 10 menit** di dalam zona pendekatan 80 kilometer. Kedua, **Rapid Descent Alert**, saat laju penurunan vertikal lebih ekstrem dari **minus 15 meter per detik** secara kontinu. Ketiga, **Emergency Squawk Watch** untuk kode darurat internasional `7500`, `7600`, dan `7700`.
>
> Untuk menjamin toleransi kegagalan *exactly-once*, kami mengaktifkan **`withWatermark` dua menit** dan **`checkpointLocation`** sehingga jika *job* Spark terhenti, pemrosesan dapat dilanjutkan otomatis tanpa duplikasi."

---

### Slide 13 — Layer Storage: Polyglot Persistence (Parquet + HBase) (~45 detik)
**[Cue Visual]:** Tunjuk kotak path Parquet di kiri (`/silver/telemetry/tgl=.../region=CGK/`) lalu tunjuk pola Row Key HBase di kanan (`<sha1_2(icao24)>#<icao24>#<MAX_LONG - epoch_ms>`).

> "Untuk **Layer 3: Storage**, kami menerapkan prinsip *polyglot persistence* — tidak memaksa satu penyimpanan melayani semua pola akses.
>
> Untuk analitik historis berskala besar, kami memakai **Parquet kolumnar berpartisi di HDFS** dengan struktur direktori berpartisi berdasarkan tanggal (`tgl`) dan wilayah hub (`region`), dikompresi dengan **Snappy**. Ketika Spark SQL menjalankan kueri per bandara atau per hari, *partition pruning* memastikan sistem hanya memindai subdirektori terkait, ditambah *Broadcast Join* untuk metadata lima hub agar menghindari *shuffle* mahal. Target kami adalah performa minimal **3 kali lebih cepat** dibanding format CSV mentah.
>
> Sementara untuk pencarian acak cepat (*random lookup*) riwayat satu pesawat tertentu, kami memakai **Apache HBase** dengan desain Row Key anti-*hotspot*: **`sha1_2(icao24)#icao24#(MAX_LONG - epoch_ms)`**. Dua karakter *hash* di depan menyebarkan beban tulis secara merata lintas *RegionServer*, sedangkan *reverse timestamp* menempatkan sepuluh posisi terbaru satu pesawat selalu di baris paling atas, sehingga akses *point-get* dapat tuntas di bawah 10 milidetik."

---

### Slide 14 — Keputusan Desain & Trade-Off Teknologi (~30 detik)
**[Cue Visual]:** Tunjuk kolom biru (`Teknologi Dipilih`) dan bandingkan singkat dengan kolom `Alternatif Ditolak`.

> "Slide 14 merangkum matriks evaluasi *trade-off* pemilihan teknologi di seluruh lima layer. Sebagai contoh, Kafka KRaft dipilih dibanding unggah CSV atau RabbitMQ karena dukungan *replay* 7 hari dan partisi paralel per `icao24`; penyimpanan *polyglot* Parquet plus HBase dipilih dibanding database relasional tunggal; Spark dipilih dibanding MapReduce atau Pig karena komputasi *in-memory* terpadu untuk *streaming*, SQL, dan MLlib; serta *Serving Layer* terpisah diterapkan agar dashboard Streamlit dan PyDeck 3D tidak pernah membebani data mentah.
>
> Selanjutnya, bagaimana data ini diolah menjadi analitik empat tingkat hingga rekomendasi preskriptif dan rencana implementasinya akan dilanjutkan oleh **David**. Silakan, Vid."

---

# BAGIAN 4 — PEMBICARA 4: DAVID ALEXANDER (SLIDE 15 – 20)

---

### Slide 15 — Analitik Tingkat 1 & 2: Deskriptif & Diagnostik (~35 detik)
**[Cue Visual]:** Tunjuk kartu kiri (`LEVEL 1 · DESKRIPTIF`) lalu kartu kanan (`LEVEL 2 · DIAGNOSTIK`).

> "Terima kasih, Tubagus. Masuk ke bagian keempat, AegisFlight merancang siklus analitik yang lengkap dalam empat tingkatan.
>
> Pada **Level 1 — Deskriptif**, sistem menjawab *apa yang sedang terjadi di ruang udara*. Melalui Spark Streaming dan Spark SQL, sistem menghitung kepadatan pesawat aktif di zona pendekatan 80 kilometer pada masing-masing dari lima hub dalam jendela satu menit, memetakan distribusi ketinggian dan kecepatan fase penerbangan, serta menyusun profil jam sibuk harian dari arsip Parquet.
>
> Pada **Level 2 — Diagnostik**, sistem menjawab *mengapa antrean holding melonjak*. Data anomali *holding* digabungkan dengan data cuaca Open-Meteo untuk mengukur dampak curah hujan, *crosswind*, dan penurunan visibilitas terhadap durasi pendekatan, dilengkapi fitur *drill-down* riwayat per `icao24` dari HBase untuk membedakan antrean akibat badai dibandingkan kepadatan jadwal."

---

### Slide 16 — Analitik Tingkat 3 & 4: Prediktif & Preskriptif (~45 detik)
**[Cue Visual]:** Tunjuk kartu kiri (`Model Risiko Kongesti`), lalu arahkan pointer turun menyusuri tiga kartu tingkatan `0–39`, `40–69`, dan `70–100` di kanan.

> "Tidak berhenti pada visualisasi dan diagnosis, AegisFlight melangkah hingga **Level 3 — Prediktif** dan **Level 4 — Preskriptif**.
>
> Di level Prediktif, kami melatih model **Random Forest atau Gradient Boosted Trees (GBT)** menggunakan *Spark MLlib Pipeline*. Model menerima fitur kepadatan 80 kilometer, laju kedatangan 10 menit terakhir, jumlah pesawat *holding*, serta fitur cuaca untuk memprediksi probabilitas kongesti **30 hingga 60 menit ke depan** per bandara hub, dievaluasi menggunakan *F1-Score* dan *PR-AUC*.
>
> Hasil prediksi bersama indikator *live* kemudian diterjemahkan di level Preskriptif menjadi **Congestion Score dari 0 hingga 100** yang otomatis memicu tiga tingkat rekomendasi aksi:
> - Skor **0 sampai 39 (Normal)**: operasi pendaratan berjalan standar tanpa pembatasan slot.
> - Skor **40 sampai 69 (Hold Advisory)**: sistem menyarankan aktivasi *arrival metering* jarak jauh, penyiapan *runway* cadangan, dan peringatan dini ke *gate planner*.
> - Skor **70 sampai 100 (Critical)**: sistem merekomendasikan prioritas pendaratan bagi pesawat yang sudah *holding* lebih dari 15 menit, penundaan *departure release* jarak pendek, serta kesiapan diversi ke bandara hub terdekat."

---

### Slide 17 — Serving & Visualisasi: Dashboard Radar 3D PyDeck (~35 detik)
**[Cue Visual]:** Tunjuk mockup UI *AegisFlight Live Airspace Console* di sisi kiri — sorot peta radar 3D dan tiga widget skor/rekomendasi di kanannya.

> "Seluruh keluaran analitik tersebut disajikan melalui dashboard interaktif berbasis **Streamlit dan PyDeck 3D** seperti konsep antarmuka di sebelah kiri.
>
> Dashboard terdiri atas tiga modul utama: peta radar 3D *live* Asia Tenggara lengkap dengan lengkungan jalur dan radius *geofence* 80 kilometer, *Anomaly Feed* yang terhubung ke lookup HBase untuk menarik trajektori per `icao24`, serta panel preskriptif *Congestion Score* dan saran prioritas *runway*.
>
> Sesuai prinsip *Serving Isolation* pada NFR-05, dashboard hanya membaca *Gold Snapshot* dan hasil *point-get* HBase — tanpa satu pun pembacaan berkas mentah — sehingga target latensi muat persentil ke-95 dijaga **di bawah atau sama dengan 2 detik**."

---

### Slide 18 — Protokol Benchmark & Skalabilitas (~35 detik)
**[Cue Visual]:** Sapukan kursor pada empat kotak uji 2×2 (`01` sampai `04`).

> "Pada tahap implementasi nanti, setiap klaim optimasi akan kami buktikan secara objektif melalui empat protokol pengujian adil.
>
> Pertama, **benchmark format penyimpanan**: membandingkan waktu median dari tiga kali eksekusi untuk tiga kueri antara CSV mentah, Parquet, dan Parquet berpartisi dengan target minimal **3 kali lebih cepat**.
>
> Kedua, **uji *replay* streaming 1× versus 10×** di Kafka — mengirim 100 hingga 1.000 *event* per detik — untuk memverifikasi *consumer lag* tetap terkendali dan latensi di bawah 15 detik.
>
> Ketiga, **uji *fault tolerance*** dengan menghentikan paksa kontainer Spark di tengah aliran *replay* lalu menyalakannya kembali dari *checkpoint* untuk memastikan nol data hilang dan nol duplikasi.
>
> Keempat, **analisis *bottleneck* kapasitas skala 100×** guna memetakan strategi *scale-out* horizontal broker Kafka dan *worker* Spark."

---

### Slide 19 — Progres Saat Ini & Roadmap Sprint 7 Hari (~30 detik)
**[Cue Visual]:** Tunjuk kotak kiri (`SELESAI PER 29 NOV 2026`) lalu empat kartu lini masa di sebelah kanan menuju 6 Desember.

> "Hingga hari ini, 29 November 2026, fondasi proyek telah selesai: cakupan lima hub final, dokumen spesifikasi sistem (`docs/PRD.md`) yang merinci 10 kebutuhan fungsional dan 7 kebutuhan non-fungsional, repository GitHub publik `github.com/mrshlaf/aegisflight` dengan struktur folder modular, serta laporan kemajuan Topic 14 ini.
>
> Untuk tujuh hari ke depan menuju UAS, tim telah membagi *sprint* eksekusi: tanggal **30 November sampai 2 Desember** fokus pada *docker-compose*, *producer* OpenSky dan Open-Meteo, Kafka KRaft, serta Spark Streaming; tanggal **3 sampai 4 Desember** fokus pada HBase, Parquet partisi, model MLlib, dan dashboard radar 3D; tanggal **5 Desember** untuk seluruh pengujian *benchmark* dan penyusunan Laporan Final PDF; serta **6 Desember** untuk integrasi akhir, demo sistem *live*, dan pengumpulan UAS."

---

### Slide 20 — Penutup, Referensi, GitHub & Link Video (~25 detik)
**[Cue Visual]:** Tampilkan Slide 20, arahkan kursor sebentar ke kotak GitHub dan Referensi Utama.

> "Sebagai penutup, **AegisFlight** membuktikan secara kuantitatif kelayakan kasus studi Big Data 4V pada ruang udara Asia Tenggara — sekaligus memadukan arsitektur Lambda lima layer, optimasi penyimpanan *polyglot*, dan analitik hingga tingkat preskriptif yang siap dibangun *end-to-end* menuju UAS.
>
> Seluruh spesifikasi sistem, referensi teknis OpenSky, Open-Meteo, Apache Kafka, Spark, dan HBase, serta kode proyek kami tersedia terbuka pada repository GitHub **`github.com/mrshlaf/aegisflight`**.
>
> Sekian presentasi *Progress Report* dari Kelompok 9. Terima kasih banyak atas perhatian Pak Gde dan teman-teman. Selamat malam."

---

## Checklist Cepat Sebelum Submit EMAS3 (Deadline Malam Ini, 29 Nov 23.59 WIB)

1. **Rekam Presentasi:** Bagikan layar `Group_9_AegisFlight_Topic14_Final.pptx` (mode *Slide Show* / F5) via Zoom / OBS / Google Meet bersama 4 anggota, bacakan skrip di atas (~11–12 menit).
2. **Upload ke YouTube:** Set visibilitas ke **Unlisted** (atau **Public**) agar dosen bisa langsung membuka link-nya.
3. **Update Slide 20 PPTX:** Buka `Group_9_AegisFlight_Topic14_Final.pptx` → ganti teks `https://youtube.com` di Slide 20 dengan link YouTube asli → tekan **Save** (dan ekspor ulang PDF jika ingin mengumpulkan PDF juga).
4. **Submit di EMAS3 Topic 14:** Upload file `Group_9_AegisFlight_Topic14_Final.pptx` + tempel link YouTube di kolom teks/komentar submission sebelum **23.59 WIB**.
