# PID-C-3B — Irigasi Lahan Terbuka

Repositori proyek akhir Pengolahan dan Integrasi Data, Topik 3 Varian B. Sistem mensimulasikan sensor tanah, stasiun cuaca, dan katup irigasi untuk menghitung defisit air serta memberi rekomendasi irigasi.

> **Status:** implementasi T1–T6 tersedia. T7 berfokus pada integrasi, verifikasi hasil, dan kelengkapan berkas pengumpulan; hasil aktual dan batas verifikasinya dicatat di [`laporan/laporan.md`](laporan/laporan.md).

## Mulai dari sini

- [Spesifikasi proyek dan pembagian kerja](https://github.com/R41ZzZ/PID-C-3B/issues/7)
- [Tiket implementasi](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent)
- [Panduan anggota: mulai dari nol](PANDUAN_ANGGOTA.md)
- [Dokumen tugas lengkap](README%20TUGAS%20.md), [Topik 3](TOPIK-3.md), dan [rubrik penilaian](RUBRIK.md)

Tiket kerja resmi disimpan di **GitHub Issues**. Folder `.scratch/` hanya berisi pintasan dan catatan, bukan salinan tiket. Sebelum mulai, buka tiket yang ditugaskan kepadamu dan pastikan semua tiket penghalangnya sudah selesai.

## Sistem

```text
Simulator Python → MQTT → Kafka → Spark Structured Streaming → peringatan dan ringkasan
                              ├→ MongoDB (data mentah)
                              └→ Grafana (waktu nyata)

MySQL (data induk) → Airflow + Pandas (ETL dan pemeriksaan mutu data)
                   → PostgreSQL (skema bintang) → Grafana (data historis)
```

### Lingkup data yang disepakati

- 6 blok, 12 perangkat sensor tanah, 2 stasiun cuaca, dan 6 katup.
- Setiap blok memiliki 2 sensor tanah; masing-masing melaporkan kedalaman 10, 30, dan 60 cm.
- Alur waktu nyata sekitar 1 pesan/detik/perangkat; pengisian histori 7 hari menggunakan 1 sampel/menit/perangkat.
- Data bermasalah yang disimulasikan: nilai kosong (`null`), nilai mustahil, dan format/zona waktu yang tidak konsisten.
- Rekomendasi memakai Hargreaves dan neraca air harian; hujan menunda rekomendasi.
- Grafana menampilkan ringkasan 5/30 menit dan data historis per blok.

## Pembagian kerja

| Anggota | Fokus | Tiket utama | Beban perkiraan |
|---|---|---|---:|
| A — Muhammad Raiz Belyaa (`R41ZzZ`) | Simulator, penerimaan data, dan data induk | [#8](https://github.com/R41ZzZ/PID-C-3B/issues/8), [#9](https://github.com/R41ZzZ/PID-C-3B/issues/9) | 11 poin |
| B — Michella Alya Carol (`michellalyha`) | Pemrosesan aliran, peringatan, dan rekomendasi irigasi | [#10](https://github.com/R41ZzZ/PID-C-3B/issues/10), [#11](https://github.com/R41ZzZ/PID-C-3B/issues/11) | 11 poin |
| C — Adinda Eka Suja Pertiwi (`sujadinda312`) | Mutu data, ETL, gudang data, dan histori | [#12](https://github.com/R41ZzZ/PID-C-3B/issues/12), [#13](https://github.com/R41ZzZ/PID-C-3B/issues/13) | 11 poin |
| A, B, C | Penggabungan dan demonstrasi akhir | [#14](https://github.com/R41ZzZ/PID-C-3B/issues/14) | Bersama |

Pembagian pada tabel adalah rencana kelompok dan tiket sudah ditugaskan kepada anggota yang tercantum. Periksa bagian **Assignees** (anggota yang ditugaskan) dan **Blocked by** (tiket penghalang) pada setiap tiket untuk melihat status terbaru. Poin menunjukkan perkiraan beban relatif, bukan jam kerja.

## Tahapan hasil

1. **Kontrak dan lingkungan siap — A memimpin:** format pesan dan data awal MySQL tersedia; layanan Compose dapat dimulai.
2. **Alur waktu nyata terbukti — B memimpin:** 20 perangkat mengalir melalui MQTT/Kafka, Spark, peringatan, dan MongoDB.
3. **Data historis dan tantangan khas terbukti — C memimpin:** pengisian histori 7 hari, laporan mutu data, kueri PostgreSQL, dan skenario rekomendasi berjalan.
4. **Siap dikumpulkan — bersama:** Grafana, laporan, demonstrasi, dan petunjuk menjalankan ulang sistem lengkap.

Tahapan ini berbasis hasil, bukan jadwal mingguan. Ketentuan penilaian resmi tetap mengikuti dokumen tugas dan rubrik dosen.

## Struktur repositori

```text
.
├── README.md                 # halaman awal pengerjaan
├── PANDUAN_ANGGOTA.md        # petunjuk kerja untuk anggota kelompok
├── README TUGAS .md          # instruksi tugas dari dosen
├── TOPIK-3.md                # studi kasus Topik 3
├── RUBRIK.md                 # kriteria penilaian
├── AGENTS.md                 # petunjuk untuk skill engineering
├── CONTEXT.md                # istilah domain proyek
├── .env.example              # nama variabel lokal tanpa rahasia
├── .scratch/README.md        # pintasan ke GitHub Issues
├── laporan/
│   └── laporan.md            # laporan dan hasil pengujian
├── config/                   # seed dan konfigurasi simulator
├── dags/                     # DAG Airflow
├── docs/agents/              # pengaturan tiket dan panduan istilah proyek
├── refleksi/                 # refleksi per anggota
├── sql/mysql/                # skema dan seed data master
├── sql/postgres/             # skema gudang data
└── src/
    ├── simulator/            # A
    ├── bridge/                # A
    ├── streaming/             # pemrosesan aliran — B
    ├── quality/               # C
    ├── etl/                   # C
    └── dashboard/             # tampilan waktu nyata — B; historis — C
```

Folder komponen berisi implementasi anggota A, B, dan C. Jangan masukkan kata sandi pribadi, lingkungan Python, volume basis data, atau data histori hasil pembuatan ke Git.

## Berkas pengumpulan

- `docker-compose.yml` dan README dengan langkah menjalankan dari awal.
- [Laporan](laporan/laporan.md) berisi arsitektur, hasil run yang diverifikasi, dan batasan verifikasi yang masih tersisa.
- `slides.pdf` (sumber yang dapat diedit: `slides.html`), tautan video demonstrasi maksimal 5 menit di [`video-demo.link`](video-demo.link), serta refleksi tiap anggota.
- Gunakan [template refleksi](refleksi/TEMPLATE.md). Salin menjadi satu berkas per anggota setelah nama/NIM ditetapkan.

Laporan akhir wajib memuat arsitektur, format pesan, skema bintang, jumlah data bermasalah yang disisipkan dan terdeteksi, hasil tantangan khas, sedikitnya tiga temuan berbasis data, serta bagian penggunaan AI.

## Menjalankan sistem (T1–T7)

### 1. Uji unit lokal ringan (tanpa Docker)

PySpark lokal dipatok ke **4.3.0** di `requirements-spark.txt`, selaras dengan image Spark; `requirements.txt` tetap untuk layanan Python non-Spark agar tidak memasang Spark ke image API. Spark 4.3.0 memerlukan Python 3.11 atau lebih baru dan Java 17 atau lebih baru. Pada Windows, pastikan `JAVA_HOME` menunjuk ke JDK 17+ dan `bin`-nya ada di `PATH`; arahkan worker PySpark ke interpreter environment proyek.

Untuk memeriksa kontrak simulator (1 perangkat & 20 perangkat), seed MySQL, injeksi data kotor & manifest, mode backfill 7 hari, routing bridge, agregasi Spark, API ringkasan/rekomendasi, ETL warehouse, dan provisioning Grafana tanpa menyalakan Docker:

```sh
python -m venv .venv
# Linux/macOS:
.venv/bin/python -m pip install \
  -r requirements.txt \
  -r requirements-airflow.txt \
  -r requirements-spark.txt
PYTHONPATH=src .venv/bin/python -m unittest \
  tests.test_simulator_cli \
  tests.test_simulator_fleet \
  tests.test_simulator_faults_backfill \
  tests.test_data_quality \
  tests.test_mysql_seed \
  tests.test_bridge_routing \
  tests.test_bridge_ready \
  tests.test_soil_summary \
  tests.test_soil_validation \
  tests.test_spark_summary_validation \
  tests.test_soil_alert_state \
  tests.test_water_balance \
  tests.test_mongo_summary \
  tests.test_streaming_job \
  tests.test_realtime_api \
  tests.test_grafana_provisioning \
  tests.test_compose_t1 \
  tests.test_compose_t2 \
  tests.test_historical_etl \
  tests.test_compose_t6 \
  tests.test_demo_signature -v
```

Di Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install `
  -r requirements.txt `
  -r requirements-airflow.txt `
  -r requirements-spark.txt
$env:JAVA_HOME = "C:\path\to\jdk-17"
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
$env:PYSPARK_PYTHON = (Resolve-Path .\.venv\Scripts\python.exe).Path
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m unittest `
  tests.test_simulator_cli `
  tests.test_simulator_fleet `
  tests.test_simulator_faults_backfill `
  tests.test_data_quality `
  tests.test_mysql_seed `
  tests.test_bridge_routing `
  tests.test_bridge_ready `
  tests.test_soil_summary `
  tests.test_soil_validation `
  tests.test_spark_summary_validation `
  tests.test_soil_alert_state `
  tests.test_water_balance `
  tests.test_mongo_summary `
  tests.test_streaming_job `
  tests.test_realtime_api `
  tests.test_grafana_provisioning `
  tests.test_compose_t1 `
  tests.test_compose_t2 `
  tests.test_historical_etl `
  tests.test_compose_t6 `
  tests.test_demo_signature -v
```

### 2. Membuat histori backfill 7 hari & manifest data kotor (lokal)

Menghasilkan 7 hari data historis (1 sampel/menit × 20 perangkat = 201.600 event) beserta manifest hitungan kesalahan ke `data/generated/`:

```sh
PYTHONPATH=src .venv/bin/python -m simulator \
  --mode backfill \
  --days 7 \
  --seed 42 \
  --run-id backfill-7d \
  --output data/generated/backfill_7d.jsonl \
  --manifest data/generated/backfill_7d.manifest.json
```

### 3. Menjalankan alur live 20 perangkat dengan Docker Compose

Salin `.env.example` menjadi `.env` (opsional; nilai bawaan lokal dipakai bila `.env` belum dibuat), lalu jalankan:

```sh
docker compose up --build -d
```

Layanan yang berjalan meliputi `mysql` (otomatis terisi skema & seed 6 blok + 20 perangkat dari `sql/mysql/`), `mosquitto`, `kafka`, `mongodb`, `bridge`, `simulator` (`--mode live`, 20 perangkat @ ~1 pesan/detik/perangkat + manifest di `data/generated/live_manifest.json`), `spark-summary`, `realtime-api`, `postgres`, `airflow`, dan `grafana`. Spark menjalankan query window 5 dan 30 menit secara independen, menggunakan watermark 10 menit, dan menyimpan summary per durasi. Named volume Docker `pidc3b-spark-checkpoints` dipasang di `/var/lib/pidc3b/checkpoints`; checkpoint query baru berada di `soil-summaries-5m-v2` dan `soil-summaries-30m-v1` agar state lama tidak digunakan ulang. Warehouse PostgreSQL memakai named volume `pidc3b-postgres-data`; metadata Airflow dan berkas hasil backfill disimpan pada volume terpisah. Airflow memakai `LocalExecutor` dengan paralelisme maksimum 2 task, satu proses parsing DAG, dua worker webserver, dan batas memori 2 GiB untuk menekan penggunaan sumber daya lokal.

Checkpoint lama sebelumnya berada di `/tmp` dalam container dan tidak memiliki volume persisten. Query baru tidak membaca atau menyalinnya. Karena itu, pembuatan ulang container lama juga membuang filesystem layer yang memuat checkpoint tersebut. Jika checkpoint lama perlu disimpan untuk rollback/arsip, salin secara manual dari container lama **sebelum** Compose membuat ulang container.

- **API ringkasan 5 menit (default):** `http://127.0.0.1:8000/api/soil-summaries`
- **API ringkasan 30 menit:** `http://127.0.0.1:8000/api/soil-summaries?window_duration=30m`
- **API alert aktif:** `http://127.0.0.1:8000/api/soil-alerts`
- **API neraca air & rekomendasi harian:** `http://127.0.0.1:8000/api/irrigation-recommendations`
- **Dashboard Grafana real-time:** `http://127.0.0.1:3000`
- **UI Airflow:** `http://127.0.0.1:8080`
- **Dashboard historis Grafana:** pilih **PID-C-3B - Histori dan Mutu Data** di folder PID-C-3B
- **Menghentikan seluruh layanan tanpa menghapus container, database, atau volume:** `docker compose stop`
- Jangan gunakan `docker compose down` jika ingin mempertahankan data MongoDB: MongoDB tidak memakai named volume pada Compose utama, sehingga penghapusan container juga menghapus data lokalnya.

Untuk memicu demonstrasi cepat **Alert Kelembapan Aktif** (`low_moisture` pada `BLK-03` 10 cm dan `high_moisture` pada `BLK-04` 60 cm) sekaligus **ketiga status rekomendasi neraca air harian** (`not_needed`, `recommended` beserta liter air, dan `deferred_rain`) langsung ke alur MQTT → Kafka → Spark → Grafana tanpa menunggu pergantian hari penuh:

```sh
docker compose exec simulator python -m simulator \
  --mode demo-signature \
  --mqtt-host mosquitto \
  --mqtt-port 1883 \
  --quiet
```

### 4. Menjalankan T6: backfill tujuh hari dan warehouse

1. Pastikan `.env` berasal dari `.env.example` dan hanya berisi kredensial lokal.
2. Jalankan layanan yang dibutuhkan (Compose juga memulai dependensi MySQL, PostgreSQL, MongoDB, API, dan Grafana):

   ```sh
   docker compose up --build -d airflow grafana
   ```

3. Buka UI Airflow, masuk menggunakan kredensial lokal yang ditampilkan saat service pertama kali berjalan, lalu unpause DAG `t6_historical_warehouse` dan pilih **Trigger DAG**. DAG membuat 201.600 event pada satu sampel/menit/perangkat, menulis manifest, memeriksa kualitas per run, membaca seed MySQL, dan memuat fact/dimensi PostgreSQL.
4. Tunggu task `load_warehouse` berstatus **success**. Dashboard Grafana historis menyediakan pemilih run untuk melihat tren kelembapan, menit di luar rentang per hari lokal, volume rekomendasi dibanding aktual, serta ringkasan mutu data.
5. Untuk kueri SQL langsung, ganti nilai `run_id` pada berkas di `sql/postgres/queries/` dengan run yang ditampilkan Airflow (`01_blocks_out_of_range.sql` merinci menit di luar rentang per kedalaman, sedangkan `04_blocks_out_of_range_daily_summary.sql` menyajikan batas *block-minute* harian ≤ 1.440 menit/hari berdampingan dengan total *menit-kedalaman*). Output dan metadata database berada pada named volume Docker, bukan di Git.

### 5. Memeriksa kesiapan layanan

Periksa status healthcheck tanpa menghapus atau membuat ulang volume:

```sh
docker compose ps
```

Pastikan layanan berstatus `healthy`; simulator dinyatakan sehat jika manifest live terus diperbarui, sedangkan Spark diperiksa berdasarkan proses `SparkSubmit`. API health dapat diperiksa melalui `http://127.0.0.1:8000/health`, dan Grafana melalui `http://127.0.0.1:3000/api/health`.

Perintah alternatif untuk membuka DAG secara manual:

```sh
docker compose exec airflow airflow dags unpause t6_historical_warehouse
docker compose exec airflow airflow dags trigger t6_historical_warehouse
docker compose logs -f airflow
```

### 6. Verifikasi T7 terisolasi (opsional)

Jika port atau layanan standar sudah digunakan aplikasi lain, jalankan salinan stack dengan port dan named volume terpisah. Ini tidak menyentuh database/volume standar. MongoDB validasi tetap berada di container, jadi gunakan `stop` (bukan `down`) jika datanya perlu dipertahankan. Overlay menggunakan fitur Compose `!override` (Docker Compose 2.24.4 atau lebih baru). Dari root repository:

```sh
docker compose -p pidc3b-t7-validation \
  -f docker-compose.yml -f docker-compose.validation.yml \
  up --build -d
docker compose -p pidc3b-t7-validation \
  -f docker-compose.yml -f docker-compose.validation.yml ps
```

UI tersedia di `http://127.0.0.1:8180` (Airflow), `http://127.0.0.1:3100` (Grafana), dan API di `http://127.0.0.1:8100`. Untuk menjalankan backfill tujuh hari di warehouse:

```sh
docker compose -p pidc3b-t7-validation \
  -f docker-compose.yml -f docker-compose.validation.yml \
  exec airflow airflow dags unpause t6_historical_warehouse
docker compose -p pidc3b-t7-validation \
  -f docker-compose.yml -f docker-compose.validation.yml \
  exec airflow airflow dags trigger t6_historical_warehouse
```

Setelah pemeriksaan, gunakan `stop` agar container, data MongoDB, dan volume validasi tetap ada:

```sh
docker compose -p pidc3b-t7-validation \
  -f docker-compose.yml -f docker-compose.validation.yml stop
```

## Pengaturan lokal

Jika layanan nanti memerlukan pengaturan lokal, salin `.env.example` menjadi `.env`. Jangan masukkan `.env` ke Git; hanya `.env.example` yang boleh dibagikan.
