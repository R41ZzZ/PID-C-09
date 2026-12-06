# Laporan Proyek Akhir PID — Topik 3B (Irigasi Lahan Terbuka)

> **Status dokumen:** Integrasi T7 telah diverifikasi penuh pada Docker Compose lokal — meliputi 11 layanan `healthy`, run Airflow/PostgreSQL (`backfill-7d-20261206T100823Z` & `backfill-7d-20261205T000000Z` pada jadwal `@daily`), uji live `--mode demo-signature` (alert `low_moisture` + `high_moisture` dan ketiga status rekomendasi), serta **pemeriksaan visual di browser pada kedua dashboard Grafana** (Real-Time dan Historis). Seluruh berkas pengumpulan akhir lengkap: `slides.pdf`/`slides.html`, `video-demo.link`, dan refleksi individu Anggota A, B, serta C.

## Identitas Kelompok

- **Kelompok:** PID-C-3B
- **Topik & Varian:** Topik 3 — Smart Greenhouse / Precision Agriculture (Varian B: Irigasi Lahan Terbuka)
- **Anggota:**
  - **A — Muhammad Raiz Belyaa (`R41ZzZ`):** Simulator 20 perangkat, backfill 7 hari, injeksi data kotor & manifest, bridge MQTT → Kafka + MongoDB raw, master data MySQL, fondasi Docker Compose (`#8`, `#9`).
  - **B — Michella Alya Carol (`michellalyha`):** Spark Structured Streaming (window 5 & 30 menit, validasi fisik, alert real-time), perhitungan ET Hargreaves–Samani & neraca air harian, rekomendasi irigasi, panel real-time Grafana (`#10`, `#11`).
  - **C — Adinda Eka Suja Pertiwi (`sujadinda312`):** Pemeriksaan & laporan mutu data Pandas, normalisasi UTC & karantina, star schema PostgreSQL, DAG Airflow backfill 7 hari, panel historis Grafana (`#12`, `#13`).
  - **Integrasi & Demo Akhir (`#14`):** Dikerjakan bersama (A, B, C).

---

## Ringkasan proyek

Proyek ini membangun pipeline pengolahan dan integrasi data *end-to-end* untuk sistem **Irigasi Lahan Terbuka** berbasis simulasi perangkat IoT tanpa perangkat keras fisik. Pengelola lahan perlu memantau kelembapan dan suhu tanah pada beberapa kedalaman secara *real-time*, mendeteksi kondisi keluar dari rentang normal (15–45% VWC), menjaga kualitas data dari gangguan sensor/jaringan, serta menghasilkan rekomendasi volume irigasi harian berdasarkan neraca air lahan dan kondisi hujan.

Sistem dijalankan secara lokal menggunakan **Docker Compose** tanpa layanan cloud berbayar dan menggabungkan jalur pemrosesan *streaming* (MQTT, Kafka, Spark Structured Streaming, MongoDB, Grafana) dengan jalur *batch* historis (MySQL, Pandas, Airflow, PostgreSQL Star Schema, Grafana).

---

## Arsitektur dan alur data

### Diagram alur data

```mermaid
flowchart LR
    SIM["Simulator Python<br/>(20 perangkat + 3 data kotor + manifest)"] -->|MQTT| MQTT["Mosquitto Broker"]
    MQTT --> BRIDGE["MQTT-Kafka Bridge"]
    BRIDGE -->|Raw JSON unchanged| MONGO_RAW[("MongoDB<br/>telemetry_raw")]
    BRIDGE -->|Topic pidc3b.telemetry.v1<br/>key = device_id| KAFKA["Apache Kafka<br/>(KRaft)"]

    KAFKA --> SPARK["Spark Structured Streaming<br/>(Window 5m & 30m + Alert + Neraca Air Harian)"]
    SPARK -->|Upsert| MONGO_SUM[("MongoDB<br/>soil_summaries_5m/30m, soil_alerts,<br/>water_balances_daily & irrigation_recommendations")]
    MONGO_SUM --> API["Realtime HTTP API<br/>(port 8000)"]
    API --> GRAFANA["Grafana Dashboard<br/>(Real-time & Historis)"]

    MYSQL[("MySQL Master Data<br/>6 blok, 20 perangkat, konfigurasi irigasi")] --> AIRFLOW["Airflow DAG<br/>(Generate Backfill + ETL Pandas + Data Quality)"]
    SIM -.->|Backfill 7 hari JSONL + Manifest| AIRFLOW
    AIRFLOW --> PG[("PostgreSQL Warehouse<br/>Star Schema")]
    PG --> GRAFANA
```

### Penjelasan perjalanan data

1. **Pembangkitan data (*Simulator*):** `src/simulator/` mensimulasikan 20 perangkat pada 6 blok lahan dengan pola harian (`Asia/Jakarta`), menyisipkan 3 jenis data kotor secara terkontrol, dan mencatat jumlah kesalahan yang disisipkan pada berkas manifest terpisah.
2. **Penerimaan & Penyimpanan Mentah (*Ingestion & Raw Storage*):** Pesan JSON dikirim melalui broker MQTT (`mosquitto`) lalu dibaca oleh `src/bridge/mqtt.py`. Setiap pesan disimpan apa adanya (*tanpa normalisasi*) ke koleksi MongoDB `telemetry_raw` dan diteruskan ke Kafka topic `pidc3b.telemetry.v1` dengan key `device_id`.
3. **Pemrosesan Aliran (*Stream Processing*):** `src/streaming/job.py` menjalankan tiga kueri Spark Structured Streaming secara independen: ringkasan kelembapan/suhu tanah window 5 menit dan 30 menit (watermark 10 menit, `outputMode("update")`, validasi fisik per field, pembobotan setara dua probe, serta evaluasi alert `< 15%` dan `> 45%`) dan agregasi neraca air harian berbasis kalender lokal WIB (`startTime="17 hours"`, `outputMode("append")`). Hasilnya disimpan di MongoDB pada koleksi `soil_summaries_5m`, `soil_summaries_30m`, `soil_alerts`, `water_balances_daily`, dan `irrigation_recommendations`.
4. **Penyajian Real-Time:** `src/dashboard/realtime_api.py` mengekspos koleksi ringkasan dan alert melalui HTTP JSON (`GET /api/soil-summaries`, `GET /api/soil-alerts`) untuk dibaca otomatis oleh Grafana (`config/grafana/`).
5. **Data Induk, ETL Batch, dan Gudang Data:** Data referensi lahan dan perangkat disimpan di MySQL (`sql/mysql/`). Jalur batch Airflow + Pandas memvalidasi data histori 7 hari, menormalisasi timestamp ke UTC (atau mengarantina yang tidak valid), membandingkan temuan mutu data dengan manifest simulator, lalu memuat hasilnya ke skema bintang PostgreSQL untuk panel historis Grafana.

### Pemetaan komponen Core Stack

| Komponen | Teknologi | Lokasi utama di repo | Status implementasi |
|---|---|---|---|
| Simulator & Backfill | Python (`src/simulator/`) | `fleet.py`, `faults.py`, `runner.py` | Selesai (`#8`, `#9`) |
| Ingestion Bridge | Mosquitto + Python → Kafka | `config/mosquitto.conf`, `src/bridge/` | Selesai (`#8`, `#9`) |
| Raw Storage | MongoDB 7.0 (`telemetry_raw`) | `src/bridge/mongo.py` | Selesai (`#8`, `#9`) |
| Master Data | MySQL 8.4 (`pid_c_3b`) | `sql/mysql/01_schema.sql`, `02_seed.sql` | Selesai (`#9`) |
| Stream Processing | Spark Structured Streaming (PySpark 4.3.0) | `src/streaming/` (`spark_summary.py`, `water_balance.py`, `job.py`) | Window 5m/30m dan alert aktif; neraca air harian membaca konfigurasi farm dan blok dari MySQL saat job dimulai |
| Batch ETL & Data Quality | Pandas + Airflow DAG | `src/quality/`, `src/etl/`, `dags/` | T5/T6 digabung melalui PR #23/#24; run backfill tujuh hari berhasil membandingkan hasil DQ dengan manifest |
| Data Warehouse | PostgreSQL (Star Schema) | `sql/postgres/` | Run T6 memuat fakta dan dimensi PostgreSQL; dashboard historis memakai pemilih `run_id` |
| Dashboard | Grafana 11.3.0 + Realtime API/PostgreSQL | `src/dashboard/`, `config/grafana/` | Konfigurasi dashboard menyediakan panel real-time ringkasan, alert, neraca air/rekomendasi, serta dashboard historis warehouse; hasil render setelah perubahan ini belum diuji melalui UI |

---

## Perangkat dan format pesan

### Daftar perangkat dan parameter master data (MySQL)

Skema dan seed awal didefinisikan di `sql/mysql/01_schema.sql` dan `sql/mysql/02_seed.sql` dengan total **20 perangkat** yang tersebar pada **6 blok irigasi** (`BLK-01` s.d. `BLK-06`):

| Jenis perangkat (`device_type`) | Jumlah | Konvensi `device_id` | `zone_id` | Parameter yang dilaporkan |
|---|---:|---|---|---|
| Sensor tanah (`soil_sensor`) | 12 (2 per blok) | `SOIL-BLK-01-A/B` .. `SOIL-BLK-06-A/B` | `BLK-01` .. `BLK-06` | `depth_readings` pada kedalaman `10`, `30`, `60 cm` (`moisture_pct`, `soil_temp_c`) |
| Stasiun cuaca (`weather_station`) | 2 | `WEATHER-01`, `WEATHER-02` | `FARM` | `air_temp_c`, `humidity_pct`, `wind_ms`, `rain_mm`, `solar_wm2` |
| Katup irigasi (`irrigation_valve`) | 6 (1 per blok) | `VALVE-BLK-01` .. `VALVE-BLK-06` | `BLK-01` .. `BLK-06` | `valve_open`, `flow_lpm` |

Parameter konfigurasi lahan di MySQL (`farm_config` dan `blocks`):
- **Lintang lahan:** `-6,2°` (`Asia/Jakarta`)
- **Luas setiap blok:** `100 m²`
- **Efisiensi irigasi:** `0,80`
- **Ambang defisit awal:** `10 mm` per blok
- **Rentang kelembapan normal:** `15% – 45% VWC` (inklusif)
- **Pemetaan stasiun cuaca:** `WEATHER-01` melayani `BLK-01`, `BLK-02`, `BLK-03`; `WEATHER-02` melayani `BLK-04`, `BLK-05`, `BLK-06`.

Pola simulasi harian memodelkan radiasi matahari `0 W/m²` di malam hari dan memuncak siang hari, variasi suhu udara dan kelembapan diurnal, jendela hujan berkala, pembukaan katup irigasi saat blok kering (ditunda saat hujan), serta kelembapan tanah yang menurun bertahap akibat penguapan lalu meningkat kembali setelah hujan atau irigasi. Laju *live* berjalan sekitar **1 pesan/detik/perangkat** (20 pesan/detik), sedangkan mode *backfill* menghasilkan **7 hari data historis** pada 1 sampel/menit/perangkat (`7 × 1.440 × 20 = 201.600` event).

### Format pesan (Kontrak `schema_version: "1.0"`)

Semua perangkat memakai amplop JSON seragam (`schema_version`, `device_id`, `device_type`, `zone_id`, `timestamp`, `data`) pada topic Kafka `pidc3b.telemetry.v1` dengan key `device_id`.

**1. Sensor tanah (`soil_sensor`):**
```json
{
  "schema_version": "1.0",
  "device_id": "SOIL-BLK-01-A",
  "device_type": "soil_sensor",
  "zone_id": "BLK-01",
  "timestamp": "2026-12-01T09:15:02Z",
  "data": {
    "depth_readings": [
      { "depth_cm": 10, "moisture_pct": 32.1, "soil_temp_c": 23.8 },
      { "depth_cm": 30, "moisture_pct": 35.3, "soil_temp_c": 23.2 },
      { "depth_cm": 60, "moisture_pct": 38.4, "soil_temp_c": 22.9 }
    ]
  }
}
```

**2. Stasiun cuaca (`weather_station`):**
```json
{
  "schema_version": "1.0",
  "device_id": "WEATHER-01",
  "device_type": "weather_station",
  "zone_id": "FARM",
  "timestamp": "2026-12-01T09:15:00Z",
  "data": {
    "air_temp_c": 31.1,
    "humidity_pct": 59.4,
    "wind_ms": 2.45,
    "rain_mm": 0.0,
    "solar_wm2": 584.2
  }
}
```

**3. Katup irigasi (`irrigation_valve`):**
```json
{
  "schema_version": "1.0",
  "device_id": "VALVE-BLK-01",
  "device_type": "irrigation_valve",
  "zone_id": "BLK-01",
  "timestamp": "2026-12-01T09:15:00Z",
  "data": {
    "valve_open": false,
    "flow_lpm": 0.0
  }
}
```

---

## Skema bintang gudang data

DDL PostgreSQL tersedia di `sql/postgres/01_warehouse.sql`. Grain fakta dan dimensinya:

- `fact_block_hourly`: satu baris per run, blok, jam lokal, dan kedalaman; memuat rata-rata kelembapan/suhu, jumlah sampel valid, serta menit di luar rentang per kedalaman. Nilai per menit dirata-ratakan antarprobe yang valid sebelum agregasi per jam.
- `fact_irrigation_actual_hourly`: satu baris per run, blok, katup, dan jam; volume aktual adalah jumlah `flow_lpm × durasi_sampel/60` hanya ketika `valve_open` benar. Backfill memakai interval sampel 60 detik.
- `fact_irrigation_recommendation`: satu baris per run, blok, dan hari lokal; status mengikuti `calculate_daily_water_balances` Anggota B (`not_needed`, `recommended`, atau `deferred_rain`).
- `fact_data_quality_run`: satu baris per run dan jenis gangguan; membandingkan jumlah manifest, terdeteksi, terlewat, dan terdeteksi berlebih.
- Dimensi: `dim_time` (jam UTC beserta tanggal/jam lokal), `dim_block` (seed MySQL), `dim_device` (seed MySQL), dan `dim_depth` (10/30/60 cm).

Fact menyimpan `run_id`; pemuatan ulang run yang sama mengganti fakta run tersebut dalam transaksi dan tidak mencampur hasil backfill lain. Kueri analisis disimpan di `sql/postgres/queries/`.

---

## Mutu data

### Mekanisme injeksi dan penanganan

Simulator (`src/simulator/faults.py`) menyisipkan **3 jenis data kotor** dengan persentase yang dapat diatur (`--null-rate`, `--impossible-rate`, `--timestamp-rate`, default masing-masing `1%`):

1. **Nilai kosong (`null_measurement`):** mengganti satu field pengukuran numerik menjadi `null` sambil mempertahankan field valid lainnya pada event yang sama.
2. **Nilai di luar batas fisik (`impossible_value`):** menyisipkan nilai mustahil seperti `moisture_pct` `125.0%` atau `-8.5%`, `soil_temp_c` `95.0 °C`, `humidity_pct` `142.0%`, `solar_wm2` `-45.0`, `air_temp_c` `88.0 °C`, atau `flow_lpm` `-15.0`.
3. **Format/zona waktu tidak konsisten (`inconsistent_timestamp`):** mengganti timestamp UTC ISO menjadi salah satu dari 4 variasi: ISO ber-offset WIB (`+07:00`), epoch detik (`"1796116500"`), format tanggal lokal (`DD/MM/YYYY HH:MM:SS WIB`), atau string rusak (`"INVALID_TIMESTAMP_PAYLOAD"`) untuk menguji karantina.

Event telemetri **tidak pernah diberi penanda injeksi khusus**. Jumlah pasti kesalahan yang disisipkan ditulis ke berkas manifest JSON terpisah per `run_id`.
- **Di jalur streaming (`src/streaming/spark_summary.py` & `src/quality/soil_validation.py`):** field di luar batas fisik (`moisture_pct` di luar `0–100%`, `soil_temp_c` di luar `-10–60 °C`) dan `null` disaring secara terpisah agar field valid lain tetap terhitung; timestamp diparsing aman dengan `try_to_timestamp` sementara data mentah tetap disimpan utuh di MongoDB `telemetry_raw`.
- **Di jalur batch (`#12` / `#13`):** ETL Pandas memakai `quality.data_quality.process_quality_run` per chunk, sehingga timestamp yang dapat diparse menjadi UTC, timestamp rusak dikeluarkan dari fakta dan dihitung sebagai karantina, nilai null/tidak fisik dikecualikan per field, dan jumlah temuan dibandingkan dengan manifest. Payload JSONL mentah tidak ditimpa.

### Ringkasan perbandingan mutu data (Backfill 7 hari)

Run Airflow `backfill-7d-20261206T100823Z` menghasilkan **201.600 event**. Angka manifest dan temuan cocok untuk semua jenis gangguan; tidak ada temuan yang terlewat atau terdeteksi berlebih.

| Jenis masalah | Disisipkan | Ditemukan | Terlewat | Penanganan |
|---|---:|---:|---:|---|
| Nilai kosong (`null`) | 2.016 | 2.016 | 0 | Dikecualikan dari agregasi per field; field valid lain dipertahankan |
| Nilai di luar batas fisik | 2.042 | 2.042 | 0 | Disaring per field (`0–100%` moisture, `-10–60 °C` suhu tanah, dll.) |
| Format atau zona waktu tidak konsisten | 2.029 | 2.029 | 0 | Format yang dapat diparse dinormalisasi ke UTC; format rusak dikarantina |

ETL memuat **3.024** fakta kelembapan, **1.008** fakta irigasi aktual, dan **42** fakta rekomendasi. Ketiga jenis hitungan data quality pada tabel disimpan per run di PostgreSQL dan ditampilkan pada panel historis.

*Catatan observasi uji live awal T2 (`run_id: live-20dev-seed42`, `total_events: 8.620`):* manifest mencatat penyisipan `null_measurement: 86`, `impossible_value: 103`, dan `inconsistent_timestamp: 73` (`wib_offset_iso: 15`, `epoch_seconds: 16`, `slash_local: 18`, `unparseable: 24`), seluruhnya tersimpan utuh di `telemetry_raw` tanpa menghentikan pipeline streaming.

---

## Hasil tantangan khas Topik 3B

Mesin hitung Hargreaves–Samani, neraca air harian WIB, serta penyimpanan hasil di MongoDB berjalan pada jalur Spark. Konfigurasi lintang dan blok untuk jalur streaming dibaca dari MySQL saat job dimulai. Panel Grafana real-time menampilkan status harian, defisit, hujan, ET₀, dan volume rekomendasi. Hasil uji deterministik di bawah adalah **uji unit**, bukan klaim bahwa ketiga skenario telah dihasilkan oleh simulator live.

Aturan penjadwalan irigasi berbasis neraca air harian yang disepakati (spesifikasi `#3` & `#7`) dan diimplementasikan pada `src/streaming/water_balance.py`:
- **Evapotranspirasi harian (`ET₀`):** rumus Hargreaves–Samani (FAO-56 Bab 3, Persamaan 52) memakai suhu minimum, maksimum, rata-rata harian lokal (`Asia/Jakarta`) dan radiasi ekstraterestrial `Ra` dari lintang `-6,2°` dan hari dalam tahun:
  `ET₀ = 0,0023 × (Tmean + 17,8) × sqrt(Tmax − Tmin) × (0,408 × Ra)` (mm/hari). Terverifikasi dengan contoh acuan FAO-56 (`32,2 MJ/m²/hari` pada lintang `-20°`, hari ke-246) di `tests/test_water_balance.py`.
- **Neraca air harian per blok:** jendela kalender harian mengikuti WIB (`00:00 WIB = 17:00 UTC` hari sebelumnya) dengan `defisit = max(0, defisit_kemarin + ET₀ − hujan_efektif − irigasi_efektif)` serta penyimpanan pada MongoDB `water_balances_daily` dan `irrigation_recommendations` dengan indeks unik `(block_id, day)` agar maksimal 1 rekomendasi per blok per hari.
- **Aturan rekomendasi & penundaan:** jika `defisit > ambang` (10 mm) dan `hujan_mm == 0`, sistem mengeluarkan status `recommended` dengan konversi volume `liter = (defisit − ambang) × luas_m² / efisiensi`. Jika hujan terukur (`hujan_mm > 0`), status dicatat sebagai `deferred_rain` tanpa volume rekomendasi.

| Skenario uji disepakati | Input acuan | Target keluaran | Hasil uji terarah |
|---|---|---|---|
| Di bawah ambang | Defisit kemarin 0 mm, ET₀ 5 mm, hujan 0 mm | Defisit 5 mm → tidak ada rekomendasi (`not_needed`) | Lulus unit: `not_needed`, tanpa volume |
| Melewati ambang | Defisit kemarin 15 mm, ET₀ 5 mm, hujan 0 mm | Defisit 20 mm → rekomendasi 10 mm (**1.250 L** untuk 100 m², efisiensi 0,80) | Lulus unit: `recommended`, **1.250 L** |
| Tunda karena hujan | Defisit kemarin 15 mm, ET₀ 5 mm, hujan 1 mm | Defisit sekitar 19 mm → rekomendasi ditunda (`deferred_rain`) | Lulus unit: `deferred_rain`, tanpa volume |

Catatan perhitungan: implementasi memakai fraksi hujan efektif 0,95. Karena itu, untuk hujan terukur 1 mm, defisit pada fixture terarah menjadi **19,05 mm**, bukan tepat 19 mm; status tetap `deferred_rain` sebagaimana skenario. Hasil dapat dibaca melalui `/api/irrigation-recommendations` dan panel **Neraca Air Harian & Rekomendasi Irigasi**.

Pada uji live terkontrol, **11 pesan cuaca** (termasuk marker event-time) dikirim melalui MQTT → bridge → Kafka. Spark menyimpan **21 neraca harian** untuk enam blok; endpoint API mengembalikan 21 baris: 9 `not_needed`, 9 `recommended`, dan 3 `deferred_rain`. Dua pembacaan dengan hujan 1 mm pada hari uji dijumlahkan menjadi 2 mm oleh agregasi harian, sehingga ini membuktikan penundaan live tetapi bukan signature live tepat 1 mm. Salah satu rekomendasi live untuk BLK-01 pada 2026-12-05 memiliki defisit 22,977 mm dan volume 1.622,13 L. Signature tepat 20 mm → 1.250 L tetap dibuktikan oleh unit test.

Tes unit untuk ketiga signature, penyajian endpoint rekomendasi, dan konfigurasi panel Grafana lulus. Pada verifikasi live lanjutan dengan perintah `simulator --mode demo-signature` melalui MQTT → bridge → Kafka → Spark 4.3.0 (membaca parameter lahan dari MySQL 8.4) → MongoDB → Realtime API, `/api/soil-alerts` menampilkan alert aktif `BLK-03` 10 cm (`11,8%`, `low_moisture`) dan `BLK-04` 60 cm (`47,6%`, `high_moisture`), sementara `/api/irrigation-recommendations` menampilkan **24 baris** (`BLK-01..06`, `2026-12-01..04`) mencakup ketiga status: `not_needed` (`2026-12-01..02`), `recommended` (`2026-12-03`: `452,3–467,4 L`; `2026-12-04` `BLK-04..06`: `1.233,0 L`), dan `deferred_rain` (`2026-12-04` `BLK-01..03` pada hujan `1,5 mm`). Seluruh 5 panel Dashboard Real-Time Grafana serta 4 panel Dashboard Historis (`PID-C-3B - Histori dan Mutu Data`) telah diperiksa dan diverifikasi secara visual pada browser.

---

## Temuan berdasarkan data

Temuan dari backfill sintetis seed 42 `backfill-7d-20261206T100823Z` (bukan pengukuran lahan nyata):

1. Pada **2026-11-29**, BLK-03 mencatat **1.763 menit-kedalaman** di luar rentang kelembapan, tertinggi pada agregat blok/hari dalam run.
2. Sistem mencatat **42** rekomendasi blok/hari dan semuanya `not_needed`; tidak ada volume rekomendasi pada periode itu. Katup tetap mencatat aliran aktual; maksimum harian **675,6 L** terjadi di BLK-03 pada **2026-11-26**.
3. Dari **201.600** event, seluruh **2.016 null**, **2.042 nilai mustahil**, dan **2.029 timestamp tidak konsisten** cocok dengan manifest. Untuk ketiga jenis, jumlah terlewat dan terdeteksi berlebih adalah **0**.

---

## Cara menjalankan ulang dan hasil demonstrasi

### Pengujian unit lokal (tanpa Docker)

Seluruh kontrak simulator, seed MySQL, injeksi data kotor & manifest, backfill, bridge, sink MongoDB, runner Spark, API real-time, dan provisioning Grafana dapat diverifikasi secara lokal:

```sh
python -m venv .venv
.venv/bin/python -m pip install \
  -r requirements.txt \
  -r requirements-airflow.txt \
  -r requirements-spark.txt
PYTHONPATH=src .venv/bin/python -m unittest \
  tests.test_simulator_cli \
  tests.test_simulator_fleet \
  tests.test_simulator_faults_backfill \
  tests.test_mysql_seed \
  tests.test_bridge_routing \
  tests.test_bridge_ready \
  tests.test_soil_summary \
  tests.test_soil_validation \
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

Untuk menjalankan tes Spark DataFrame, gunakan Python 3.11+ dan Java 17+; tes tersebut dilewati jika PySpark tidak tersedia.

### Menjalankan pipeline dengan Docker Compose

```sh
cp .env.example .env   # opsional; nilai placeholder lokal dipakai bila .env belum dibuat
docker compose up --build -d
```

Titik pemeriksaan layanan yang sudah terverifikasi hingga tahap T2/T3:
- **Ringkasan 5 menit (JSON):** `http://127.0.0.1:8000/api/soil-summaries`
- **Ringkasan 30 menit (JSON):** `http://127.0.0.1:8000/api/soil-summaries?window_duration=30m`
- **Alert kelembapan aktif (JSON):** `http://127.0.0.1:8000/api/soil-alerts`
- **Rekomendasi irigasi harian (JSON):** `http://127.0.0.1:8000/api/irrigation-recommendations`
- **Dashboard Grafana Real-Time:** `http://127.0.0.1:3000`
- **Dashboard Grafana Historis:** `http://127.0.0.1:3000/d/pidc3b-historical-t6`
- **Kueri ringkasan *block-minutes* harian (`<= 1.440` menit/hari):** `sql/postgres/queries/04_blocks_out_of_range_daily_summary.sql` (diverifikasi langsung di PostgreSQL bersama `01`–`03`)

### Kendala yang ditemui dan penyelesaiannya (Tahap T1–T3)

- **Ketidakcocokan versi plugin Grafana Infinity:** pemasangan tanpa versi mengunduh Infinity `4.1.8` yang memerlukan Grafana 12 (`react/jsx-runtime`), menyebabkan galat pemuatan pada Grafana `11.3.0`. Diselesaikan dengan mengunci URL rilis `v2.11.0` di `docker-compose.yml` dan menambahkan `allowedHosts` pada provisioning datasource.
- **Urutan kesiapan container saat inisialisasi pertama:** `realtime-api` dan `simulator` sempat tersambung sebelum MongoDB selesai inisialisasi user atau sebelum `bridge` selesai *subscribe* MQTT. Diselesaikan dengan healthcheck TCP/host pada MongoDB & MySQL serta berkas penanda `--ready-file` pada `on_subscribe` di `bridge`.
- **Pembobotan setara dua probe dalam mode `update` Spark:** diselesaikan pada T3 dengan satu agregasi `collect_list` diikuti fungsi native array Spark agar rata-rata per probe dihitung lebih dulu tanpa memicu chained streaming aggregation.

Run penerimaan terbaru memakai stack Compose terisolasi dengan port alternatif dan volume bernama terpisah. Setelah resource Airflow disetel untuk penggunaan lokal, seluruh **11 layanan berstatus healthy** pada pemeriksaan akhir. MongoDB menyimpan **173.211 pesan mentah dari 20 device ID**; Spark/API menghasilkan **504 ringkasan 5 menit** dan **108 ringkasan 30 menit**. Airflow menyelesaikan run `manual__2026-12-06T10:08:23+00:00` dalam sekitar **57 detik**, dengan run warehouse `backfill-7d-20261206T100823Z`: 201.600 event, 519 timestamp yang dikarantina, 3.024 fakta kelembapan, 1.008 fakta irigasi aktual, dan 42 fakta rekomendasi. DQ cocok persis dengan manifest: null 2.016, nilai mustahil 2.042, timestamp tidak konsisten 2.029; terlewat dan berlebih masing-masing 0.

Uji alert terkontrol terpisah sebelumnya menghasilkan tiga `low_moisture` melalui API setelah injeksi pesan kelembapan rendah; simulator alami pada run penerimaan terbaru tidak menghasilkan alert aktif. Seluruh 42 rekomendasi backfill berstatus `not_needed`; skenario `recommended` dan `deferred_rain` dibuktikan melalui uji live terkontrol di atas. Kafka dan Spark berstatus sehat pada pemeriksaan akhir; Spark mengalami dua restart non-OOM selama run panjang dan kembali sehat. Tidak ada Docker volume yang dihapus.

Saat uji beban awal, Airflow dengan batas 1 GiB mengalami dua penghentian proses akibat OOM dan endpoint health gagal. Konfigurasi Compose kemudian dibatasi menjadi 2 task paralel, 1 proses parsing DAG, 1 worker webserver, dan memori 2 GiB. Dengan konfigurasi akhir, backfill berhasil, endpoint health Airflow sehat, dan penghitung OOM cgroup tetap 0.

Validasi akhir menjalankan **68 tes pada 21 modul (`tests.test_demo_signature` termasuk): 62 lulus dan 6 tes PySpark dilewati lokal** karena PySpark/Java dijalankan di dalam kontainer `spark-summary`. Kedua konfigurasi Docker Compose (`docker compose config -q`, termasuk overlay validasi) berhasil divalidasi, dan seluruh jalur live (MQTT → Kafka → Spark 4.3.0 → MongoDB → API → Grafana Real-Time) maupun historis (Airflow `@daily` → PostgreSQL → Grafana Historis) telah diperiksa secara visual langsung di browser.

**Berkas pengumpulan:** slide deck tersedia di `slides.pdf` dengan sumber yang dapat diedit di `slides.html`, tautan video demo maksimal 5 menit tersedia di `video-demo.link`, dan refleksi individu lengkap tersedia di `refleksi/` untuk Anggota A, B, dan C. Kedua dashboard Grafana (Real-Time dan Historis) telah diverifikasi secara visual di browser.

---

## Penggunaan AI

Dalam pengembangan proyek ini, kelompok memanfaatkan **AI generatif** (asisten pemrograman berbasis LLM di editor/antarmuka agen) sebagai alat bantu dengan pengungkapan sebagai berikut:

- **Bagian yang dibantu AI:**
  - Penyusunan kontrak spesifikasi, pemecahan tiket kerja, dan alur uji *Test-Driven Development* (TDD).
  - Bantuan penulisan dan refactoring kode modul simulator 20 perangkat, injeksi data kotor & manifest, bridge MQTT → Kafka/MongoDB, skema & seed SQL MySQL, job Spark Structured Streaming (window 5/30 menit & alert), endpoint HTTP API, provisioning dashboard Grafana, serta konfigurasi `docker-compose.yml`.
  - Penyusunan struktur awal dan penyelarasan draf dokumentasi serta laporan (`README.md`, `laporan/laporan.md`).
- **Cara tim memeriksa dan memvalidasi hasil AI:**
  - Setiap komponen diverifikasi dengan rangkaian *unit test* otomatis (`unittest`) yang memeriksa perilaku terhadap spesifikasi kontrak dan contoh hitungan independen.
  - Untuk penerimaan T7, seluruh stack Docker Compose dibangun dan dijalankan; healthcheck 11 layanan, MongoDB (`telemetry_raw`, `soil_summaries_*`, `soil_alerts`, `water_balances_daily`, `irrigation_recommendations`), endpoint HTTP API, uji `--mode demo-signature`, hasil DAG Airflow (`@daily` dan manual), kueri PostgreSQL (`01`–`04`), serta tampilan visual kedua dashboard Grafana (Real-Time & Historis) diperiksa langsung di browser.
  - Setiap perubahan dikirim melalui *Pull Request* terpisah per tiket untuk ditinjau kesesuaiannya dengan spesifikasi proyek dan rubrik dosen.
