# Modul aplikasi

| Folder | Pemilik utama | Tanggung jawab |
|---|---|---|
| `simulator/` | A | Perangkat virtual, pola harian, backfill, dan manifest data kotor |
| `bridge/` | A | Pengiriman MQTT dan bridge ke Kafka |
| `streaming/` | B | Window Spark, alert, neraca air, dan rekomendasi |
| `quality/` | C | Validasi, normalisasi, karantina, dan laporan kualitas |
| `etl/` | C | ETL Pandas dan pemuatan warehouse |
| `dashboard/` | B dan C | Panel real-time dan historis |

Pembagian detail dan kriteria penerimaan ada di [tiket GitHub](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent).

## Simulator satu event

Untuk memeriksa kontrak event sensor tanpa menjalankan layanan lain:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
PYTHONPATH=src .venv/bin/python -m simulator --seed 42
```

Perintah ini mencetak satu event JSON yang dapat diulang dengan seed yang sama. Tanpa opsi MQTT di bawah, event hanya dicetak dan belum dikirim ke MQTT atau Kafka.

Jika broker Mosquitto lokal berjalan, event yang sama dapat dikirim ke topic MQTT:

```sh
PYTHONPATH=src .venv/bin/python -m simulator --seed 42 --mqtt-host 127.0.0.1 --mqtt-port 1883
```

Broker contoh hanya untuk penggunaan lokal dan memakai autentikasi anonim; jangan paparkan port-nya ke jaringan publik. Tes integrasi MQTT memerlukan Docker dan menjalankan satu broker Mosquitto sementara.

## Mode live 20 perangkat, backfill 7 hari, dan manifest data kotor (Alur T2)

`simulator.fleet.FarmSimulation` memodelkan 20 perangkat pada 6 blok (12 `soil_sensor`, 2 `weather_station`, 6 `irrigation_valve`) dengan siklus siang-malam (`Asia/Jakarta`), jendela hujan, pembukaan katup, dan perubahan kelembapan tanah 10/30/60 cm. `simulator.faults.FaultInjector` menyisipkan tiga jenis masalah data (`null_measurement`, `impossible_value`, `inconsistent_timestamp`) tanpa menambahkan atribut penanda pada payload event, lalu menulis rekap hitungan per `run_id` ke berkas manifest JSON terpisah.

Job Spark menyimpan neraca air di MongoDB `water_balances_daily` dan volume yang disarankan di `irrigation_recommendations`. Jendela kalender mengikuti WIB dan ditutup setelah watermark 10 menit melewati akhir hari. Jika defisit melampaui ambang saat hari tersebut tercatat hujan, neraca menyimpan status `deferred_rain`. Parameter blok mengikuti seed awal MySQL. Untuk topik backfill dengan sampel katup per menit, jalankan job dengan `--irrigation-sample-seconds 60`; data live bawaan memakai interval event satu detik.

Contoh menjalankan 2 putaran live (40 event) secara lokal:

```sh
PYTHONPATH=src .venv/bin/python -m simulator \
  --mode live \
  --seed 42 \
  --iterations 2 \
  --interval-seconds 1.0 \
  --manifest data/generated/live_manifest.json
```

Contoh menghasilkan histori backfill 7 hari (1 sampel/menit/perangkat = 201.600 event):

```sh
PYTHONPATH=src .venv/bin/python -m simulator \
  --mode backfill \
  --days 7 \
  --seed 42 \
  --output data/generated/backfill_7d.jsonl \
  --manifest data/generated/backfill_7d.manifest.json
```

## Kontrak pengarah MQTT ke Kafka

Modul `bridge.routing` menerjemahkan payload event menjadi topic `pidc3b.telemetry.v1`, key UTF-8 dari `device_id`, dan payload yang tidak diubah. Bridge berlangganan ke topic MQTT tersebut, menyimpan dokumen event tanpa normalisasi ke MongoDB, lalu meneruskan payload ke Kafka:

```sh
PYTHONPATH=src .venv/bin/python -m bridge.mqtt \
  --mqtt-host 127.0.0.1 \
  --mqtt-port 1883 \
  --kafka-bootstrap-servers 127.0.0.1:9092 \
  --mongo-uri mongodb://127.0.0.1:27017 \
  --mongo-database pidc3b \
  --mongo-collection telemetry_raw
```

Jalankan bridge setelah broker Mosquitto, Kafka, dan MongoDB tersedia. Tes bridge memakai broker Mosquitto sementara dengan publisher Kafka dan koleksi MongoDB pengganti yang ringan. Tes integrasi Kafka memakai broker sementara dengan batas memori 512 MiB; jalankan hanya jika memori cukup. Integrasi dengan MongoDB sungguhan belum diuji.

## Ringkasan tanah dan alert dengan Spark

`streaming.soil_summary.summarize_soil_events` mengelompokkan event sensor tanah menurut blok, kedalaman, dan window lima menit UTC. Rata-rata tiap sensor dihitung lebih dulu agar setiap probe berbobot sama; nilai kelembapan dan suhu dirata-ratakan terpisah, dan nilai null tidak masuk ke rata-rata. Ini baru kontrak transformasi Python yang dites ringan, belum job Spark Structured Streaming atau consumer Kafka.

Adapter `streaming.spark_summary.read_soil_summary_stream` membaca topic Kafka yang sama dan membentuk summary window 5 dan 30 menit melalui query independen dengan watermark 10 menit. Validasi fisik kelembapan 0–100% dan suhu −10–60 °C memakai ekspresi Spark native; field divalidasi terpisah. Perhitungan merata-ratakan sampel setiap probe lalu memberi bobot sama pada probe valid. Summary menyimpan jumlah probe dan completeness, sementara alert kelembapan menggunakan batas ketat di bawah 15% dan di atas 45%.

`streaming.mongo_summary.MongoSummaryStore` menyimpan summary ke `soil_summaries_5m` dan `soil_summaries_30m` dengan upsert berdasarkan blok, kedalaman, dan waktu mulai window. Alert aktif dan status evaluasi terbaru disimpan terpisah; state membedakan durasi window serta mencegah data window lama menimpa evaluasi baru. Data mentah tetap disimpan bridge di MongoDB, termasuk event yang tidak masuk agregasi.

Modul `streaming.job` memakai `outputMode("update")`, checkpoint persisten terpisah untuk query 5m dan 30m, dan `availableNow` pada mode `--once`. Apache Spark, PySpark, dan connector Kafka dipatok ke versi 4.3.0; connector memakai Scala 2.13. PySpark mendukung Python 3.11+ dan Spark memerlukan Java 17+.

Modul `dashboard.realtime_api` mempertahankan `GET /api/soil-summaries` dengan default 5m, mendukung `window_duration=30m`, dan menyajikan alert aktif melalui `GET /api/soil-alerts`. Dashboard provisioning Grafana di `config/grafana/` menampilkan summary, alert, serta kelengkapan data.

## Pemeriksaan mutu data per run (T5)

`quality.data_quality` membaca dokumen raw tanpa mengubahnya, menormalkan timestamp yang dapat diparse menjadi UTC, dan mengarantina event dengan timestamp rusak. Nilai pengukuran null atau di luar rentang fisik dicatat per field dan dikeluarkan dari salinan bersih yang dipakai untuk agregasi; field valid pada event yang sama dipertahankan. Temuan, salinan bersih, karantina, dan laporan per `run_id` disimpan terpisah di MongoDB.

Kontrak raw telemetry yang sudah ada tidak menyimpan `run_id`. Karena itu, `--raw-query` wajib memilih dokumen dari run yang sama dengan manifest. Gunakan `{}` hanya bila collection berisi satu run; untuk collection campuran, filter berdasarkan rentang dokumen/timestamp yang sesuai. Laporan mencantumkan jumlah dokumen raw terpilih dan selisihnya dari `total_events` manifest.

```sh
export MONGO_URI='mongodb://<user>:<password>@127.0.0.1:27017/?authSource=admin'
PYTHONPATH=src .venv/bin/python -m simulator \
  --mode backfill --days 7 --run-id backfill-7d \
  --mqtt-host 127.0.0.1 \
  --output data/generated/backfill_7d.jsonl \
  --manifest data/generated/backfill_7d.manifest.json
PYTHONPATH=src .venv/bin/python -m quality.data_quality \
  --manifest data/generated/backfill_7d.manifest.json \
  --raw-query '{}' \
  --report-output data/generated/backfill_7d.quality-report.json
```

Kredensial MongoDB lokal tersedia sebagai placeholder di `.env.example`; ekspor `MONGO_URI` sesuai kredensial lokal sebelum menjalankan perintah. Ringkasan juga dicetak ke stdout. Data turunan ditulis ke `quality_findings`, `telemetry_clean`, `telemetry_quarantine`, dan `quality_reports`.

## Backfill histori dan warehouse (T6)

`dags/historical_warehouse.py` menjalankan generator backfill tujuh hari Anggota A, lalu `etl.historical` membaca JSONL per chunk, memakai pemeriksaan T5 tanpa mengubah payload sumber, dan membuat fact per blok/jam/kedalaman. Data cuaca dipetakan ke blok melalui `weather_station_id` MySQL; volume aktual dihitung dari `flow_lpm` hanya saat katup terbuka dengan interval sampel backfill 60 detik. Neraca air dan rekomendasi memakai `calculate_daily_water_balances` Anggota B.

Skema bintang ada di `sql/postgres/01_warehouse.sql`: `fact_block_hourly`, `fact_irrigation_actual_hourly`, `fact_irrigation_recommendation`, dan `fact_data_quality_run` terhubung ke dimensi waktu, blok, perangkat, serta kedalaman. Upsert dimensi dan penggantian fact per `run_id` dilakukan dalam satu transaksi agar trigger ulang DAG idempoten.

Jalankan Airflow dan Grafana melalui Compose:

```sh
docker compose up --build -d airflow grafana
docker compose exec airflow airflow dags unpause t6_historical_warehouse
docker compose exec airflow airflow dags trigger t6_historical_warehouse
```

Kueri pelaporan ada di `sql/postgres/queries/`; dashboard `soil_historical_t6.json` menampilkan kelembapan, menit di luar rentang per hari lokal, volume irigasi rekomendasi/aktual, dan hitungan mutu data untuk run yang dipilih. Uji transformasi dan backfill tujuh hari tanpa layanan database:

```sh
PYTHONPATH=src .venv/bin/python -m unittest tests.test_historical_etl -v
```
