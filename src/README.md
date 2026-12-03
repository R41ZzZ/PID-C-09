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

## Kontrak ringkasan tanah 5 menit

`streaming.soil_summary.summarize_soil_events` mengelompokkan event sensor tanah menurut blok, kedalaman, dan window lima menit UTC. Rata-rata tiap sensor dihitung lebih dulu agar setiap probe berbobot sama; nilai kelembapan dan suhu dirata-ratakan terpisah, dan nilai null tidak masuk ke rata-rata. Ini baru kontrak transformasi Python yang dites ringan, belum job Spark Structured Streaming atau consumer Kafka.

Adapter `streaming.spark_summary.read_soil_summary_stream` membaca topic Kafka yang sama dan membentuk ringkasan Spark dengan watermark 10 menit untuk alur satu sensor di tiket #8. Event dengan timestamp yang tidak terbaca atau terlambat lebih dari watermark tidak masuk ringkasan; event mentah tetap disimpan bridge di MongoDB. `streaming.mongo_summary.MongoSummaryStore` menulis micro-batch baris demi baris dengan upsert berdasarkan blok, kedalaman, dan waktu mulai window, sehingga pengulangan batch memperbarui dokumen yang sama tanpa mengumpulkan seluruh batch ke memori driver.

## Runner Spark dan API Grafana (Alur T1)

Modul `streaming.job` menghubungkan `read_soil_summary_stream` ke koleksi MongoDB `soil_summaries_5m` dengan `outputMode("update")` dan lokasi checkpoint yang dapat diatur (`--once` tersedia untuk pemrosesan satu kali berbasis `availableNow`).

Modul `dashboard.realtime_api` menyajikan koleksi `soil_summaries_5m` melalui HTTP JSON (`GET /api/soil-summaries` dan `GET /health`) dengan timestamp UTC ISO-8601 terurut, yang dibaca otomatis oleh datasource dan dashboard provisioning Grafana di `config/grafana/`.
