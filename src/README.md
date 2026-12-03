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
