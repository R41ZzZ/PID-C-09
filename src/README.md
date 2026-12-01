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
