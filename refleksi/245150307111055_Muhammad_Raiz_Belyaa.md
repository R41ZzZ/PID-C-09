# Refleksi Individu

- Nama: Muhammad Raiz Belyaa
- NIM: 245150307111055
- Anggota (A/B/C): A
- Issue yang dikerjakan: [#8 (T1)](https://github.com/R41ZzZ/PID-C-3B/issues/8), [#9 (T2)](https://github.com/R41ZzZ/PID-C-3B/issues/9), serta inisiasi laporan kelompok dan koordinasi integrasi [#14 (T7)](https://github.com/R41ZzZ/PID-C-3B/issues/14)

## Kontribusi

Sebagai Anggota A, saya bertanggung jawab membangun fondasi kontrak data, simulator perangkat IoT, penerimaan data (*ingestion*), master data MySQL, dan infrastruktur lokal Docker Compose yang menjadi landasan kerja Anggota B dan C:

- **Tiket #8 / T1 ([PR #17](https://github.com/R41ZzZ/PID-C-3B/pull/17)):**
  - Membangun simulator deterministik awal (`src/simulator/events.py`, `src/simulator/publish.py`, `src/simulator/__main__.py`) dan bridge MQTT → MongoDB raw (`telemetry_raw`) + Kafka topic `pidc3b.telemetry.v1` dengan key `device_id` (`src/bridge/`).
  - Menyambungkan runner job Spark 5 menit (`src/streaming/job.py`, `src/streaming/spark_summary.py`, `src/streaming/mongo_summary.py`), API HTTP JSON ringan (`src/dashboard/realtime_api.py`), auto-provisioning dashboard Grafana (`config/grafana/`), serta `docker-compose.yml` awal beserta unit test lokalnya.
- **Tiket #9 / T2 ([PR #18](https://github.com/R41ZzZ/PID-C-3B/pull/18)):**
  - Merancang skema dan seed master data MySQL (`sql/mysql/01_schema.sql`, `sql/mysql/02_seed.sql`) untuk 6 blok (`100 m²`, efisiensi `0,80`, ambang `10 mm`, lintang `-6,2°`), 2 stasiun cuaca (masing-masing memetakan 3 blok), dan 20 perangkat (12 sensor tanah, 2 stasiun cuaca, 6 katup).
  - Memperluas simulator ke 20 perangkat dengan pola harian realistis (`src/simulator/fleet.py`), koneksi MQTT tunggal untuk laju live ~1 pesan/detik/perangkat (`MqttBatchPublisher`), mode backfill 7 hari (`201.600` event dalam ~9,5 detik), serta injeksi 3 jenis data kotor terkontrol (`null_measurement`, `impossible_value`, `inconsistent_timestamp`) tanpa penanda di payload yang dicatat pada manifest JSON terpisah (`src/simulator/faults.py`, `src/simulator/runner.py`).
  - Menambahkan layanan `mysql` dan mode simulator `live` ke `docker-compose.yml` serta 4 modul unit test tambahan.
- **Dokumentasi & Koordinasi ([PR #16](https://github.com/R41ZzZ/PID-C-3B/pull/16), [PR #21](https://github.com/R41ZzZ/PID-C-3B/pull/21)):**
  - Menyusun panduan kerja anggota (`PANDUAN_ANGGOTA.md`), melengkapi draf Gelombang 1 `laporan/laporan.md`, dan melakukan peninjauan integrasi terhadap PR T3 dan T4 milik Anggota B.

## Kendala dan penyelesaian

1. **Keterbatasan RAM 8 GB dan OOM saat memakai Dev Container (Docker-in-Docker):**
   - *Kendala:* Menjalankan VS Code di dalam Dev Container yang memakai Docker-in-Docker menyebabkan memori cepat habis (OOM) saat asisten AI dan container berjalan bersamaan.
   - *Penyelesaian:* Memindahkan seluruh proses pengembangan dan pengujian unit langsung ke Python lokal Windows (`.venv` lokal tanpa menyalakan Docker saat ngoding), lalu hanya menyalakan Docker Desktop langsung di Windows saat tahap verifikasi integrasi dengan memasang batas memori (`mem_limit`), membatasi cache MongoDB (`--wiredTigerCacheSizeGB 0.25`), dan mengatur MySQL (`--performance-schema=OFF --innodb-buffer-pool-size=64M`). Total pemakaian RAM stack T1 berhasil ditekan hingga ~1,43 GB.
2. **Ketidakcocokan versi plugin Grafana Infinity (`4.1.8` vs Grafana `11.3.0`) dan interpolasi URL provisioning:**
   - *Kendala:* Panel Grafana awalnya gagal dimuat (`404 Not Found, loading react/jsx-runtime`) karena pemasangan plugin tanpa versi menarik Infinity `4.1.8` yang membutuhkan Grafana 12, diikuti galat relative URL akibat sintaks fallback bash tidak diekspansi oleh YAML provisioning Grafana.
   - *Penyelesaian:* Mengunci rilis plugin ke URL resmi `v2.11.0` di `docker-compose.yml`, menyetel URL eksplisit `http://realtime-api:8000` beserta `allowedHosts` di `config/grafana/provisioning/datasources/realtime.yml`, lalu memverifikasi kueri `/api/ds/query` hingga tampil normal.
3. **Urutan kesiapan layanan (*race condition*) saat inisialisasi pertama Docker Compose:**
   - *Kendala:* Pada penyalaan pertama, `realtime-api` gagal tersambung karena healthcheck MongoDB sempat lolos saat proses init sementara (`127.0.0.1`), dan `simulator` berpotensi mengirim pesan MQTT sebelum `bridge` selesai berlangganan topic.
   - *Penyelesaian:* Mengubah healthcheck MongoDB agar mengecek host container `mongodb`, menggunakan healthcheck TCP pada MySQL (`--protocol=tcp`), serta menambahkan opsi `--ready-file` pada `src/bridge/mqtt.py` yang baru ditulis ketika callback `on_subscribe` sukses.
4. **Penolakan push GitHub (`GH007`) akibat email privat dan identitas commit `root`:**
   - *Kendala:* Tiga commit awal yang dibuat dari dalam container tercatat sebagai `root` dengan email pribadi sehingga ditolak proteksi privasi GitHub saat push.
   - *Penyelesaian:* Mengatur `user.name` dan alamat email noreply GitHub pada konfigurasi repo lokal lalu memperbarui author commit lokal yang belum dipush menggunakan `git rebase` agar seluruh kontribusi tercatat atas akun GitHub saya.

## Hal yang dipelajari

- **Pentingnya kontrak data bersama sejak awal (*vertical slice*):** Memulai dari 1 sensor sampai Grafana (T1) sebelum memperluas ke 20 perangkat (T2) membuat seluruh anggota tim memiliki format amplop JSON, nama topic Kafka, dan skema koleksi MongoDB yang konsisten sejak awal.
- **Pengujian berbasis *seam* (TDD) tanpa bergantung penuh pada Docker:** Memisahkan logika inti (`FarmSimulation`, `FaultInjector`, `route_event_to_kafka`, DDL/seed SQL yang diuji di SQLite in-memory) memungkinkan puluhan pengujian selesai dalam beberapa detik di laptop 8 GB tanpa harus terus-menerus menyalakan Docker.
- **Alur kolaborasi Git & Pull Request:** Memahami cara menjaga branch tetap bersih per tiket, memverifikasi integrasi antaranggota (misalnya mengecek kecocokan PR T3 dan T4 dengan skema MySQL dan manifest T2), serta memastikan reproduksibilitas `docker compose up` dari nol.

## Penjelasan komponen

### Cara kerja komponen simulator, bridge, dan master data

1. **Master data (`sql/mysql/01_schema.sql`, `02_seed.sql`):** Saat container `mysql` menyala pertama kali, kedua skrip SQL otomatis dijalankan oleh `/docker-entrypoint-initdb.d` untuk mengisi konfigurasi lahan (`FARM`, lintang `-6,2°`), 2 stasiun cuaca, 6 blok beserta luas/efisiensi/ambang defisitnya, serta 20 perangkat.
2. **Simulator (`src/simulator/`):**
   - `FarmSimulation.step(timestamp)` di `fleet.py` memajukan kondisi cuaca diurnal (`Asia/Jakarta`), jendela hujan, status katup irigasi, dan kelembapan tanah 10/30/60 cm per blok lalu mengembalikan 20 event bersih sesuai kontrak `schema_version: "1.0"`.
   - `FaultInjector.apply(event)` di `faults.py` mengundi probabilitas untuk menyisipkan maksimal 1 jenis data kotor (`null_measurement`, `impossible_value`, atau `inconsistent_timestamp`) tanpa menambahkan atribut penanda apa pun pada payload event, lalu menghitung totalnya ke berkas manifest JSON terpisah.
   - `runner.py` dan `__main__.py` menjalankan simulator dalam mode `single` (T1), `live` (20 perangkat ~1 pesan/detik ke MQTT via `MqttBatchPublisher` sambil memperbarui manifest secara atomik), atau `backfill` (7 hari × 1.440 menit × 20 perangkat = `201.600` event).
3. **Bridge (`src/bridge/`):** `mqtt.py` berlangganan topic `pidc3b.telemetry.v1` di Mosquitto, menandai kesiapan melalui `--ready-file` pada `on_subscribe`, menyimpan setiap pesan utuh ke MongoDB `telemetry_raw` lewat `MongoRawEventStore`, lalu meneruskan payload mentah ke Kafka `pidc3b.telemetry.v1` dengan key UTF-8 `device_id` melalui `route_event_to_kafka` dan `KafkaRecordPublisher`.

### Contoh modifikasi kecil yang dapat dilakukan

- **Mengubah persentase injeksi data kotor atau menambah variasi nilai mustahil:**
  - Lewat CLI tanpa mengubah kode: jalankan `python -m simulator --mode backfill --days 7 --null-rate 0.05 --impossible-rate 0.03 --timestamp-rate 0.02` untuk menaikkan persentase masing-masing kesalahan menjadi 5%, 3%, dan 2%, lalu bandingkan perubahan angkanya di file manifest JSON.
  - Lewat kode di `src/simulator/fleet.py`: mengubah nilai awal `BLOCK_INITIAL_MOISTURE["BLK-03"][10]` dari `19.5` menjadi `14.0` (atau menyesuaikan `BLOCK_DRAINAGE_FACTOR`) untuk membuat Blok 03 langsung berada di bawah ambang normal 15% VWC dan memicu alert kelembapan rendah sejak awal simulasi.
