# PID-C-3B — Irigasi Lahan Terbuka

Repositori pengerjaan proyek akhir Pengolahan dan Integrasi Data, Topik 3 Varian B. Sistem yang akan dibangun mensimulasikan sensor tanah, stasiun cuaca, dan katup irigasi untuk menghitung defisit air serta memberi rekomendasi irigasi.

> **Status:** spesifikasi, pembagian kerja, dan tiket tersedia. Implementasi sistem masih dikerjakan dan belum diverifikasi menyeluruh.

## Mulai dari sini

- [Spesifikasi proyek dan pembagian kerja](https://github.com/R41ZzZ/PID-C-3B/issues/7)
- [Tiket implementasi](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent)
- [Panduan anggota: mulai dari nol](PANDUAN_ANGGOTA.md)
- [Dokumen tugas lengkap](README%20TUGAS%20.md), [Topik 3](TOPIK-3.md), dan [rubrik penilaian](RUBRIK.md)

Tiket kerja resmi disimpan di **GitHub Issues**. Folder `.scratch/` hanya berisi pintasan dan catatan, bukan salinan tiket. Sebelum mulai, buka tiket yang ditugaskan kepadamu dan pastikan semua tiket penghalangnya sudah selesai.

## Sistem yang akan dibangun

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
│   └── laporan.md            # kerangka laporan kelompok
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

Folder komponen masih berupa kerangka. Kode dan `docker-compose.yml` akan ditambahkan melalui tiket implementasi. Jangan masukkan kata sandi pribadi, lingkungan Python, volume basis data, atau data histori hasil pembuatan ke Git.

## Berkas pengumpulan

- `docker-compose.yml` dan README dengan langkah menjalankan dari awal.
- [Kerangka laporan](laporan/laporan.md) berisi bagian-bagian yang perlu dilengkapi. Isi angka dan hasil analisis setelah sistem dijalankan.
- `slides.pdf`, video demonstrasi maksimal 5 menit atau tautannya, serta refleksi tiap anggota.
- Gunakan [template refleksi](refleksi/TEMPLATE.md). Salin menjadi satu berkas per anggota setelah nama/NIM ditetapkan.

Laporan akhir wajib memuat arsitektur, format pesan, skema bintang, jumlah data bermasalah yang disisipkan dan terdeteksi, hasil tantangan khas, sedikitnya tiga temuan berbasis data, serta bagian penggunaan AI.

## Menjalankan sistem (Alur T1 — Tiket #8)

### 1. Uji unit lokal ringan (tanpa Docker)

Untuk memeriksa kontrak simulator, routing bridge, agregasi 5 menit, runner Spark, API ringkasan, dan provisioning Grafana langsung di mesin lokal tanpa menyalakan Docker:

```sh
python -m venv .venv
# Linux/macOS:
.venv/bin/python -m pip install -r requirements.txt
PYTHONPATH=src .venv/bin/python -m unittest \
  tests.test_simulator_cli \
  tests.test_bridge_routing \
  tests.test_bridge_ready \
  tests.test_soil_summary \
  tests.test_mongo_summary \
  tests.test_streaming_job \
  tests.test_realtime_api \
  tests.test_grafana_provisioning \
  tests.test_compose_t1 -v
```

Di Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m unittest `
  tests.test_simulator_cli `
  tests.test_bridge_routing `
  tests.test_bridge_ready `
  tests.test_soil_summary `
  tests.test_mongo_summary `
  tests.test_streaming_job `
  tests.test_realtime_api `
  tests.test_grafana_provisioning `
  tests.test_compose_t1 -v
```

### 2. Menjalankan alur end-to-end T1 dengan Docker Compose

Salin `.env.example` menjadi `.env` (opsional; nilai bawaan lokal akan dipakai bila `.env` belum dibuat), lalu jalankan:

```sh
docker compose up --build -d
```

Layanan T1 diberi batas memori (`mem_limit`) agar dapat berjalan pada mesin dengan RAM terbatas. Setelah semua layanan sehat:

- **API ringkasan 5 menit (keluaran JSON terukur):** `http://127.0.0.1:8000/api/soil-summaries`
- **Dashboard Grafana real-time:** `http://127.0.0.1:3000` (langsung membuka panel ringkasan kelembapan & suhu tanah 5 menit beserta waktu window UTC)
- **Mengulang pengiriman event deterministik:** `docker compose run --rm simulator`
- **Menghentikan seluruh layanan:** `docker compose down -v`

## Pengaturan lokal

Jika layanan nanti memerlukan pengaturan lokal, salin `.env.example` menjadi `.env`. Jangan masukkan `.env` ke Git; hanya `.env.example` yang boleh dibagikan.
