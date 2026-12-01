# PID-C-3B — Irigasi Lahan Terbuka

Repositori pengerjaan proyek akhir Pengolahan dan Integrasi Data, Topik 3 Varian B. Sistem yang akan dibangun mensimulasikan sensor tanah, stasiun cuaca, dan katup irigasi untuk menghitung defisit air serta memberi rekomendasi irigasi.

> **Status:** perencanaan, pembagian kerja, dan tiket sudah tersedia. Implementasi sistem belum dimulai; Docker Compose belum siap dijalankan.

## Mulai dari sini

- [Spesifikasi proyek dan pembagian kerja](https://github.com/R41ZzZ/PID-C-3B/issues/7)
- [Tiket implementasi](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent)
- [Peta keputusan Wayfinder](https://github.com/R41ZzZ/PID-C-3B/issues/1)
- [Dokumen tugas lengkap](README%20.md), [Topik 3](TOPIK-3.md), dan [Rubrik](RUBRIK.md)

Tiket kerja disimpan di **GitHub Issues**. Folder `.scratch/` hanya menyediakan pintasan ke issue, bukan salinan tiket. Mulai dari tiket dengan status siap dikerjakan dan pastikan blocker-nya selesai.

## Sistem yang akan dibangun

```text
Simulator Python → MQTT → Kafka → Spark Structured Streaming → alert dan agregat
                              ├→ MongoDB (data mentah)
                              └→ Grafana (real-time)

MySQL (data master) → Airflow + Pandas (ETL dan data quality)
                    → PostgreSQL (star schema) → Grafana (historis)
```

### Lingkup data yang disepakati

- 6 blok, 12 perangkat sensor tanah, 2 stasiun cuaca, dan 6 katup.
- Setiap blok memiliki 2 sensor tanah; masing-masing melaporkan kedalaman 10, 30, dan 60 cm.
- Live sekitar 1 pesan/detik/perangkat; backfill 7 hari menggunakan 1 sampel/menit/perangkat.
- Data kotor yang disimulasikan: nilai null, nilai mustahil, dan format/zona waktu yang tidak konsisten.
- Rekomendasi memakai Hargreaves dan neraca air harian; hujan menunda rekomendasi.
- Grafana menampilkan ringkasan 5/30 menit dan histori per blok.

## Pembagian kerja

| Anggota | Fokus | Tiket utama | Beban perkiraan |
|---|---|---|---:|
| A | Simulator, ingestion, dan data master | [#8](https://github.com/R41ZzZ/PID-C-3B/issues/8), [#9](https://github.com/R41ZzZ/PID-C-3B/issues/9) | 11 poin |
| B | Streaming, alert, dan rekomendasi irigasi | [#10](https://github.com/R41ZzZ/PID-C-3B/issues/10), [#11](https://github.com/R41ZzZ/PID-C-3B/issues/11) | 11 poin |
| C | Data quality, ETL, warehouse, dan histori | [#12](https://github.com/R41ZzZ/PID-C-3B/issues/12), [#13](https://github.com/R41ZzZ/PID-C-3B/issues/13) | 11 poin |
| A, B, C | Integrasi dan demo akhir | [#14](https://github.com/R41ZzZ/PID-C-3B/issues/14) | Bersama |

A/B/C adalah placeholder sampai kelompok menentukan nama dan akun GitHub anggotanya. Poin menunjukkan perkiraan beban relatif, bukan jam kerja.

## Milestone hasil

1. **Kontrak dan lingkungan siap — A memimpin:** kontrak pesan dan seed MySQL tersedia; layanan Compose dapat dimulai.
2. **Alur live terbukti — B memimpin:** 20 perangkat mengalir melalui MQTT/Kafka, Spark, alert, dan MongoDB.
3. **Historis dan signature terbukti — C memimpin:** backfill 7 hari, laporan kualitas, kueri PostgreSQL, dan skenario rekomendasi berjalan.
4. **Siap dikumpulkan — bersama:** dashboard, laporan, demo, dan instruksi menjalankan ulang sistem lengkap.

Milestone ini berbasis hasil, bukan jadwal mingguan. Ketentuan penilaian resmi tetap ada di README tugas dan rubrik.

## Struktur repositori

```text
.
├── README.md                 # halaman awal pengerjaan
├── README .md                # instruksi tugas dari dosen
├── TOPIK-3.md                # studi kasus Topik 3
├── RUBRIK.md                 # kriteria penilaian
├── AGENTS.md                 # petunjuk untuk skill engineering
├── CONTEXT.md                # istilah domain proyek
├── .env.example              # nama variabel lokal tanpa rahasia
├── .scratch/README.md        # pintasan ke GitHub Issues
├── config/                   # seed dan konfigurasi simulator
├── dags/                     # DAG Airflow
├── docs/agents/              # konfigurasi issue tracker dan domain docs
├── refleksi/                 # refleksi per anggota
├── sql/mysql/                # skema dan seed data master
├── sql/postgres/             # skema warehouse
└── src/
    ├── simulator/            # A
    ├── bridge/                # A
    ├── streaming/             # B
    ├── quality/               # C
    ├── etl/                   # C
    └── dashboard/             # B real-time, C historis
```

Folder komponen masih berupa kerangka. Kode dan `docker-compose.yml` akan ditambahkan lewat tiket implementasi. Jangan memasukkan password pribadi, virtual environment, volume database, atau data backfill hasil generate ke Git.

## Berkas pengumpulan

- `docker-compose.yml` dan README dengan langkah menjalankan dari nol.
- `laporan.md` berisi arsitektur, skema pesan, star schema, data quality, hasil signature, minimal tiga temuan berbasis data, dan pengungkapan penggunaan AI.
- `slides.pdf`, video demo maksimal 5 menit atau tautan, serta refleksi tiap anggota.
- Gunakan [template refleksi](refleksi/TEMPLATE.md). Salin menjadi satu berkas per anggota setelah nama/NIM ditetapkan.

## Menjalankan sistem

Belum tersedia perintah menjalankan sistem karena layanan dan Docker Compose belum diimplementasikan. Langkah `docker compose up` akan ditambahkan setelah tiket integrasi selesai.

## Konfigurasi lokal

Salin `.env.example` menjadi `.env` setelah layanan mulai menggunakan variabel tersebut. `.env` tidak boleh dikomit; hanya `.env.example` yang dibagikan.
