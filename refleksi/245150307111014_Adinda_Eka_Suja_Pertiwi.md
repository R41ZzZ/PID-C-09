# Refleksi Individu

- Nama: Adinda Eka Suja Pertiwi
- NIM: 245150307111014
- Anggota (A/B/C): C
- Issue yang dikerjakan: [#12 (T5)](https://github.com/R41ZzZ/PID-C-3B/issues/12) dan [#13 (T6)](https://github.com/R41ZzZ/PID-C-3B/issues/13)

## Kontribusi

Sebagai Anggota C, saya mengerjakan mutu data dan jalur histori dengan menggunakan simulator serta data induk yang disiapkan Anggota A, dan fungsi neraca air/rekomendasi yang dibuat Anggota B.

- **T5 — Data quality ([PR #23](https://github.com/R41ZzZ/PID-C-3B/pull/23)):** menambahkan pemeriksaan data per run, pencatatan temuan, normalisasi timestamp yang dapat diparse ke UTC, karantina timestamp yang tidak valid, serta pengecualian field null atau mustahil dari agregat tanpa membuang field valid lain. Laporan membandingkan jumlah gangguan pada manifest dengan jumlah yang tertangkap.
- **T6 — Histori dan warehouse ([PR #24](https://github.com/R41ZzZ/PID-C-3B/pull/24)):** membuat ETL Pandas ber-chunk, DAG Airflow backfill tujuh hari, star schema PostgreSQL, kueri analisis, dan dashboard historis Grafana. ETL membaca seed master dari MySQL, menggunakan kembali validasi T5, lalu memakai fungsi neraca air Anggota B untuk fakta rekomendasi. Pemuatan dimensi dan fakta berjalan dalam transaksi dan dapat diulang per `run_id`.
- **Hasil verifikasi:** run Airflow menghasilkan 201.600 event. Jumlah null (2.016), nilai mustahil (2.042), dan timestamp tidak konsisten (2.029) semuanya cocok dengan manifest; masing-masing memiliki nol temuan terlewat. Warehouse memuat 3.024 fakta kelembapan per jam, 1.008 fakta volume aktual, dan 42 fakta rekomendasi.

## Kendala dan penyelesaian

1. **Rentang waktu lokal berbeda dari rentang UTC.** Backfill tujuh hari UTC yang dimulai pada tengah malam UTC melintasi delapan tanggal kalender WIB. Saya mengatur awal backfill pada pukul 17.00 UTC agar data mencakup tepat tujuh hari lokal di `Asia/Jakarta`.
2. **Versi dependency Airflow bertabrakan.** Constraint image Airflow tidak cocok dengan beberapa pin dependency layanan umum. Saya memisahkan kebutuhan image Airflow untuk DAG, menggunakan versi Pandas yang sesuai constraint, dan tetap memasang dependency MQTT yang diperlukan modul simulator.
3. **Port lokal sudah dipakai layanan lain.** Port default MySQL dan Airflow bentrok saat pengujian integrasi. Saya memakai container pengujian dan port alternatif tanpa menghentikan layanan lain atau menghapus volume database.

## Hal yang dipelajari

- Manifest terpisah dari payload memungkinkan jumlah data kotor dibandingkan tanpa menambahkan penanda ke pesan sensor.
- Validasi per field penting: satu pengukuran yang rusak tidak seharusnya membuat pengukuran valid lain pada event yang sama ikut hilang.
- Grain fakta, zona waktu, dan `run_id` perlu ditetapkan dengan jelas supaya kueri historis konsisten dan pemuatan ulang tidak menggandakan data.

## Penggunaan AI

Saya menggunakan GitHub Copilot di VS Code sebagai bantuan implementasi dan dokumentasi. Saya meninjau perubahan serta memverifikasinya dengan tes unit dan run integrasi Airflow/PostgreSQL.

## Penjelasan komponen

DAG Airflow memiliki dua tugas: membuat backfill dan memuatnya ke warehouse. Tugas pertama menggunakan simulator Anggota A untuk menghasilkan JSONL dan manifest. Tugas kedua membaca JSONL per chunk, menerapkan pemeriksaan mutu T5, menormalkan timestamp yang valid, mengarantina event dengan timestamp rusak, membentuk agregat per jam/hari lokal, mengambil data induk dari MySQL, lalu menyimpan dimensi dan fakta ke PostgreSQL. Dashboard Grafana membaca tabel warehouse melalui datasource PostgreSQL.

Perubahan kecil yang dapat dikembangkan berikutnya adalah menjadikan seed dan rentang waktu sebagai parameter DAG. Default tetap tujuh hari agar hasil demonstrasi saat ini tetap dapat direproduksi, sedangkan parameter akan memudahkan pengujian backfill pada periode lain.
