# PID-C-3B — Irigasi Lahan Terbuka

Repositori pengerjaan proyek akhir Pengolahan dan Integrasi Data, Topik 3 Varian B. Sistem yang akan dibangun mensimulasikan sensor tanah, stasiun cuaca, dan katup irigasi untuk menghitung defisit air serta memberi rekomendasi irigasi.

> **Status:** panduan anggota dan implementasi awal T1 tersedia di branch `setup/team-onboarding-t1-starter`. T1 belum diverifikasi end-to-end atau digabung ke `main`; T2–T7 belum dimulai.

## Mulai dari sini

- [Spesifikasi proyek dan pembagian kerja](https://github.com/R41ZzZ/PID-C-3B/issues/7)
- [Tiket implementasi](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent)
- [Peta keputusan Wayfinder](https://github.com/R41ZzZ/PID-C-3B/issues/1)
- [Dokumen tugas lengkap](README%20TUGAS%20.md), [Topik 3](TOPIK-3.md), dan [Rubrik](RUBRIK.md)

Tiket kerja disimpan di **GitHub Issues**. Folder `.scratch/` hanya menyediakan pintasan ke issue, bukan salinan tiket. Mulai dari tiket dengan status siap dikerjakan dan pastikan blocker-nya selesai.

## Panduan anggota: mulai dari nol

Ikuti langkah ini sebelum mengerjakan tiket. Kalau baru pertama kali memakai Git, minta bantuan A saat menemui kendala; jangan mengirim password atau kode login kepada anggota lain.

### 1. Dapatkan akses ke repo

1. Masuk ke GitHub dengan akun yang dipakai untuk kerja kelompok.
2. Terima undangan kolaborator dari pemilik repo. Periksa notifikasi GitHub atau email.
3. Buka [repo PID-C-3B](https://github.com/R41ZzZ/PID-C-3B). Kalau muncul pesan tidak punya akses, hubungi A dan pastikan undangan sudah diterima.

### 2. Buka repo di VS Code

1. Pasang Git dan VS Code jika belum ada.
2. Di VS Code, tekan `Ctrl+Shift+P` (Mac: `Cmd+Shift+P`), ketik **Git: Clone**, lalu pilih perintah itu.
3. Masukkan alamat repo:

   ```text
   https://github.com/R41ZzZ/PID-C-3B.git
   ```

4. Pilih folder di komputer untuk menyimpan repo, lalu pilih **Open** saat VS Code menawarkannya.
5. Jika diminta, pilih **Yes, I trust the authors** hanya jika kamu memang membuka repo kelompok ini.
6. Buka terminal di VS Code (**Terminal → New Terminal**) dan pastikan terminal berada di folder `PID-C-3B`:

   ```sh
   git status
   ```

   Perintah ini seharusnya menampilkan branch dan status kerja, bukan pesan bahwa folder bukan repository.

### 3. Pilih tiket yang memang menjadi bagianmu

1. Buka [daftar tiket implementasi](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent), lalu buka nomor tiket yang ditugaskan kepadamu.
2. Baca bagian **What to build**, seluruh **Acceptance criteria**, dan **Blocked by**.
3. Periksa siapa yang tercantum di **Assignees**. Kalau tiket belum ditugaskan kepadamu, konfirmasi dengan kelompok sebelum mulai.
4. Jangan mulai implementasi tiket yang masih memiliki blocker terbuka. Kamu boleh membaca tiket dan menyiapkan pertanyaan lebih awal.
5. Jika ada bagian yang tidak jelas, tanyakan di komentar tiket agar keputusan dan jawabannya dapat dilihat seluruh kelompok.

Urutan dependensi tiket:

```text
A: #8 → #9
B: #10 (setelah #9) → #11 (setelah #9 dan #10)
C: #12 (setelah #9) → #13 (setelah #11 dan #12)
Bersama: #14 (setelah #8–#13)
```

### 4. Buat branch untuk tiket

Jangan mengerjakan langsung di branch `main`. Sebelum mulai, ambil versi terbaru dan buat branch baru. Contoh berikut untuk tiket #10; gunakan nomor tiket dan nama singkat milikmu:

```sh
git switch main
git pull origin main
git switch -c issue-10-block-alerts
```

Jika `git pull` gagal karena ada perubahan lokal, berhenti dan minta bantuan sebelum menjalankan perintah yang bisa membuang perubahan.

### 5. Kerjakan, uji, dan kirim perubahan

1. Kerjakan hanya bagian yang diminta tiket dan jalankan tes atau langkah verifikasi yang tertulis di tiket.
2. Periksa perubahan sebelum disimpan:

   ```sh
   git status
   git diff
   ```

3. Di panel **Source Control** VS Code, klik tanda `+` di samping setiap file yang memang ingin kamu kirim. Jangan stage `.env` atau file yang tidak terkait. Lalu simpan staged files dengan commit:

   ```sh
   git commit -m "Implement block moisture alerts"
   ```

4. Kirim branch ke GitHub. Contoh ini untuk branch tiket #10; gunakan nama branch yang kamu buat:

   ```sh
   git push -u origin issue-10-block-alerts
   ```

5. Buka halaman repo di GitHub. Pilih **Compare & pull request**, pastikan tujuan (**base**) adalah `main`, tulis ringkasan dan hasil tes, lalu buat pull request (PR).
6. Cantumkan `Closes #10` di deskripsi PR (ganti nomor sesuai tiketmu). Minta anggota lain meninjau PR; jangan menutup tiket sendiri sebelum perubahan digabung dan acceptance criteria terpenuhi.

Jangan pernah commit `.env`, password, data rahasia, folder virtual environment, atau volume database. Jika pekerjaan belum selesai atau terhalang, tulis status dan kendalanya di tiket.

## Langkah pemula: jalankan demo T1

Bagian ini adalah petunjuk untuk demo lokal T1. Kode awalnya tersedia di branch `setup/team-onboarding-t1-starter`, tetapi belum digabung ke `main` dan belum berhasil diverifikasi end-to-end. Build Docker terakhir terhenti karena error snapshot pada Docker host, jadi jangan anggap demo sudah terbukti berjalan. Jalankan langkah ini setelah branch tersedia di komputermu dan lingkungan Docker siap.

Demo pertama mengirim data dari satu sensor tanah melalui MQTT, Kafka, Spark Structured Streaming, dan MongoDB, lalu menampilkan ringkasan 5 menit di Grafana.

### Sebelum mulai

1. Pasang dan buka **Docker Desktop**. Tunggu sampai status Docker menunjukkan sedang berjalan.
2. Buka folder repo `PID-C-3B` di VS Code.
3. Buka terminal baru di VS Code. Pastikan terminal berada di folder repo dengan menjalankan:

   ```sh
   pwd
   ```

   Path yang tampil harus berakhir dengan `/PID-C-3B`. Di Windows PowerShell, jalankan `Get-Location`.

4. Untuk percobaan pertama, kamu **tidak perlu mengubah konfigurasi**. Kalau ingin membuat file konfigurasi lokal, salin `.env.example` menjadi `.env`:

   ```sh
   cp .env.example .env
   ```

   Di Windows PowerShell, gunakan `Copy-Item .env.example .env`. Nilai contoh hanya untuk demo lokal; jangan gunakan password pribadi atau produksi.

### Jalankan

1. Di terminal pada folder repo, jalankan:

   ```sh
   docker compose up --build -d
   ```

   Saat pertama kali dijalankan, Docker akan mengunduh image dan membangun container. Proses ini bisa memerlukan beberapa menit dan koneksi internet.

2. Periksa layanan:

   ```sh
   docker compose ps
   ```

3. Tunggu simulator mengirim data dan Spark memprosesnya. Untuk melihat prosesnya:

   ```sh
   docker compose logs -f simulator bridge spark
   ```

   Pesan `Published ...` menandakan simulator berjalan. `Subscribed to MQTT topic ...` menandakan bridge aktif. Tekan **Ctrl+C** untuk berhenti melihat log; container tetap berjalan.

4. Buka [http://localhost:3000](http://localhost:3000), lalu masuk dengan:
   - Username: `admin`
   - Password: `admin`

   Pilih dashboard **PID-C-3B — T1 Live Soil**. Panel menampilkan kelembapan rata-rata Blok 01 di kedalaman 10, 30, dan 60 cm. Ganti password demo bila diperlukan; kredensial ini hanya untuk penggunaan lokal.

### Periksa hasil data

Untuk melihat satu pesan mentah yang disimpan di MongoDB:

```sh
docker compose exec mongo mongosh pidc3b --quiet --eval 'db.telemetry_raw.findOne({}, {_id: 0})'
```

Untuk melihat ringkasan 5 menit yang dipakai Grafana:

```sh
docker compose exec postgres psql -U pidc3b -d pidc3b -c "SELECT window_start, zone_id, depth_cm, round(avg_moisture_pct::numeric, 1) AS moisture_pct FROM live_zone_summary ORDER BY window_start DESC LIMIT 10;"
```

### Matikan demo

```sh
docker compose down
```

Perintah ini menghentikan container tetapi menyimpan data lokal. Jangan tambahkan `-v` kecuali memang ingin menghapus volume database dan mengulang demo dari awal.

Jika ada masalah, jalankan `docker compose ps` dan `docker compose logs simulator bridge spark`. Pastikan Docker Desktop berjalan dan port 1883, 3000, 5432, serta 27017 tidak sedang dipakai aplikasi lain.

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
| A — Muhammad Raiz Belyaa (`R41ZzZ`) | Simulator, ingestion, dan data master | [#8](https://github.com/R41ZzZ/PID-C-3B/issues/8), [#9](https://github.com/R41ZzZ/PID-C-3B/issues/9) | 11 poin |
| B — Michella Alya Carol (`michelallyha`) | Streaming, alert, dan rekomendasi irigasi | [#10](https://github.com/R41ZzZ/PID-C-3B/issues/10), [#11](https://github.com/R41ZzZ/PID-C-3B/issues/11) | 11 poin |
| C — Adinda Eka Suja Pertiwi (`sujadinda312`) | Data quality, ETL, warehouse, dan histori | [#12](https://github.com/R41ZzZ/PID-C-3B/issues/12), [#13](https://github.com/R41ZzZ/PID-C-3B/issues/13) | 11 poin |
| A, B, C | Integrasi dan demo akhir | [#14](https://github.com/R41ZzZ/PID-C-3B/issues/14) | Bersama |

Pembagian pada tabel adalah rencana kelompok; periksa **Assignees** dan **Blocked by** di tiap tiket untuk status terkini. B perlu menerima undangan repo sebelum bisa ditugaskan ke tiket. Poin menunjukkan perkiraan beban relatif, bukan jam kerja.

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
├── README TUGAS .md          # instruksi tugas dari dosen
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

T1 menyediakan satu jalur data yang dapat dijalankan lokal. Tiket berikutnya akan memperluasnya ke 20 perangkat, data quality, rekomendasi irigasi, dan warehouse historis. Jangan memasukkan password pribadi, virtual environment, volume database, atau data backfill hasil generate ke Git.

## Berkas pengumpulan

- `docker-compose.yml` dan README dengan langkah menjalankan dari nol.
- [Draft laporan](laporan.md) berisi kerangka arsitektur, skema pesan, star schema, data quality, hasil signature, minimal tiga temuan berbasis data, dan pengungkapan penggunaan AI. Isi hasilnya setelah pipeline dijalankan; jangan mengisi angka sebelum ada hasil pengukuran.
- `slides.pdf`, video demo maksimal 5 menit atau tautan, serta refleksi tiap anggota.
- Gunakan [template refleksi](refleksi/TEMPLATE.md). Salin menjadi satu berkas per anggota setelah nama/NIM ditetapkan.

## Konfigurasi lokal

Docker Compose memakai nilai demo lokal secara default. `.env.example` berisi nilai yang bisa disalin ke `.env` untuk mengubah kredensial lokal. File `.env` tidak boleh dikomit; hanya `.env.example` yang dibagikan.
