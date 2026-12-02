# Panduan Anggota Kelompok

Panduan ini menjelaskan cara mendapat akses repositori, membuka proyek di VS Code, memilih tiket, dan mengirim hasil kerja. Kerjakan tiket sesuai urutan penghalangnya.

## 1. Dapatkan akses

1. Masuk ke GitHub dengan akun yang dipakai untuk kerja kelompok.
2. Terima undangan kolaborator dari pemilik repo. Periksa notifikasi GitHub atau email.
3. Buka [repositori PID-C-3B](https://github.com/R41ZzZ/PID-C-3B). Jika tidak dapat membukanya, hubungi A dan pastikan undangan sudah diterima.
4. Jangan mengirim kata sandi atau kode masuk kepada anggota lain.

## 2. Buka repo di VS Code

1. Pasang Git dan VS Code jika belum tersedia.
2. Di VS Code, tekan `Ctrl+Shift+P` (Mac: `Cmd+Shift+P`), ketik **Git: Clone**, lalu pilih perintah tersebut.
3. Masukkan alamat repositori:

   ```text
   https://github.com/R41ZzZ/PID-C-3B.git
   ```

4. Pilih folder di komputer untuk menyimpan repo, lalu pilih **Open** saat VS Code menawarkannya.
5. Jika diminta, pilih **Yes, I trust the authors** hanya jika yakin repo ini milik kelompok.
6. Buka **Terminal → New Terminal**. Pastikan terminal berada di folder `PID-C-3B` dengan menjalankan:

   ```sh
   git status
   ```

   Perintah tersebut seharusnya menampilkan nama cabang dan status kerja. Jika muncul pesan bahwa folder bukan repositori Git, buka folder `PID-C-3B` yang benar di VS Code.

## 3. Baca dan pilih tiket

1. Buka [daftar tiket pengerjaan](https://github.com/R41ZzZ/PID-C-3B/issues?q=is%3Aissue+is%3Aopen+label%3Aready-for-agent), lalu buka tiket yang ditugaskan kepadamu.
2. Baca **What to build** (yang perlu dibuat), **Acceptance criteria** (syarat yang harus terpenuhi), dan **Blocked by** (tiket yang harus selesai lebih dahulu).
3. Pastikan akunmu tercantum di **Assignees** (anggota yang ditugaskan). Jika belum, konfirmasikan dengan kelompok.
4. Jangan mulai membuat perubahan untuk tiket yang masih memiliki penghalang terbuka. Kamu boleh membaca tiket dan menyiapkan pertanyaan lebih awal.
5. Tulis pertanyaan atau kemajuan di kolom komentar tiket supaya seluruh kelompok dapat melihatnya.

Urutan pekerjaan:

```text
A: #8, lalu #9
B: #10 setelah #9; #11 setelah #9 dan #10
C: #12 setelah #9; #13 setelah #11 dan #12
Bersama: #14 setelah #8–#13
```

## 4. Buat cabang kerja

Jangan mengerjakan langsung di cabang `main`. Sebelum mulai, ambil perubahan terbaru dan buat cabang khusus untuk tiketmu. Contoh berikut untuk tiket #10:

```sh
git switch main
git pull origin main
git switch -c tiket-10-peringatan-kelembapan
```

Untuk tiket lain, ganti nomor dan nama cabangnya, misalnya `tiket-12-laporan-mutu-data`. Jika perintah `git pull` gagal karena ada perubahan lokal, berhenti dan minta bantuan; jangan jalankan perintah yang menghapus perubahan.

## 5. Uji dan kirim hasil

1. Kerjakan hanya bagian yang diminta tiket. Jalankan pengujian atau langkah pemeriksaan yang disebutkan di tiket.
2. Di VS Code, buka panel **Source Control** (pengelolaan perubahan). Periksa daftar file yang berubah dan pilih tanda `+` hanya pada file yang memang ingin dikirim. Jangan pilih `.env`, kata sandi, atau file yang tidak terkait.
3. Rekam perubahan terpilih (commit). Sesuaikan pesannya dengan pekerjaanmu:

   ```sh
   git commit -m "Tambahkan peringatan kelembapan blok"
   ```

4. Kirim cabang ke GitHub. Contoh ini untuk tiket #10; gunakan nama cabang yang kamu buat:

   ```sh
   git push -u origin tiket-10-peringatan-kelembapan
   ```

5. Buka repositori di GitHub dan pilih **Compare & pull request** (bandingkan dan ajukan permintaan peninjauan perubahan). Pastikan cabang tujuan (**base**) adalah `main`.
6. Tulis ringkasan, hasil pengujian, dan hal yang perlu ditinjau. Cantumkan `Closes #10` dengan nomor tiketmu agar GitHub menutup tiket setelah perubahan digabungkan. Minta anggota lain meninjau permintaan perubahan sebelum digabungkan.

Jangan mengirim perubahan langsung ke cabang `main`. Jangan memasukkan `.env`, kata sandi, data rahasia, lingkungan Python, volume basis data, atau data hasil pembuatan ke Git.
