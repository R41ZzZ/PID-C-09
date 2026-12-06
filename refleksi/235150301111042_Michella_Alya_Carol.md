# Refleksi Individu

- Nama: Michella Alya Carol
- NIM: 235150301111042
- Anggota (A/B/C): B
- Issue yang dikerjakan: [#10 (T3)](https://github.com/R41ZzZ/PID-C-3B/issues/10) dan [#11 (T4)](https://github.com/R41ZzZ/PID-C-3B/issues/11)

## Kontribusi

Pada issue #10, saya mengembangkan ringkasan kelembapan dan suhu tanah per blok dan kedalaman dalam jendela 5 dan 30 menit di Spark Structured Streaming. Saya juga mengerjakan aturan alert untuk kelembapan di bawah 15% atau di atas 45%, penyimpanan ringkasan dan alert di MongoDB, serta API yang menyajikan hasilnya ke dashboard Grafana waktu nyata. [PR #19](https://github.com/R41ZzZ/PID-C-3B/pull/19) · [Commit `c92c4a9`](https://github.com/R41ZzZ/PID-C-3B/commit/c92c4a9)

Pada issue #11, saya mengerjakan modul neraca air harian yang menghitung evapotranspirasi dengan metode Hargreaves–Samani, mengakumulasi defisit, dan menentukan rekomendasi volume penyiraman. Modul menyimpan hasil per blok dan tanggal di MongoDB, serta mencatat penundaan bila hari itu hujan dan defisit masih melewati ambang. Versi PR ini memakai parameter yang mengikuti data awal MySQL. Pembacaan langsung dari MySQL dan panel rekomendasi Grafana ditambahkan pada integrasi kelompok. [PR #20](https://github.com/R41ZzZ/PID-C-3B/pull/20) · [Commit `dbce386`](https://github.com/R41ZzZ/PID-C-3B/commit/dbce386) · [PR integrasi #27](https://github.com/R41ZzZ/PID-C-3B/pull/27)

## Kendala dan penyelesaian

Pada ringkasan tanah, dua sensor dalam satu blok bisa mengirim jumlah pembacaan yang berbeda. Jika semua pembacaan langsung dirata-ratakan, sensor yang lebih sering mengirim data akan lebih berpengaruh. Saya memakai rata-rata per sensor terlebih dahulu agar masing-masing sensor yang memiliki nilai valid mendapat bobot yang sama. Kelembapan dan suhu divalidasi secara terpisah agar satu nilai yang rusak tidak ikut membuang nilai lain yang masih bisa dipakai.

Pada neraca air, batas hari harus sesuai WIB meskipun waktu event diproses dalam UTC. Saya menetapkan awal jendela pada pukul 17.00 UTC, yang setara dengan pukul 00.00 WIB hari berikutnya. Uji batch Spark dengan data sintetis memeriksa pengelompokan di sekitar batas hari tersebut dan konversi laju aliran katup dari liter per menit menjadi volume dalam liter.

## Hal yang dipelajari

Dari issue #10, saya belajar bahwa cara mengelompokkan pembacaan dan memberi bobot pada sensor bisa mengubah arti sebuah rata-rata. Saya juga belajar mengapa timestamp event penting untuk menjaga agar data dari jendela lama tidak menimpa status alert yang lebih baru.

Dari issue #11, saya memahami hubungan antara defisit dalam milimeter, luas lahan, dan kebutuhan air dalam liter. Sebagai contoh, selisih 10 mm di atas ambang pada blok 100 m² berarti kebutuhan efektif 1.000 liter. Jika efisiensinya 80%, volume yang disarankan menjadi 1.250 liter.

## Penjelasan komponen

Komponen yang saya kerjakan menerima data dari Kafka. Data ini berasal dari simulator dan bridge MQTT yang disiapkan Anggota A. Spark mengolah pembacaan sensor tanah menjadi ringkasan dan alert yang disimpan di MongoDB. API membaca hasil tersebut untuk Grafana. Query harian memakai data stasiun cuaca dan katup untuk menghitung defisit dengan menambahkan perkiraan air yang hilang pada defisit sebelumnya, lalu mengurangi hujan dan irigasi efektif. Fungsi neraca air yang sama kemudian dipakai Anggota C dalam ETL histori untuk mengisi data rekomendasi di PostgreSQL.

Satu perubahan kecil yang bisa saya lakukan adalah menampilkan ambang defisit di tabel rekomendasi waktu nyata. Jika tabel menampilkan defisit 20 mm dan ambang 10 mm, pengguna bisa langsung melihat selisih yang dipakai untuk menghitung volume.
