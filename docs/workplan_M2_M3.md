# Rencana kerja implementasi M2 dan demonstrasi M3

## M2 – Minggu 14: progres implementasi

Fokus rubrik M2: ingestion + storage (30%), Spark processing (25%), kualitas kode/repositori (20%), kemajuan terhadap M1 (15%), kendala/rencana lanjutan (10%). Dashboard final bukan fokus utama M2.

| Anggota | Tugas M2 | Bukti selesai |
|---|---|---|
| Dzaky – Data Engineer | Jalankan MongoDB, batch ingestion, verifikasi raw documents, Spark cleaning/pivot/agregasi | Screenshot database/collection, log jumlah 5.076 raw rows dan 1.102 hourly rows, output Parquet |
| Fadhil – Analis & Model | Audit notebook baseline, pastikan skenario A–F dan pipeline MLlib dapat dijalankan ulang; siapkan split/evaluasi holdout | Notebook/script, tabel metrik lama vs holdout baru, interpretasi cluster |
| Royhan – Visualisasi & Kinerja | Mulai dashboard lima komponen dan siapkan benchmark tiga konfigurasi partition | Dashboard membaca hasil Spark; CSV benchmark 1/2/4 partitions |
| Farisi – Koordinator & Etika | Update diagram arsitektur, alasan teknologi, CAP, kajian etika/bias, README, rapat dan pembagian tugas | Dokumen arsitektur, catatan kendala, README dan riwayat commit |

**Demo M2 yang disarankan:**
1. Tampilkan tiga CSV dan hasil preflight.
2. Jalankan batch ingestion; tunjukkan MongoDB collection dan jumlah dokumen.
3. Jalankan Spark processing; tunjukkan pivot long-to-wide, query Spark SQL, execution plan, dan Parquet.
4. Tunjukkan repository dan catat apa yang belum selesai.

## M3 – Minggu 15: presentasi proyek (15 menit + 10 menit tanya jawab)

Fokus rubrik M3: kualitas analitik dan solusi (30%), demo end-to-end (25%), komunikasi (20%), penguasaan/tanya jawab (15%), etika/keterbatasan (10%).

| Anggota | Tugas M3 | Bahan presentasi |
|---|---|---|
| Royhan | Jelaskan tujuan dashboard, demo filter dan lima visualisasi, eksperimen paralel | Dashboard dan tabel runtime/speedup |
| Fadhil | Jelaskan tujuan K-Means, fitur A–F, pemilihan B, metrik holdout, profil cluster | Hasil clustering dan metrik yang dapat direproduksi |
| Dzaky | Jelaskan OpenAQ, kualitas data, batch ingestion, storage, Spark processing | CSV mentah → MongoDB → Silver/Parquet |
| Farisi | Buka presentasi, jelaskan arsitektur/teknologi, etika/bias/keterbatasan, koordinasi Q&A | Diagram arsitektur, CAP, etika, repo dan kontribusi tim |

## Urutan demo end-to-end

```text
OpenAQ CSV
  -> 01_ingest_mongodb.py
  -> MongoDB measurements_raw
  -> 02_process_spark.py
  -> MongoDB measurements_hourly + Parquet
  -> 03_train_kmeans.py
  -> MongoDB measurements_clustered + metrik + profil cluster
  -> Streamlit dashboard
  -> rekomendasi prioritas pemantauan
```

Benchmark dijalankan sebagai eksperimen terpisah agar waktu demo utama tetap terkendali. Siapkan screenshot/log hasil sebagai cadangan, tetapi jangan mengganti hasil aktual dengan angka buatan.
