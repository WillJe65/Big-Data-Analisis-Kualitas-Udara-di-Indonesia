# Indonesia Air Quality – End-to-End Big Data Starter

Starter project ini memetakan persyaratan tugas Mahadata IF25-40402 ke pipeline yang bisa dijalankan bertahap. Pipeline memakai tiga CSV OpenAQ yang diberikan, MongoDB sebagai NoSQL, PySpark untuk pemrosesan, Spark MLlib untuk K-Means, dan Streamlit untuk dashboard.

> **Penting:** data riil yang disediakan relatif kecil (5.076 baris sensor-parameter, 1.102 kombinasi kota-jam setelah pivot). Ini bukan bukti dataset sudah berskala Big Data. Jika dosen menetapkan ambang volume, gunakan script replikasi sintetis hanya untuk benchmark dan pisahkan dari analisis aktual.

## 1. Isi project

```text
air_quality_bigdata_starter/
├── data/raw/                     # 3 file CSV OpenAQ asli
├── src/
│   ├── 00_preflight.py           # validasi file dan ringkasan input
│   ├── 01_ingest_mongodb.py      # batch ingestion ke MongoDB
│   ├── 02_process_spark.py       # Bronze -> Silver dengan Spark DataFrame/SQL
│   ├── 03_train_kmeans.py        # A-F, chronological holdout, final Model B
│   ├── 04_benchmark_partitions.py# benchmark partition 1, 2, 4 (master tetap local[4])
│   ├── 05_expand_benchmark_data.py # data sintetis terpisah untuk uji volume
│   ├── 06_outlier_sensitivity.py # analisis sensitivitas outlier (asli vs pooled vs per kota)
│   ├── 07_benchmark_threads.py   # benchmark pelengkap local[1], local[2], local[4]
│   ├── clustering_core.py        # modul bersama clustering K-Means (selaras dengan tubes)
│   ├── config.py
│   └── spark_utils.py
├── dashboard/app.py              # 5 komponen dashboard Minggu 11
├── .streamlit/config.toml        # tema tampilan terang dashboard
├── docs/                         # audit, arsitektur, ML, performa, M3 deck, Q&A, demo script
├── references/                   # notebook dan rekap eksperimen sebelumnya
├── CONTRIBUTING.md               # panduan kontribusi Git 4 anggota
├── docker-compose.yml            # MongoDB lokal (opsional jika memakai Docker)
└── requirements.txt
```

## 2. Arsitektur yang dipilih

**OpenAQ CSV → batch ingestion → MongoDB Bronze → PySpark DataFrame/Spark SQL → MongoDB Silver + Parquet → Spark MLlib K-Means → MongoDB Gold/CSV → Streamlit dashboard.**

MongoDB dipilih sebagai satu basis data NoSQL; dokumen tugas mensyaratkan HDFS dan/atau minimal satu NoSQL. Tidak perlu menambah HDFS hanya untuk menambah teknologi jika MongoDB sudah menjadi storage yang dijustifikasi. Rincian ada di `docs/architecture.md`.

## 3. Persiapan environment

Disarankan Python 3.10 atau 3.11, Java 17, Docker, dan koneksi internet pada eksekusi pertama agar Spark bisa mengambil MongoDB Spark Connector.

1. Buat virtual environment dan install dependensi:

```bash
python -m venv .venv
# Linux/macOS
source .venv/bin/activate
# Windows PowerShell: .venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
```

2. Salin `.env.example` menjadi `.env` dan sesuaikan bila perlu.
3. Jalankan MongoDB (pilih salah satu):

```bash
# Opsi A: Docker Compose (MongoDB 7.0)
docker compose up -d mongodb

# Opsi B: MongoDB lokal native (Windows Service / mongod di 127.0.0.1:27017)
# Pastikan service MongoDB aktif pada port 27017 sesuai MONGO_URI di .env
```

> **Catatan khusus Windows (PySpark):** Spark di Windows memerlukan `winutils.exe` dan `hadoop.dll` (Hadoop 3.3.x). `src/spark_utils.py` otomatis mendeteksi folder lokal proyek `.hadoop/bin/` jika `HADOOP_HOME` belum disetel di sistem, serta mengarahkan `PYSPARK_PYTHON` ke interpreter `.venv`. Folder `.hadoop/` diabaikan oleh Git (`.gitignore`).

4. Pastikan tiga CSV ada pada `data/raw/` (sudah disertakan pada starter ZIP).

MongoDB Spark Connector dipasang melalui Maven coordinate `org.mongodb.spark:mongo-spark-connector_2.12:10.3.0`. Versi 10.3 menambahkan dukungan Spark 3.3, 3.4, dan 3.5. Jika memakai versi Spark/Scala berbeda, sesuaikan connector yang kompatibel.

## 4. Urutan menjalankan pipeline aktual

Jalankan dari root folder project.

### Langkah 0 – periksa CSV

```bash
python src/00_preflight.py
```

Ekspektasi untuk file yang disertakan: 5.076 baris long dan 1.102 kombinasi kota-jam. Perbedaan dari angka ini perlu diperiksa sebelum melanjutkan.

### Langkah 1 – batch ingestion ke MongoDB

```bash
python src/01_ingest_mongodb.py
```

Hasil: database `air_quality`, collection `measurements_raw`. Jalankan ulang aman karena memakai natural key sebagai `_id` dan upsert.

### Langkah 2 – processing Spark

```bash
python src/02_process_spark.py --master 'local[2]'
```

Hasil:
- MongoDB `measurements_hourly` (Silver)
- Parquet `outputs/parquet/hourly`
- CSV folder `outputs/dashboard/hourly`, `city_summary`, `data_quality`

Bagian `groupBy + pivot` menghasilkan shuffle. Transformasi Spark bersifat lazy sampai action seperti `count()` dipanggil. Script mencetak schema, jumlah partition, execution plan, dan contoh query Spark SQL.

### Langkah 3 – evaluasi K-Means (k-sweep + holdout)

```bash
# Mode pipeline penuh (membaca dari MongoDB Silver)
python src/03_train_kmeans.py --master 'local[2]' --k 2

# Mode cepat lokal tanpa MongoDB (langsung dari data/raw/*.csv)
python src/03_train_kmeans.py --master 'local[2]' --source csv --k 2
```

Pipeline menjalankan dua evaluasi melalui modul bersama `src/clustering_core.py`:
1. **Sweep in-sample `k = 2..6` Model A & B** (selaras dengan notebook baseline di `E:\Tugas\MahaData\tubes`), disimpan ke `outputs/dashboard/cluster_metrics_k_sweep.csv`.
2. **Split kronologis 80/20 per kota** (`880` train / `222` test); assembler, scaler, dan K-Means di-fit pada bagian train untuk enam skenario A–F pada `k = 2`. Metrik Euclidean silhouette dihitung pada test set; Spark squared-Euclidean silhouette disimpan terpisah agar tidak tertukar. ARI antar model adalah ukuran kesepakatan partisi pada observasi test yang sama, bukan akurasi supervised.

Setelah evaluasi, Model B (`pm1_log` + `um003_log`) di-fit ulang pada seluruh data aktual dengan kanonisasi ID klaster (berdasarkan urutan menurun `mean_pm25`) untuk menghasilkan label dashboard. Hasil disimpan ke MongoDB `measurements_clustered` (pada mode MongoDB), Parquet, dan CSV dashboard.

### Langkah 3b – analisis sensitivitas outlier (opsional / validasi)

```bash
python src/06_outlier_sensitivity.py --master 'local[2]'
```

Secara default `--source auto` membaca Parquet lokal jika tersedia atau langsung dari CSV mentah (dapat diberi `--source mongodb` untuk membaca MongoDB). Script membandingkan klastering pada data asli, pembersihan pooled IQR (1,5×), dan pembersihan per-kota IQR (1,5×) untuk Model A dan Model B tanpa menghapus outlier pada pipeline utama maupun mengubah `references/_cek_outlier.py`. Hasil disimpan ke `outputs/outlier_sensitivity/`.

### Langkah 4 – dashboard

```bash
streamlit run dashboard/app.py
```

Dashboard hanya memiliki komponen yang diminta Minggu 11: KPI Cards, tren waktu PM2.5, heatmap jam × kota, scatter klaster, dan proporsi klaster per kota.

## 5. Benchmark kinerja Spark (3 konfigurasi)

Jalankan setelah ingestion dan processing selesai:

```bash
# Eksperimen 1 (utama): variasi jumlah partition 1, 2, 4 pada master tetap local[4]
python src/04_benchmark_partitions.py --master 'local[4]' --collection measurements_raw --partitions 1,2,4 --warmups 1 --repeats 3

# Eksperimen 2 (pelengkap): variasi worker threads local[1], local[2], local[4] pada partition tetap 4
python src/07_benchmark_threads.py --threads 1,2,4 --partitions 4 --collection measurements_raw --warmups 1 --repeats 3
```

Hasil disimpan pada `outputs/performance/benchmark_partitions.csv` dan `outputs/performance/benchmark_threads.csv`; kolom mencakup median waktu, speedup, dan parallel efficiency. Benchmark lokal bukan bukti pemrosesan multi-node. Analisis lengkap (termasuk Hukum Amdahl) tersedia pada `docs/performance_analysis.md`.

## 6. Memperbesar data hanya untuk uji volume/performa

Ambang volume perlu dikonfirmasi kepada dosen. Setelah memperoleh angka target, jalankan contoh berikut dengan mengganti angka target:

```bash
python src/05_expand_benchmark_data.py --target-rows 100000
python src/04_benchmark_partitions.py --master 'local[4]' --collection measurements_benchmark --partitions 1,2,4 --warmups 1 --repeats 3
```

`100000` di atas hanya contoh perintah, **bukan ambang resmi dosen**. Script membuat koleksi terpisah `measurements_benchmark`; baris replika ditandai `is_synthetic=True` dan tanggalnya digeser. Jangan gunakan koleksi ini untuk EDA, training final, KPI, atau rekomendasi kualitas udara.

## 7. Bagaimana kode ini memenuhi persyaratan dosen

Baca `docs/requirements_mapping.md`. Ringkasannya:
- Ingesti: batch CSV → MongoDB.
- Storage: MongoDB NoSQL (document model), indeks dan pembahasan CAP.
- Processing: Spark DataFrame/SQL, long-to-wide pivot, lazy evaluation, shuffle.
- ML: MLlib K-Means A–F, split data, evaluasi, interpretasi.
- Performance: tiga konfigurasi partition, waktu, speedup.
- Volume: replikasi sintetis terkontrol di collection benchmark terpisah.
- Decision support: dashboard lima visualisasi.
- Ethics/privacy: `docs/ethics_and_limitations.md`.
- Repository: file konfigurasi, README, dependensi, dan riwayat commit.

## 8. Peran tim (Kelompok 10 — Kelas R)

| Anggota | NIM | Peran sesuai pembagian tugas | File/hasil utama |
|---|---|---|---|
| Dzaky Pramadhani | `123140208` | Data Engineering | `00_preflight.py`, `01_ingest_mongodb.py`, `02_process_spark.py`, MongoDB & Spark |
| M. Fadhil Hawari | `123140147` | Data Science & Machine Learning | `03_train_kmeans.py`, `06_outlier_sensitivity.py`, `docs/ml_evaluation_and_interpretation.md` |
| Muhammad Royhan Alfitra | `123140146` | Dashboard UI/UX & Kinerja | `dashboard/app.py`, `04_benchmark_partitions.py`, `07_benchmark_threads.py`, `docs/performance_analysis.md` |
| M. Farisi Suyitno | `123140152` | System Architecture, Coordination & Ethics | `docs/architecture.md`, `docs/ethics_and_limitations.md`, `docs/presentation_M3.md`, `docs/lecturer_QA.md`, `CONTRIBUTING.md` |

Panduan alur kerja Git dan commit per anggota tersedia di `CONTRIBUTING.md`. Semua anggota tetap wajib memahami seluruh pipeline dan dapat menjawab pertanyaan teknis.

## 9. Dokumentasi & Persiapan Presentasi M3

- Audit teknis akhir: `docs/final_technical_audit.md`
- Evaluasi ML & sensitivitas outlier: `docs/ml_evaluation_and_interpretation.md`
- Analisis performa paralel & Hukum Amdahl: `docs/performance_analysis.md`
- Materi slide presentasi M3 (10 slide, 15 menit): `docs/presentation_M3.md`
- Bank 25 Q&A dosen: `docs/lecturer_QA.md`
- Skrip demo langsung & backup plan: `docs/demo_script_M3.md`
- Screenshot aktual dashboard: `outputs/presentation/dashboard/`

## 10. Catatan penggunaan AI, lisensi, dan sumber

Sesuaikan dokumentasi penggunaan AI dengan ketentuan dosen dan nyatakan bagian yang dibantu. Semua anggota harus memahami kode. Dataset `data/raw/openaq_location_*.csv` bersumber dari **OpenAQ** dengan lisensi **CC BY 4.0**; atribusi sumber wajib dipertahankan pada repository, dashboard, slide presentasi, dan laporan akhir. Jangan mengunggah data pribadi atau `.env` ke repository publik.
