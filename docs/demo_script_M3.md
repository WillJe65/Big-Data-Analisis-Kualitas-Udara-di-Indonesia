# Panduan Demonstrasi Langsung (M3 — Minggu 15)

**Proyek:** Indonesia Air Quality Monitoring & Clustering Dashboard (Kelompok 10 — Kelas R)  
**Target Waktu Demo:** ~2–3 menit di dalam slot presentasi 15 menit (efisien, bebas jeda panjang, siap backup).

> **Strategi Demo Pintar (15 Menit):**
> Karena startup JVM PySpark + training 6 skenario MLlib memakan waktu ±1–2 menit, **jangan mengulang training atau ingestion penuh secara tidak perlu di tengah presentasi** apabila seluruh koleksi MongoDB dan output sudah tersedia. Gunakan **Mode Demo Cepat** untuk presentasi utama, dan siapkan **Mode Eksekusi Penuh** hanya bila dosen meminta bukti eksekusi ulang langsung.

---

## A. Persiapan 10 Menit Sebelum Presentasi (Pre-Flight Check)

Buka PowerShell di root proyek (`d:\Fitra\College\BIG DATA\air_quality_bigdata_starter`) dan pastikan 3 hal berikut sudah siap sebelum giliran maju:

```powershell
# 1. Cek service MongoDB lokal aktif di port 27017
Get-Service MongoDB
Test-NetConnection -ComputerName 127.0.0.1 -Port 27017 | Select-Object TcpTestSucceeded

# 2. Aktifkan virtual environment proyek
.\.venv\Scripts\Activate.ps1
python --version

# 3. Verifikasi cepat seluruh koleksi MongoDB (Bronze, Silver, Gold) sudah terisi
python -c "from pymongo import MongoClient; c=MongoClient('mongodb://127.0.0.1:27017'); db=c['air_quality']; print({col: db[col].count_documents({}) for col in sorted(db.list_collection_names())}); c.close()"
```

**Output yang diharapkan:**
```text
{'measurements_clustered': 1102, 'measurements_hourly': 1102, 'measurements_raw': 5076}
```

Nyalakan dashboard Streamlit di terminal terpisah **sebelum presentasi dimulai** agar browser sudah terbuka di `http://localhost:8501`:
```powershell
.\.venv\Scripts\streamlit.exe run dashboard/app.py --server.port 8501
```

---

## B. Urutan Demo Cepat Saat Presentasi M3 (±2,5 Menit)

### Langkah 1 — Tunjukkan Data Mentah & Preflight (±20 detik — Dzaky)
```powershell
python src/00_preflight.py
```
- **Soroti:** `total_records: 5076` (Jakarta `2.135`, Bali `2.290`, Medan `651`), `unique_city_hours: 1102`, `duplicate_natural_keys: 0`.

### Langkah 2 — Bukti MongoDB Bronze, Silver, Gold & Indeks (±25 detik — Dzaky)
*(Bisa ditunjukkan lewat **MongoDB Compass** yang sudah terbuka pada database `air_quality`, atau lewat perintah terminal 1 baris berikut)*:
```powershell
python -c "from pymongo import MongoClient; c=MongoClient('mongodb://127.0.0.1:27017'); db=c['air_quality']; [print(f'{col:24s} | docs={db[col].count_documents({}):5d} | idx={list(db[col].index_information().keys())}') for col in ['measurements_raw','measurements_hourly','measurements_clustered']]; c.close()"
```
- **Soroti:** Tiga lapisan Medallion (`measurements_raw` 5.076, `measurements_hourly` 1.102, `measurements_clustered` 1.102) serta indeks `{city, datetime_from_local}` dan `{location_id, parameter}`.

### Langkah 3 — Bukti Output Spark, Parquet, MLlib & Benchmark (±30 detik — Fadhil & Royhan)
```powershell
# Lihat tabel metrik holdout A-F yang sudah terverifikasi
Get-Content outputs\dashboard\cluster_metrics_train_test.csv

# Lihat hasil benchmark 3 konfigurasi partisi & 3 konfigurasi thread
Get-Content outputs\performance\benchmark_partitions.csv
Get-Content outputs\performance\benchmark_threads.csv
```
- **Soroti:** Model B `ARI vs A = 0,8629` (holdout 880/222), model tersimpan di `outputs/models/kmeans_model_b`, Parquet di `outputs/parquet/hourly`, serta dua hasil benchmark (`p=1,2,4` dan `local[1,2,4]`).

### Langkah 4 — Demo Interaktif Dashboard Streamlit (±75 detik — Royhan)
Beralih ke jendela browser `http://localhost:8501`:
1. **Tampilan default (`Semua Kota`, `2026/10/01 – 2026/10/20`)**: tunjukkan 5 komponen secara berurutan (KPI Cards → Tren PM2.5 per Jam dengan garis indikatif 55 µg/m³ & celah jam hilang → Heatmap 00–23 → Scatter K-Means Model B → Proporsi Klaster per Lokasi + catatan profil PM2.5 aktual).
2. **Uji Filter Lokasi**: ubah dropdown ke **`Jakarta`** → tunjukkan KPI (`65,3 µg/m³`, `68,9% > 55`), tren, dan proporsi klaster (`100% Cluster 0`) langsung berubah konsisten.
3. **Uji Filter Rentang Tanggal**: pilih misalnya **`2026/10/11 – 2026/10/20`** pada `Semua Kota` → tunjukkan perbandingan periode tumpang tindih ketiga kota (karena Medan mulai 11 Oktober).
4. Kembalikan ke `Semua Kota` & rentang penuh.

---

## C. Urutan Eksekusi Penuh (Jika Dosen Meminta Run Ulang dari Awal)

Jalankan berurutan dari root proyek di PowerShell:

```powershell
# 1. Cek MongoDB (Windows Service atau Docker Compose)
Get-Service MongoDB
# (Alternatif di mesin ber-Docker: docker compose up -d mongodb)

# 2. Aktifkan virtual environment
.\.venv\Scripts\Activate.ps1

# 3. Validasi CSV mentah (Preflight)
python src/00_preflight.py

# 4. Batch ingestion ke MongoDB Bronze (aman dijalankan ulang / idempoten)
python src/01_ingest_mongodb.py

# 5. PySpark processing: Bronze -> Silver MongoDB, Parquet, CSV + Execution Plan
python src/02_process_spark.py --master "local[2]"

# 6. Spark MLlib K-Means: Holdout kronologis A-F + refit final Model B -> Gold
python src/03_train_kmeans.py --master "local[2]" --k 2

# 7. (Opsional) Analisis sensitivitas outlier (asli vs pooled IQR vs per-kota IQR)
python src/06_outlier_sensitivity.py --master "local[2]"

# 8. (Opsional) Benchmark kinerja paralel (partisi & thread)
python src/04_benchmark_partitions.py --master "local[4]" --collection measurements_raw --partitions 1,2,4 --warmups 1 --repeats 3
python src/07_benchmark_threads.py --threads 1,2,4 --partitions 4 --collection measurements_raw --warmups 1 --repeats 3

# 9. Jalankan Streamlit Dashboard
streamlit run dashboard/app.py
```

---

## D. Rencana Cadangan (Backup Plan Jika Terjadi Kendala Teknis)

Jika laptop presentasi mengalami kendala koneksi, port 8501 bentrok, atau service MongoDB terhenti mendadak, seluruh bukti aktual sudah tersedia secara offline:

1. **Screenshot Aktual Aplikasi Berjalan (`outputs/presentation/dashboard/`):**
   - `01_full_dashboard.png` — Tampilan penuh 5 komponen dashboard
   - `02_kpi_and_timeseries.png` — Filter, KPI Cards, dan Tren PM2.5 per Jam
   - `03_heatmap_pm25.png` — Heatmap PM2.5 Jam 00–23 × Lokasi
   - `04_kmeans_scatter_plot.png` — Scatter Plot Klaster K-Means (Model B)
   - `05_cluster_distribution.png` — Proporsi Klaster per Lokasi + Profil PM2.5
   - `06_filter_jakarta.png` — Bukti interaktivitas filter lokasi (`Jakarta`)
2. **Rekaman Demo Cadangan (Disarankan Direkam H-1):** Rekam video layar ±90 detik (OBS Studio) yang menampilkan terminal preflight/MongoDB + klik filter kota & tanggal di `http://localhost:8501`, simpan sebagai `outputs/presentation/demo_backup.mp4` sebelum hari-H.
3. **Metrik & Artefak Tersimpan Offline:**
   - Metrik Holdout A–F: `outputs/dashboard/cluster_metrics_train_test.csv`
   - Sensitivitas Outlier: `outputs/outlier_sensitivity/*.csv`
   - Benchmark Kinerja: `outputs/performance/benchmark_partitions.csv` & `benchmark_threads.csv`
   - Model MLlib & Parquet: `outputs/models/kmeans_model_b/` & `outputs/parquet/{hourly,clustered}/`
   *(Catatan: Dashboard Streamlit membaca CSV di `outputs/dashboard/`, sehingga **tetap berjalan penuh bahkan jika MongoDB sedang mati sementara saat presentasi**.)*
