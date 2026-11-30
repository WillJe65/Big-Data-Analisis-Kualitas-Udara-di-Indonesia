# Final Technical Audit — Indonesia Air Quality Big Data Pipeline

**Mata Kuliah:** Mahadata (IF25-40402) — Institut Teknologi Sumatera  
**Kelompok:** Kelompok 10 — Kelas R  
**Anggota Tim:**
- Muhammad Royhan Alfitra (`123140146`) — Dashboard & UI/UX, Parallel Performance Benchmark
- M. Fadhil Hawari (`123140147`) — Data Science & Machine Learning (K-Means, Holdout, Outlier Sensitivity)
- Dzaky Pramadhani (`123140208`) — Data Engineering (OpenAQ Ingestion, MongoDB Storage, Spark Processing)
- M. Farisi Suyitno (`123140152`) — System Architecture, Coordination & Ethics

---

## 1. Kondisi Environment Aktual (Terverifikasi)

| Komponen | Versi / Kondisi Terverifikasi | Status |
|---|---|---|
| **Operating System** | Windows 11 (`Microsoft Windows NT 10.0.26200.0`) | Aktif |
| **Python & Virtual Env** | Python `3.11.5` di `.venv` (`pyspark==3.5.3`, `pymongo==4.10.1`, `pandas==2.2.3`, `numpy==2.1.3`, `scikit-learn==1.5.2`, `streamlit==1.41.1`, `plotly==5.24.1`, `python-dotenv==1.0.1`) | Terverifikasi |
| **Java Runtime** | Oracle JRE `1.8.0_501` (64-bit) | Terverifikasi bekerja dengan PySpark 3.5.3 & MongoDB Spark Connector 10.3.0 |
| **Hadoop Local Utils (Windows)** | `.hadoop/bin/winutils.exe` & `hadoop.dll` (Hadoop 3.3.5), dideteksi otomatis oleh `src/spark_utils.py`, diabaikan di `.gitignore` | Terverifikasi |
| **MongoDB** | MongoDB Server `8.0.9` berjalan sebagai Windows Service pada `127.0.0.1:27017` | Aktif & Terverifikasi |
| **MongoDB Spark Connector** | `org.mongodb.spark:mongo-spark-connector_2.12:10.3.0` (cache Ivy `C:\Users\study\.ivy2`) | Terverifikasi |
| **Docker** | Tidak terpasang pada mesin lokal (`docker-compose.yml` tetap dipertahankan untuk lingkungan berbasis Docker) | Tidak digunakan lokal |

---

## 2. Verifikasi Independen Komponen & Output

Seluruh komponen berikut telah diverifikasi langsung terhadap file disk dan database MongoDB:

| Komponen | Lokasi / Artefak | Hasil Verifikasi Aktual | Kecocokan dengan Laporan Sebelumnya |
|---|---|---|---|
| **Data Mentah OpenAQ** | `data/raw/openaq_location_{6551345,5586536,6494341}_2026.csv` | 3 CSV utuh: Jakarta 2.135, Bali 2.290, Medan 651 (total **5.076** baris, **1.102** kota-jam) | Cocok 100% |
| **Preflight** | `outputs/preflight_summary.json` | 5.076 records, 1.102 unique city-hours, 0 duplicate natural keys, 0 warnings | Cocok 100% |
| **MongoDB Bronze** | `air_quality.measurements_raw` | **5.076** dokumen; indeks `_id_`, `city_1_datetime_from_local_1`, `location_id_1_parameter_1` | Cocok 100% |
| **MongoDB Silver** | `air_quality.measurements_hourly` | **1.102** dokumen | Cocok 100% |
| **MongoDB Gold** | `air_quality.measurements_clustered` | **1.102** dokumen | Cocok 100% |
| **Parquet Storage** | `outputs/parquet/hourly`, `outputs/parquet/clustered` | Masing-masing **1.102** baris, terbaca penuh via PyArrow/Pandas | Cocok 100% |
| **Spark MLlib Model** | `outputs/models/kmeans_model_b` | `metadata/_SUCCESS` dan seluruh 3 stage (`VectorAssembler`, `StandardScaler`, `KMeans`) tersedia | Cocok 100% |
| **Dashboard CSV Outputs** | `outputs/dashboard/` | `hourly` (1.102), `city_summary` (3), `data_quality` (3), `clustered` (1.102), `cluster_profile` (2), `cluster_city_distribution` (5), `cluster_metrics_train_test.csv` (6) | Cocok 100% |
| **Outlier Sensitivity** | `outputs/outlier_sensitivity/` | 5 CSV lengkap (`dropped_summary`, `metrics`, `ari_comparison`, `cluster_profiles`, `city_distribution`) | Cocok 100% |
| **Performance Benchmark** | `outputs/performance/benchmark_partitions.csv` | 3 konfigurasi partisi (`1, 2, 4`) pada `local[4]`, `measurements_raw` (5.076 aktual, 0 sintetis) | Cocok 100% |
| **Synthetic Expansion** | `air_quality.measurements_benchmark` | Belum dijalankan (`collection` belum ada) sesuai instruksi menunggu ambang volume dosen | Sesuai ketentuan |
| **Reference Files** | `references/` | 3 notebook, `rekap_percobaan.xlsx`, dan `_cek_outlier.py` utuh tidak termodifikasi | Utuh |

---

## 3. Celah Teknis & Kesiapan Presentasi yang Teridentifikasi

1. **Git Repository Belum Diinisialisasi** *(akan ditangani di Phase E)*: Folder belum memiliki `.git` maupun panduan kontribusi spesifik 4 anggota.
2. **Validasi Visual & Screenshot Dashboard Aktual** *(akan ditangani di Phase D)*: Dashboard sudah lolos Streamlit `AppTest`, namun perlu penataan tampilan visual yang rapi untuk presentasi M3 (tetap 5 komponen Minggu 11, data 100% aktual) serta tangkapan layar asli di `outputs/presentation/dashboard/`.
3. **Eksperimen Benchmark Tambahan (`local[1]` vs `local[2]` vs `local[4]`)** *(akan ditangani di Phase C)*: Benchmark partisi (`1, 2, 4` pada `local[4]`) sudah ada; menambahkan eksperimen variasi thread Spark (`local[1]`, `local[2]`, `local[4]`) pada jumlah partisi tetap memperkaya analisis Hukum Amdahl dan overhead lokal tanpa mengganti eksperimen partisi yang sudah valid.
4. **Dokumen Analitik & Presentasi M3** *(akan ditangani di Phase B, C, F, G, H)*: Perlu penyusunan dokumen evaluasi ML lengkap (`docs/ml_evaluation_and_interpretation.md`), analisis performa (`docs/performance_analysis.md`), outline presentasi 10 slide (`docs/presentation_M3.md`), bank Q&A dosen ≥20 pertanyaan (`docs/lecturer_QA.md`), dan skrip demo langsung (`docs/demo_script_M3.md`).
5. **Dependensi Opsional Tidak Terpasang**: `matplotlib`, `kaleido`, `python-pptx`, dan `playwright` tidak ada di `.venv`. Karena environment `.venv` telah stabil, seluruh dokumen presentasi disusun dalam Markdown yang siap diimpor/dipresentasikan, dan tangkapan layar aktual dashboard diambil langsung dari aplikasi Streamlit yang sedang berjalan melalui browser.
6. **Ambang Volume Sintetis (Tertunda — Menunggu Konfirmasi Dosen)**: `src/05_expand_benchmark_data.py` sengaja belum dijalankan agar tidak menetapkan angka target secara sepihak.

---

## 4. Kesimpulan Status Teknis

Pipeline Big Data end-to-end (`OpenAQ CSV -> MongoDB Bronze -> PySpark Silver/Parquet -> Spark MLlib K-Means -> MongoDB Gold/CSV -> Streamlit Dashboard`) berstatus **BERFUNGSI PENUH & REPRODUCIBLE**. Tidak diperlukan instalasi ulang dependensi atau perombakan komponen inti; fokus tahap berikutnya adalah tinjauan akademis ML & performa, finalisasi visual & screenshot dashboard aktual, inisialisasi Git lokal, serta penyusunan paket presentasi M3.
