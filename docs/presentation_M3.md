# Materi Presentasi Akhir (M3 — Minggu 15)

**Judul Proyek:** Indonesia Air Quality Monitoring & Clustering Dashboard  
**Mata Kuliah:** Mahadata (IF25-40402) — Institut Teknologi Sumatera  
**Kelompok:** Kelompok 10 — Kelas R  
**Durasi Target:** **15 menit presentasi** + **10 menit tanya jawab**

> **Catatan Format:** Library `python-pptx` tidak terpasang pada `.venv` proyek, sehingga seluruh materi slide disusun lengkap dalam format Markdown ini (konten, visual/screenshot aktual, penjelasan teknis, dan speaker notes) dan siap dipindahkan ke PowerPoint/Google Slides/Canva tanpa mengubah angka atau membuat mockup palsu.

## Pembagian Waktu & Pembicara (Total 15 Menit)

| Slide | Judul | Pembicara | Alokasi Waktu |
|---|---|---|---:|
| 1 | Project Overview | M. Farisi Suyitno (`123140152`) | 1,0 menit |
| 2 | Problem Statement | M. Farisi Suyitno (`123140152`) | 1,0 menit |
| 3 | Dataset & Exploratory Data Analysis | Dzaky Pramadhani (`123140208`) | 1,5 menit |
| 4 | Big Data Architecture & Technology Justification | M. Farisi Suyitno (`123140152`) | 1,5 menit |
| 5 | Data Processing (Bronze → Silver → Gold & Spark Execution) | Dzaky Pramadhani (`123140208`) | 1,5 menit |
| 6 | Machine Learning Method (Spark MLlib K-Means A–F) | M. Fadhil Hawari (`123140147`) | 1,5 menit |
| 7 | Model Results, Cluster Profiling & Outlier Sensitivity | M. Fadhil Hawari (`123140147`) | 2,0 menit |
| 8 | Dashboard Demonstration (5 Komponen Minggu 11) | Muhammad Royhan Alfitra (`123140146`) | 2,0 menit |
| 9 | Parallel Performance Experiment & Amdahl's Law | Muhammad Royhan Alfitra (`123140146`) | 1,5 menit |
| 10 | Ethics, Limitations & Conclusion | M. Farisi Suyitno (`123140152`) | 1,5 menit |
| **Total** | | **4 Anggota** | **15,0 menit** |

---

## Slide 1 — Project Overview
- **Pembicara:** M. Farisi Suyitno | **Durasi:** 1,0 menit
- **Konten Slide:**
  - **Judul:** Indonesia Air Quality Monitoring & Clustering Dashboard
  - **Subjudul:** Pipeline Analitik Mahadata Berbasis MongoDB, PySpark, Spark MLlib, dan Streamlit
  - **Tim (Kelompok 10 — Kelas R):**
    - Muhammad Royhan Alfitra (`123140146`) — Dashboard UI/UX & Parallel Performance
    - M. Fadhil Hawari (`123140147`) — Data Science & Machine Learning
    - Dzaky Pramadhani (`123140208`) — Data Engineering (Ingestion, MongoDB, Spark)
    - M. Farisi Suyitno (`123140152`) — System Architecture, Coordination & Ethics
  - **Tujuan:** Membangun pipeline Big Data end-to-end untuk mengolah, mengelompokkan pola polusi udara historis (OpenAQ) di **Jakarta, Bali, dan Medan**, serta menyajikannya sebagai dasar prioritas pemantauan.
- **Visual yang Disarankan:** Thumbnail `outputs/presentation/dashboard/01_full_dashboard.png` di sisi kanan slide.
- **Penjelasan Teknis Singkat:** Sistem memproses data sensor historis OpenAQ dari format mentah CSV hingga dashboard interaktif yang sepenuhnya terhubung ke hasil pemrosesan Spark.
- **Speaker Notes:**
  > "Selamat pagi/siang Bapak/Ibu dosen dan rekan-rekan. Kami Kelompok 10 Kelas R mempresentasikan proyek akhir Mahadata berjudul *Indonesia Air Quality Monitoring & Clustering Dashboard*. Proyek ini membangun pipeline end-to-end berbasis MongoDB, PySpark, Spark MLlib, dan Streamlit untuk menganalisis karakteristik polusi udara historis di Jakarta, Bali, dan Medan."

---

## Slide 2 — Problem Statement
- **Pembicara:** M. Farisi Suyitno | **Durasi:** 1,0 menit
- **Konten Slide:**
  - Kualitas udara perkotaan Indonesia menunjukkan pola polusi yang sangat beragam antarwilayah (metropolitan padat seperti **Jakarta**, pusat industri/urban **Medan**, dan kawasan pesisir/pariwisata **Bali**).
  - Data sensor lingkungan OpenAQ tersimpan dalam format *long* per sensor-parameter dengan cakupan waktu yang tidak seragam serta celah jam hilang.
  - **Pertanyaan Analitis:**
    1. Bagaimana karakteristik konsentrasi PM2.5 per jam dan pola diurnal di Jakarta, Medan, dan Bali?
    2. Bagaimana mengelompokkan kondisi kualitas udara secara otomatis tanpa label menggunakan parameter partikulat (`PM1`, `UM003`)?
    3. Bagaimana mendesain pipeline yang siap diperluas (*scalable*) dan menyajikan temuan secara transparan sebagai dasar keputusan pemantauan?
- **Visual yang Disarankan:** Perbandingan ringkas 3 kartu KPI aktual (`Jakarta 65,3 µg/m³`, `Medan 40,8 µg/m³`, `Bali 31,6 µg/m³`).
- **Speaker Notes:**
  > "Permasalahan utama yang kami angkat adalah bagaimana mengubah catatan mentah multi-sensor kualitas udara dari tiga karakteristik kota berbeda menjadi wawasan terstruktur: kapan jam puncak polusi terjadi, kota mana yang konsisten berada pada rezim polusi tinggi, serta bagaimana merancang arsitektur analitiknya menggunakan ekosistem Big Data."

---

## Slide 3 — Dataset & EDA
- **Pembicara:** Dzaky Pramadhani | **Durasi:** 1,5 menit
- **Konten Slide:**
  - **Sumber:** OpenAQ (lisensi **CC BY 4.0**), 3 file CSV historis Oktober 2026:
    - **Jakarta** (`location_id 6551345`): 2.135 baris · 427 jam · 5 parameter (`pm1`, `pm25`, `um003`, `temperature`, `relativehumidity`) · 1–20 Okt 2026
    - **Bali** (`location_id 6494341`): 2.290 baris · 458 jam · 5 parameter · 1–20 Okt 2026
    - **Medan** (`location_id 5586536`): 651 baris · 217 jam · 3 parameter (`pm1`, `pm25`, `um003`) · **mulai 11 Okt 2026**
  - **Total Terverifikasi (`src/00_preflight.py`):** **5.076 baris long** → **1.102 kombinasi kota-jam**, **0 duplikasi natural key**, **0 missing value** di sel sumber.
  - **Temuan Kualitas Data & EDA:**
    - Cakupan waktu tidak seimbang (Medan lebih pendek 10 hari) & terdapat celah jam hilang pada Jakarta dan Bali.
    - Parameter meteorologi tidak tersedia di Medan → pemodelan lintas kota memakai parameter partikulat bersama.
    - Korelasi Pearson sangat tinggi antar partikulat (`PM1–PM2.5`: `r = 0,978–0,993`).
    - Ringkasan PM2.5 per kota: **Jakarta** median `65,3 µg/m³` (`68,9% > 55`), **Medan** `40,8 µg/m³` (`22,6% > 55`), **Bali** `31,6 µg/m³` (`12,7% > 55`).
- **Visual yang Disarankan:** Tabel ringkas hasil `preflight_summary.json` + potongan grafik `outputs/presentation/dashboard/02_kpi_and_timeseries.png`.
- **Speaker Notes:**
  > "Sebelum ingestion, skrip preflight memvalidasi tiga file CSV OpenAQ. Total terdapat 5.076 baris long yang membentuk 1.102 kombinasi kota-jam tanpa duplikasi kunci alami. Dua temuan kualitas data penting adalah Medan baru mulai tercatat 11 Oktober dan tidak memiliki sensor suhu/kelembapan, sehingga analisis lintas kota difokuskan pada parameter bersama PM1, PM2.5, dan UM003."

---

## Slide 4 — Big Data Architecture
- **Pembicara:** M. Farisi Suyitno | **Durasi:** 1,5 menit
- **Konten Slide:**
  - **Alur End-to-End (Medallion Architecture):**
    `3 CSV OpenAQ` → `Batch Ingestion (PyMongo Upsert)` → `MongoDB Bronze (measurements_raw)` → `PySpark DataFrame + Spark SQL` → `MongoDB Silver (measurements_hourly) + Parquet` → `Spark MLlib K-Means (A–F & Refit B)` → `MongoDB Gold (measurements_clustered) + Parquet/CSV` → `Streamlit Dashboard`
  - **Justifikasi Pilihan Teknologi:**
    - **Batch Ingestion:** Dataset historis berbasis file, belum memerlukan streaming.
    - **MongoDB (NoSQL Document):** Fleksibel menampung skema sensor heterogen (Medan 3 parameter vs Jakarta/Bali 5 parameter), memiliki indeks komposit, dan terhubung langsung ke Spark via `mongo-spark-connector_2.12:10.3.0`. Tidak perlu menambah HDFS karena syarat dosen adalah HDFS **dan/atau** minimal satu NoSQL.
    - **PySpark + Parquet:** Transformasi terdistribusi, *columnar storage* analitik, dan integrasi langsung ke MLlib.
  - **Catatan CAP & Skalabilitas:** Prototipe berjalan pada MongoDB lokal single-node (`v8.0.9`, `docker-compose.yml` siap untuk Docker). Trade-off CAP (konsistensi vs ketersediaan pada replica set saat network partition) dianalisis secara konseptual untuk rencana skala produksi.
- **Visual yang Disarankan:** Diagram flowchart dari `docs/architecture.md`.
- **Speaker Notes:**
  > "Kami menerapkan pola Bronze–Silver–Gold. MongoDB dipilih sebagai penyimpanan NoSQL karena fleksibel terhadap perbedaan jumlah parameter antar lokasi sensor dan terintegrasi langsung dengan Spark melalui MongoDB Spark Connector 10.3.0. Untuk format analitik, hasil Silver dan Gold juga disimpan sebagai Parquet."

---

## Slide 5 — Data Processing (PySpark DataFrame, Lazy Evaluation & Shuffle)
- **Pembicara:** Dzaky Pramadhani | **Durasi:** 1,5 menit
- **Konten Slide:**
  - **Tiga Koleksi MongoDB Terverifikasi:**
    - Bronze `measurements_raw`: **5.076** dokumen, indeks `{city: 1, datetime_from_local: 1}` & `{location_id: 1, parameter: 1}`, idempoten (`_id = location_id|sensor_id|parameter|datetime_from_utc`, teruji 2× run tanpa duplikasi).
    - Silver `measurements_hourly`: **1.102** dokumen hasil pivot *long-to-wide* (12 kolom).
    - Gold `measurements_clustered`: **1.102** dokumen dengan fitur log dan label klaster Model B.
  - **Konsep Inti Spark (`src/02_process_spark.py`):**
    - **DataFrame & Spark SQL:** Filtering 5 parameter, validasi nilai `>= 0`, ekstraksi timestamp lokal, dedup `_id`, pivot, serta agregasi Spark SQL (`air_quality_hourly`).
    - **Lazy Evaluation:** Transformasi hanya menyusun DAG; eksekusi fisik baru berjalan saat action (`.count()`, `.show()`, `.write`).
    - **Shuffle (`Exchange`):** `hourly.explain(mode="formatted")` membuktikan **3 tahap `Exchange`** (1 pada `dropDuplicates`, 2 pada `groupBy + pivot`) karena baris parameter untuk lokasi-jam yang sama harus diredistribusi ke partisi yang sama.
- **Visual yang Disarankan:** Cuplikan terminal `explain(mode="formatted")` (menyorot `Exchange`) dan tabel contoh pivot 5 baris pertama.
- **Speaker Notes:**
  > "Pada tahap pemrosesan, PySpark membaca 5.076 dokumen dari Bronze dengan 1 partisi RDD awal, lalu mengubah format long menjadi 1.102 baris wide melalui `groupBy` dan `pivot`. Semua transformasi bersifat lazy sampai action dipanggil. Pada physical plan terlihat jelas tiga operasi Exchange yang menandakan shuffle antar partisi."

---

## Slide 6 — Machine Learning Method (Spark MLlib K-Means)
- **Pembicara:** M. Fadhil Hawari | **Durasi:** 1,5 menit
- **Konten Slide:**
  - **Tujuan:** Pengelompokan kondisi kualitas udara tanpa label (*unsupervised*) menggunakan **Spark MLlib K-Means** (`k = 2`, `seed = 42`).
  - **Pemilihan `k = 2`:** Uji `k = 2..6` menunjukkan puncak Silhouette tertinggi di `k = 2` (`0,5703` vs `0,43` pada `k = 3`).
  - **Preprocessing & Pencegahan Data Leakage (`src/03_train_kmeans.py`):**
    - Transformasi `log1p()` untuk meredam skewness distribusi partikulat.
    - **Split kronologis 80:20 per kota** (`880 train` / `222 test`) agar urutan waktu tetap terjaga.
    - Pipeline `VectorAssembler → StandardScaler → KMeans` **di-fit hanya pada data train**, lalu dievaluasi pada 222 observasi test yang sama.
  - **Enam Skenario Fitur (A–F):**
    - `A`: PM1, PM2.5, UM003 | **`B` (Kandidat Utama)**: PM1, UM003 | `C`: PM2.5, UM003 | `D`: PM1 | `E`: PM2.5 | `F`: UM003.
  - **Metrik:** Silhouette Euclidean (test, via scikit-learn), Spark squared-Euclidean Silhouette (terpisah), WSSSE (train), dan **ARI vs Model A** sebagai ukuran **konsistensi partisi** (bukan akurasi supervised).
- **Visual yang Disarankan:** Diagram alur `Train (880) -> Fit [Assembler + Scaler + KMeans] -> Transform Test (222) -> Evaluate -> Refit Model B (1.102)`.
- **Speaker Notes:**
  > "Untuk memvalidasi eksperimen baseline Minggu 10 tanpa data leakage, kami menerapkan split kronologis 80:20 per kota. Seluruh scaler dan K-Means hanya di-fit pada 880 observasi awal dan diuji pada 222 observasi akhir yang identik untuk seluruh enam skenario A sampai F."

---

## Slide 7 — Model Results, Cluster Profiling & Outlier Sensitivity
- **Pembicara:** M. Fadhil Hawari | **Durasi:** 2,0 menit
- **Konten Slide:**
  - **Ringkasan Evaluasi Holdout A–F (`880/222`, `k = 2`):**
    - **A** (3 fitur): Sil. Test `0,4792` | ARI `1,0000`
    - **B** (`PM1, UM003` — **Dipilih**): Sil. Test **`0,4860`** | WSSSE Train `587,91` | **ARI vs A `0,8629`** *(tertinggi di antara model reduksi fitur; baseline in-sample Minggu 10: Sil `0,5703`, ARI `0,878`, WSSSE `797,48`)*
    - **C** (`PM2.5, UM003`): Sil. Test `0,4884` | ARI `0,7093`
    - **D** (`PM1`): Sil. Test `0,6188` *(bias dimensi 1D)* | ARI `0,5772`
    - **E** (`PM2.5`): Sil. Test `0,5269` | ARI `0,6851` | **F** (`UM003`): Sil. Test `0,6129` | ARI `0,4175`
  - **Alasan Model B Dipilih:** ARI tertinggi terhadap A, bebas multikolinearitas `PM1–PM2.5` (`r > 0,97`), dan menjadikan **PM2.5 variabel eksternal independen** untuk menafsirkan klaster.
  - **Profil Klaster Final Model B (Refit 1.102 Data Aktual):**
    - **Cluster 0** (745 obs): Mean PM2.5 **`62,69 µg/m³`** (median `57,0`) → **Polusi Lebih Tinggi** (Jakarta 100%, Medan 76,0%, Bali 33,4%).
    - **Cluster 1** (357 obs): Mean PM2.5 **`23,46 µg/m³`** (median `23,2`) → **Polusi Lebih Rendah** (Bali 66,6%, Medan 24,0%, Jakarta 0%).
  - **Sensitivitas Outlier (`src/06_outlier_sensitivity.py`):** Per-kota IQR pada Model B membuang 11 data dengan **`ARI = 1,0000`** (0 pindah klaster); pooled IQR membuang 38 data dan justru menurunkan Silhouette (`0,5703 → 0,5596`). **Outlier dipertahankan** karena stabil & merepresentasikan lonjakan polusi nyata.
- **Visual yang Disarankan:** `outputs/presentation/dashboard/04_kmeans_scatter_plot.png` dan `outputs/presentation/dashboard/05_cluster_distribution.png`.
- **Speaker Notes:**
  > "Model B konsisten menjaga struktur partisi Model A dengan ARI holdout 0,8629, tertinggi dibanding skenario reduksi lain. Penurunan Silhouette dari 0,5703 in-sample ke 0,4860 holdout adalah perilaku normal evaluasi data masa depan. Pada refit penuh 1.102 observasi, Cluster 0 merepresentasikan rezim polusi lebih tinggi dengan mean PM2.5 62,69 µg/m³, sedangkan Cluster 1 lebih rendah di 23,46 µg/m³. Uji sensitivitas per-kota IQR menghasilkan ARI 1,0000, memastikan model sangat stabil terhadap outlier."

---

## Slide 8 — Dashboard Demonstration (5 Komponen Minggu 11)
- **Pembicara:** Muhammad Royhan Alfitra | **Durasi:** 2,0 menit *(dapat beralih singkat ke Streamlit live atau memakai screenshot aktual)*
- **Konten Slide:**
  - **Lima Komponen Utama (`dashboard/app.py`, 100% data aktual):**
    1. **KPI Cards per Kota:** Median PM2.5, mean, jumlah jam tercatat, dan persentase indikatif `> 55 µg/m³`.
    2. **Tren PM2.5 per Jam:** Garis terputus otomatis pada jam hilang (`connectgaps=False`) + garis referensi indikatif `55 µg/m³` (PP No. 22/2021 acuan 24 jam).
    3. **Heatmap PM2.5 (Jam 00–23 × Lokasi):** Mengidentifikasi jam puncak polusi — **Jakarta** puncak dini hari–pagi `05:00–06:00` (`90–94 µg/m³`), **Medan** puncak `06:00` (`89`) & `17:00` (`76`), **Bali** puncak `06:00–07:00` (`56–57`) dan terendah siang hari (`20–23`).
    4. **Scatter Plot Klaster K-Means (Model B):** Sebaran `log1p(PM1)` vs `log1p(UM003)` dengan tooltip nilai aktual.
    5. **Proporsi Klaster per Lokasi + Profil PM2.5:** Dinamis mengikuti filter kota & rentang tanggal.
  - **Dukungan Keputusan:** Memprioritaskan pengawasan kualitas udara di **Jakarta** (khususnya pukul 01:00–08:00) dan jam puncak pagi/sore di **Medan**, sementara **Bali** menjadi pembanding rezim rendah.
- **Visual yang Disarankan:** `outputs/presentation/dashboard/01_full_dashboard.png` dan `outputs/presentation/dashboard/03_heatmap_pm25.png`.
- **Speaker Notes:**
  > "Dashboard Streamlit menampilkan tepat lima komponen rancangan Minggu 11 yang membaca langsung output CSV hasil Spark. Filter lokasi dan rentang tanggal memperbarui seluruh visualisasi secara konsisten. Dari heatmap terlihat jelas puncak polusi di pagi hari pukul 05:00–06:00 pada ketiga kota, serta lonjakan sore pukul 17:00 di Medan. Perlu ditegaskan, dashboard ini analisis historis bukan real-time, dan garis 55 µg/m³ bersifat indikatif."

---

## Slide 9 — Parallel Performance Experiment
- **Pembicara:** Muhammad Royhan Alfitra | **Durasi:** 1,5 menit
- **Konten Slide:**
  - **Workload Identik:** Baca `measurements_raw` (5.076 baris aktual, 0 sintetis) → filter → `repartition` → `groupBy + pivot` → `1.102` baris (`warmups=1`, `repeats=3`, median wall time, CPU AMD Ryzen 5 5600 4 core).
  - **Eksperimen 1 — Variasi Partition (`master = local[4]` tetap):**
    - `p = 1`: **0,2790 s** (`1,000×`, eff `100%`) | `p = 2`: **0,3243 s** (`0,860×`, eff `43%`) | `p = 4`: **0,2683 s** (**`1,040×`**, eff `26%`).
  - **Eksperimen 2 (Pelengkap) — Variasi Thread (`partitions = 4` tetap):**
    - `local[1]`: **0,4475 s** (`1,000×`, eff `100%`) | `local[2]`: **0,3479 s** (**`1,286×`**, eff `64,3%`) | `local[4]`: **0,2769 s** (**`1,616×`**, eff `40,4%`).
  - **Analisis & Hukum Amdahl:**
    - Pada data kecil (5.076 baris), variasi partisi pada `local[4]` didominasi **overhead scheduling & shuffle** sehingga `p=2` bisa lebih lambat dari `p=1`.
    - Pada variasi thread (`partitions=4` tetap), speedup mencapai `1,616×` dengan fraksi serial efektif **$s \approx 49,2\%$** (I/O MongoDB 1 partisi awal + DAG scheduling).
    - **Batasan:** Mode lokal (`local[4]`) menguji paralelisme thread di satu JVM, **bukan cluster multi-node**.
- **Visual yang Disarankan:** Dua tabel + grafik batang dari `docs/performance_analysis.md`.
- **Speaker Notes:**
  > "Kami melakukan dua eksperimen kinerja pada data aktual 5.076 baris. Pertama, memvariasikan partisi 1, 2, dan 4 pada master tetap local[4]; karena datanya kecil, overhead shuffle membuat speedup hanya 1,04 kali. Kedua, sebagai pelengkap, kami menjaga 4 partisi tetap dan memvariasikan thread local[1], local[2], hingga local[4], yang menghasilkan penurunan waktu konsisten dari 0,448 detik ke 0,277 detik atau speedup 1,62 kali—sesuai Hukum Amdahl dengan bagian serial sekitar 49 persen."

---

## Slide 10 — Ethics, Limitations, and Conclusion
- **Pembicara:** M. Farisi Suyitno | **Durasi:** 1,5 menit
- **Konten Slide:**
  - **Etika, Privasi & Lisensi:**
    - Data publik OpenAQ berlisensi **CC BY 4.0** (atribusi dicantumkan di README, dashboard, dan laporan).
    - Data berupa pengukuran sensor lingkungan (bukan PII / data individu); tidak ada data pribadi yang diunggah ke repository.
  - **Bias & Keterbatasan:**
    - Bias cakupan waktu (Medan hanya mulai 11 Oktober) & spasial (1 sensor per kota tidak mewakili seluruh provinsi/Indonesia).
    - Ambang `55 µg/m³` PP No. 22/2021 adalah rata-rata 24 jam → pembandingan jam hanya indikatif.
    - Dataset aktual berukuran kecil (5.076 baris) dan berjalan di mode lokal single-node; skrip ekspansi sintetis (`src/05_expand_benchmark_data.py` dengan flag `is_synthetic=True` di koleksi terpisah) siap dijalankan bila dosen menetapkan target volume uji skala.
  - **Kesimpulan & Rencana Lanjutan:**
    - Seluruh pipeline end-to-end berjalan, reproducible, dan tervalidasi.
    - **Rekomendasi pemantauan:** Fokus pengawasan pagi/dini hari di Jakarta dan pagi/sore di Medan; perluasan periode pengamatan multi-musim dan penambahan stasiun sensor untuk tahap selanjutnya.
- **Visual yang Disarankan:** Checklist ringkas keterpenuhan 10 persyaratan tugas + atribut OpenAQ CC BY 4.0.
- **Speaker Notes:**
  > "Sebagai penutup, kami memastikan kepatuhan etika data OpenAQ CC BY 4.0 tanpa data pribadi, serta jujur mendokumentasikan keterbatasan cakupan sensor, interpretasi indikatif ambang 55 µg/m³, dan lingkungan lokal single-node. Secara keseluruhan, pipeline Big Data end-to-end dari raw CSV hingga dashboard berjalan dengan baik dan dapat direproduksi. Terima kasih, kami siap memasuki sesi tanya jawab."
