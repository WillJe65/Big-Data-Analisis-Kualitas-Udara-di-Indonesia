# Machine Learning Technical Review, Evaluation & Interpretation

**Proyek:** Indonesia Air Quality Monitoring & Clustering Dashboard (Kelompok 10 — Kelas R)  
**Penanggung Jawab Utama ML:** M. Fadhil Hawari (`123140147`)  
**Sumber Kode & Referensi Terverifikasi:**
- Implementasi pipeline produksi: `src/03_train_kmeans.py`, `src/06_outlier_sensitivity.py`
- Referensi baseline Minggu 10: `references/clustering.ipynb`, `references/clustering_pm1_um003.ipynb`, `references/clustering_satu_fitur.ipynb`, `references/rekap_percobaan.xlsx`, `references/_cek_outlier.py`

---

## 1. Audit Teknis Pipeline Spark MLlib (`src/03_train_kmeans.py`)

Seluruh sembilan kriteria validasi teknis telah diperiksa langsung pada kode sumber dan output aktual:

| # | Kriteria Teknis | Hasil Verifikasi |
|---|---|---|
| 1 | **Split kronologis 80:20 per kota** | Terverifikasi pada `chronological_split()`: `Window.partitionBy("city").orderBy("timestamp_local")` mengambil 80% jam terawal per kota sebagai train (`Bali=366`, `Jakarta=341`, `Medan=173` → total **880 baris**) dan 20% jam terakhir sebagai test (`Bali=92`, `Jakarta=86`, `Medan=44` → total **222 baris**). |
| 2 | **Anti-data leakage pada preprocessing** | Terverifikasi pada `make_pipeline()`: `VectorAssembler` → `StandardScaler(withMean=True, withStd=True)` → `KMeans(k=2, seed=42)` di-fit **hanya pada DataFrame `train`**, lalu `.transform(test)` diaplikasikan ke data holdout. |
| 3 | **Evaluasi pada observasi test yang sama** | Seluruh skenario A–F dievaluasi pada 222 observasi `test` yang identik dan disejajarkan berdasarkan `record_key` sebelum menghitung ARI. |
| 4 | **Penggunaan Silhouette Euclidean** | Dihitung via `sklearn.metrics.silhouette_score(..., metric="euclidean")` pada `scaled_features` test agar konsisten dengan metrik literatur & baseline Minggu 10; `ClusteringEvaluator` Spark (`squaredEuclidean`) disimpan terpisah agar tidak tertukar. |
| 5 | **Makna ARI (Adjusted Rand Index)** | Digunakan untuk mengukur **konsistensi partisi** antarmodel (Skenario B–F terhadap referensi 3-fitur Skenario A) pada observasi yang sama, **bukan akurasi supervised** (tidak ada ground-truth label). |
| 6 | **Interpretasi WSSSE** | `wssse_train` berasal dari `kmeans_model.summary.trainingCost` pada ruang fitur terstandarisasi. Karena jumlah dimensi fitur berbeda (1D, 2D, 3D), nilai WSSSE **tidak dibandingkan langsung lintas dimensi fitur** (hanya relevan untuk membandingkan nilai `k` pada ruang fitur yang sama). |
| 7 | **Refit Model B pada seluruh data aktual** | Setelah validasi holdout selesai, Model B (`pm1_log`, `um003_log`) di-fit ulang pada seluruh **1.102 observasi aktual** (tanpa data sintetis) untuk menghasilkan label deskriptif dashboard (`air_quality.measurements_clustered`, `outputs/models/kmeans_model_b`). |
| 8 | **Profiling klaster dengan PM2.5** | `cluster_profile` menghitung `mean_pm1`, `mean_pm25`, `median_pm25`, dan `mean_um003` per klaster. Karena `pm25` **tidak masuk sebagai fitur input Model B**, PM2.5 berfungsi sebagai **variabel eksternal independen** untuk menafsirkan tingkat keparahan polusi tiap klaster. |
| 9 | **Analisis sensitivitas outlier** | Terverifikasi melalui `src/06_outlier_sensitivity.py` untuk data asli, pooled IQR, dan per-kota IQR pada Model A & Model B (`k=2..6`). |

---

## 2. Pemilihan Jumlah Klaster (`k = 2`)

Berdasarkan eksperimen `k = 2..6` pada notebook baseline (`references/clustering.ipynb`, `references/clustering_pm1_um003.ipynb`) dan diverifikasi ulang oleh `src/06_outlier_sensitivity.py` (`outputs/outlier_sensitivity/outlier_metrics.csv`):

| `k` | Model A — WSSSE | Model A — Sil. Euclidean | Model B — WSSSE | Model B — Sil. Euclidean |
|---:|---:|---:|---:|---:|
| **2** | **1,209.41** | **0.5701** | **797.48** | **0.5703** |
| 3 | 794.72 | 0.4270 | 515.18 | 0.4347 |
| 4 | 664.85 | 0.4411 | 375.88 | 0.4214 |
| 5 | 453.34 | 0.4689 | 294.69 | 0.4588 |
| 6 | 391.35 | 0.4793 | 236.46 | 0.4700 |

Nilai Silhouette Euclidean mencapai puncak tertinggi secara konsisten pada **`k = 2`** (0.5701 pada Model A dan 0.5703 pada Model B), lalu turun tajam pada `k = 3` (~0.43). Secara operasional, dua klaster memisahkan rezim kualitas udara menjadi **kondisi polusi lebih tinggi** vs **kondisi polusi lebih rendah** secara jelas untuk prioritas pemantauan.

---

## 3. Perbandingan Skenario A–F: Baseline In-Sample (Minggu 10) vs Holdout Kronologis (Terbaru)

| Skenario | Fitur (`log1p` + `StandardScaler`) | Baseline Minggu 10 In-Sample (`n=1.102`): Sil. Euc | Baseline Minggu 10: WSSSE | Baseline Minggu 10: ARI vs A | Holdout Baru (`880/222`): WSSSE Train | Holdout Baru: Sil. Euc (Test) | Holdout Baru: Sil. Sq-Euc Spark (Test) | Holdout Baru: ARI vs A (Test) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **A** | `pm1_log, pm25_log, um003_log` | 0.5701 | 1,209.41 | 1.0000 | 886.35 | 0.4792 | 0.6740 | 1.0000 |
| **B** | `pm1_log, um003_log` | **0.5703** | **797.48** | **0.8780** | **587.91** | **0.4860** | **0.6730** | **0.8629** |
| **C** | `pm25_log, um003_log` | 0.5574 | — | 0.8510 | 615.74 | 0.4884 | 0.6662 | 0.7093 |
| **D** | `pm1_log` | 0.6593 | 326.38 | 0.7336 | 234.80 | 0.6188 | 0.7957 | 0.5772 |
| **E** | `pm25_log` | 0.6073 | 383.84 | 0.8393 | 281.46 | 0.5269 | 0.7092 | 0.6851 |
| **F** | `um003_log` | 0.6241 | 337.90 | 0.6086 | 259.92 | 0.6129 | 0.7612 | 0.4175 |

### Mengapa Angka Holdout Berbeda dari Baseline Minggu 10?
1. **Perubahan protokol evaluasi (bukan bug)**: Baseline Minggu 10 menghitung metrik pada seluruh 1.102 data sekaligus (*in-sample*). Ketika skrip baru (`06_outlier_sensitivity.py`) dijalankan *in-sample* pada 1.102 data, Model B menghasilkan **`WSSSE = 797.48`** dan **`Silhouette Euclidean = 0.5703`** — identik hingga 4 angka di belakang koma dengan Minggu 10.
2. **Evaluasi data masa depan (*chronological holdout*)**: Pada split kronologis 80:20 per kota, 20% data terakhir (sekitar 18–20 Oktober 2026) mencerminkan variasi kondisi atmosfer beberapa hari terakhir yang belum dilihat saat `StandardScaler` dan centroid K-Means di-fit pada 80% data awal. Penurunan Silhouette dari `0.5703` ke `0.4860` merupakan perilaku wajar pada evaluasi *out-of-sample* berbasis waktu dan lebih jujur secara metodologis.

---

## 4. Justifikasi Pemilihan Model B (`pm1_log` + `um003_log`)

Mengapa **Model B** tetap dipilih meskipun **Model D (`pm1_log`)** memiliki Silhouette lebih tinggi (`0.6188` pada test, `0.6593` in-sample)?

1. **Bias dimensi pada Silhouette 1D**: Pada ruang 1 dimensi (Model D, E, F), K-Means memotong garis bilangan pada satu ambang tunggal sehingga jarak intraklaster otomatis sangat kecil dan skor Silhouette tampak lebih tinggi secara matematis, namun **kehilangan informasi multivariat**.
2. **Konsistensi partisi tertinggi terhadap referensi 3-fitur (Model A)**: Pada uji holdout, Model B memiliki **`ARI vs A = 0.8629`** — jauh lebih tinggi daripada Model C (`0.7093`), Model E (`0.6851`), Model D (`0.5772`), maupun Model F (`0.4175`). Pada baseline in-sample, Model B juga tertinggi (`ARI = 0.8780`, hanya 34 dari 1.102 observasi yang berbeda dari Model A).
3. **Menghilangkan multikolinearitas tanpa kehilangan dimensi fisik**: Analisis korelasi Pearson pada `references/clustering.ipynb` menunjukkan korelasi sangat tinggi antara `pm1` dan `pm25` di ketiga kota (`Bali r = 0.978`, `Jakarta r = 0.993`, `Medan r = 0.981`). Mengeluarkan `pm25` mereduksi redundansi fitur massa partikulat, sementara mempertahankan `pm1` (massa partikel halus) + `um003` (jumlah partikel ultrafine) menjaga representasi dua karakteristik fisik polusi yang berbeda.
4. **Interpretasi PM2.5 bebas sirkularitas**: Karena `pm25` tidak dipakai sebagai fitur input Model B, pembandingan profil `mean/median PM2.5` pada hasil klaster menjadi validasi eksternal yang objektif terhadap kualitas udara di setiap klaster.

---

## 5. Interpretasi Klaster Final (Refit Full-Data Model B, `n = 1.102`)

| Klaster | Jumlah Observasi | Mean PM1 (µg/m³) | Mean PM2.5 (µg/m³) | Median PM2.5 (µg/m³) | Mean UM003 (particles/cm³) | Makna Operasional |
|---|---:|---:|---:|---:|---:|---|
| **Cluster 0** | **745** (67.6%) | 37.31 | **62.69** | **57.00** | 3,902.00 | **Rezim Polusi Lebih Tinggi** (median & mean PM2.5 di atas acuan indikatif 55 µg/m³) |
| **Cluster 1** | **357** (32.4%) | 12.24 | **23.46** | **23.20** | 1,007.80 | **Rezim Polusi Lebih Rendah** |

> **Penting — Penomoran Klaster Bersifat Arbitrer:** Pada notebook lama (`references/clustering_pm1_um003.ipynb`), partisi yang sama persis (`357` vs `745` observasi; `mean PM2.5 = 23.5` vs `62.7`) dilabeli `Cluster 0 = rendah` dan `Cluster 1 = tinggi`. Pada refit Spark terbaru (`src/03_train_kmeans.py`), inisialisasi label menukar nomor ID menjadi `Cluster 0 = tinggi` dan `Cluster 1 = rendah`. Oleh karena itu, interpretasi klaster **wajib selalu merujuk profil PM2.5 aktual**, bukan nomor 0/1.

### Distribusi Klaster per Kota (Model B Final)

| Kota | Cluster 0 (Polusi Lebih Tinggi) | Cluster 1 (Polusi Lebih Rendah) | Total Observasi |
|---|---:|---:|---:|
| **Jakarta** | **427 (100.00%)** | 0 (0.00%) | 427 |
| **Medan** | **165 (76.04%)** | 52 (23.96%) | 217 |
| **Bali** | **153 (33.41%)** | **305 (66.59%)** | 458 |

---

## 6. Hasil Analisis Sensitivitas Outlier (`src/06_outlier_sensitivity.py`)

Eksperimen membandingkan data asli (`1.102`), pembersihan **pooled IQR (1,5×)**, dan pembersihan **per-kota IQR (1,5×)** pada `k = 2`:

| Model | Varian | Baris Dibuang (Bali/Jkt/Mdn) | Sisa | Sil. Euclidean | Sil. Model Asli pada Subset | ARI vs Asli | Observasi Berpindah |
|---|---|---|---:|---:|---:|---:|---:|
| **A** | `asli` | 0 | 1,102 | 0.5701 | — | 1.0000 | 0 |
| **A** | `pooled` | 38 (30 / 0 / 8) | 1,064 | 0.5562 | 0.5595 | 0.8269 | 47 *(ID 0/1 tertukar)* |
| **A** | `perkota` | 29 (20 / 3 / 6) | 1,073 | 0.5660 | 0.5690 | 0.9069 | 25 |
| **B** | `asli` | 0 | 1,102 | 0.5703 | — | 1.0000 | 0 |
| **B** | `pooled` | 38 (30 / 0 / 8) | 1,064 | 0.5596 | 0.5636 | 0.8775 | 33 *(ID 0/1 tertukar)* |
| **B** | `perkota` | 11 (3 / 3 / 5) | 1,091 | 0.5709 | 0.5710 | **1.0000** | **0** |

**Temuan Utama:**
1. Pembuangan outlier dengan *pooled IQR* sebagian besar membuang pengamatan rendah di Bali (30 baris) dan Medan (8 baris), bukan lonjakan Jakarta (0 baris), dan justru **menurunkan Silhouette** (`0.5703 → 0.5596`).
2. Pembuangan outlier per kota pada Model B hanya membuang 11 observasi dan menghasilkan **`ARI = 1.0000`** (0 observasi berpindah klaster).
3. Keputusan mempertahankan outlier asli (yang telah distabilkan skalanya melalui transformasi `log1p`) terbukti **robust secara statistik** sekaligus **relevan secara domain** karena lonjakan ekstrem dapat mencerminkan kejadian polusi nyata.

---

## 7. Keterbatasan Model

1. **Cakupan waktu singkat & tidak seimbang**: Hanya 1–20 Oktober 2026 (Medan baru mulai 11 Oktober), sehingga belum menangkap variasi musiman (kemarau vs hujan).
2. **Satu stasiun per kota**: Pengukuran dari satu sensor OpenAQ di tiap kota belum tentu merepresentasikan seluruh wilayah metropolitan/provinsi.
3. **Asumsi bentuk klaster K-Means**: K-Means mengasumsikan klaster berbentuk sferis (jarak Euclidean) di ruang fitur terstandarisasi dan bersifat *hard clustering* tanpa probabilitas keanggotaan.
4. **Parameter meteorologi tidak seragam**: `temperature` dan `relativehumidity` tidak tersedia di Medan, sehingga belum dimasukkan ke dalam model lintas kota.

---

## 8. Ringkasan Singkat untuk Presentasi ke Dosen (±60 Detik)

> "Kami menguji enam kombinasi fitur (Skenario A–F) dengan PySpark MLlib K-Means (`log1p` + `StandardScaler`, `k=2`). Untuk menghindari *data leakage*, seluruh preprocessing dan model dievaluasi dengan *chronological holdout* 80:20 per kota (880 train, 222 test). **Model B (`PM1` + `UM003`)** dipilih karena menjaga konsistensi partisi tertinggi terhadap model penuh 3-fitur (`ARI test = 0,8629`, baseline in-sample `0,878`), menghilangkan multikolinearitas ekstrem `PM1–PM2.5` (`r > 0,97`), sekaligus menjadikan `PM2.5` sebagai variabel eksternal yang objektif untuk menafsirkan klaster. Pada refit seluruh 1.102 data aktual, Model B memisahkan rezim polusi lebih tinggi (`Cluster 0`, mean PM2.5 `62,69 µg/m³`, mendominasi 100% observasi Jakarta dan 76% Medan) dari rezim lebih rendah (`Cluster 1`, mean PM2.5 `23,46 µg/m³`, mendominasi 66,6% Bali). Uji sensitivitas outlier per-kota IQR menghasilkan `ARI = 1,0000` (0 data berpindah), membuktikan klastering stabil sehingga outlier polusi nyata tetap dipertahankan."
