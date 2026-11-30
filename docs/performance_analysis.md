# Parallel Performance Experiment & Analysis

**Proyek:** Indonesia Air Quality Monitoring & Clustering Dashboard (Kelompok 10 — Kelas R)  
**Penanggung Jawab Kinerja:** Muhammad Royhan Alfitra (`123140146`)  
**Sumber Skrip & Hasil Terverifikasi:**
- Eksperimen 1 (Variasi Partition): `src/04_benchmark_partitions.py` → `outputs/performance/benchmark_partitions.csv`
- Eksperimen 2 (Variasi Worker Threads): `src/07_benchmark_threads.py` → `outputs/performance/benchmark_threads.csv`

---

## 1. Konfigurasi Eksperimen & Lingkungan Pengujian

| Parameter | Nilai Terverifikasi |
|---|---|
| **Host CPU** | AMD Ryzen 5 5600 (4 core aktif / 8 logical processors) |
| **OS / Runtime** | Windows 11, Python 3.11.5 (`.venv`), Oracle JRE `1.8.0_501`, PySpark `3.5.3` |
| **Storage Sumber** | MongoDB Server `8.0.9` lokal (`127.0.0.1:27017`), koleksi `air_quality.measurements_raw` |
| **Dataset Uji** | **5.076 record aktual** (`is_synthetic = False`, 0 data sintetis) → menghasilkan **1.102 baris hourly** |
| **Workload Identik** | Filter 5 parameter (`pm1`, `pm25`, `um003`, `temperature`, `relativehumidity`) → cast `double` & validasi `>= 0` → `regexp_extract` timestamp lokal → `repartition(p)` → `groupBy(location_id, city, timestamp_local).pivot(parameter).agg(avg(value)).count()` |
| **Protokol Pengukuran** | `warmups = 1` (tidak dihitung) + `repeats = 3`, diukur dengan `time.perf_counter()`, agregasi menggunakan **median** |

> **Audit Repeatability `src/04_benchmark_partitions.py`:**
> - Warm-up diterapkan konsisten (`1×`) sebelum setiap konfigurasi untuk meredam efek kompilasi JIT JVM dan cold cache pertama.
> - Median dihitung dengan `statistics.median(times)` agar tahan terhadap outlier sesaat dari OS scheduler.
> - Speedup dihitung tepat sebagai $S = T_{\text{baseline}} / T_{\text{config}}$ dan parallel efficiency sebagai $E = S / (P / P_{\text{baseline}})$.
> - Seluruh konfigurasi mengeksekusi fungsi `workload()` yang sama persis dan terverifikasi menghasilkan tepat `1.102` baris output.

---

## 2. Eksperimen 1 — Variasi Jumlah Partition (`local[4]` Tetap)

Eksperimen utama menjaga Spark master tetap pada **`local[4]`** dan memvariasikan jumlah partisi shuffle (`repartition(p)` dan `spark.sql.shuffle.partitions`) pada 3 konfigurasi: **1, 2, dan 4**.

| Partitions (`p`) | Spark Master | Median (s) | Min – Max (s) | Output Rows | Speedup vs `p=1` | Parallel Efficiency |
|---:|---|---:|---|---:|---:|---:|
| **1** *(baseline)* | `local[4]` | **0.2790** | 0.2672 – 0.3314 | 1,102 | **1.000×** | 100.0% |
| **2** | `local[4]` | **0.3243** | 0.2698 – 0.3268 | 1,102 | **0.860×** | 43.0% |
| **4** *(tercepat)* | `local[4]` | **0.2683** | 0.2654 – 0.3529 | 1,102 | **1.040×** | 26.0% |

```mermaid
xychart-beta
    title "Eksperimen 1: Median Runtime (detik) vs Jumlah Partition (master=local[4])"
    x-axis ["p=1", "p=2", "p=4"]
    y-axis "Median Runtime (detik)" 0 --> 0.40
    bar [0.2790, 0.3243, 0.2683]
```

**Temuan Eksperimen 1:**
- Konfigurasi tercepat adalah **`p = 4`** (`0.2683 s`, speedup `1.040×`), diikuti `p = 1` (`0.2790 s`), sedangkan `p = 2` sedikit lebih lambat (`0.3243 s`, speedup `0.860×`).
- Pada data kecil (5.076 baris), penambahan partisi dari 1 ke 2 atau 4 hanya memberikan perubahan waktu dalam orde puluhan milidetik karena overhead pembuatan task shuffle melebihi penghematan waktu komputasi per partisi.

---

## 3. Eksperimen 2 (Pelengkap) — Variasi Thread Spark (`local[1]`, `local[2]`, `local[4]`)

Berbeda dari Eksperimen 1, eksperimen pelengkap ini **menjaga struktur partisi tetap pada `partitions = 4`** dan memvariasikan jumlah thread worker lokal (`local[1]`, `local[2]`, `local[4]`) pada masing-masing `SparkSession` terpisah.

| Spark Master | Worker Threads (`N`) | Fixed Partitions | Median (s) | Min – Max (s) | Output Rows | Speedup vs `local[1]` | Parallel Efficiency |
|---|---:|---:|---:|---|---:|---:|---:|
| **`local[1]`** *(baseline)* | 1 | 4 | **0.4475** | 0.4238 – 0.4554 | 1,102 | **1.000×** | 100.0% |
| **`local[2]`** | 2 | 4 | **0.3479** | 0.3056 – 0.4106 | 1,102 | **1.286×** | 64.3% |
| **`local[4]`** *(tercepat)* | 4 | 4 | **0.2769** | 0.2354 – 0.3537 | 1,102 | **1.616×** | 40.4% |

```mermaid
xychart-beta
    title "Eksperimen 2: Median Runtime (detik) vs Worker Threads (partitions=4)"
    x-axis ["local[1]", "local[2]", "local[4]"]
    y-axis "Median Runtime (detik)" 0 --> 0.50
    bar [0.4475, 0.3479, 0.2769]
```

**Perbedaan Kedua Eksperimen:**
- **Eksperimen 1** mengukur pengaruh **granularitas partisi data** (`1, 2, 4`) pada jumlah thread yang sama (`local[4]`).
- **Eksperimen 2** mengukur pengaruh **kapasitas eksekusi paralel lokal** (`1, 2, 4` thread) pada beban shuffle partisi yang identik (`partitions = 4`). Ketika 4 partisi dieksekusi oleh 1 thread (`local[1]`), keempat task berjalan berurutan (`0.4475 s`); ketika dinaikkan ke 2 dan 4 thread, waktu turun konsisten hingga `0.2769 s` (**speedup 1.616×**).

---

## 4. Analisis Faktor Penentu Kinerja & Hukum Amdahl

1. **Pengaruh Ukuran Data (`5.076` record)**: Total waktu eksekusi hanya `0.27–0.45 detik`. Ukuran payload yang kecil membuat porsi komputasi murni (agregasi rata-rata numerik) jauh lebih singkat dibanding biaya tetap (*fixed overhead*) setiap job Spark.
2. **Task Scheduling Overhead**: Setiap partisi tambahan menghasilkan task baru pada DAG Scheduler dan Task Scheduler Spark. Pada Eksperimen 1 (`p=2`), biaya penjadwalan dan sinkronisasi 2 task shuffle sempat melampaui waktu pemrosesan 1 partisi tunggal.
3. **Shuffle (`repartition` + `groupBy/pivot`)**: Workload memicu pertukaran data antar partisi (serialisasi, penulisan buffer shuffle lokal, dan penggabungan kunci `location_id + city + timestamp_local`). Semakin banyak partisi pada data kecil, semakin banyak file shuffle kecil yang harus dikelola.
4. **CPU Utilization & I/O Contention**: Pada mesin lokal, JVM Spark dan proses `mongod` berbagi CPU, RAM, dan disk yang sama. Pembacaan awal koleksi `measurements_raw` dari MongoDB menghasilkan 1 partisi awal yang bersifat sekuensial sebelum `repartition`.
5. **Analisis Hukum Amdahl (Amdahl's Law)**:
   Hukum Amdahl menyatakan batas maksimum speedup untuk $N$ prosesor dengan fraksi eksekusi serial $s$:
   $$S(N) = \frac{1}{s + \frac{1 - s}{N}}$$
   Dari Eksperimen 2 pada $N = 4$ diperoleh $S(4) = 1.616\times$, yang mengimplikasikan fraksi serial efektif:
   $$s = \frac{\frac{1}{S(4)} - \frac{1}{4}}{1 - \frac{1}{4}} = \frac{0.6188 - 0.25}{0.75} \approx 0.492 \text{ (sekitar 49,2\% serial/overhead)}$$
   Jika nilai $s = 0.492$ dimasukkan untuk memprediksi $N = 2$, diperoleh $S_{\text{pred}}(2) = \frac{1}{0.492 + 0.508/2} = 1.34\times$, sangat dekat dengan hasil terukur `1.286×`. Dengan fraksi serial ~49% (pembacaan MongoDB, perencanaan DAG Catalyst, dan koordinasi shuffle pada data kecil), speedup teoritis maksimum pada dataset ini bahkan untuk $N \to \infty$ terbatas di bawah $1 / 0.492 \approx 2.03\times$.

---

## 5. Keterbatasan & Catatan Uji Skala

- **Bukan Cluster Multi-Node**: Baik `local[4]` maupun variasi `local[1..4]` berjalan di satu mesin dalam satu JVM; hasil ini tidak mengklaim skalabilitas horizontal multi-node ataupun network-shuffle antar worker fisik.
- **Data Sintetis Belum Dijalankan**: Dataset aktual tetap **5.076 baris**. Skrip `src/05_expand_benchmark_data.py` tersedia dan siap dijalankan pada koleksi terpisah `measurements_benchmark` (dengan flag `is_synthetic=True`) **hanya setelah dosen mengonfirmasi target volume resmi**, sehingga manfaat skalabilitas pada volume lebih besar dapat diuji tanpa mencampuri analisis polusi aktual.
