# Rancangan arsitektur yang dipilih

## Alur end-to-end

```mermaid
flowchart TD
    A[3 CSV OpenAQ: Jakarta, Bali, Medan] --> B[Batch Ingestion: Python CSV + PyMongo]
    B --> C[(MongoDB: measurements_raw / Bronze)]
    C --> D[PySpark DataFrame + Spark SQL]
    D --> E[Cleaning, validasi, long-to-wide pivot, agregasi per jam]
    E --> F[(MongoDB: measurements_hourly / Silver)]
    E --> G[Parquet: outputs/parquet/hourly]
    F --> H[PySpark MLlib: K-Means A-F]
    H --> I[Holdout metrics + final Model B labels]
    I --> J[(MongoDB: measurements_clustered / Gold)]
    I --> K[CSV dashboard exports]
    K --> L[Streamlit Dashboard]
    L --> M[Prioritas pemantauan lokasi dan waktu]
```

## Pilihan teknologi dan alasan

| Tahap | Pilihan | Alasan |
|---|---|---|
| Ingesti | Batch CSV + Python | Dataset OpenAQ yang tersedia adalah tiga berkas CSV historis; streaming belum dibutuhkan |
| Penyimpanan | MongoDB | Model dokumen fleksibel untuk rekaman sensor dengan parameter/metadata; mendukung koleksi raw dan hasil agregasi; terintegrasi dengan Spark Connector |
| Pemrosesan | PySpark DataFrame + Spark SQL | Membersihkan, menggabungkan, pivot long-to-wide, dan agregasi; operasi dapat diparalelkan |
| ML | Spark MLlib K-Means | Melanjutkan eksperimen baseline kelompok dan mengelompokkan tanpa label |
| Visualisasi | Streamlit + Plotly | Dashboard ringkas mengikuti lima komponen Minggu 11 |
| Format analitik | Parquet | Format kolumnar untuk menyimpan hasil transformasi dan penggunaan ulang |

## Rancangan dokumen MongoDB

**Bronze – `measurements_raw`:** satu dokumen per sensor, parameter, dan interval waktu. Field utama: `_id`, `location_id`, `city`, `sensor_id`, `parameter`, `value`, `units`, `datetime_from_utc`, `datetime_from_local`, coverage, source file, `is_synthetic`.

**Silver – `measurements_hourly`:** satu dokumen per lokasi dan jam lokal. Field utama: `record_key`, `location_id`, `city`, `timestamp_local`, `local_date`, `local_hour`, `pm1`, `pm25`, `um003`, dan bila tersedia `temperature`, `relativehumidity`.

**Gold – `measurements_clustered`:** hasil Silver dengan `pm1_log`, `pm25_log`, `um003_log`, `prediction`, dan `cluster_label` untuk baseline Model B.

## Pola akses dan indeks

- Cari data per kota dan rentang waktu: indeks `{city: 1, datetime_from_local: 1}` pada `measurements_raw`.
- Cari sensor/parameter: indeks `{location_id: 1, parameter: 1}` pada `measurements_raw`.
- Kunci idempotensi ingestion: `_id = location_id|sensor_id|parameter|datetime_from_utc` (upsert `ReplaceOne`, teruji aman dijalankan berulang tanpa duplikasi; tetap 5.076 dokumen).

## Pemrosesan Spark (DataFrame, Lazy Evaluation, dan Shuffle)

- **Spark DataFrame & Spark SQL:** Data Bronze dibaca dari MongoDB melalui `mongo-spark-connector_2.12:10.3.0` (skema terdeteksi otomatis 18 kolom, 1 partisi RDD awal). Transformasi pembersihan, ekstraksi timestamp lokal, dedup, dan pivot long-to-wide dilakukan pada DataFrame, lalu agregasi ringkasan PM2.5 per kota dijalankan melalui Spark SQL (`air_quality_hourly`).
- **Lazy Evaluation:** Operasi `.filter()`, `.withColumn()`, `.dropDuplicates()`, `.groupBy()`, dan `.pivot()` hanya menyusun logical/physical plan tanpa langsung mengeksekusi komputasi. Eksekusi baru dipicu saat *action* seperti `.count()`, `.show()`, atau `.write` dipanggil.
- **Shuffle (`Exchange`):** Berdasarkan `hourly.explain(mode="formatted")`, terdapat tiga tahap `Exchange` (shuffle): satu untuk `dropDuplicates(["_id"])` dan dua untuk `groupBy("location_id", "city", "timezone", "timestamp_local", "local_date", "local_hour").pivot("parameter", PARAMETERS).agg(F.avg("value"))`. `groupBy` dan `pivot` memerlukan redistribusi data antar partisi berdasarkan kunci pengelompokan agar seluruh parameter (`pm1`, `pm25`, `um003`, `temperature`, `relativehumidity`) untuk kombinasi lokasi-jam yang sama berkumpul pada partisi yang sama.

## Pipeline Machine Learning (Spark MLlib)

- **Split kronologis 80:20 per kota:** Menghasilkan 880 baris train dan 222 baris test dari 1.102 observasi valid tanpa membocorkan informasi masa depan ke tahap pelatihan.
- **Pipeline stages:** `VectorAssembler` -> `StandardScaler(withMean=True, withStd=True)` -> `KMeans(k=2, seed=42)`. Seluruh tahapan hanya di-fit pada data train saat evaluasi skenario A–F.
- **Evaluasi & refit:** Silhouette Euclidean dihitung pada data test menggunakan `scikit-learn`; Spark squared-Euclidean Silhouette disimpan terpisah; ARI mengukur konsistensi partisi terhadap Model A pada observasi test yang sama (bukan akurasi supervised). Setelah validasi, Model B (`pm1_log`, `um003_log`) di-fit ulang pada seluruh 1.102 data aktual untuk menghasilkan `measurements_clustered` (Gold) dan model tersimpan di `outputs/models/kmeans_model_b`.

## CAP dan skalabilitas

MongoDB dipilih sebagai document database. Pengaturan consistency dan availability bergantung pada topologi, read/write concern, dan perilaku replica set saat terjadi network partition. Prototipe lokal satu node (baik melalui Docker Compose MongoDB 7.0 maupun service MongoDB lokal 8.0.9 pada `127.0.0.1:27017`) hanya membuktikan alur ingestion dan penyimpanan; ia belum menguji failover atau trade-off CAP dalam cluster. Jika skala diperbesar, pertimbangkan replica set, sharding berdasarkan pola akses, indeks waktu/lokasi, dan retensi data.
