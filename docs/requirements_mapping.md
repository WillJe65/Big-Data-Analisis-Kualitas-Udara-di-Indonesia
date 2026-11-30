# Pemetaan persyaratan dosen ke komponen kode

Dokumen acuan: **Rancangan Tugas Kelompok Mahadata IF25-40402**, khususnya persyaratan teknis minimum (halaman 2–3), tahapan M1–M4 (halaman 3–4), dan rubrik (halaman 5–6).

| Persyaratan dosen | Implementasi pada starter project | Bukti yang harus ditampilkan | Status validasi |
|---|---|---|---|
| Ingesti batch atau streaming | `src/01_ingest_mongodb.py` membaca tiga CSV OpenAQ dan melakukan upsert ke MongoDB | Jumlah baris per file, log ingestion, koleksi `measurements_raw` | Teruji (5.076 dokumen, idempoten pada 2x eksekusi) |
| HDFS dan/atau NoSQL | MongoDB dipilih sebagai document database; raw dan hasil olahan disimpan pada koleksi terpisah | MongoDB Compass / PyMongo menampilkan `measurements_raw`, `measurements_hourly`, `measurements_clustered` | Teruji (MongoDB lokal v8.0.9; `docker-compose.yml` siap untuk Docker) |
| Spark DataFrame / Spark SQL | `src/02_process_spark.py` membersihkan, mengubah long ke wide, pivot dan agregasi | Schema, output 5.076 -> 1.102 baris, contoh pivot, query SQL, hasil Parquet/NoSQL | Teruji (`outputs/parquet/hourly`, CSV dashboard, Silver MongoDB) |
| RDD, lazy evaluation, atau shuffle | Script menampilkan jumlah partisi RDD; transformasi bersifat lazy; `groupBy/pivot/repartition` memicu shuffle; `explain("formatted")` | Potongan execution plan (3 tahap `Exchange`) dan penjelasan kapan action memicu eksekusi | Teruji (`raw` 1 partisi, 3 `Exchange` terverifikasi di plan) |
| Pipeline MLlib + pembagian data + evaluasi | `src/03_train_kmeans.py` (split kronologis 80/20 per kota, A–F, holdout) + `src/06_outlier_sensitivity.py` | Tabel metrik enam skenario (`cluster_metrics_train_test.csv`), Silhouette Euclidean holdout, WSSSE train, ARI antarprediksi pada test, analisis sensitivitas outlier | Teruji (880 train / 222 test; Model B ARI vs A = 0,8629; full refit tersimpan ke Gold & `outputs/models/kmeans_model_b`) |
| Eksperimen kinerja minimal 3 konfigurasi | `src/04_benchmark_partitions.py`; partition 1, 2, 4 pada master tetap `local[4]` | `outputs/performance/benchmark_partitions.csv`, median waktu, speedup, parallel efficiency, analisis shuffle | Teruji (`p=1`: 0,279s; `p=2`: 0,324s; `p=4`: 0,268s) |
| Ambang volume | `src/05_expand_benchmark_data.py`; duplikasi terkontrol ke koleksi `measurements_benchmark` | Tampilkan jumlah aktual dan sintetis; volume target harus diisi sesuai arahan dosen | Siap dijalankan (menunggu konfirmasi ambang volume dari dosen) |
| Basis keputusan/dashboard | `dashboard/app.py`; lima komponen sesuai Minggu 11 | KPI, tren per jam (gap NaN eksplisit), heatmap, scatter klaster, distribusi klaster per kota + profil PM2.5 | Teruji via Streamlit `AppTest` (0 exception, seluruh filter & 5 komponen terverifikasi) |
| Etika dan privasi | `docs/ethics_and_limitations.md` | Sumber dan lisensi, batas penggunaan, bias cakupan, perlindungan data, keterbatasan lokal | Diperbarui dengan hasil sensitivitas outlier & keterbatasan aktual |
| Repository/reprodusibilitas | `README.md`, `requirements.txt`, `.env.example`, `docker-compose.yml`, `src/spark_utils.py` | README, versi, langkah ulang (termasuk catatan Windows `.hadoop`), riwayat commit setiap anggota | Teruji end-to-end pada `.venv` lokal |

## Batas penting

1. Dataset riil yang diserahkan berukuran kecil. Replikasi sintetis hanya untuk pengujian volume/kinerja dan tidak boleh dipakai sebagai hasil analisis polusi atau visualisasi dashboard.
2. Ambang volume resmi belum tercantum di dokumen yang tersedia; jangan menetapkan angka sebagai ketentuan dosen sebelum dikonfirmasi.
3. MongoDB lokal satu node digunakan untuk prototipe. Pembahasan CAP harus menjelaskan trade-off pada konfigurasi replica set/partisi secara konseptual; jangan mengklaim eksperimen CAP sudah dilakukan.
4. Benchmark `local[4]` menguji konfigurasi Spark lokal dan jumlah partition, bukan bukti cluster multi-node.
5. Model clustering lama adalah baseline in-sample. Script baru menggunakan pemisahan kronologis per kota agar scaler dan K-Means hanya di-fit pada bagian train. Hasil baru dapat berbeda dan harus dilaporkan sebagai eksperimen validasi baru.
