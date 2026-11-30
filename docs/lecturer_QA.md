# Bank Pertanyaan & Jawaban Teknis Dosen (M3 Q&A Preparation)

Dokumen ini memuat **25 pertanyaan teknis dan konseptual** lintas 10 kategori untuk persiapan sesi tanya jawab 10 menit pada Presentasi M3 (Mahadata IF25-40402 — Kelompok 10 Kelas R). Seluruh jawaban selaras 100% dengan implementasi aktual dan hasil terverifikasi proyek.

---

## 1. Latar Belakang Proyek & Tujuan Analitis

### Q1. Apa nilai tambah analisis kualitas udara ini dibanding sekadar melihat rata-rata PM2.5 per kota?
**Jawaban:** Rata-rata sederhana menyembunyikan pola jam puncak (*diurnal pattern*) dan sifat multivariat partikel. Melalui pipeline kami, kita tidak hanya melihat bahwa Jakarta memiliki median PM2.5 tertinggi (`65,3 µg/m³`), tetapi juga mengidentifikasi **kapan jam kritis terjadi** (Jakarta `05:00–06:00` mencapai `90–94 µg/m³`; Medan memiliki puncak ganda pukul `06:00` dan `17:00`) serta mengelompokkan kondisi atmosfer berdasarkan massa partikel halus (`PM1`) dan jumlah partikel ultrafine (`UM003`) untuk memprioritaskan waktu dan lokasi pemantauan.

### Q2. Mengapa memilih Jakarta, Bali, dan Medan?
**Jawaban:** Ketiga kota mewakili konteks urban dan lingkungan yang kontras pada dataset OpenAQ yang tersedia: **Jakarta** (metropolitan dengan kepadatan lalu lintas tinggi), **Medan** (pusat perkotaan/industri di Sumatra), dan **Bali** (kawasan pesisir/pariwisata). Perbandingan ketiganya memungkinkan evaluasi apakah klastering mampu membedakan rezim polusi antarkarakteristik wilayah secara konsisten.

---

## 2. Arsitektur Big Data

### Q3. *(Pertanyaan Kritis)* Mengapa menggunakan tool Big Data (PySpark, MongoDB, MLlib) padahal dataset aktual hanya 5.076 baris?
**Jawaban:** Kami mengakui secara transparan bahwa **5.076 baris (1.102 kota-jam) belum berskala Big Data**. Penggunaan PySpark, MongoDB, dan Spark MLlib bertujuan membangun **arsitektur prototipe yang *scale-ready*** sesuai persyaratan mata kuliah Mahadata: jika kelak data diperluas ke ratusan stasiun OpenAQ selama beberapa tahun (jutaan baris), logika ingestion idempoten, skema Bronze–Silver–Gold, transformasi DataFrame/SQL, dan pipeline MLlib yang sama dapat langsung diskalakan tanpa menulis ulang kode dari awal. Selain itu, kami sudah menyiapkan `src/05_expand_benchmark_data.py` untuk uji skala terkontrol di koleksi terpisah begitu target volume dosen dikonfirmasi.

### Q4. Mengapa menggunakan pola Medallion (Bronze, Silver, Gold) dan batch ingestion, bukan streaming (Kafka/Spark Streaming)?
**Jawaban:** Sumber data yang tersedia adalah tiga file CSV historis OpenAQ (1–20 Oktober 2026), bukan *live event stream*. Menggunakan streaming pada data historis statis hanya menambah kompleksitas tanpa manfaat nyata. Pola **Bronze (`measurements_raw`) → Silver (`measurements_hourly` + Parquet) → Gold (`measurements_clustered`)** memisahkan data mentah yang tidak diubah (*immutable raw*), data terstruktur siap analisis, dan hasil pemodelan ML sehingga mudah diaudit dan diulang.

### Q5. Bagaimana menjamin pipeline ini dapat direproduksi di komputer lain?
**Jawaban:** Seluruh dependensi dikunci di `requirements.txt`, konfigurasi dipisahkan melalui `.env.example`, MongoDB dapat dijalankan via `docker-compose.yml` maupun service lokal, ingestion bersifat idempoten menggunakan natural key `_id`, seed K-Means dikunci (`seed=42`), dan `src/spark_utils.py` menangani kompatibilitas environment Windows (`.hadoop/bin` & `PYSPARK_PYTHON`) secara otomatis.

---

## 3. MongoDB & Penyimpanan Data

### Q6. *(Pertanyaan Kritis)* Mengapa memilih MongoDB alih-alih HDFS?
**Jawaban:** Persyaratan teknis tugas menetapkan penggunaan **HDFS dan/atau minimal satu basis data NoSQL**. MongoDB dipilih dengan tiga alasan kuat:
1. **Skema dokumen fleksibel**: Jakarta dan Bali memiliki 5 parameter sensor, sedangkan Medan hanya 3 parameter (`pm1`, `pm25`, `um003`); model dokumen BSON menangani variasi ini secara alami.
2. **Akses query dan indeks cepat**: Indeks komposit `{city: 1, datetime_from_local: 1}` dan `{location_id: 1, parameter: 1}` memudahkan filter per lokasi/waktu, serta kunci `_id` komposit menjamin upsert idempoten.
3. **Integrasi langsung ke Spark**: `mongo-spark-connector_2.12:10.3.0` memungkinkan PySpark membaca/menulis langsung ke MongoDB, sementara penyimpanan kolumnar analitik tetap dipenuhi oleh output **Parquet** (`outputs/parquet/hourly` & `clustered`).

### Q7. Bagaimana jaminan idempotensi pada batch ingestion jika skrip dijalankan lebih dari satu kali?
**Jawaban:** Pada `src/01_ingest_mongodb.py`, setiap dokumen diberi kunci alami deterministik `_id = location_id|sensor_id|parameter|datetime_from_utc` dan ditulis memakai `ReplaceOne({"_id": doc["_id"]}, doc, upsert=True)`. Kami sudah mengujinya dengan menjalankan skrip 2 kali berturut-turut: jumlah dokumen di `measurements_raw` tetap tepat **5.076** tanpa duplikasi.

### Q8. Bagaimana pembahasan CAP Theorem pada MongoDB di proyek ini?
**Jawaban:** Secara arsitektural, MongoDB dalam konfigurasi replica set cenderung **CP (Consistency + Partition Tolerance)** secara default (baca/tulis ke primary dengan write concern `majority`, sementara saat partisi jaringan minoritas tidak menerima tulis untuk mencegah split-brain), meski bisa disesuaikan ke baca dari secondary untuk menaikkan ketersediaan. Namun, kami menegaskan bahwa **prototipe lokal kami berjalan pada single-node MongoDB**, sehingga analisis CAP di sini bersifat konseptual dan belum menguji failover jaringan secara fisik.

---

## 4. Pemrosesan Data dengan PySpark

### Q9. Di mana letak pembuktian *lazy evaluation* dan *shuffle* pada skrip PySpark kalian?
**Jawaban:** Di `src/02_process_spark.py`, seluruh rangkaian `.filter()`, `.withColumn()`, `.dropDuplicates(["_id"])`, `.groupBy()`, dan `.pivot()` bersifat *lazy*—hanya membentuk rencana logis/fisik tanpa langsung membaca seluruh dokumen. Komputasi baru dieksekusi saat *action* seperti `.count()`, `.show()`, atau `.write` dipanggil. Bukti *shuffle* terlihat eksplisit pada `hourly.explain(mode="formatted")` yang memunculkan **3 tahap `Exchange`**: satu untuk `dropDuplicates(["_id"])` dan dua untuk `groupBy + pivot`.

### Q10. Mengapa operasi `groupBy` dan `pivot` menyebabkan *shuffle*?
**Jawaban:** Dalam format *long*, pembacaan `pm1`, `pm25`, `um003`, `temperature`, dan `relativehumidity` untuk jam yang sama berada pada baris berbeda (dan pada skala besar dapat tersebar di partisi berbeda). Agar Spark dapat menggabungkan kelima parameter tersebut ke dalam satu baris *wide* per `(location_id, city, timestamp_local)`, seluruh baris dengan kunci pengelompokan yang sama wajib dikirim ke partisi yang sama melalui mekanisme *shuffle* (`Exchange`).

---

## 5. K-Means & Clustering

### Q11. *(Pertanyaan Kritis)* Mengapa menggunakan algoritma K-Means?
**Jawaban:** Data kualitas udara OpenAQ tidak memiliki label kategori kondisi udara yang terverifikasi, sehingga dibutuhkan metode *unsupervised learning*. K-Means pada Spark MLlib dipilih karena: (1) skalabel secara paralel (*K-Means||* initialization & map-reduce centroid update), (2) efisien pada fitur numerik kontinu yang telah ditransformasi `log1p` dan distandarisasi (`StandardScaler`), serta (3) menghasilkan centroid yang mudah ditafsirkan dan dikaitkan dengan profil PM2.5 untuk pengambilan keputusan.

### Q12. *(Pertanyaan Kritis)* Mengapa memilih 2 klaster (`k = 2`), bukan 3 (seperti jumlah kota) atau 4–5 (seperti kategori ISPU)?
**Jawaban:** Pemilihan `k = 2` didasarkan pada bukti empiris metrik **Silhouette Euclidean** untuk `k = 2..6`:
- Pada Model B: `k=2` memperoleh Silhouette tertinggi **`0,5703`**, lalu jatuh tajam pada `k=3` (`0,4347`), `k=4` (`0,4214`), `k=5` (`0,4588`), dan `k=6` (`0,4700`).
- Pada Model A: pola identik (`k=2` sebesar `0,5701`, `k=3` turun ke `0,4270`).
Ini menunjukkan struktur alami data pada periode pengamatan terpisah paling tegas menjadi dua rezim (polusi lebih tinggi vs lebih rendah), bukan memaksakan 3 klaster identik dengan batas administratif 3 kota.

### Q13. *(Pertanyaan Kritis)* Bagaimana cara mengidentifikasi mana klaster polusi tinggi dan mana polusi rendah?
**Jawaban:** Nomor klaster (`Cluster 0` / `Cluster 1`) pada K-Means bersifat **arbitrer** tergantung inisialisasi centroid (bahkan pada notebook Minggu 10, ID 0/1 terbalik dibanding hasil refit Spark terbaru meski partisinya identik `745` vs `357` observasi). Oleh karena itu, identifikasi dilakukan dengan **membandingkan profil PM2.5 aktual tiap klaster**:
- **Cluster 0** (745 obs): `mean PM2.5 = 62,69 µg/m³`, `median = 57,00 µg/m³` → **Rezim Polusi Lebih Tinggi**.
- **Cluster 1** (357 obs): `mean PM2.5 = 23,46 µg/m³`, `median = 23,20 µg/m³` → **Rezim Polusi Lebih Rendah**.

---

## 6. Metrik Evaluasi Model

### Q14. *(Pertanyaan Kritis)* Mengapa skor Silhouette Model D (`PM1` saja) lebih tinggi (`0,6188` test / `0,6593` in-sample) dibanding Model B (`0,4860` test / `0,5703` in-sample)?
**Jawaban:** Karena **efek dimensionalitas pada jarak Euclidean**. Pada ruang 1 dimensi (Model D hanya `pm1_log`), K-Means cukup mencari satu titik potong tunggal pada garis bilangan sehingga dispersi intraklaster jauh lebih kecil dibanding ruang 2D atau 3D. Akibatnya, Silhouette 1D cenderung lebih tinggi secara matematis, namun hanya menangkap satu aspek polusi (massa PM1) dan kehilangan informasi jumlah partikel ultrafine (`UM003`).

### Q15. *(Pertanyaan Kritis)* Jika Silhouette Model D lebih tinggi, mengapa Model B (`PM1` + `UM003`) tetap dipilih?
**Jawaban:** Ada tiga alasan utama:
1. **Konsistensi partisi tertinggi terhadap model penuh 3-fitur (Model A)**: Pada uji holdout, Model B mencapai **`ARI vs A = 0,8629`** (in-sample `0,878`), jauh lebih tinggi dibanding Model D (`ARI = 0,5772` holdout / `0,7336` in-sample) maupun Model C (`0,7093`).
2. **Menghapus multikolinearitas tanpa kehilangan dimensi fisik**: `PM1` dan `PM2.5` berkorelasi ekstrem (`r = 0,978–0,993`), sedangkan `PM1` (massa partikel) + `UM003` (jumlah partikel ultrafine) mempertahankan dua dimensi fisik yang saling melengkapi.
3. **Evaluasi eksternal bebas sirkularitas**: Karena `PM2.5` tidak masuk sebagai fitur input Model B, profil `PM2.5` dapat digunakan secara objektif untuk menafsirkan tingkat keparahan tiap klaster.

### Q16. *(Pertanyaan Kritis)* Mengapa nilai Silhouette pada evaluasi holdout (`0,4860`) lebih rendah dibanding baseline Minggu 10 (`0,5703`)?
**Jawaban:** Karena perbedaan metode evaluasi. Baseline Minggu 10 dievaluasi **in-sample** (scaler dan centroid di-fit dan diuji pada seluruh 1.102 data sekaligus—ketika kami jalankan ulang in-sample di `06_outlier_sensitivity.py`, hasilnya persis `0,5703` dan `WSSSE = 797,48`). Pada pipeline baru (`src/03_train_kmeans.py`), evaluasi dilakukan secara **out-of-sample kronologis** pada 20% data terakhir tiap kota (222 observasi masa depan) memakai scaler & centroid dari 80% data awal. Penurunan moderat pada data baru yang belum pernah dilihat adalah hal normal dan mencerminkan generalisasi yang lebih jujur.

### Q17. *(Pertanyaan Kritis)* Mengapa menggunakan *chronological holdout* (80:20 per kota), bukan *random split*?
**Jawaban:** Data kualitas udara adalah deret waktu (*time series*) yang memiliki autokorelasi antarjam yang kuat. Jika memakai *random split*, jam `10:00` dan `12:00` bisa masuk train sementara jam `11:00` masuk test sehingga terjadi **temporal data leakage** (evaluasi tampak terlalu optimistis). Split kronologis 80:20 per kota menjaga urutan waktu di tiap lokasi dan memastikan setiap kota terwakili proporsional pada train maupun test.

### Q18. *(Pertanyaan Kritis)* Apa arti ARI (*Adjusted Rand Index*) dalam evaluasi ini? Apakah sama dengan akurasi?
**Jawaban:** **Bukan akurasi supervised.** Karena tidak ada label ground-truth, ARI di sini mengukur **tingkat kesepakatan/konsistensi partisi** antara dua hasil clustering (misalnya Model B vs Model A, atau model tanpa outlier vs model asli) pada observasi yang sama, sudah dikoreksi terhadap kesepakatan acak dan tidak terpengaruh penukaran ID 0/1. Nilai `1,0` berarti partisi identik; `0,8629` pada holdout berarti partisi Model B sangat konsisten dengan model 3-fitur A.

---

## 7. Penanganan Outlier

### Q19. *(Pertanyaan Kritis)* Mengapa outlier dipertahankan dan tidak langsung dihapus?
**Jawaban:** Secara domain lingkungan, nilai PM2.5/PM1 ekstrem dapat merepresentasikan **lonjakan polusi nyata** (misalnya kemacetan puncak, pembakaran terbuka, atau inversi suhu pagi hari), bukan semata error sensor. Secara statistik, kami telah memvalidasinya lewat analisis sensitivitas (`src/06_outlier_sensitivity.py`):
- **Per-kota IQR (1,5×)** pada Model B hanya membuang 11 baris dan menghasilkan **`ARI = 1,0000`** (**0 observasi berpindah klaster**, Silhouette `0,5709` vs `0,5703`).
- **Pooled IQR (1,5×)** membuang 38 baris (mayoritas nilai rendah di Bali = 30 baris, bukan Jakarta = 0 baris) dan justru menurunkan Silhouette menjadi `0,5596`.
Artinya, transformasi `log1p` sudah efektif meredam pengaruh outlier dan klastering Model B tetap stabil tanpa membuang data aktual.

### Q20. Bagaimana jika di kemudian hari ditemukan nilai sensor negatif atau rusak?
**Jawaban:** Tahap Spark Silver (`src/02_process_spark.py`) sudah menerapkan validasi eksplisit `.filter(F.col("value").isNotNull() & (F.col("value") >= 0))` serta `dropDuplicates(["_id"])` untuk menyaring nilai rusak/negatif tanpa mengubah koleksi Bronze mentah.

---

## 8. Eksperimen Kinerja Paralel

### Q21. *(Pertanyaan Kritis)* Mengapa menambah jumlah partisi (misalnya `p = 2`) justru kadang membuat Spark lebih lambat dibanding `p = 1`?
**Jawaban:** Pada Eksperimen 1 (`local[4]`, 5.076 baris), `p = 1` membutuhkan `0,2790 s`, `p = 2` sedikit lebih lambat `0,3243 s` (`0,860×`), dan `p = 4` `0,2683 s` (`1,040×`). Penyebabnya adalah **overhead penjadwalan task dan shuffle**. Ketika ukuran data sangat kecil (total runtime < 0,35 detik), biaya memecah data ke beberapa partisi, menulis/membaca file shuffle, dan menjadwalkan task di DAG/Task Scheduler dapat melampaui waktu komputasi numerik yang dihemat.

### Q22. *(Pertanyaan Kritis)* Apakah eksperimen di mode lokal (`local[4]`) sudah membuktikan performa komputasi terdistribusi?
**Jawaban:** **Tidak.** Kami menyatakan secara eksplisit di dokumentasi dan slide bahwa `local[1..4]` hanya menguji paralelisme multi-thread dalam satu JVM di satu komputer (berbagi CPU, RAM, dan disk dengan MongoDB), bukan cluster multi-node yang melibatkan jaringan antar mesin. Namun, eksperimen pelengkap `local[1]` (`0,4475 s`) → `local[2]` (`0,3479 s`, `1,286×`) → `local[4]` (`0,2769 s`, `1,616×`) pada `partitions=4` tetap membuktikan secara empiris pola percepatan paralel lokal beserta batas **Hukum Amdahl** (fraksi serial efektif ~49,2% akibat I/O MongoDB dan overhead penjadwalan).

### Q23. Mengapa skrip perluasan data sintetis (`05_expand_benchmark_data.py`) belum dijalankan?
**Jawaban:** Karena target ambang volume resmi belum dikonfirmasi, dan kami mengikuti aturan akademik untuk tidak mengarang angka ambang sendiri. Skrip sudah siap pakai dan dirancang aman: menulis hanya ke koleksi terpisah `measurements_benchmark` dengan penanda `is_synthetic = True`, `replica_id`, serta tanggal digeser, sehingga tidak pernah tercampur ke analisis polusi maupun dashboard aktual.

---

## 9. Dashboard & Dukungan Keputusan

### Q24. *(Pertanyaan Kritis)* Apa keterbatasan perbandingan ambang `55 µg/m³` pada dashboard kalian?
**Jawaban:** Nilai `55 µg/m³` (PP No. 22 Tahun 2021) adalah **baku mutu rata-rata 24 jam**, sedangkan dashboard menampilkan pengukuran **per jam** (*hourly*). Oleh karena itu, angka seperti "`68,9%` observasi Jakarta > `55 µg/m³`" dicantumkan secara eksplisit sebagai **perbandingan indikatif**, bukan penetapan resmi pelanggaran baku mutu ataupun perhitungan AQI/ISPU resmi. Selain itu, jam yang hilang tidak diinterpolasi atau diisi angka 0—melainkan ditampilkan terputus (`connectgaps=False`) agar tidak menyesatkan pengambil keputusan.

---

## 10. Etika, Privasi & Keterbatasan

### Q25. Apa potensi bias terbesar dalam hasil perbandingan Jakarta, Bali, dan Medan di proyek ini?
**Jawaban:** Ada tiga sumber bias utama yang kami dokumentasikan di `docs/ethics_and_limitations.md`:
1. **Bias cakupan waktu**: Medan baru tercatat sejak 11 Oktober 2026 (217 jam), sedangkan Jakarta (427 jam) dan Bali (458 jam) sejak 1 Oktober, sehingga jendela waktu perbandingan tidak sepenuhnya identik.
2. **Bias representasi spasial**: Setiap kota hanya diwakili **1 lokasi stasiun sensor OpenAQ**, sehingga tidak dapat digeneralisasikan menjadi kondisi seluruh kota/provinsi maupun Indonesia secara keseluruhan.
3. **Bias faktor meteorologi tak terukur**: Suhu dan kelembapan tidak tersedia di sensor Medan, serta durasi 20 hari belum menangkap variasi musiman (musim hujan vs kemarau).
