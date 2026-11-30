# Etika, privasi, bias, dan keterbatasan

## Sumber dan penggunaan data

Data diambil dari tiga berkas OpenAQ yang disediakan untuk proyek: Jakarta (location ID 6551345), Medan (5586536), dan Bali (6494341). Dokumen progres kelompok menyebut OpenAQ dan lisensi CC BY 4.0; atribusi sumber harus dipertahankan pada laporan, presentasi, dan dashboard.

## Privasi

- Data yang diolah adalah pengukuran kualitas udara dari sensor, bukan data identitas individu.
- Jangan menambahkan atau mengunggah data pribadi ke repository publik.
- Jika metadata lokasi rinci ditambahkan pada tahap selanjutnya, agregasikan ke tingkat kota/wilayah yang diperlukan dan tinjau risiko identifikasi lokasi sensitif.

## Bias dan kualitas data

- Cakupan pengamatan tidak seimbang: Medan dimulai 11 Oktober, sementara Jakarta dan Bali sudah memiliki pengamatan sejak 1 Oktober.
- Catatan EDA kelompok menyebut jam pengamatan hilang di Jakarta dan Bali. Nilai kosong tidak boleh diisi dengan pengukuran buatan tanpa metode dan penandaan yang eksplisit.
- Parameter suhu dan kelembapan tidak tersedia seragam di semua lokasi; analisis lintas kota sebaiknya memakai parameter bersama.
- Karakteristik sensor, lokasi pemasangan, cakupan waktu, dan sumber polusi dapat memengaruhi perbandingan antarkota. Hasil tiga lokasi tidak otomatis mewakili seluruh Indonesia.
- Outlier dipertahankan pada EDA awal karena dapat mencerminkan lonjakan polusi yang nyata. Analisis sensitivitas terpisah (`src/06_outlier_sensitivity.py`, output pada `outputs/outlier_sensitivity/`) membandingkan data asli (1.102 obs) terhadap pooled IQR (membuang 38 obs) dan per-kota IQR (membuang 11 obs pada Model B / 29 obs pada Model A). Pada Model B (`k=2`), pembersihan per-kota IQR menghasilkan **ARI = 1,0000** (0 observasi berpindah klaster; Silhouette 0,5709 vs 0,5703) dan pooled IQR menghasilkan **ARI = 0,8775** (Silhouette turun ke 0,5596). Hasil ini menunjukkan klastering relatif stabil terhadap nilai ekstrem, sehingga outlier tetap dipertahankan pada analisis utama.

## Keterbatasan lingkungan eksekusi

- Pengujian lokal dijalankan pada satu mesin (Windows, MongoDB single-node lokal, Spark `local[2]`/`local[4]`), bukan cluster multi-node terdistribusi.
- Dataset aktual berjumlah 5.076 record (1.102 observasi kota-jam), sehingga eksperimen partisi lokal lebih banyak didominasi overhead penjadwalan dan I/O dibanding skalabilitas paralel murni.
- Dashboard menyajikan analisis historis, **bukan sistem pemantauan real-time**. Jam yang hilang pada sumber OpenAQ dibiarkan kosong (`NaN` / garis terputus) dan tidak diisi nilai buatan.

## Interpretasi baku mutu

Ambang 55 µg/m³ yang dipakai dalam rancangan kelompok merujuk pada rata-rata 24 jam. Karena dashboard menampilkan pengukuran per jam, nilai yang melewati 55 hanya boleh ditampilkan sebagai pembanding indikatif, bukan pernyataan pelanggaran baku mutu atau AQI resmi.

## Data sintetis

Replikasi data hanya dilakukan pada koleksi MongoDB khusus benchmark. Setiap replika diberi `is_synthetic=True`, `replica_id`, dan keterangan tujuannya. Jangan gabungkan data sintetis ke EDA, profil klaster final, atau rekomendasi polusi. Sebutkan ukuran data riil dan sintetis secara terpisah pada presentasi.
