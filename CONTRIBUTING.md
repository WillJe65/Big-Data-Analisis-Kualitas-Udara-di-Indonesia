# Panduan Kontribusi Tim — Kelompok 10 Kelas R (Mahadata IF25-40402)

Dokumen ini menjelaskan alur kerja Git yang jujur, rapi, dan dapat dipertanggungjawabkan untuk keempat anggota Kelompok 10. **Setiap anggota wajib membuat commit asli dari akun masing-masing sesuai tanggung jawabnya** (dilarang merekayasa riwayat commit atau mengatasnamakan anggota lain).

---

## 1. Pembagian Tanggung Jawab Anggota

| Anggota | NIM | Peran | Direktori / File Utama |
|---|---|---|---|
| **Dzaky Pramadhani** | `123140208` | Data Engineering | `src/00_preflight.py`, `src/01_ingest_mongodb.py`, `src/02_process_spark.py`, `src/config.py`, `src/spark_utils.py`, `docker-compose.yml` |
| **M. Fadhil Hawari** | `123140147` | Data Science & Machine Learning | `src/03_train_kmeans.py`, `src/06_outlier_sensitivity.py`, `references/`, `docs/ml_evaluation_and_interpretation.md` |
| **Muhammad Royhan Alfitra** | `123140146` | Dashboard UI/UX & Parallel Performance | `dashboard/app.py`, `.streamlit/config.toml`, `src/04_benchmark_partitions.py`, `src/07_benchmark_threads.py`, `docs/performance_analysis.md` |
| **M. Farisi Suyitno** | `123140152` | System Architecture, Coordination & Ethics | `README.md`, `CONTRIBUTING.md`, `docs/architecture.md`, `docs/requirements_mapping.md`, `docs/ethics_and_limitations.md`, `docs/presentation_M3.md`, `docs/lecturer_QA.md`, `docs/demo_script_M3.md` |

---

## 2. Aturan File yang Boleh dan Tidak Boleh Di-commit

### Boleh di-commit:
- Seluruh kode sumber (`src/*.py`, `dashboard/app.py`, `.streamlit/config.toml`)
- File konfigurasi contoh & dependensi (`.env.example`, `requirements.txt`, `docker-compose.yml`, `.gitignore`)
- Dokumentasi (`README.md`, `CONTRIBUTING.md`, `docs/*.md`)
- Dataset mentah OpenAQ di `data/raw/*.csv` (data sensor lingkungan publik, lisensi **CC BY 4.0**, ukuran total ~788 KB, tanpa data pribadi; wajib mempertahankan atribusi OpenAQ)
- Notebook dan catatan eksperimen referensi di `references/`

### Dilarang di-commit (otomatis diabaikan di `.gitignore`):
- `.env` (konfigurasi lokal / kredensial)
- `.venv/` dan `.hadoop/` (virtual environment dan utilitas biner Windows)
- `outputs/**` (artefak hasil running seperti Parquet, model Spark, dan CSV dashboard yang dapat direproduksi ulang dari `src/`)
- File log, cache, atau data pribadi apa pun

---

## 3. Alur Commit & Branch yang Disarankan

1. **Atur identitas Git pribadi** sebelum melakukan commit pertama:
   ```powershell
   git config user.name "Nama Lengkap Anda"
   git config user.email "email.itera.atau.github@example.com"
   ```
2. **Buat branch kerja sesuai modul masing-masing**:
   - `feat/data-pipeline` (Dzaky)
   - `feat/ml-clustering` (Fadhil)
   - `feat/dashboard-benchmark` (Royhan)
   - `docs/architecture-ethics-m3` (Farisi)
3. **Commit bertahap dengan pesan deskriptif**:
   ```powershell
   git checkout -b feat/dashboard-benchmark
   git add dashboard/app.py .streamlit/config.toml src/04_benchmark_partitions.py src/07_benchmark_threads.py docs/performance_analysis.md
   git commit -m "feat(dashboard,perf): finalize 5-component dashboard and add local thread benchmark"
   ```
4. **Pull Request / Merge ke `main`** setelah direview minimal satu anggota lain dan diuji ulang dengan `.venv`.
5. **Sebelum `git remote add` & `git push`**: pastikan seluruh anggota menyepakati URL repository GitHub kelompok dan pastikan `git status` tidak menyertakan `.env`, `.venv/`, atau `.hadoop/`.

---

## 4. Atribusi Data Sumber

Dataset `data/raw/openaq_location_{6551345,5586536,6494341}_2026.csv` bersumber dari **OpenAQ** dan digunakan dengan lisensi **Creative Commons Attribution 4.0 International (CC BY 4.0)**. Atribusi ini wajib dicantumkan di README, dashboard, slide presentasi, dan laporan akhir.
