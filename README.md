# Sistem Analitik Big Data Clickstream E-Commerce Berbasis Arsitektur *Reduce-then-Render*

Repositori ini mengimplementasikan pipeline analitik *end-to-end* berskala besar untuk log aktivitas pengguna (*clickstream*) e-commerce menggunakan dataset **REES46** (`42.448.762` baris valid dari `42.448.764` baris mentah pada periode Oktober 2019). Sistem dirancang mengikuti paradigma **Reduce-then-Render** tiga lapis (*three-tier*) untuk memisahkan komputasi terdistribusi bervolume gigabita (**Apache PySpark**) dari penyajian visual interaktif (**Streamlit + Plotly**) melalui basis data relasional (**Supabase PostgreSQL**).

---

## 1. Alur Lengkap Sistem: Dari Mana Data & Visualisasi Web Berasal?

### A. Klarifikasi Penting tentang "Foto / Grafik" di Web
**Tidak ada gambar statis (`*.png` / `*.jpg`) yang dimuat dari Google Colab ke dalam web.**
Meskipun notebook Colab menghasilkan beberapa file PNG 300 DPI untuk keperluan naskah/jurnal, seluruh tampilan grafik di aplikasi web (`app.py`) adalah **visualisasi interaktif yang digambar langsung (*real-time*) di browser** menggunakan:
- **11 grafik interaktif Plotly** (`plotly.graph_objects` & `plotly.express`) yang mendukung *hover tooltip*, *theme switching* (Light/Dark), dan penyaringan skenario secara dinamis.
- **4 grafik *sparkline* SVG inline** pada kartu KPI di bagian atas halaman.

Semua grafik, angka KPI, dan tabel di web **dihasilkan langsung dari 6 tabel ringkasan terstruktur** yang dikirim oleh `db_connector.py` ke `app.py`.

---

### B. Diagram Alur Data & Rendering (*End-to-End Data Flow*)

```text
+==============================================================================+
| 1. SUMBER DATA MENTAH (RAW DATASET)                                          |
|    Kaggle: mkechinov/ecommerce-behavior-data-from-multi-category-store       |
|    Berkas: 2019-Oct.csv (42.448.764 baris mentah -> 42.448.762 baris valid)  |
+======================================+=======================================+
                                       |
                                       v
+==============================================================================+
| 2. LAPIS KOMPUTASI (COMPUTE LAYER — GOOGLE COLAB + APACHE PYSPARK)           |
|                                                                              |
|  [Notebook 1: bighata.ipynb — PySpark 4.0.5 AQE, Zona Waktu UTC+3]           |
|   |- Cell 1: Stratified Sampling (S1..S5) -> tabel_validasi_distribusi_sampel.csv
|   |- Cell 3: Benchmark PySpark vs Pandas  -> tabel_benchmark_pyspark_vs_pandas.csv
|   '- Cell 5: Funnel & Temporal (UTC+3)    -> tabel_conversion_funnel_dropoff.csv
|                                           -> tabel_temporal_per_jam_lokal.csv
|                                           -> tabel_temporal_per_hari_lokal.csv
|                                                                              |
|  [Notebook 2 / Evaluasi ML Random Forest]                                    |
|   '- Hasil metrik klasifikasi & bobot fitur -> ml_evaluation.csv             |
+==========+===========================+===========================+===========+
           |                           |                           |
   (Jalur A: Live DB)          (Jalur B: Upload CSV)       (Jalur C: Offline)
   colab_sync_snippet.py       Tab "CSV / DB Sync"         Otomatis aktif jika
   atau push_to_db.py          di web (app.py)             DATABASE_URL kosong/
   -> PostgreSQL/Supabase      -> session_state            masih placeholder
           |                           |                           |
           v                           |                           v
+----------------------------------+   |   +-----------------------------------+
| 3. SERVING LAYER (PostgreSQL)    |   |   | FALLBACK DETERMINISTIK            |
|    schema.sql (6 Tabel Ringkas)  |   |   | push_to_db.py:FALLBACK_GENERATORS |
+----------------+-----------------+   |   +-----------------+-----------------+
                 |                     |                     |
                 +---------------------+---------------------+
                                       |
                                       v
+==============================================================================+
| 4. LAPIS PENGHUBUNG (db_connector.py)                                        |
|    load_all_serving_tables(): Pool SQLAlchemy (size=5, overflow=10) +        |
|    Cache TTL 300 detik + Degradasi otomatis ke Fallback jika DB offline      |
+======================================+=======================================+
                                       |
                                       v
+==============================================================================+
| 5. LAPIS PRESENTASI / WEB DASHBOARD (app.py — Streamlit + Plotly)            |
|    Merender 4 Kartu KPI + Sparkline SVG, 11 Grafik Plotly, & 5 Tabel Modern  |
+==============================================================================+
```

---

### C. Tiga Jalur Masuk Data ke Aplikasi Web

Aplikasi web (`app.py`) selalu tetap berjalan tanpa *crash* berkat tiga jalur sumber data di [`db_connector.py`](db_connector.py):

1. **Jalur A — `Connected: PostgreSQL/Supabase` (Produksi / Live):**
   - Aktif apabila `DATABASE_URL` terisi kredensial Supabase/PostgreSQL yang valid di `.env` atau `st.secrets`.
   - Data didorong dari Google Colab memakai [`colab_sync_snippet.py`](colab_sync_snippet.py) atau dari CSV lokal memakai [`push_to_db.py`](push_to_db.py) ke 6 tabel pada [`schema.sql`](schema.sql).
   - `db_connector.py` membaca seluruh 6 tabel lewat SQLAlchemy *connection pool* dan menyimpannya di *cache* selama `300` detik.
2. **Jalur B — `Preview: Uploaded CSV` (Unggah CSV Langsung di Web):**
   - Pengguna dapat mengunggah file `.csv` ekspor Colab langsung pada halaman **CSV / DB Sync** di web.
   - Data langsung divalidasi terhadap kontrak [`schema.sql`](schema.sql) oleh `validate_and_prepare_records()` di [`push_to_db.py`](push_to_db.py) dan ditampilkan ke seluruh grafik dashboard via `st.session_state["uploaded_tables_override"]`, atau langsung di-*push* ke PostgreSQL.
3. **Jalur C — `Fallback Mode` (Luring / Demo Otomatis):**
   - Aktif otomatis jika `DATABASE_URL` belum dikonfigurasi, masih berupa template placeholder (`.env.example`), database tidak terjangkau, atau *toggle* **Mode Fallback Lokal** diaktifkan.
   - `db_connector.py` mengambil DataFrame deterministik dari `FALLBACK_GENERATORS` di [`push_to_db.py`](push_to_db.py):
     - Untuk `funnel_summary`, `benchmark_metrics`, dan `sampling_validation`, angka seed menggunakan **hasil aktual terverifikasi** dari eksekusi `bighata.ipynb` pada `42.448.762` baris.
     - Untuk `hourly_conversion`, `daily_conversion`, dan `ml_evaluation`, tersedia seed deterministik realistis yang selaras dengan skala `42,45M` event / `9.244.421` sesi agar seluruh grafik tetap dapat diuji sebelum CSV/ML disinkronkan.

---

## 2. Penjelasan Lengkap Isi Web Dashboard (`app.py`)

### A. Kerangka Antarmuka Global (*Layout & Navigasi*)
- **Sticky Top Bar (`_render_top_bar`)**:
  - **Breadcrumb & Judul Penelitian**: Menampilkan jalur halaman aktif (`Workspace / REES46 Clickstream / <Halaman>`) dan status koneksi (`Connected: PostgreSQL/Supabase`, `Fallback Mode`, atau `Preview: Uploaded CSV`).
  - **Pencarian Global**: Kotak pencarian yang menyaring baris pada seluruh tabel modern secara instan.
  - **Notifikasi (`🔔 Notif`)**: Popover berisi ringkasan peringatan pipeline (misalnya bottleneck drop-off `View → Cart`, jumlah skenario OOM pada Pandas, dan status koneksi).
  - **Toggle Tema (`🌙 Dark` / `☀️ Light`)**: Mengubah seluruh palet warna web, kartu, tabel, dan grafik Plotly antara mode terang (`#F8FAFC`/`#FFFFFF`) dan mode gelap lembut (`#0F172A`/`#1E293B`) dengan persistensi parameter URL (`?theme=...`).
  - **Menu Pengguna (`👤 Engineer`)**: Akses cepat untuk membersihkan *cache* kueri (`Refresh Cache`) atau keluar dari mode *preview* CSV.
- **Collapsible Sidebar & Navigasi Mobile (`_render_sidebar_and_mobile_nav`)**:
  - Berisi tombol navigasi 5 modul analitik, telemetri sistem (`Dataset`, `Compute`, `Storage`), tombol **Retry PostgreSQL**, *toggle* **Mode Fallback Lokal**, serta filter multiselect **Skenario (S1–S5)** yang memengaruhi halaman Benchmark dan Sampling.
  - Pada layar mobile (`<= 768px`), muncul bilah navigasi tetap di bagian bawah (*bottom navigation bar*).
- **Baris 4 Kartu KPI + Sparkline (`_render_kpi_strip`)**:
  1. **Total Valid Unique Sessions** (`9.244.421`) — beserta *sparkline* skala baris `benchmark_metrics`.
  2. **Total View Sessions** (`9.242.653`) — beserta *sparkline* trafik *views* per jam.
  3. **Total Purchase Sessions** (`279.758`) — beserta *sparkline* volume transaksi per jam.
  4. **Overall Conversion Rate (%)** (`3.03%`) — rasio konversi berurutan `View → Purchase` beserta *sparkline* CVR per jam.

---

### B. Rincian 5 Halaman Analitik & Asal Datanya

| Halaman Web | Isi Visualisasi & Fitur | Tabel SQL Sumber | Asal Upstream (Colab / Fallback) |
| :--- | :--- | :--- | :--- |
| **1. Conversion Funnel** | • Grafik `go.Funnel` (*View → Cart → Purchase*)<br>• Grafik batang konversi tahap vs. *drop-off*<br>• Kartu diagnosis otomatis bottleneck utama (`View → Cart` 93,82% vs `Cart → Purchase` 50,99%)<br>• Tabel modern dengan lencana tahap | `funnel_summary` | `bighata.ipynb` Cell 5 (`df_funnel_final` / `tabel_conversion_funnel_dropoff.csv`), atau seed aktual `9.242.653 → 570.768 → 279.758`. |
| **2. Temporal Dynamics** | • Grafik sumbu ganda 24 jam (batang `purchases` + garis `cvr_pct`) dengan 3 anotasi puncak (**Top 3 Peak Conversion Hours**)<br>• Grafik mingguan 7 hari (Senin–Minggu)<br>• Kartu rekomendasi penjadwalan kampanye<br>• Tabel konversi per jam | `hourly_conversion`, `daily_conversion` | `bighata.ipynb` Cell 5 (`df_hourly_pd` / `tabel_temporal_per_jam_lokal.csv`, `df_daily_pd` / `tabel_temporal_per_hari_lokal.csv`, zona waktu `UTC+3`), atau seed deterministik 24 jam & 7 hari. |
| **3. Compute Benchmark** | • Perbandingan waktu eksekusi *end-to-end* PySpark vs Pandas (S1–S5)<br>• Grafik *stacked bar* latensi sub-tugas PySpark (`T1 Ingest`, `T2 Funnel`, `T3 Hourly`)<br>• Grafik *throughput* (`baris/detik`) & *speedup ratio*<br>• Grafik *Peak RSS Memory* vs batas sistem `12,67 GB` dengan anotasi `Pandas OOM (Exit -9)`<br>• Tabel benchmark dengan lencana status | `benchmark_metrics` | `bighata.ipynb` Cell 3 (`df_bench` / `tabel_benchmark_pyspark_vs_pandas.csv`, median 3 kali uji dari 1M hingga 42,45M baris), atau seed aktual S1–S5. |
| **4. Sampling & ML** | • Grafik *stacked bar* stabilitas proporsi kelas (`View`, `Cart`, `Purchase`) pada S1–S5<br>• Grafik keseragaman strata temporal Oktober 2019 (`Awal 1–10`, `Tengah 11–20`, `Akhir 21–31`)<br>• 5 kartu metrik model (`ROC-AUC`, `Accuracy`, `Precision`, `Recall`, `F1-Score`) & grafik horizontal *Random Forest Feature Importance*<br>• Tabel sampling & evaluasi ML | `sampling_validation`, `ml_evaluation` | `sampling_validation`: `bighata.ipynb` Cell 1 (`df_dist_val` / `tabel_validasi_distribusi_sampel.csv`).<br>`ml_evaluation`: Blok B `colab_sync_snippet.py` / `ml_evaluation.csv` (atau seed `SparkML_RandomForestClassifier`). |
| **5. CSV / DB Sync** | • Pengunggah banyak file `.csv` sekaligus<br>• Deteksi otomatis target tabel dari nama file kanonik atau nama ekspor Colab<br>• Validasi skema & tipe data *real-time*<br>• Tombol **Preview Dashboard** (tanpa DB) & **Push Atomik ke PostgreSQL**<br>• Tombol **Quick Seed Fallback** ke DB | Seluruh 6 tabel (`TABLE_SPECS`) | File `.csv` lokal unggahan pengguna atau `FALLBACK_GENERATORS` di `push_to_db.py`. |

Setiap tabel di Halaman 1–4 menggunakan komponen `_render_modern_table()` yang memiliki **header lengket (*sticky header*)**, **zebra striping**, **sorotan baris saat hover**, **pengurutan kolom (`ASC`/`DESC`)**, **paginasi (`Prev`/`Next` & jumlah baris per halaman)**, **lencana status semantik**, serta **ekspor baris terpilih ke JSON**.

---

## 3. Struktur Berkas Repositori

| Berkas | Lapis | Fungsi Teknis |
| :--- | :--- | :--- |
| [`app.py`](app.py) | Presentasi | Dashboard BI Streamlit + Plotly (5 halaman, Light/Dark theme, tabel modern, upload CSV). |
| [`db_connector.py`](db_connector.py) | Serving / BI | Abstraksi koneksi SQLAlchemy (`pool_size=5`, `max_overflow=10`), *cache* TTL `300s`, dan degradasi aman ke fallback. |
| [`push_to_db.py`](push_to_db.py) | Integrasi / ETL | Normalisasi kolom `lowercase_snake_case`, pemetaan alias header Colab, validasi skema ketat, transaksi atomik, dan `FALLBACK_GENERATORS`. |
| [`colab_sync_snippet.py`](colab_sync_snippet.py) | Integrasi Colab | Sel Python siap salin untuk Google Colab (Blok A: Komputasi & Benchmark; Blok B: Evaluasi ML Random Forest). |
| [`schema.sql`](schema.sql) | Serving DDL | DDL PostgreSQL idempoten untuk 6 tabel analitik beserta `PRIMARY KEY`, `CHECK`, `UNIQUE`, dan indeks. |
| [`.streamlit/config.toml`](.streamlit/config.toml) | Konfigurasi UI | Pengaturan tema dasar Streamlit dan penonaktifan telemetri bawaan. |
| [`requirements.txt`](requirements.txt) | Dependensi | Penguncian versi pustaka produksi (`streamlit`, `plotly`, `pandas`, `sqlalchemy`, `psycopg2-binary`, `python-dotenv`, `numpy`). |
| [`.env.example`](.env.example) | Konfigurasi DB | Templat string koneksi `DATABASE_URL` Supabase Transaction Pooler (port `6543`). |

---

## 4. Panduan Implementasi & Operasionalisasi

### Tahap 1 — Penyediaan Basis Data Supabase PostgreSQL & Eksekusi `schema.sql`

1. Buat proyek baru pada dasbor **Supabase** (disarankan memilih region terdekat, misalnya `ap-southeast-1` / Singapura).
2. Buka menu **Project Settings → Database → Connection string**, pilih tab **URI** dengan mode **Transaction pooler** (port `6543`), lalu salin string koneksi berformat:
   ```text
   postgresql://postgres.[PROJECT-REF]:[PASSWORD]@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres
   ```
3. Buka **SQL Editor** pada dasbor Supabase, salin seluruh isi berkas [`schema.sql`](schema.sql), dan jalankan untuk membentuk keenam tabel target beserta batasan integritasnya.

---

### Tahap 2 — Konfigurasi Colab Secrets (`DATABASE_URL`) & Sinkronisasi Data

1. Pada notebook Google Colab, buka panel **Secrets** (ikon kunci di bilah sisi kiri) dan tambahkan entri **`DATABASE_URL`** berisi URI koneksi Supabase dari Tahap 1.
2. **Notebook Komputasi & Benchmark (Blok A):** Salin `[SHARED HELPERS]` dan `[BLOCK A]` dari [`colab_sync_snippet.py`](colab_sync_snippet.py) ke sel setelah `df_funnel_final`, `df_hourly_pd`, `df_daily_pd`, `df_bench`, dan `df_dist_val` terbentuk, lalu jalankan `sync_compute_and_benchmark(...)`.
3. **Notebook Pemodelan ML Random Forest (Blok B):** Salin `[SHARED HELPERS]` dan `[BLOCK B]` dari [`colab_sync_snippet.py`](colab_sync_snippet.py), lalu panggil `build_ml_evaluation_dataframe(...)` dan `sync_ml_evaluation(df_ml_eval)`.
4. **Alternatif Sinkronisasi Lokal (CLI):**
   ```bash
   # Jika file CSV dari Colab sudah diletakkan di folder data/:
   python push_to_db.py --init-schema

   # Atau isi database menggunakan dataset fallback deterministik:
   python push_to_db.py --init-schema --seed-fallback
   ```

---

### Tahap 3 — Menjalankan Dashboard Secara Lokal

1. Buat virtual environment dan pasang dependensi:
   ```bash
   python -m venv .venv
   # Windows PowerShell:
   .venv\Scripts\Activate.ps1
   # Linux / macOS:
   source .venv/bin/activate

   pip install -r requirements.txt
   ```
2. Salin `.env.example` menjadi `.env` dan isi `DATABASE_URL` dengan kredensial Supabase Anda (jika belum diisi, web otomatis berjalan dalam **Fallback Mode**):
   ```bash
   cp .env.example .env
   ```
3. Jalankan aplikasi Streamlit:
   ```bash
   streamlit run app.py
   ```
4. Buka `http://localhost:8501` di browser.

---

### Tahap 4 — Deployment ke Streamlit Community Cloud

1. Unggah repositori ke GitHub (pastikan `.env`, `.venv/`, dan `data/*.csv` tetap dikecualikan oleh [`.gitignore`](.gitignore)).
2. Buka **Streamlit Community Cloud** (`share.streamlit.io`), pilih **New app**, arahkan ke *branch* `main` dan file utama `app.py`.
3. Pada **Advanced settings → Secrets**, tambahkan:
   ```toml
   DATABASE_URL = "postgresql://postgres.[PROJECT-REF]:[PASSWORD]@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"
   ```
4. Klik **Deploy**.
