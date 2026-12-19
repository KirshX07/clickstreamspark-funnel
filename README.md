# Rancang Bangun Pipeline Analytics Clickstream E-Commerce Skala Besar Menggunakan Framework Apache Spark untuk Pemodelan Conversion Funnel

Repositori ini merupakan implementasi lengkap sistem analitik *Big Data* berbasis paradigma arsitektural **Reduce-then-Render** tiga lapis (*three-tier*) untuk memproses log aktivitas pengguna (*clickstream*) e-commerce berskala puluhan juta baris menggunakan dataset **REES46** (`42.448.764` baris mentah; `42.448.762` baris valid; `9.244.421` sesi unik valid pada periode Oktober 2019).

Dokumen ini disusun secara rinci dan sistematis sehingga dapat langsung diadaptasi menjadi bagian **Metodologi, Perancangan Sistem, Implementasi, dan Hasil Pembahasan** pada artikel ilmiah atau laporan penelitian.

---

## 1. Latar Belakang & Permasalahan Teknis

Pemrosesan log *clickstream* e-commerce bervolume gigabita (~`5,41 GB` untuk satu bulan pada `2019-Oct.csv`) menimbulkan kendala skalabilitas apabila dieksekusi langsung menggunakan pustaka pemrosesan memori tunggal (*single-node*) seperti **Pandas**:
1. **Keterbatasan Memori (*Out-of-Memory / OOM*):** Pada lingkungan komputasi berbatas RAM (`12,67 GB`), pemuatan dan agregasi grup sesi pada `42.448.762` baris menggunakan Pandas menyebabkan konsumsi RAM menyentuh batas fisik sistem dan proses dihentikan paksa oleh kernel OS (`OOM Killed / Exit Code -9`).
2. **Latensi Render Antarmuka BI:** Menghubungkan dasbor visualisasi (*Business Intelligence*) langsung ke data mentah berpuluh-puluh juta baris mengakibatkan waktu muat yang tidak responsif.

Untuk mengatasi kedua masalah tersebut, sistem ini menerapkan pola **Reduce-then-Render**: seluruh beban komputasi berat (pembersihan, rekonstruksi sesi, pemodelan *funnel*, dan agregasi temporal) direduksi di **lapis komputasi terdistribusi (Apache PySpark)** menjadi enam tabel ringkasan padat, dipersistensikan di **lapis penyajian (PostgreSQL / Supabase)**, dan dirender secara interaktif dengan latensi sub-detik pada **lapis presentasi (Streamlit + Plotly)**.

---

## 2. Arsitektur Sistem (*Three-Tier Reduce-then-Render*)

### A. Diagram Alir Data *End-to-End*

```text
+==============================================================================+
| 1. SUMBER DATA MENTAH (RAW DATASET)                                          |
|    Kaggle: mkechinov/ecommerce-behavior-data-from-multi-category-store       |
|    Berkas: 2019-Oct.csv | 42.448.764 baris mentah -> 42.448.762 baris valid  |
+======================================+=======================================+
                                       |
                                       v
+==============================================================================+
| 2. LAPIS KOMPUTASI (COMPUTE LAYER — GOOGLE COLAB + APACHE PYSPARK 4.0.5)     |
|    Konfigurasi: local[*], Adaptive Query Execution (AQE), shuffle.partitions=32
|                                                                              |
|  [Notebook 1: bighata.ipynb — Zona Waktu Lokal UTC+3]                        |
|   |- Cell 1: Stratified Sampling (S1..S5) -> tabel_validasi_distribusi_sampel.csv
|   |- Cell 3: Benchmark PySpark vs Pandas  -> tabel_benchmark_pyspark_vs_pandas.csv
|   '- Cell 5: Funnel & Temporal (UTC+3)    -> tabel_conversion_funnel_dropoff.csv
|                                           -> tabel_temporal_per_jam_lokal.csv
|                                           -> tabel_temporal_per_hari_lokal.csv
|                                                                              |
|  [Notebook 2 / Evaluasi Klasifikasi]                                         |
|   '- PySpark EDA (Any_Order vs Strict_Sequential) & Random Forest -> ml_evaluation
+==========+===========================+===========================+===========+
           |                           |                           |
   (Jalur A: Live DB)          (Jalur B: Upload CSV)       (Jalur C: Offline)
   colab_sync_snippet.py       Tab "CSV / DB"              Otomatis aktif bila
   atau push_to_db.py          di web (app.py)             DATABASE_URL kosong /
   -> PostgreSQL/Supabase      -> session_state            Supabase sedang pause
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
|    SQLAlchemy Pool (pool_size=5, max_overflow=10, pool_pre_ping=True) +      |
|    Cache TTL 300 detik + Translasi galat ramah pengguna & fallback otomatis  |
+======================================+=======================================+
                                       |
                                       v
+==============================================================================+
| 5. LAPIS PRESENTASI / BI DASHBOARD (app.py — Streamlit + Plotly)             |
|    4 Kartu KPI + Sparkline SVG, 11 Grafik Plotly Dinamis, & 5 Tabel Modern   |
+==============================================================================+
```

### B. Mekanisme Visualisasi & Tiga Jalur Data
- **Rendering Visualisasi Dinamis (Tanpa Gambar Statis):** Aplikasi web (`app.py`) **tidak** memuat berkas gambar statis (`*.png`/`*.jpg`) dari Google Colab. Seluruh **11 grafik Plotly** dan **4 *sparkline* SVG** dirender langsung di browser dari 6 tabel ringkasan sehingga mendukung *hover tooltip*, perubahan tema *Light/Dark*, serta filter interaktif.
- **Ketahanan Tiga Jalur Data (`db_connector.py`):**
  1. **Jalur A (`Connected: PostgreSQL/Supabase`):** Membaca langsung dari 6 tabel PostgreSQL melalui *connection pool* SQLAlchemy dengan *cache* TTL `300` detik.
  2. **Jalur B (`Preview: Uploaded CSV`):** Mengunggah berkas `.csv` ekspor Colab langsung melalui halaman **CSV / DB** di dashboard untuk validasi skema dan *preview* instan tanpa memodifikasi database, atau melakukan *push* atomik ke PostgreSQL.
  3. **Jalur C (`Fallback Mode`):** Aktif otomatis apabila `DATABASE_URL` belum dikonfigurasi, masih berisi placeholder, atau database sedang *paused*/tidak terjangkau. Data diambil dari `FALLBACK_GENERATORS` pada [`push_to_db.py`](push_to_db.py) (memuat hasil terverifikasi `bighata.ipynb` untuk `funnel_summary`, `benchmark_metrics`, dan `sampling_validation`, serta *seed* deterministik untuk `hourly_conversion`, `daily_conversion`, dan `ml_evaluation`).

---

## 3. Metodologi Pemrosesan Data (Lapis Komputasi PySpark)

### A. Prapemrosesan & Penyelarasan Zona Waktu
- Dari `42.448.764` baris mentah pada `2019-Oct.csv`, dilakukan pemfilteran rekaman yang memiliki `user_session` dan `event_type` non-null sehingga diperoleh **`42.448.762` baris valid** (`2` baris invalid tersaring).
- Kolom nilai hilang pada `category_code` dan `brand` diimputasi menjadi `"unknown"`, serta `price >= 0` divalidasi.
- Atribut `event_time` (UTC) dikonversi ke waktu lokal toko dengan pergeseran **`+3 jam` (`UTC+3`)** untuk menghasilkan fitur `local_hour` (`0`–`23`) dan `day_of_week_num` (`1` = Minggu s.d. `7` = Sabtu).

### B. *Stratified Random Sampling* (`S1`–`S5`)
Untuk menguji skalabilitas sekaligus menjaga representativitas distribusi populasi, dibentuk 5 skenario skala menggunakan metode PySpark `sampleBy("stratum_key", seed=42)` dengan kunci strata gabungan `stratum_key = concat_ws("_", event_type, event_date)`:
- Menjaga keseimbangan proporsi tipe aktivitas (`view`, `cart`, `purchase`) pada setiap tanggal di bulan Oktober 2019 (`2019-10-01` s.d. `2019-10-31`).
- Menguji keseragaman distribusi temporal antar tiga periode bulan: **Awal** (tgl 1–10), **Tengah** (tgl 11–20), dan **Akhir** (tgl 21–31).

### C. Pemodelan *Strict Sequential Conversion Funnel*
Berbeda dengan pendekatan naif (*any-order*) yang hanya menghitung kemunculan event per sesi, sistem menerapkan **Strict Sequential Funnel** berbasis timestamp paling awal tiap tahap per `user_session`:
1. **`first_view`:** $\min(\text{ts\_local})$ saat `event_type = 'view'`
2. **`first_cart`:** $\min(\text{ts\_local})$ saat `event_type = 'cart'`, dengan syarat **`first_cart >= first_view`**
3. **`first_purchase`:** $\min(\text{ts\_local})$ saat `event_type = 'purchase'`, dengan syarat **`first_purchase >= first_cart >= first_view`**

Pendekatan sekuensial ketat ini membuang pembelian langsung tanpa jejak `view` dan `cart` yang berurutan (sebagai pembanding pada Notebook 2, metode *any-order* mencatat `629.560` sesi pembelian atau `6,81%`, sedangkan *strict sequential* mencatat **`279.758`** sesi atau **`3,03%`**).

### D. Protokol *Benchmarking* Komputasi (`N_RUNS = 3`, Median)
Setiap skenario (`S1`–`S5`) diuji sebanyak 3 kali pengulangan dan diambil nilai **median** untuk tiga sub-tugas terpisah:
- **T1 (*Ingest & Clean*):** Pembacaan CSV, pemfilteran null/harga, imputasi, dan konversi timestamp `UTC+3`.
- **T2 (*Strict Sequential Funnel*):** Agregasi grup `user_session` dan evaluasi urutan waktu `view → cart → purchase`.
- **T3 (*Hourly Aggregation*):** Agregasi transaksi `purchase` berdasarkan `local_hour`.

Metrik yang direkam mencakup durasi per sub-tugas, waktu total (`s`), *throughput* (`baris/detik`), *Peak RSS Memory* (`GB` melalui `psutil`), status eksekusi Pandas, serta rasio percepatan (*speedup ratio*).

---

## 4. Desain Basis Data & Kontrak Skema ([`schema.sql`](schema.sql))

Lapis penyajian menggunakan **PostgreSQL (Supabase)** dengan enam tabel relasional yang dilengkapi batasan integritas (`PRIMARY KEY`, `CHECK`, `UNIQUE`) dan indeks analitik:

| Nama Tabel | Primary Key & Batasan Penting | Kolom Utama & Fungsi Analitik |
| :--- | :--- | :--- |
| `funnel_summary` | `id SERIAL PK`, `UNIQUE (tahap_funnel)`, persentase `0..100` | `tahap_funnel`, `jumlah_sesi_unik`, `retensi_kumulatif_persen`, `konversi_tahap_sebelumnya_persen`, `dropoff_rate_persen`. |
| `hourly_conversion` | `local_hour INT PK CHECK (0..23)`, indeks `cvr_pct DESC` | `local_hour`, `views`, `purchases`, `cvr_pct` (dinamika konversi 24 jam lokal `UTC+3`). |
| `daily_conversion` | `day_of_week_num INT PK CHECK (1..7)`, `UNIQUE (hari)` | `day_of_week_num`, `hari`, `views`, `purchases`, `cvr_pct` (pola konversi mingguan Senin–Minggu). |
| `benchmark_metrics` | `id SERIAL PK`, indeks `skenario` & `jumlah_baris` | `skenario`, `jumlah_baris`, metrik T1/T2/T3/total/throughput/RAM PySpark & Pandas (nullable untuk kasus OOM), `pandas_status`, `speedup_ratio`. |
| `sampling_validation` | `id SERIAL PK`, indeks `skenario`, persentase `0..100` | `skenario`, `ukuran_file_mb`, `jumlah_baris_aktual`, `view_pct`, `cart_pct`, `purchase_pct`, `awal_bln_pct`, `tengah_bln_pct`, `akhir_bln_pct`, `rentang_tanggal`. |
| `ml_evaluation` | `id SERIAL PK`, indeks komposit `(model_name, feature_name)` | `model_name`, `total_sessions`, `roc_auc`, `accuracy`, `precision_weighted`, `recall_weighted`, `f1_score`, `feature_name`, `importance_score`. |

Seluruh penulisan ke basis data (baik lewat [`colab_sync_snippet.py`](colab_sync_snippet.py) maupun [`push_to_db.py`](push_to_db.py)) dijalankan secara **atomik dan idempoten** di dalam satu blok transaksi `with engine.begin() as conn:` menggunakan `TRUNCATE TABLE ... RESTART IDENTITY CASCADE` diikuti penyisipan massal (`INSERT` / `df.to_sql(..., method="multi")`).

---

## 5. Ringkasan Hasil Eksperimen Terukur (Dataset REES46 42,45 Juta Baris)

### A. Hasil *Strict Sequential Conversion Funnel* (`9.244.421` Sesi Unik Valid)

| Tahap Funnel | Jumlah Sesi Unik | Retensi Kumulatif dari View (%) | Konversi Tahap Sebelumnya (%) | Stage-to-Stage Drop-Off (%) |
| :--- | ---: | ---: | ---: | ---: |
| **1. View (Product Detail)** | `9.242.653` | `100,00%` | `100,00%` | `0,00%` |
| **2. Cart (Add to Cart)** | `570.768` | `6,18%` | `6,18%` | **`93,82%`** |
| **3. Purchase (Completed Order)** | `279.758` | **`3,03%`** | `49,01%` | `50,99%` |

**Temuan Utama:** Bottleneck terbesar terletak pada transisi **View → Cart** dengan tingkat *drop-off* **`93,82%`**, sedangkan pengguna yang telah memasukkan produk ke keranjang memiliki peluang penyelesaian transaksi (`Cart → Purchase`) sebesar **`49,01%`**.

### B. Hasil *Benchmarking* PySpark vs. Pandas (`bighata.ipynb`, Batas RAM Kontainer `12,67 GB`)

| Skenario | Jumlah Baris | PySpark Time (s) | PySpark Peak RAM (GB) | Pandas Time (s) | Pandas Peak RAM (GB) | Pandas Status |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **S1 (1 Juta)** | `999.036` | `16,545` | `4,205` | `9,326` | `0,460` | `Success` (`0.56x`) |
| **S2 (5 Juta)** | `5.001.582` | `73,805` | `2,333` | `42,182` | `1,582` | `Success` (`0.57x`) |
| **S3 (10 Juta)** | `10.003.272` | `138,068` | `2,847` | `88,812` | `2,827` | `Success` (`0.64x`) |
| **S4 (20 Juta)** | `20.001.337` | `269,070` | `3,914` | `164,586` | `5,139` | `Success` (`0.61x`) |
| **S5 (42,4 Juta)** | `42.448.762` | **`521,159`** | **`5,263`** | *N/A* | `12,670` | **`OOM Killed (Exit Code -9)`** |

**Temuan Utama:** Pada skala kecil–menengah (1M–20M baris), Pandas lebih cepat karena tidak memiliki *overhead* JVM dan perencanaan DAG Spark. Namun pada skala populasi penuh **`42.448.762` baris**, Pandas mengalami kegagalan *Out-of-Memory* (`12,670 GB`), sementara PySpark menyelesaikan seluruh komputasi dengan konsumsi puncak memori hanya **`5,263 GB`** (`81.451` baris/detik).

### C. Hasil Validasi *Stratified Random Sampling*

| Skenario | Ukuran File (MB) | Baris Aktual | View (%) | Cart (%) | Purchase (%) | Awal Bln (%) | Tengah Bln (%) | Akhir Bln (%) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **S1 (1 Juta)** | `127,12` | `999.036` | `96,089` | `2,166` | `1,745` | `30,31` | `35,22` | `34,46` |
| **S2 (5 Juta)** | `636,48` | `5.001.582` | `96,084` | `2,176` | `1,740` | `30,27` | `35,28` | `34,44` |
| **S3 (10 Juta)** | `1.273,02` | `10.003.272` | `96,077` | `2,177` | `1,746` | `30,26` | `35,28` | `34,46` |
| **S4 (20 Juta)** | `2.545,39` | `20.001.337` | `96,069` | `2,181` | `1,751` | `30,24` | `35,29` | `34,47` |
| **S5 (42,4 Juta)** | `5.406,01` | `42.448.762` | `96,067` | `2,183` | `1,750` | `30,23` | `35,29` | `34,48` |

Deviasi proporsi kelas `view` antara sampel 1 juta hingga populasi 42,45 juta baris hanya **`0,022%`**, membuktikan metode *stratified sampling* berhasil mempertahankan distribusi perilaku pengguna maupun distribusi kalender secara akurat.

---

## 6. Implementasi Lapis Presentasi (*BI Dashboard* — [`app.py`](app.py))

Dashboard dirancang mengikuti standar *Enterprise Business Intelligence* dengan karakteristik utama:
- **Sistem Desain Dual-Theme (`THEME_TOKENS`):** Mendukung tema **Light** (`#F8FAFC` / `#FFFFFF`) dan **Dark** (`#0F172A` / `#1E293B`) yang mematuhi kontras **WCAG AA**, angka tabular (`tabular-nums lining-nums`), serta pembaruan palet grafik Plotly secara dinamis.
- **Navigasi Multi-Lapis:**
  - *Sticky Top Bar* ringkas dengan *breadcrumb*, status koneksi langsung, pencarian global, notifikasi pipeline (`🔔 Notif`), pengalih tema (`🌙 Dark` / `☀️ Light`), dan menu sesi (`👤 Engineer`).
  - Bar navigasi cepat horizontal (`📊 Funnel`, `⏱️ Temporal`, `⚡ Benchmark`, `🧪 Sampling & ML`, `🔄 CSV / DB`) yang tersinkronisasi dengan *collapsible sidebar* dan bilah bawah responsif untuk perangkat mobile (`<= 768px`).
- **4 Kartu KPI Eksekutif + Sparkline SVG:** Menampilkan *Total Valid Unique Sessions*, *Total View Sessions*, *Total Purchase Sessions*, dan *Overall Conversion Rate (%)* beserta indikator tren (`▲`/`▼`).
- **5 Modul Analitik Interaktif:**
  1. **Conversion Funnel:** Diagram corong sekuensial (`go.Funnel`), perbandingan konversi vs *drop-off*, serta kartu diagnosis *bottleneck* otomatis.
  2. **Temporal Dynamics (`UTC+3`):** Filter interaktif rentang jam (`00–23`) dan segmen hari (`Weekday` vs `Weekend`), grafik sumbu ganda (*Purchases* + `CVR %`) dengan penanda **Top 3 Peak Conversion Hours**, serta rekomendasi penjadwalan kampanye.
  3. **Compute Benchmark:** Perbandingan waktu eksekusi *end-to-end*, *breakdown* latensi sub-tugas PySpark (`T1`/`T2`/`T3`), *throughput* & *speedup*, serta utilisasi *Peak RSS Memory* terhadap garis batas `12,67 GB` dengan anotasi kegagalan `Pandas OOM (Exit -9)`.
  4. **Sampling & ML:** Grafik stabilitas kelas dan keseragaman strata temporal, serta evaluasi model klasifikasi konversi (`ROC-AUC`, `Accuracy`, `Weighted Precision`, `Weighted Recall`, `F1-Score`) dan *Feature Importance*.
  5. **CSV / DB Sync:** Panel ringkasan status 6 tabel aktif, pengunggah CSV multi-file (mendukung nama file kanonik maupun ekspor Colab), validasi skema *real-time*, *preview* dashboard lokal, serta sinkronisasi atomik atau *Quick Seed* ke PostgreSQL.
- **Tabel Modern Interaktif (`_render_modern_table`):** Header lengket, pewarnaan baris zebra & *hover*, lencana status semantik, penyortiran kolom (`ASC ↑` / `DESC ↓`), paginasi, ekspor baris terpilih ke **JSON**, dan ekspor seluruh tabel ke **CSV**.

---

## 7. Struktur Repositori

| Berkas | Lapis | Peran Teknis |
| :--- | :--- | :--- |
| [`app.py`](app.py) | Presentasi | Aplikasi BI Streamlit + Plotly (5 modul, Light/Dark theme, tabel modern, upload CSV). |
| [`db_connector.py`](db_connector.py) | Serving / BI | Abstraksi SQLAlchemy (`pool_size=5`, `max_overflow=10`), *cache* TTL `300s`, translasi error ramah pengguna, dan *fallback*. |
| [`push_to_db.py`](push_to_db.py) | Integrasi / ETL | Normalisasi `lowercase_snake_case`, alias header Colab, validasi skema ketat, transaksi atomik, dan `FALLBACK_GENERATORS`. |
| [`colab_sync_snippet.py`](colab_sync_snippet.py) | Integrasi Colab | Sel Python siap salin untuk Colab (Blok A: Komputasi & Benchmark; Blok B: ML Evaluation) dengan instalasi otomatis `psycopg2-binary`. |
| [`schema.sql`](schema.sql) | Serving DDL | DDL PostgreSQL idempoten untuk 6 tabel analitik, `CHECK`, `UNIQUE`, dan indeks performa. |
| [`.streamlit/config.toml`](.streamlit/config.toml) | Konfigurasi UI | Pengaturan tema dasar Streamlit dan penonaktifan telemetri bawaan. |
| [`requirements.txt`](requirements.txt) | Dependensi | Penguncian versi pustaka produksi (`streamlit==1.41.1`, `plotly==5.24.1`, `pandas==2.2.3`, `sqlalchemy==2.0.36`, `psycopg2-binary==2.9.10`, `python-dotenv==1.0.1`, `numpy==2.1.3`). |
| [`.env.example`](.env.example) | Konfigurasi DB | Templat string koneksi `DATABASE_URL` Supabase Transaction Pooler (port `6543`). |

---

## 8. Panduan Reproduksi & Deployment

### A. Penyediaan Basis Data Supabase PostgreSQL
1. Buat proyek di **Supabase** (region `ap-southeast-1`) dan eksekusi seluruh isi [`schema.sql`](schema.sql) melalui **SQL Editor**.
2. Ambil string koneksi **Transaction pooler** (port `6543`, mendukung IPv4 untuk Google Colab dan jaringan lokal) dari **Connect → Direct / Pooler**:
   ```text
   postgresql://postgres.[PROJECT-REF]:[PASSWORD]@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres
   ```

### B. Sinkronisasi dari Google Colab
1. Tambahkan `DATABASE_URL` pada panel **Rahasia (🔑)** di Colab dan aktifkan toggle **Akses notebook**.
2. Salin [`colab_sync_snippet.py`](colab_sync_snippet.py) sebagai cell paling bawah di notebook Colab, lalu jalankan setelah Cell 0–5 selesai. *(Alternatif tanpa menunggu ulang Colab: unggah berkas CSV hasil Colab melalui halaman **`🔄 CSV / DB`** di dashboard.)*

### C. Menjalankan Secara Lokal
```bash
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# Linux / macOS:
source .venv/bin/activate

pip install -r requirements.txt
cp .env.example .env   # Isi DATABASE_URL Anda (opsional; tanpa ini tetap berjalan di Fallback Mode)
streamlit run app.py
```

### D. Deployment ke Streamlit Community Cloud
1. Hubungkan repositori GitHub (`main` / `app.py`) di **share.streamlit.io**.
2. Tambahkan `DATABASE_URL` pada **Settings → Secrets**:
   ```toml
   DATABASE_URL = "postgresql://postgres.[PROJECT-REF]:[PASSWORD]@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"
   ```
3. Klik **Deploy**.
