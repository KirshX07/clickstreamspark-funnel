<div align="center">

# 📊 ClickstreamSpark Funnel

**Pipeline Analitik Big Data *End-to-End* untuk Pemodelan *Conversion Funnel* & Komparasi Performa Apache PySpark vs Pandas pada 42,45 Juta Event E-Commerce**

[![Python](https://img.shields.io/badge/Python-3.13%20%7C%203.14-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20PySpark-4.0.5-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/Supabase-PostgreSQL-3ECF8E?style=for-the-badge&logo=supabase&logoColor=white)](https://supabase.com/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.41.1-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://clickstreamspark-funnel.streamlit.app/)
[![Plotly](https://img.shields.io/badge/Plotly-5.24.1-3F4F75?style=for-the-badge&logo=plotly&logoColor=white)](https://plotly.com/)

[🚀 Buka Live Dashboard](https://clickstreamspark-funnel.streamlit.app/) • [📦 Dataset REES46 (Kaggle)](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) • [🗄️ Skema SQL](schema.sql)

</div>

---

## 👥 Tim Penyusun — Kelompok 2 (Big Data)

| No | Nama Lengkap | NIM |
| :---: | :--- | :---: |
| 1 | **Kirana Shofa Dzakiyyah** | `25051204358` |
| 2 | **Rahmat Nugroho Saputra** | `25051204306` |
| 3 | **Dewa Nazwa Marna Putra** | `25051204367` |
| 4 | **Della Ayu Nurlailli** | `25051204319` |

Program Studi Teknik Informatika, Fakultas Teknik, Universitas Negeri Surabaya.

---

## ✨ Ringkasan Project

**ClickstreamSpark Funnel** memproses log aktivitas pengguna e-commerce (`2019-Oct.csv`, `5.406,01 MB` ≈ `5,28 GiB`, **`42.448.762` baris valid** dari `42.448.764` baris mentah, **`9.244.421` sesi unik**) menggunakan pola arsitektur **Three-Tier Reduce-then-Render**:

1. **Compute Layer (Google Colab + Apache PySpark):** Mereduksi puluhan juta baris log mentah menjadi *stratified sampling* (`S1`–`S5`), pemodelan *Strict Sequential Funnel*, agregasi temporal lokal (`UTC+3`), *benchmark* komputasi vs Pandas, serta evaluasi model klasifikasi konversi.
2. **Serving Layer (Supabase PostgreSQL):** Menyimpan 6 tabel ringkasan terindeks ([`schema.sql`](schema.sql)) agar query dashboard berjalan dalam hitungan milidetik.
3. **Presentation Layer (Streamlit + Plotly):** Menyajikan dashboard BI interaktif dual-theme (*Light/Dark Mode*) lengkap dengan 4 KPI + *sparkline* SVG, 11 grafik dinamis Plotly, tabel modern interaktif, dan sinkronisasi CSV/DB.

> **Kenapa Reduce-then-Render?** Pada lingkungan dengan batas RAM `12,67 GB`, Pandas gagal memproses populasi penuh `42,45M` baris (**OOM Killed / Exit Code -9**), sementara **PySpark** menuntaskannya dalam **`331,428 detik`** dengan puncak RAM **`5,683 GB`** (`128.078` baris/detik).

---

## 🏗️ Arsitektur & Alur Data

```mermaid
flowchart LR
    A["📂 Dataset REES46<br/>2019-Oct.csv (42.45M Baris)"] --> B["⚡ Google Colab + PySpark 4.0.5<br/>Sampling, Funnel, Temporal, ML"]
    B -->|"colab_sync_snippet.py<br/>(Atomic Transaction)"| C["🗄️ Supabase PostgreSQL<br/>6 Tabel Ringkas (schema.sql)"]
    B -.->|"Ekspor .csv"| D["📤 Upload CSV di Dashboard<br/>(Preview Lokal / Push DB)"]
    C --> E["🔌 db_connector.py<br/>Pool + TTL Cache 300s + Fallback"]
    D --> E
    E --> F["📊 Streamlit + Plotly BI<br/>app.py (5 Modul & Dual-Theme)"]
```

- **Tanpa Gambar Statis:** Seluruh grafik di [`app.py`](app.py) dirender langsung oleh **Plotly** dan **SVG** dari data database (bukan gambar `.png` statis dari Colab), sehingga mendukung *hover tooltip*, filter waktu/skenario, dan pergantian tema *Light/Dark*.
- **Tahan Gangguan (*3 Data Paths*):** Dashboard mendukung mode **PostgreSQL Live** (jalur A), **Preview CSV Upload** langsung di web (jalur B), dan **Deterministic Fallback Mode** otomatis jika database belum dikonfigurasi atau sedang *paused* (jalur C).

---

## 📈 Sorotan Hasil Utama

| Aspek Analisis | Temuan Kunci |
| :--- | :--- |
| **Strict Sequential Funnel** | `9.242.653` View → `570.768` Cart (**Drop-off `93,82%`**) → `279.758` Purchase (**Overall CVR `3,03%`**; Cart → Purchase `49,01%`) |
| **Any-Order Funnel** | `9.242.653` View → `573.098` Cart → `629.560` Purchase (Purchase > Cart, drop-off Cart → Purchase `−9,85%`) |
| **Skalabilitas Komputasi (`S5`)** | PySpark **`331,428 s`** (`5,683 GB` RAM, `128.078` baris/dtk) vs Pandas **`OOM Killed`** pada `12,670 GB` |
| **Speedup `S1`–`S4`** | PySpark `0,61x` – `0,93x` terhadap Pandas (Pandas lebih cepat, namun selisih mengecil hingga `0,93x` pada `20M` baris) |
| **Akurasi Stratified Sampling** | Deviasi proporsi `view` dari sampel `1M` hingga `42,45M` hanya **`0,022` poin persentase** |
| **Dinamika Temporal (`UTC+3`)** | Purchase terendah pukul `02.00`–`03.00` (`2.802` & `2.949`), puncak pukul `11.00` (`55.197`) dan `12.00` (`55.183`); CVR tertinggi `2,475%` pada pukul `12.00`; views terbanyak pukul `19.00` (`2.972.082`, CVR `1,204%`) |
| **Dinamika Harian** | Purchase tertinggi hari Rabu (`119.140`), terendah Sabtu (`96.094`) dan Senin (`96.320`); CVR `1,748%` (Selasa) – `1,882%` (Senin) |

> **Catatan konsistensi data:** Seluruh angka benchmark pada README ini berasal dari satu run resmi (`331,428 s` pada `S5`) yang sama dengan tabel `benchmark_metrics` di database dan artikel jurnal. Tabel `hourly_conversion` dan `daily_conversion` di database telah disinkronkan dengan keluaran asli notebook (total `40.779.399` views dan `742.849` purchases).

<details>
<summary>📋 Lihat Detail Tabel Hasil Benchmark & Sampling (S1–S5)</summary>

### Benchmark PySpark vs. Pandas (Median 3 Run, Limit RAM `12,67 GB`)

| Skenario | Jumlah Baris | PySpark Time (s) | PySpark Peak RAM (GB) | Pandas Time (s) | Pandas Peak RAM (GB) | Status Pandas |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **S1 (1M)** | `999.036` | `9,455` | `5,854` | `5,738` | `0,458` | `Success` (`0.61x`) |
| **S2 (5M)** | `5.001.582` | `40,786` | `4,446` | `29,183` | `1,583` | `Success` (`0.72x`) |
| **S3 (10M)** | `10.003.272` | `78,002` | `2,972` | `55,082` | `2,826` | `Success` (`0.71x`) |
| **S4 (20M)** | `20.001.337` | `145,232` | `3,966` | `134,637` | `5,122` | `Success` (`0.93x`) |
| **S5 (42,4M)** | `42.448.762` | **`331,428`** | **`5,683`** | *N/A* | `12,670` | **`OOM Killed (Exit Code -9)`** |

### Rincian Waktu per Tugas (detik) dan Throughput (baris/detik)

| Skenario | PySpark T1 | PySpark T2 | PySpark T3 | PySpark Throughput | Pandas T1 | Pandas T2 | Pandas T3 | Pandas Throughput |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **S1 (1M)** | `6,631` | `2,292` | `0,532` | `105.662` | `2,516` | `3,058` | `0,011` | `174.109` |
| **S2 (5M)** | `34,341` | `6,378` | `0,817` | `122.630` | `10,352` | `18,796` | `0,037` | `171.387` |
| **S3 (10M)** | `67,255` | `9,747` | `1,001` | `128.244` | `20,917` | `34,561` | `0,080` | `181.607` |
| **S4 (20M)** | `127,503` | `16,196` | `2,459` | `137.720` | `45,592` | `88,173` | `0,298` | `148.558` |
| **S5 (42,4M)** | `297,356` | `30,843` | `3,229` | `128.078` | OOM | OOM | OOM | OOM |

`T1` = *ingest & cleaning*, `T2` = *strict sequential funnel*, `T3` = agregasi per jam.

### Validasi Stratified Sampling (`S1`–`S5`)

| Skenario | Ukuran (MB) | Baris Aktual | View (%) | Cart (%) | Purchase (%) | Awal Bln (%) | Tengah Bln (%) | Akhir Bln (%) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **S1 (1M)** | `127,12` | `999.036` | `96,089` | `2,166` | `1,745` | `30,31` | `35,22` | `34,46` |
| **S2 (5M)** | `636,48` | `5.001.582` | `96,084` | `2,176` | `1,740` | `30,27` | `35,28` | `34,44` |
| **S3 (10M)** | `1.273,02` | `10.003.272` | `96,077` | `2,177` | `1,746` | `30,26` | `35,28` | `34,46` |
| **S4 (20M)** | `2.545,39` | `20.001.337` | `96,069` | `2,181` | `1,751` | `30,24` | `35,29` | `34,47` |
| **S5 (42,4M)** | `5.406,01` | `42.448.762` | `96,067` | `2,183` | `1,750` | `30,23` | `35,29` | `34,48` |

### Pola Konversi Harian (`UTC+3`, `day_of_week_num`: 1 = Minggu … 7 = Sabtu)

| Hari | Views | Purchases | CVR (%) |
| :--- | ---: | ---: | ---: |
| Minggu | `5.644.540` | `100.306` | `1,777` |
| Senin | `5.116.771` | `96.320` | `1,882` |
| Selasa | `6.527.619` | `114.077` | `1,748` |
| Rabu | `6.395.534` | `119.140` | `1,863` |
| Kamis | `6.128.851` | `113.351` | `1,849` |
| Jumat | `5.601.462` | `103.561` | `1,849` |
| Sabtu | `5.364.622` | `96.094` | `1,791` |

</details>

---

## 🖥️ Fitur Dashboard BI (`app.py`)

- **Dual-Theme UI (Light & Dark Mode):** Desain *enterprise analytics* dengan token warna konsisten, kontras WCAG AA, angka tabular (`tabular-nums`), *sticky top bar*, *collapsible sidebar*, dan navigasi responsif untuk mobile.
- **5 Modul Analitik:**
  1. **📊 Conversion Funnel:** *Sequential funnel chart*, rasio konversi vs *drop-off*, dan kartu diagnosis *bottleneck*.
  2. **⏱️ Temporal Dynamics (`UTC+3`):** Grafik *dual-axis* (volume transaksi vs `CVR %`) 24 jam & 7 hari, penanda **Top 3 Peak Hours**, filter rentang jam, serta filter `Weekday` / `Weekend`.
  3. **⚡ Compute Benchmark:** Perbandingan waktu eksekusi, *breakdown* `T1`/`T2`/`T3`, *throughput* & *speedup*, serta pemakaian RAM dengan garis batas `12,67 GB` + anotasi OOM Pandas.
  4. **🧪 Sampling & ML:** Validasi stabilitas proporsi kelas & kalender across `S1`–`S5`, plus metrik evaluasi & *Feature Importance* Random Forest (`ml_evaluation`, modul pratinjau yang belum dievaluasi dalam artikel).
  5. **🔄 CSV / DB Sync:** Status 6 tabel PostgreSQL, unggah multi-CSV hasil Colab, *preview* lokal, *push* atomik ke database, serta tombol *Quick Seed*.
- **Tabel Modern Interaktif:** Kolom dapat disortir (`ASC ↑` / `DESC ↓`), filter pencarian cepat, paginasi, ekspor baris pilihan ke **JSON**, dan ekspor penuh ke **CSV**.

---

## 📁 Struktur Repositori

```text
clickstreamspark-funnel/
├── app.py                   # Aplikasi Streamlit + Plotly BI (5 modul, dual-theme, CSV sync)
├── db_connector.py          # Pool SQLAlchemy, cache TTL 300s, & auto-fallback
├── push_to_db.py            # CLI ETL, normalisasi skema, seed deterministik, & push atomik
├── colab_sync_snippet.py    # Snippet sinkronisasi langsung dari notebook Google Colab ke Supabase
├── schema.sql               # DDL PostgreSQL untuk 6 tabel analitik + constraint & index
├── requirements.txt         # Dependensi Python (kompatibel Python 3.13 & 3.14)
├── .env.example             # Contoh konfigurasi DATABASE_URL Supabase Pooler
└── .streamlit/config.toml   # Konfigurasi dasar UI Streamlit
```

<details>
<summary>🗄️ Kontrak 6 Tabel PostgreSQL (schema.sql)</summary>

1. **`funnel_summary`** — Jumlah sesi unik, retensi kumulatif, konversi tahap sebelumnya, dan *drop-off rate*.
2. **`hourly_conversion`** — Volume `views`, `purchases`, dan `cvr_pct` per jam lokal (`0`–`23` `UTC+3`).
3. **`daily_conversion`** — Agregasi konversi per hari dalam seminggu (`1`–`7`, Minggu–Sabtu).
4. **`benchmark_metrics`** — Perbandingan waktu `T1`/`T2`/`T3`, total waktu, *throughput*, RAM, dan status OOM (`S1`–`S5`).
5. **`sampling_validation`** — Validasi ukuran file, jumlah baris aktual, distribusi event, dan periode bulan (`S1`–`S5`).
6. **`ml_evaluation`** — Metrik klasifikasi (`ROC-AUC`, `Accuracy`, `Precision`, `Recall`, `F1`) dan *Feature Importance*.

> **Mode Fallback:** pada jalur C, tabel `funnel_summary`, `benchmark_metrics`, dan `sampling_validation` memuat hasil terverifikasi notebook, sedangkan `hourly_conversion`, `daily_conversion`, dan `ml_evaluation` berisi *seed* deterministik. Gunakan jalur A (PostgreSQL Live) atau jalur B (upload CSV) untuk menampilkan data asli.

</details>

---

## 🚀 Cara Menjalankan

### 1. Jalankan Secara Lokal
```bash
git clone https://github.com/KirshX07/clickstreamspark-funnel.git
cd clickstreamspark-funnel

python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# Linux / macOS:
# source .venv/bin/activate

pip install -r requirements.txt
cp .env.example .env   # Opsional: isi DATABASE_URL Supabase Anda
streamlit run app.py
```
> Tanpa `.env` sekalipun, dashboard tetap bisa dijalankan langsung dalam **Fallback Mode**.

### 2. Sinkronisasi Data dari Google Colab ke Supabase
1. Buat project PostgreSQL di **Supabase**, lalu jalankan isi [`schema.sql`](schema.sql) di **SQL Editor**.
2. Di Google Colab, simpan `DATABASE_URL` (*Transaction Pooler* port `6543`) pada menu **Rahasia (🔑)** dan aktifkan **Akses notebook**.
3. Tempel & jalankan [`colab_sync_snippet.py`](colab_sync_snippet.py) di cell terakhir notebook Colab setelah komputasi PySpark selesai.
4. Verifikasi hasil sinkronisasi di **SQL Editor** (kedua baris harus menunjukkan `40779399` views dan `742849` purchases):
   ```sql
   select 'hourly' as tbl, sum(views) as views, sum(purchases) as purchases from hourly_conversion
   union all
   select 'daily', sum(views), sum(purchases) from daily_conversion;
   ```
   Untuk benchmark, baris `S5` harus menunjukkan `pyspark_time_s` = `331.428` dan `pyspark_peak_ram_gb` = `5.683`.

### 3. Deploy ke Streamlit Community Cloud
1. Buka [share.streamlit.io](https://share.streamlit.io/) dan pilih repository `KirshX07/clickstreamspark-funnel` (`main` → `app.py`).
2. Tambahkan `DATABASE_URL` pada **Settings → Secrets**:
   ```toml
   DATABASE_URL = "postgresql://postgres.[PROJECT-REF]:[PASSWORD]@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"
   ```
3. Klik **Deploy**.
