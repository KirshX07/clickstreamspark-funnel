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

---

## ✨ Ringkasan Project

**ClickstreamSpark Funnel** memproses log aktivitas pengguna e-commerce (`2019-Oct.csv`, ~`5,41 GB`, **`42.448.762` baris valid** / **`9.244.421` sesi unik**) menggunakan pola arsitektur **Three-Tier Reduce-then-Render**:

1. **Compute Layer (Google Colab + Apache PySpark):** Mereduksi puluhan juta baris log mentah menjadi *stratified sampling* (`S1`–`S5`), pemodelan *Strict Sequential Funnel*, agregasi temporal lokal (`UTC+3`), *benchmark* komputasi vs Pandas, serta evaluasi model klasifikasi konversi.
2. **Serving Layer (Supabase PostgreSQL):** Menyimpan 6 tabel ringkasan terindeks ([`schema.sql`](schema.sql)) agar query dashboard berjalan dalam hitungan milidetik.
3. **Presentation Layer (Streamlit + Plotly):** Menyajikan dashboard BI interaktif dual-theme (*Light/Dark Mode*) lengkap dengan 4 KPI + *sparkline* SVG, 11 grafik dinamis Plotly, tabel modern interaktif, dan sinkronisasi CSV/DB.

> **Kenapa Reduce-then-Render?** Pada lingkungan dengan batas RAM `12,67 GB`, Pandas gagal memproses populasi penuh `42,45M` baris (**OOM Killed / Exit Code -9**), sementara **PySpark** menuntaskannya dalam **`521,159 detik`** dengan puncak RAM hanya **`5,263 GB`**.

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
- **Tahan Gangguan (*3 Data Paths*):** Dashboard mendukung mode **PostgreSQL Live**, **Preview CSV Upload** langsung di web, dan **Deterministic Fallback Mode** otomatis jika database belum dikonfigurasi atau sedang *paused*.

---

## 📈 Sorotan Hasil Utama

| Aspek Analisis | Temuan Kunci |
| :--- | :--- |
| **Strict Sequential Funnel** | `9.242.653` View → `570.768` Cart (**Drop-off `93,82%`**) → `279.758` Purchase (**Overall CVR `3,03%`**) |
| **Skalabilitas Komputasi (`S5`)** | PySpark **`521,159 s`** (`5,263 GB` RAM, `81.451` baris/dtk) vs Pandas **`OOM Killed`** pada `12,670 GB` |
| **Akurasi Stratified Sampling** | Deviasi proporsi `view` dari sampel `1M` hingga `42,45M` hanya **`0,022%`** |

<details>
<summary>📋 Lihat Detail Tabel Hasil Benchmark & Sampling (S1–S5)</summary>

### Benchmark PySpark vs. Pandas (Median 3 Run, Limit RAM `12,67 GB`)

| Skenario | Jumlah Baris | PySpark Time (s) | PySpark Peak RAM (GB) | Pandas Time (s) | Pandas Peak RAM (GB) | Status Pandas |
| :--- | ---: | ---: | ---: | ---: | ---: | :--- |
| **S1 (1M)** | `999.036` | `16,545` | `4,205` | `9,326` | `0,460` | `Success` (`0.56x`) |
| **S2 (5M)** | `5.001.582` | `73,805` | `2,333` | `42,182` | `1,582` | `Success` (`0.57x`) |
| **S3 (10M)** | `10.003.272` | `138,068` | `2,847` | `88,812` | `2,827` | `Success` (`0.64x`) |
| **S4 (20M)** | `20.001.337` | `269,070` | `3,914` | `164,586` | `5,139` | `Success` (`0.61x`) |
| **S5 (42,4M)** | `42.448.762` | **`521,159`** | **`5,263`** | *N/A* | `12,670` | **`OOM Killed (Exit Code -9)`** |

### Validasi Stratified Sampling (`S1`–`S5`)

| Skenario | Ukuran (MB) | Baris Aktual | View (%) | Cart (%) | Purchase (%) | Awal Bln (%) | Tengah Bln (%) | Akhir Bln (%) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **S1 (1M)** | `127,12` | `999.036` | `96,089` | `2,166` | `1,745` | `30,31` | `35,22` | `34,46` |
| **S2 (5M)** | `636,48` | `5.001.582` | `96,084` | `2,176` | `1,740` | `30,27` | `35,28` | `34,44` |
| **S3 (10M)** | `1.273,02` | `10.003.272` | `96,077` | `2,177` | `1,746` | `30,26` | `35,28` | `34,46` |
| **S4 (20M)** | `2.545,39` | `20.001.337` | `96,069` | `2,181` | `1,751` | `30,24` | `35,29` | `34,47` |
| **S5 (42,4M)** | `5.406,01` | `42.448.762` | `96,067` | `2,183` | `1,750` | `30,23` | `35,29` | `34,48` |

</details>

---

## 🖥️ Fitur Dashboard BI (`app.py`)

- **Dual-Theme UI (Light & Dark Mode):** Desain *enterprise analytics* dengan token warna konsisten, kontras WCAG AA, angka tabular (`tabular-nums`), *sticky top bar*, *collapsible sidebar*, dan navigasi responsif untuk mobile.
- **5 Modul Analitik:**
  1. **📊 Conversion Funnel:** *Sequential funnel chart*, rasio konversi vs *drop-off*, dan kartu diagnosis *bottleneck*.
  2. **⏱️ Temporal Dynamics (`UTC+3`):** Grafik *dual-axis* (volume transaksi vs `CVR %`) 24 jam & 7 hari, penanda **Top 3 Peak Hours**, filter rentang jam, serta filter `Weekday` / `Weekend`.
  3. **⚡ Compute Benchmark:** Perbandingan waktu eksekusi, *breakdown* `T1`/`T2`/`T3`, *throughput* & *speedup*, serta pemakaian RAM dengan garis batas `12,67 GB` + anotasi OOM Pandas.
  4. **🧪 Sampling & ML:** Validasi stabilitas proporsi kelas & kalender across `S1`–`S5`, plus metrik evaluasi & *Feature Importance* Random Forest (`ml_evaluation`).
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

### 3. Deploy ke Streamlit Community Cloud
1. Buka [share.streamlit.io](https://share.streamlit.io/) dan pilih repository `KirshX07/clickstreamspark-funnel` (`main` → `app.py`).
2. Tambahkan `DATABASE_URL` pada **Settings → Secrets**:
   ```toml
   DATABASE_URL = "postgresql://postgres.[PROJECT-REF]:[PASSWORD]@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"
   ```
3. Klik **Deploy**.
