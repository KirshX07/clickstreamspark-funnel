-- =============================================================================
-- REES46 Clickstream Funnel Analytics - Serving Layer Schema (PostgreSQL)
-- Architecture: Reduce-then-Render (PySpark Compute -> PostgreSQL -> Streamlit)
-- Dataset scale: 42,448,762 valid clickstream events
-- =============================================================================

-- 1. Conversion Funnel Summary
CREATE TABLE IF NOT EXISTS funnel_summary (
    id                                  SERIAL PRIMARY KEY,
    tahap_funnel                        TEXT NOT NULL,
    jumlah_sesi_unik                    BIGINT NOT NULL CHECK (jumlah_sesi_unik >= 0),
    retensi_kumulatif_persen            DOUBLE PRECISION NOT NULL CHECK (retensi_kumulatif_persen BETWEEN 0.0 AND 100.0),
    konversi_tahap_sebelumnya_persen    DOUBLE PRECISION NOT NULL CHECK (konversi_tahap_sebelumnya_persen BETWEEN 0.0 AND 100.0),
    dropoff_rate_persen                 DOUBLE PRECISION NOT NULL CHECK (dropoff_rate_persen BETWEEN 0.0 AND 100.0),
    CONSTRAINT uq_funnel_summary_tahap UNIQUE (tahap_funnel)
);

-- 2. Hourly Conversion Metrics (Local Time 00:00 - 23:59)
CREATE TABLE IF NOT EXISTS hourly_conversion (
    local_hour  INT PRIMARY KEY CHECK (local_hour BETWEEN 0 AND 23),
    views       BIGINT NOT NULL CHECK (views >= 0),
    purchases   BIGINT NOT NULL CHECK (purchases >= 0),
    cvr_pct     DOUBLE PRECISION NOT NULL CHECK (cvr_pct >= 0.0)
);

CREATE INDEX IF NOT EXISTS idx_hourly_conversion_cvr
    ON hourly_conversion (cvr_pct DESC);

-- 3. Daily Conversion Metrics (1 = Sunday/Monday per Spark/ISO mapping)
CREATE TABLE IF NOT EXISTS daily_conversion (
    day_of_week_num INT PRIMARY KEY CHECK (day_of_week_num BETWEEN 1 AND 7),
    hari            TEXT NOT NULL,
    views           BIGINT NOT NULL CHECK (views >= 0),
    purchases       BIGINT NOT NULL CHECK (purchases >= 0),
    cvr_pct         DOUBLE PRECISION NOT NULL CHECK (cvr_pct >= 0.0),
    CONSTRAINT uq_daily_conversion_hari UNIQUE (hari)
);

-- 4. Distributed Compute vs Single-Node Pandas Benchmark Metrics
CREATE TABLE IF NOT EXISTS benchmark_metrics (
    id                          SERIAL PRIMARY KEY,
    skenario                    TEXT NOT NULL,
    jumlah_baris                BIGINT NOT NULL CHECK (jumlah_baris >= 0),
    pyspark_t1_ingest_s         DOUBLE PRECISION CHECK (pyspark_t1_ingest_s IS NULL OR pyspark_t1_ingest_s >= 0.0),
    pyspark_t2_funnel_s         DOUBLE PRECISION CHECK (pyspark_t2_funnel_s IS NULL OR pyspark_t2_funnel_s >= 0.0),
    pyspark_t3_hourly_s         DOUBLE PRECISION CHECK (pyspark_t3_hourly_s IS NULL OR pyspark_t3_hourly_s >= 0.0),
    pyspark_time_s              DOUBLE PRECISION CHECK (pyspark_time_s IS NULL OR pyspark_time_s >= 0.0),
    pyspark_throughput_rows_s   DOUBLE PRECISION CHECK (pyspark_throughput_rows_s IS NULL OR pyspark_throughput_rows_s >= 0.0),
    pyspark_peak_ram_gb         DOUBLE PRECISION CHECK (pyspark_peak_ram_gb IS NULL OR pyspark_peak_ram_gb >= 0.0),
    pandas_status               TEXT,
    pandas_t1_ingest_s          DOUBLE PRECISION NULL CHECK (pandas_t1_ingest_s IS NULL OR pandas_t1_ingest_s >= 0.0),
    pandas_t2_funnel_s          DOUBLE PRECISION NULL CHECK (pandas_t2_funnel_s IS NULL OR pandas_t2_funnel_s >= 0.0),
    pandas_t3_hourly_s          DOUBLE PRECISION NULL CHECK (pandas_t3_hourly_s IS NULL OR pandas_t3_hourly_s >= 0.0),
    pandas_time_s               DOUBLE PRECISION NULL CHECK (pandas_time_s IS NULL OR pandas_time_s >= 0.0),
    pandas_throughput_rows_s    DOUBLE PRECISION NULL CHECK (pandas_throughput_rows_s IS NULL OR pandas_throughput_rows_s >= 0.0),
    pandas_peak_ram_gb          DOUBLE PRECISION NULL CHECK (pandas_peak_ram_gb IS NULL OR pandas_peak_ram_gb >= 0.0),
    speedup_ratio               TEXT
);

CREATE INDEX IF NOT EXISTS idx_benchmark_metrics_skenario
    ON benchmark_metrics (skenario);

CREATE INDEX IF NOT EXISTS idx_benchmark_metrics_rows
    ON benchmark_metrics (jumlah_baris);

-- 5. Stratified Random Sampling Validation Metrics
CREATE TABLE IF NOT EXISTS sampling_validation (
    id                  SERIAL PRIMARY KEY,
    skenario            TEXT NOT NULL,
    ukuran_file_mb      DOUBLE PRECISION CHECK (ukuran_file_mb IS NULL OR ukuran_file_mb >= 0.0),
    jumlah_baris_aktual BIGINT CHECK (jumlah_baris_aktual IS NULL OR jumlah_baris_aktual >= 0),
    view_pct            DOUBLE PRECISION CHECK (view_pct IS NULL OR view_pct BETWEEN 0.0 AND 100.0),
    cart_pct            DOUBLE PRECISION CHECK (cart_pct IS NULL OR cart_pct BETWEEN 0.0 AND 100.0),
    purchase_pct        DOUBLE PRECISION CHECK (purchase_pct IS NULL OR purchase_pct BETWEEN 0.0 AND 100.0),
    awal_bln_pct        DOUBLE PRECISION CHECK (awal_bln_pct IS NULL OR awal_bln_pct BETWEEN 0.0 AND 100.0),
    tengah_bln_pct      DOUBLE PRECISION CHECK (tengah_bln_pct IS NULL OR tengah_bln_pct BETWEEN 0.0 AND 100.0),
    akhir_bln_pct       DOUBLE PRECISION CHECK (akhir_bln_pct IS NULL OR akhir_bln_pct BETWEEN 0.0 AND 100.0),
    rentang_tanggal     TEXT
);

CREATE INDEX IF NOT EXISTS idx_sampling_validation_skenario
    ON sampling_validation (skenario);

-- 6. ML Purchase Propensity Model Evaluation & Feature Importances
CREATE TABLE IF NOT EXISTS ml_evaluation (
    id                  SERIAL PRIMARY KEY,
    model_name          TEXT NOT NULL,
    total_sessions      BIGINT CHECK (total_sessions IS NULL OR total_sessions >= 0),
    roc_auc             DOUBLE PRECISION CHECK (roc_auc IS NULL OR roc_auc BETWEEN 0.0 AND 1.0),
    accuracy            DOUBLE PRECISION CHECK (accuracy IS NULL OR accuracy BETWEEN 0.0 AND 1.0),
    precision_weighted  DOUBLE PRECISION CHECK (precision_weighted IS NULL OR precision_weighted BETWEEN 0.0 AND 1.0),
    recall_weighted     DOUBLE PRECISION CHECK (recall_weighted IS NULL OR recall_weighted BETWEEN 0.0 AND 1.0),
    f1_score            DOUBLE PRECISION CHECK (f1_score IS NULL OR f1_score BETWEEN 0.0 AND 1.0),
    feature_name        TEXT NOT NULL,
    importance_score    DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ml_evaluation_model_feature
    ON ml_evaluation (model_name, feature_name);

CREATE INDEX IF NOT EXISTS idx_ml_evaluation_importance
    ON ml_evaluation (importance_score DESC);
