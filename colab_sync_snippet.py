"""Copy-paste-ready Google Colab synchronization cells for the REES46 pipeline.

Bridges upstream PySpark notebooks with the PostgreSQL / Supabase serving layer:
- Shared Helpers: Securely resolves ``DATABASE_URL`` from Google Colab Secrets
  or environment variables, normalizes/casts DataFrames, and executes atomic
  ``TRUNCATE ... RESTART IDENTITY CASCADE`` + ``df.to_sql(..., method="multi")``.
- Block A (Compute & Benchmark Notebook): Maps ``df_funnel_final``,
  ``df_hourly_pd``, ``df_daily_pd``, ``df_bench``, and ``df_dist_val`` to
  ``funnel_summary``, ``hourly_conversion``, ``daily_conversion``,
  ``benchmark_metrics``, and ``sampling_validation``.
- Block B (ML Classification Notebook): Maps Random Forest evaluation metrics
  and feature importances to ``ml_evaluation``.
"""

from __future__ import annotations

import importlib
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
from typing import Mapping, Sequence

import pandas as pd
from sqlalchemy import create_engine, text


def ensure_psycopg2_installed() -> None:
    """Install psycopg2-binary automatically when running inside Google Colab."""
    if importlib.util.find_spec("psycopg2") is None:
        subprocess.check_call(
            [sys.executable, "-m", "pip", "install", "-q", "psycopg2-binary"]
        )
        importlib.invalidate_caches()


# =============================================================================
# %% [SHARED HELPERS] CREDENTIAL RESOLUTION, CASTING & ATOMIC POSTGRESQL WRITE
# Copy this helper cell into each Colab notebook before running Block A or B.
# =============================================================================


def normalize_colab_db_uri(raw_url: str) -> str:
    """Normalize PostgreSQL scheme so SQLAlchemy always uses installed psycopg2."""
    cleaned = raw_url.strip()
    if cleaned.startswith("postgres://"):
        cleaned = cleaned.replace("postgres://", "postgresql+psycopg2://", 1)
    elif cleaned.startswith("postgresql+psycopg://"):
        cleaned = cleaned.replace("postgresql+psycopg://", "postgresql+psycopg2://", 1)
    elif cleaned.startswith("postgresql://"):
        cleaned = cleaned.replace("postgresql://", "postgresql+psycopg2://", 1)
    return cleaned


def resolve_colab_database_url() -> str:
    """Resolve DATABASE_URL from Colab Secrets with environment variable fallback."""
    raw_url: str | None = None
    try:
        from google.colab import userdata  # type: ignore[import-not-found]

        raw_url = userdata.get("DATABASE_URL")
    except Exception:
        raw_url = None

    if not raw_url:
        raw_url = os.getenv("DATABASE_URL")

    if not raw_url:
        raise RuntimeError(
            "DATABASE_URL tidak ditemukan di Colab Secrets maupun environment variables."
        )

    return normalize_colab_db_uri(raw_url)


def prepare_table_dataframe(
    df: pd.DataFrame,
    rename_map: Mapping[str, str],
    dtype_map: Mapping[str, str],
) -> pd.DataFrame:
    """Rename columns and cast dtypes strictly according to schema.sql."""
    prepared = df.rename(columns=dict(rename_map)).copy()
    ordered_cols = list(dtype_map.keys())
    missing = [col for col in ordered_cols if col not in prepared.columns]
    if missing:
        raise ValueError(f"Kolom wajib tidak ditemukan setelah rename: {missing}")

    prepared = prepared[ordered_cols]
    for col_name, target_dtype in dtype_map.items():
        if target_dtype == "string":
            prepared[col_name] = prepared[col_name].astype(object).where(
                prepared[col_name].notna(), None
            )
            prepared[col_name] = prepared[col_name].map(
                lambda v: str(v).strip() if v is not None else None
            )
        elif target_dtype in ("int32", "int64"):
            numeric_series = pd.to_numeric(prepared[col_name], errors="raise")
            if numeric_series.isna().any():
                prepared[col_name] = (
                    numeric_series.round()
                    .astype("Int64")
                    .astype(object)
                    .where(numeric_series.notna(), None)
                )
            else:
                prepared[col_name] = numeric_series.astype(target_dtype)
        elif target_dtype == "float64":
            prepared[col_name] = pd.to_numeric(prepared[col_name], errors="coerce").astype(
                "float64"
            )
        else:
            raise ValueError(f"Tipe target tidak didukung: {target_dtype}")

    return prepared


def atomic_sync_tables(
    normalized_frames: Mapping[str, pd.DataFrame],
    database_url: str | None = None,
) -> dict[str, int]:
    """Atomically truncate and reload prepared DataFrames in one transaction."""
    ensure_psycopg2_installed()
    db_uri = (
        normalize_colab_db_uri(database_url)
        if database_url
        else resolve_colab_database_url()
    )
    engine = create_engine(db_uri, pool_pre_ping=True)
    table_list = ", ".join(normalized_frames.keys())
    row_counts: dict[str, int] = {}

    try:
        with engine.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE {table_list} RESTART IDENTITY CASCADE"))
            for table_name, clean_df in normalized_frames.items():
                clean_df.to_sql(
                    table_name,
                    con=conn,
                    if_exists="append",
                    index=False,
                    method="multi",
                    chunksize=500,
                )
                row_counts[table_name] = len(clean_df)
                print(f"[SYNC] '{table_name}': {len(clean_df)} baris berhasil dimuat.")
    finally:
        engine.dispose()

    return row_counts


# =============================================================================
# %% [BLOCK A] COMPUTE & BENCHMARK NOTEBOOK -> POSTGRESQL SERVING LAYER
# Copy this cell into Colab Notebook 1 (bighata.ipynb) after Cell 5 finishes.
# =============================================================================

BLOCK_A_RENAME_MAPS: dict[str, dict[str, str]] = {
    "funnel_summary": {
        "Tahap Funnel": "tahap_funnel",
        "Jumlah Sesi Unik": "jumlah_sesi_unik",
        "Retensi Kumulatif dari View (%)": "retensi_kumulatif_persen",
        "Konversi Tahap Sebelumnya (%)": "konversi_tahap_sebelumnya_persen",
        "Stage-to-Stage Drop-Off Rate (%)": "dropoff_rate_persen",
    },
    "hourly_conversion": {
        "local_hour": "local_hour",
        "views": "views",
        "purchases": "purchases",
        "cvr_pct": "cvr_pct",
    },
    "daily_conversion": {
        "day_of_week_num": "day_of_week_num",
        "Hari": "hari",
        "hari": "hari",
        "views": "views",
        "purchases": "purchases",
        "cvr_pct": "cvr_pct",
    },
    "benchmark_metrics": {
        "Skenario": "skenario",
        "Jumlah Baris": "jumlah_baris",
        "PySpark T1 Ingest (s)": "pyspark_t1_ingest_s",
        "PySpark T2 Funnel (s)": "pyspark_t2_funnel_s",
        "PySpark T3 Hourly (s)": "pyspark_t3_hourly_s",
        "PySpark Time (s)": "pyspark_time_s",
        "PySpark Throughput (rows/s)": "pyspark_throughput_rows_s",
        "PySpark Peak RAM (GB)": "pyspark_peak_ram_gb",
        "Pandas Status": "pandas_status",
        "Pandas T1 Ingest (s)": "pandas_t1_ingest_s",
        "Pandas T2 Funnel (s)": "pandas_t2_funnel_s",
        "Pandas T3 Hourly (s)": "pandas_t3_hourly_s",
        "Pandas Time (s)": "pandas_time_s",
        "Pandas Throughput (rows/s)": "pandas_throughput_rows_s",
        "Pandas Peak RAM (GB)": "pandas_peak_ram_gb",
        "Speedup (PySpark vs Pandas)": "speedup_ratio",
    },
    "sampling_validation": {
        "Skenario": "skenario",
        "Ukuran File (MB)": "ukuran_file_mb",
        "Jumlah Baris Aktual": "jumlah_baris_aktual",
        "View (%)": "view_pct",
        "Cart (%)": "cart_pct",
        "Purchase (%)": "purchase_pct",
        "Awal Bln (%)": "awal_bln_pct",
        "Tengah Bln (%)": "tengah_bln_pct",
        "Akhir Bln (%)": "akhir_bln_pct",
        "Rentang Tanggal": "rentang_tanggal",
    },
}

BLOCK_A_SCHEMA_TYPES: dict[str, dict[str, str]] = {
    "funnel_summary": {
        "tahap_funnel": "string",
        "jumlah_sesi_unik": "int64",
        "retensi_kumulatif_persen": "float64",
        "konversi_tahap_sebelumnya_persen": "float64",
        "dropoff_rate_persen": "float64",
    },
    "hourly_conversion": {
        "local_hour": "int32",
        "views": "int64",
        "purchases": "int64",
        "cvr_pct": "float64",
    },
    "daily_conversion": {
        "day_of_week_num": "int32",
        "hari": "string",
        "views": "int64",
        "purchases": "int64",
        "cvr_pct": "float64",
    },
    "benchmark_metrics": {
        "skenario": "string",
        "jumlah_baris": "int64",
        "pyspark_t1_ingest_s": "float64",
        "pyspark_t2_funnel_s": "float64",
        "pyspark_t3_hourly_s": "float64",
        "pyspark_time_s": "float64",
        "pyspark_throughput_rows_s": "float64",
        "pyspark_peak_ram_gb": "float64",
        "pandas_status": "string",
        "pandas_t1_ingest_s": "float64",
        "pandas_t2_funnel_s": "float64",
        "pandas_t3_hourly_s": "float64",
        "pandas_time_s": "float64",
        "pandas_throughput_rows_s": "float64",
        "pandas_peak_ram_gb": "float64",
        "speedup_ratio": "string",
    },
    "sampling_validation": {
        "skenario": "string",
        "ukuran_file_mb": "float64",
        "jumlah_baris_aktual": "int64",
        "view_pct": "float64",
        "cart_pct": "float64",
        "purchase_pct": "float64",
        "awal_bln_pct": "float64",
        "tengah_bln_pct": "float64",
        "akhir_bln_pct": "float64",
        "rentang_tanggal": "string",
    },
}


def sync_compute_and_benchmark(
    df_funnel_final: pd.DataFrame,
    df_hourly_pd: pd.DataFrame,
    df_daily_pd: pd.DataFrame,
    df_bench: pd.DataFrame,
    df_dist_val: pd.DataFrame,
    database_url: str | None = None,
) -> dict[str, int]:
    """Atomically synchronize all 5 Block A summary DataFrames into PostgreSQL."""
    source_frames: dict[str, pd.DataFrame] = {
        "funnel_summary": df_funnel_final,
        "hourly_conversion": df_hourly_pd,
        "daily_conversion": df_daily_pd,
        "benchmark_metrics": df_bench,
        "sampling_validation": df_dist_val,
    }
    normalized_frames = {
        table_name: prepare_table_dataframe(
            df,
            BLOCK_A_RENAME_MAPS[table_name],
            BLOCK_A_SCHEMA_TYPES[table_name],
        )
        for table_name, df in source_frames.items()
    }
    return atomic_sync_tables(normalized_frames, database_url=database_url)


COLAB_OUTPUT_CSV_FILES: dict[str, str] = {
    "funnel_summary": "tabel_conversion_funnel_dropoff.csv",
    "hourly_conversion": "tabel_temporal_per_jam_lokal.csv",
    "daily_conversion": "tabel_temporal_per_hari_lokal.csv",
    "benchmark_metrics": "tabel_benchmark_pyspark_vs_pandas.csv",
    "sampling_validation": "tabel_validasi_distribusi_sampel.csv",
}


def sync_from_colab_output_dir(
    output_dir: str | Path = "/content/hasil_artikel_jurnal",
    database_url: str | None = None,
) -> dict[str, int]:
    """Read bighata.ipynb exported CSVs from output_dir and push atomically."""
    base_dir = Path(output_dir)
    loaded = {
        table_name: pd.read_csv(base_dir / filename)
        for table_name, filename in COLAB_OUTPUT_CSV_FILES.items()
    }
    return sync_compute_and_benchmark(
        loaded["funnel_summary"],
        loaded["hourly_conversion"],
        loaded["daily_conversion"],
        loaded["benchmark_metrics"],
        loaded["sampling_validation"],
        database_url=database_url,
    )


# =============================================================================
# %% [BLOCK B] ML CLASSIFICATION NOTEBOOK -> POSTGRESQL (`ml_evaluation`)
# Copy this cell into the Random Forest PySpark ML notebook after evaluation.
# =============================================================================

BLOCK_B_RENAME_MAP: dict[str, str] = {
    "Model Name": "model_name",
    "model_name": "model_name",
    "Total Sessions": "total_sessions",
    "total_sessions": "total_sessions",
    "ROC-AUC": "roc_auc",
    "roc_auc": "roc_auc",
    "Accuracy": "accuracy",
    "accuracy": "accuracy",
    "Precision (Weighted)": "precision_weighted",
    "precision_weighted": "precision_weighted",
    "Recall (Weighted)": "recall_weighted",
    "recall_weighted": "recall_weighted",
    "F1-Score": "f1_score",
    "f1_score": "f1_score",
    "Feature Name": "feature_name",
    "feature_name": "feature_name",
    "Importance Score": "importance_score",
    "importance_score": "importance_score",
}

BLOCK_B_SCHEMA_TYPES: dict[str, str] = {
    "model_name": "string",
    "total_sessions": "int64",
    "roc_auc": "float64",
    "accuracy": "float64",
    "precision_weighted": "float64",
    "recall_weighted": "float64",
    "f1_score": "float64",
    "feature_name": "string",
    "importance_score": "float64",
}


def build_ml_evaluation_dataframe(
    model_name: str,
    total_sessions: int,
    roc_auc: float,
    accuracy: float,
    precision_weighted: float,
    recall_weighted: float,
    f1_score: float,
    feature_names: Sequence[str],
    feature_importances: Sequence[float],
) -> pd.DataFrame:
    """Construct a schema-aligned DataFrame from Spark ML Random Forest outputs."""
    if len(feature_names) != len(feature_importances):
        raise ValueError("Panjang feature_names dan feature_importances harus sama.")
    if not feature_names:
        raise ValueError("Minimal satu fitur harus tersedia untuk ml_evaluation.")

    raw_df = pd.DataFrame(
        [
            {
                "Model Name": model_name,
                "Total Sessions": total_sessions,
                "ROC-AUC": roc_auc,
                "Accuracy": accuracy,
                "Precision (Weighted)": precision_weighted,
                "Recall (Weighted)": recall_weighted,
                "F1-Score": f1_score,
                "Feature Name": feat_name,
                "Importance Score": float(score),
            }
            for feat_name, score in zip(feature_names, feature_importances)
        ]
    )
    return prepare_table_dataframe(raw_df, BLOCK_B_RENAME_MAP, BLOCK_B_SCHEMA_TYPES)


def sync_ml_evaluation(
    df_ml_eval: pd.DataFrame,
    database_url: str | None = None,
) -> int:
    """Atomically truncate and reload Random Forest metrics into `ml_evaluation`."""
    clean_df = prepare_table_dataframe(
        df_ml_eval,
        BLOCK_B_RENAME_MAP,
        BLOCK_B_SCHEMA_TYPES,
    )
    counts = atomic_sync_tables({"ml_evaluation": clean_df}, database_url=database_url)
    return counts["ml_evaluation"]


# =============================================================================
# %% [COLAB AUTO-EXECUTION GUARD]
# =============================================================================
if __name__ == "__main__":
    _globals = globals()
    _block_a_vars = (
        "df_funnel_final",
        "df_hourly_pd",
        "df_daily_pd",
        "df_bench",
        "df_dist_val",
    )
    if all(var_name in _globals for var_name in _block_a_vars):
        sync_compute_and_benchmark(
            _globals["df_funnel_final"],
            _globals["df_hourly_pd"],
            _globals["df_daily_pd"],
            _globals["df_bench"],
            _globals["df_dist_val"],
        )
    elif "df_ml_eval" in _globals:
        sync_ml_evaluation(_globals["df_ml_eval"])
    elif Path("/content/hasil_artikel_jurnal/tabel_conversion_funnel_dropoff.csv").exists():
        sync_from_colab_output_dir("/content/hasil_artikel_jurnal")
    else:
        print(
            "colab_sync_snippet.py siap digunakan. Impor `sync_compute_and_benchmark` "
            "atau `sync_ml_evaluation`, atau jalankan di namespace Colab yang berisi "
            "DataFrame hasil agregasi PySpark."
        )
