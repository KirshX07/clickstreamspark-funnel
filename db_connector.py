"""Database abstraction and resilience layer for the REES46 serving tier.

Provides pooled SQLAlchemy 2.x PostgreSQL connectivity with dynamic credential
resolution (environment/.env and Streamlit Secrets), TTL-cached analytical
queries, and deterministic in-memory fallback DataFrames matching ``schema.sql``.
"""

from __future__ import annotations

from dataclasses import dataclass
import logging
import os
from typing import Any

from dotenv import load_dotenv
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
import streamlit as st

from push_to_db import FALLBACK_GENERATORS, TABLE_SPEC_BY_NAME, TABLE_SPECS


logger = logging.getLogger("clickstream.db_connector")

TABLE_SELECT_SQL: dict[str, str] = {
    "funnel_summary": (
        "SELECT id, tahap_funnel, jumlah_sesi_unik, retensi_kumulatif_persen, "
        "konversi_tahap_sebelumnya_persen, dropoff_rate_persen "
        "FROM funnel_summary ORDER BY id ASC"
    ),
    "hourly_conversion": (
        "SELECT local_hour, views, purchases, cvr_pct "
        "FROM hourly_conversion ORDER BY local_hour ASC"
    ),
    "daily_conversion": (
        "SELECT day_of_week_num, hari, views, purchases, cvr_pct "
        "FROM daily_conversion ORDER BY day_of_week_num ASC"
    ),
    "benchmark_metrics": (
        "SELECT id, skenario, jumlah_baris, pyspark_t1_ingest_s, pyspark_t2_funnel_s, "
        "pyspark_t3_hourly_s, pyspark_time_s, pyspark_throughput_rows_s, "
        "pyspark_peak_ram_gb, pandas_status, pandas_t1_ingest_s, pandas_t2_funnel_s, "
        "pandas_t3_hourly_s, pandas_time_s, pandas_throughput_rows_s, "
        "pandas_peak_ram_gb, speedup_ratio "
        "FROM benchmark_metrics ORDER BY jumlah_baris ASC, id ASC"
    ),
    "sampling_validation": (
        "SELECT id, skenario, ukuran_file_mb, jumlah_baris_aktual, view_pct, "
        "cart_pct, purchase_pct, awal_bln_pct, tengah_bln_pct, akhir_bln_pct, "
        "rentang_tanggal "
        "FROM sampling_validation ORDER BY jumlah_baris_aktual ASC, id ASC"
    ),
    "ml_evaluation": (
        "SELECT id, model_name, total_sessions, roc_auc, accuracy, "
        "precision_weighted, recall_weighted, f1_score, feature_name, importance_score "
        "FROM ml_evaluation ORDER BY importance_score DESC, id ASC"
    ),
}


@dataclass(frozen=True)
class ConnectionStatus:
    """Represents the live health and active source mode of the serving layer."""

    is_connected: bool
    source_mode: str
    detail: str


def normalize_database_uri(raw_uri: str) -> str:
    """Normalize legacy ``postgres://`` schemes to ``postgresql://`` for SQLAlchemy 2.x."""
    cleaned = raw_uri.strip()
    if cleaned.startswith("postgres://"):
        return cleaned.replace("postgres://", "postgresql://", 1)
    return cleaned


def _is_placeholder_uri(uri: str) -> bool:
    """Detect template placeholder tokens copied from .env.example or Supabase."""
    placeholders = (
        "[PROJECT-REF]",
        "[PASSWORD]",
        "[YOUR-PASSWORD]",
        "[YOUR-DATABASE-PASSWORD]",
    )
    return any(token in uri for token in placeholders)


def resolve_database_url() -> str | None:
    """Resolve DATABASE_URL from environment (.env) or Streamlit Cloud st.secrets."""
    load_dotenv(override=True)
    raw_uri = os.getenv("DATABASE_URL")

    if not raw_uri:
        try:
            secret_val = st.secrets.get("DATABASE_URL")
            raw_uri = str(secret_val) if secret_val else None
        except Exception:
            raw_uri = None

    if not raw_uri or _is_placeholder_uri(raw_uri):
        return None

    return normalize_database_uri(raw_uri)


@st.cache_resource(show_spinner=False)
def get_db_engine(database_url: str) -> Engine:
    """Create and cache a pooled SQLAlchemy Engine for PostgreSQL queries."""
    return create_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )


def get_fallback_dataframe(table_name: str) -> pd.DataFrame:
    """Return a deterministic in-memory seed DataFrame matching schema.sql."""
    if table_name not in FALLBACK_GENERATORS:
        raise KeyError(f"Unknown serving table '{table_name}'.")
    df = FALLBACK_GENERATORS[table_name]().copy()
    expected_cols = [col.name for col in TABLE_SPEC_BY_NAME[table_name].columns]
    return df[expected_cols]


@st.cache_data(ttl=300, show_spinner=False)
def _query_postgres_table(database_url: str, table_name: str) -> pd.DataFrame:
    """Execute a TTL-cached SELECT query against PostgreSQL for one table."""
    if table_name not in TABLE_SELECT_SQL:
        raise KeyError(f"No SQL contract registered for table '{table_name}'.")

    engine = get_db_engine(database_url)
    with engine.connect() as conn:
        df = pd.read_sql_query(text(TABLE_SELECT_SQL[table_name]), conn)

    if df.empty:
        raise ValueError(f"PostgreSQL table '{table_name}' returned 0 rows.")
    return df


def format_friendly_db_error(exc: Exception) -> str:
    """Translate raw psycopg2/SQLAlchemy exceptions into concise Indonesian guidance."""
    msg = str(exc).lower()
    if "tenant/user" in msg or "enotfound" in msg:
        return (
            "Proyek Supabase sedang paused atau tenant tidak ditemukan. "
            "Buka Supabase → klik Restore project, lalu tekan Retry PostgreSQL."
        )
    if "password authentication failed" in msg:
        return "Autentikasi PostgreSQL gagal — periksa kembali DATABASE_URL pada .env / Secrets."
    if "could not translate host name" in msg or "name or service not known" in msg or "timeout" in msg:
        return "Server database tidak terjangkau (cek koneksi/DNS); menggunakan data fallback lokal."
    if "relation" in msg and "does not exist" in msg:
        return "Tabel database belum dibuat — jalankan schema.sql atau Quick Seed di CSV / DB Sync."
    if "returned 0 rows" in msg:
        return "Tabel database masih kosong — muat data via Colab sync atau Quick Seed."
    return "Koneksi PostgreSQL sedang tidak tersedia; menampilkan data fallback lokal."


def fetch_table(
    table_name: str,
    force_fallback: bool = False,
) -> tuple[pd.DataFrame, ConnectionStatus]:
    """Fetch a single serving table from PostgreSQL with graceful fallback."""
    if force_fallback:
        return (
            get_fallback_dataframe(table_name),
            ConnectionStatus(
                is_connected=False,
                source_mode="Local Fallback Mode",
                detail="Mode simulasi lokal diaktifkan secara manual.",
            ),
        )

    database_url = resolve_database_url()
    if not database_url:
        return (
            get_fallback_dataframe(table_name),
            ConnectionStatus(
                is_connected=False,
                source_mode="Local Fallback Mode",
                detail="DATABASE_URL belum dikonfigurasi; menggunakan seed deterministik.",
            ),
        )

    try:
        df = _query_postgres_table(database_url, table_name)
        return (
            df,
            ConnectionStatus(
                is_connected=True,
                source_mode="Connected (PostgreSQL)",
                detail="Terhubung ke Serving Layer PostgreSQL / Supabase.",
            ),
        )
    except Exception as exc:
        logger.warning(
            "PostgreSQL query failed for '%s' (%s); degrading to in-memory seed.",
            table_name,
            exc,
        )
        return (
            get_fallback_dataframe(table_name),
            ConnectionStatus(
                is_connected=False,
                source_mode="Local Fallback Mode",
                detail=format_friendly_db_error(exc),
            ),
        )


def load_all_serving_tables(
    force_fallback: bool = False,
) -> tuple[dict[str, pd.DataFrame], ConnectionStatus]:
    """Load all 6 analytical summary tables consistently with unified health status."""
    tables: dict[str, pd.DataFrame] = {}

    if force_fallback:
        for spec in TABLE_SPECS:
            tables[spec.table_name] = get_fallback_dataframe(spec.table_name)
        return (
            tables,
            ConnectionStatus(
                is_connected=False,
                source_mode="Local Fallback Mode",
                detail="Mode fallback lokal aktif untuk seluruh tabel ringkasan.",
            ),
        )

    database_url = resolve_database_url()
    if not database_url:
        for spec in TABLE_SPECS:
            tables[spec.table_name] = get_fallback_dataframe(spec.table_name)
        return (
            tables,
            ConnectionStatus(
                is_connected=False,
                source_mode="Local Fallback Mode",
                detail="DATABASE_URL belum disetel atau masih placeholder (.env).",
            ),
        )

    try:
        for spec in TABLE_SPECS:
            tables[spec.table_name] = _query_postgres_table(database_url, spec.table_name)
        return (
            tables,
            ConnectionStatus(
                is_connected=True,
                source_mode="Connected (PostgreSQL)",
                detail="Seluruh 6 tabel analitik dimuat dari PostgreSQL (TTL 300s).",
            ),
        )
    except Exception as exc:
        logger.warning("Serving layer unavailable (%s); loading fallback seeds.", exc)
        for spec in TABLE_SPECS:
            tables[spec.table_name] = get_fallback_dataframe(spec.table_name)
        return (
            tables,
            ConnectionStatus(
                is_connected=False,
                source_mode="Local Fallback Mode",
                detail=format_friendly_db_error(exc),
            ),
        )


def clear_query_cache() -> None:
    """Invalidate Streamlit data cache so the next read queries PostgreSQL fresh."""
    st.cache_data.clear()
