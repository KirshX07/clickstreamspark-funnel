"""Atomic ETL loader for pushing PySpark-aggregated REES46 summaries to PostgreSQL.

Implements the Serving Layer ingestion stage of the Reduce-then-Render pipeline:
- Normalizes column names to lowercase_snake_case.
- Validates schema contracts, data types, nullability, and domain bounds.
- Generates deterministic synthetic fallback datasets when local CSV exports
  are unavailable or when ``--seed-fallback`` is explicitly requested.
- Executes an atomic, idempotent refresh (TRUNCATE ... RESTART IDENTITY CASCADE
  followed by bulk INSERT) inside a single SQLAlchemy transaction.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import logging
import math
import os
from pathlib import Path
import re
import sys
from typing import Any, Callable

import numpy as np
import pandas as pd

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - handled cleanly if running offline dry-run
    load_dotenv = None  # type: ignore[assignment]

try:
    from sqlalchemy import (
        BigInteger,
        Column,
        Double,
        Integer,
        MetaData,
        Table,
        Text,
        create_engine,
        text,
    )
    from sqlalchemy.engine import Engine
except ImportError:  # pragma: no cover - handled cleanly if running offline dry-run
    create_engine = None  # type: ignore[assignment]
    text = None  # type: ignore[assignment]
    Engine = Any  # type: ignore[misc, assignment]


logger = logging.getLogger("clickstream.push_to_db")

DEFAULT_DATA_DIR = Path(__file__).resolve().parent / "data"
DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


@dataclass(frozen=True)
class ColumnSpec:
    """Column contract specification for normalization and validation."""

    name: str
    dtype: str  # "str", "int", "float"
    nullable: bool = False
    min_value: float | None = None
    max_value: float | None = None


@dataclass(frozen=True)
class TableSpec:
    """Table contract specification mapping CSV files to PostgreSQL tables."""

    table_name: str
    csv_filenames: tuple[str, ...]
    columns: tuple[ColumnSpec, ...]
    column_aliases: dict[str, str] | None = None


TABLE_SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        table_name="funnel_summary",
        csv_filenames=("funnel_summary.csv", "tabel_conversion_funnel_dropoff.csv"),
        columns=(
            ColumnSpec("tahap_funnel", "str", nullable=False),
            ColumnSpec("jumlah_sesi_unik", "int", nullable=False, min_value=0),
            ColumnSpec(
                "retensi_kumulatif_persen",
                "float",
                nullable=False,
                min_value=0.0,
                max_value=100.0,
            ),
            ColumnSpec(
                "konversi_tahap_sebelumnya_persen",
                "float",
                nullable=False,
                min_value=0.0,
                max_value=100.0,
            ),
            ColumnSpec(
                "dropoff_rate_persen",
                "float",
                nullable=False,
                min_value=0.0,
                max_value=100.0,
            ),
        ),
        column_aliases={
            "retensi_kumulatif_dari_view": "retensi_kumulatif_persen",
            "retensi_kumulatif_dari_view_pct": "retensi_kumulatif_persen",
            "konversi_tahap_sebelumnya": "konversi_tahap_sebelumnya_persen",
            "konversi_tahap_sebelumnya_pct": "konversi_tahap_sebelumnya_persen",
            "stage_to_stage_drop_off_rate": "dropoff_rate_persen",
            "stage_to_stage_drop_off_rate_pct": "dropoff_rate_persen",
        },
    ),
    TableSpec(
        table_name="hourly_conversion",
        csv_filenames=("hourly_conversion.csv", "tabel_temporal_per_jam_lokal.csv"),
        columns=(
            ColumnSpec("local_hour", "int", nullable=False, min_value=0, max_value=23),
            ColumnSpec("views", "int", nullable=False, min_value=0),
            ColumnSpec("purchases", "int", nullable=False, min_value=0),
            ColumnSpec("cvr_pct", "float", nullable=False, min_value=0.0),
        ),
    ),
    TableSpec(
        table_name="daily_conversion",
        csv_filenames=("daily_conversion.csv", "tabel_temporal_per_hari_lokal.csv"),
        columns=(
            ColumnSpec("day_of_week_num", "int", nullable=False, min_value=1, max_value=7),
            ColumnSpec("hari", "str", nullable=False),
            ColumnSpec("views", "int", nullable=False, min_value=0),
            ColumnSpec("purchases", "int", nullable=False, min_value=0),
            ColumnSpec("cvr_pct", "float", nullable=False, min_value=0.0),
        ),
    ),
    TableSpec(
        table_name="benchmark_metrics",
        csv_filenames=("benchmark_metrics.csv", "tabel_benchmark_pyspark_vs_pandas.csv"),
        columns=(
            ColumnSpec("skenario", "str", nullable=False),
            ColumnSpec("jumlah_baris", "int", nullable=False, min_value=0),
            ColumnSpec("pyspark_t1_ingest_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pyspark_t2_funnel_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pyspark_t3_hourly_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pyspark_time_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pyspark_throughput_rows_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pyspark_peak_ram_gb", "float", nullable=True, min_value=0.0),
            ColumnSpec("pandas_status", "str", nullable=True),
            ColumnSpec("pandas_t1_ingest_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pandas_t2_funnel_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pandas_t3_hourly_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pandas_time_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pandas_throughput_rows_s", "float", nullable=True, min_value=0.0),
            ColumnSpec("pandas_peak_ram_gb", "float", nullable=True, min_value=0.0),
            ColumnSpec("speedup_ratio", "str", nullable=True),
        ),
        column_aliases={
            "speedup_pyspark_vs_pandas": "speedup_ratio",
        },
    ),
    TableSpec(
        table_name="sampling_validation",
        csv_filenames=("sampling_validation.csv", "tabel_validasi_distribusi_sampel.csv"),
        columns=(
            ColumnSpec("skenario", "str", nullable=False),
            ColumnSpec("ukuran_file_mb", "float", nullable=True, min_value=0.0),
            ColumnSpec("jumlah_baris_aktual", "int", nullable=True, min_value=0),
            ColumnSpec("view_pct", "float", nullable=True, min_value=0.0, max_value=100.0),
            ColumnSpec("cart_pct", "float", nullable=True, min_value=0.0, max_value=100.0),
            ColumnSpec("purchase_pct", "float", nullable=True, min_value=0.0, max_value=100.0),
            ColumnSpec("awal_bln_pct", "float", nullable=True, min_value=0.0, max_value=100.0),
            ColumnSpec("tengah_bln_pct", "float", nullable=True, min_value=0.0, max_value=100.0),
            ColumnSpec("akhir_bln_pct", "float", nullable=True, min_value=0.0, max_value=100.0),
            ColumnSpec("rentang_tanggal", "str", nullable=True),
        ),
        column_aliases={
            "view": "view_pct",
            "cart": "cart_pct",
            "purchase": "purchase_pct",
            "awal_bln": "awal_bln_pct",
            "tengah_bln": "tengah_bln_pct",
            "akhir_bln": "akhir_bln_pct",
        },
    ),
    TableSpec(
        table_name="ml_evaluation",
        csv_filenames=("ml_evaluation.csv",),
        columns=(
            ColumnSpec("model_name", "str", nullable=False),
            ColumnSpec("total_sessions", "int", nullable=True, min_value=0),
            ColumnSpec("roc_auc", "float", nullable=True, min_value=0.0, max_value=1.0),
            ColumnSpec("accuracy", "float", nullable=True, min_value=0.0, max_value=1.0),
            ColumnSpec(
                "precision_weighted", "float", nullable=True, min_value=0.0, max_value=1.0
            ),
            ColumnSpec(
                "recall_weighted", "float", nullable=True, min_value=0.0, max_value=1.0
            ),
            ColumnSpec("f1_score", "float", nullable=True, min_value=0.0, max_value=1.0),
            ColumnSpec("feature_name", "str", nullable=False),
            ColumnSpec("importance_score", "float", nullable=False),
        ),
    ),
)

TABLE_SPEC_BY_NAME: dict[str, TableSpec] = {spec.table_name: spec for spec in TABLE_SPECS}


def configure_logging(level: str = "INFO") -> None:
    """Configure structured console logging for the ingestion pipeline."""
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )


def normalize_column_name(raw_name: Any) -> str:
    """Normalize an arbitrary column header into lowercase_snake_case."""
    text_name = str(raw_name).strip()
    text_name = re.sub(r"\bPySpark\b", "pyspark", text_name)
    text_name = text_name.replace("(%)", "_pct")
    text_name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text_name)
    text_name = re.sub(r"[^a-zA-Z0-9]+", "_", text_name)
    text_name = re.sub(r"_+", "_", text_name).strip("_").lower()
    return text_name


def normalize_dataframe_columns(
    df: pd.DataFrame,
    table_name: str,
    aliases: dict[str, str] | None = None,
) -> pd.DataFrame:
    """Normalize DataFrame column names to lowercase_snake_case and apply aliases."""
    normalized_cols = []
    for col in df.columns:
        norm = normalize_column_name(col)
        if aliases and norm in aliases:
            norm = aliases[norm]
        normalized_cols.append(norm)

    seen: dict[str, str] = {}
    for orig, norm in zip(df.columns, normalized_cols):
        if not norm:
            raise ValueError(
                f"[{table_name}] Column '{orig}' normalized to an empty identifier."
            )
        if norm in seen:
            raise ValueError(
                f"[{table_name}] Column collision after normalization: "
                f"'{seen[norm]}' and '{orig}' both map to '{norm}'."
            )
        seen[norm] = str(orig)

    renamed = df.copy()
    renamed.columns = normalized_cols
    return renamed


def _coerce_value(value: Any, col_spec: ColumnSpec, table_name: str, row_idx: int) -> Any:
    """Coerce and validate a single cell value according to its ColumnSpec."""
    if value is None or pd.isna(value):
        if not col_spec.nullable:
            raise ValueError(
                f"[{table_name}] Row {row_idx}: non-nullable column '{col_spec.name}' is NULL."
            )
        return None

    if col_spec.dtype == "str":
        text_val = str(value).strip()
        if not text_val:
            if not col_spec.nullable:
                raise ValueError(
                    f"[{table_name}] Row {row_idx}: non-nullable string column "
                    f"'{col_spec.name}' is empty."
                )
            return None
        return text_val

    if col_spec.dtype == "int":
        try:
            numeric_val = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"[{table_name}] Row {row_idx}: column '{col_spec.name}' expected integer, "
                f"got {value!r}."
            ) from exc
        if math.isnan(numeric_val) or math.isinf(numeric_val):
            raise ValueError(
                f"[{table_name}] Row {row_idx}: column '{col_spec.name}' has non-finite value."
            )
        if not numeric_val.is_integer():
            raise ValueError(
                f"[{table_name}] Row {row_idx}: column '{col_spec.name}' expected whole integer, "
                f"got {value!r}."
            )
        int_val = int(numeric_val)
        _validate_bounds(int_val, col_spec, table_name, row_idx)
        return int_val

    if col_spec.dtype == "float":
        try:
            float_val = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"[{table_name}] Row {row_idx}: column '{col_spec.name}' expected float, "
                f"got {value!r}."
            ) from exc
        if math.isnan(float_val) or math.isinf(float_val):
            raise ValueError(
                f"[{table_name}] Row {row_idx}: column '{col_spec.name}' has non-finite value."
            )
        _validate_bounds(float_val, col_spec, table_name, row_idx)
        return float_val

    raise ValueError(f"[{table_name}] Unsupported dtype '{col_spec.dtype}' in ColumnSpec.")


def _validate_bounds(
    numeric_val: int | float,
    col_spec: ColumnSpec,
    table_name: str,
    row_idx: int,
) -> None:
    """Enforce min/max numeric constraints matching PostgreSQL CHECK clauses."""
    if col_spec.min_value is not None and numeric_val < col_spec.min_value:
        raise ValueError(
            f"[{table_name}] Row {row_idx}: column '{col_spec.name}' value {numeric_val} "
            f"is below minimum {col_spec.min_value}."
        )
    if col_spec.max_value is not None and numeric_val > col_spec.max_value:
        raise ValueError(
            f"[{table_name}] Row {row_idx}: column '{col_spec.name}' value {numeric_val} "
            f"exceeds maximum {col_spec.max_value}."
        )


def validate_and_prepare_records(
    df: pd.DataFrame,
    spec: TableSpec,
) -> list[dict[str, Any]]:
    """Normalize, validate, and convert a DataFrame into DB-ready record dicts."""
    if df.empty:
        raise ValueError(f"[{spec.table_name}] Input dataset is empty; refusing to overwrite.")

    normalized_df = normalize_dataframe_columns(
        df,
        spec.table_name,
        aliases=spec.column_aliases,
    )
    expected_names = [col.name for col in spec.columns]
    missing_cols = [name for name in expected_names if name not in normalized_df.columns]
    if missing_cols:
        raise ValueError(
            f"[{spec.table_name}] Missing required columns: {missing_cols}. "
            f"Available normalized columns: {list(normalized_df.columns)}"
        )

    extra_cols = [
        col
        for col in normalized_df.columns
        if col not in expected_names and col != "id"
    ]
    if extra_cols:
        logger.warning(
            "[%s] Ignoring unmapped columns not in schema contract: %s",
            spec.table_name,
            extra_cols,
        )

    scoped_df = normalized_df[expected_names]
    records: list[dict[str, Any]] = []
    for row_idx, row in enumerate(scoped_df.itertuples(index=False, name=None)):
        record = {
            col_spec.name: _coerce_value(val, col_spec, spec.table_name, row_idx)
            for col_spec, val in zip(spec.columns, row)
        }
        records.append(record)

    return records


def _build_fallback_funnel_summary() -> pd.DataFrame:
    """Strict sequential conversion funnel matching bighata.ipynb (42,448,762 valid rows)."""
    return pd.DataFrame(
        [
            {
                "tahap_funnel": "1. View (Product Detail)",
                "jumlah_sesi_unik": 9_242_653,
                "retensi_kumulatif_persen": 100.00,
                "konversi_tahap_sebelumnya_persen": 100.00,
                "dropoff_rate_persen": 0.00,
            },
            {
                "tahap_funnel": "2. Cart (Add to Cart)",
                "jumlah_sesi_unik": 570_768,
                "retensi_kumulatif_persen": 6.18,
                "konversi_tahap_sebelumnya_persen": 6.18,
                "dropoff_rate_persen": 93.82,
            },
            {
                "tahap_funnel": "3. Purchase (Completed Order)",
                "jumlah_sesi_unik": 279_758,
                "retensi_kumulatif_persen": 3.03,
                "konversi_tahap_sebelumnya_persen": 49.01,
                "dropoff_rate_persen": 50.99,
            },
        ]
    )


def _build_fallback_hourly_conversion() -> pd.DataFrame:
    """Synthetic 24-hour local time (UTC+3) conversion profile scaled to 40.78M views / 742.8K purchases."""
    rng = np.random.default_rng(42)
    hours = np.arange(24)
    traffic_weights = 0.30 + 0.70 * np.exp(-0.5 * ((hours - 16.5) / 4.8) ** 2)
    raw_views = traffic_weights / traffic_weights.sum() * 40_779_399
    views = np.round(raw_views + rng.integers(-8_000, 8_000, size=24)).astype(int)
    cvr_rates = 0.0145 + 0.0065 * np.exp(-0.5 * ((hours - 15.0) / 5.0) ** 2)
    purchases = np.round(views * cvr_rates).astype(int)

    return pd.DataFrame(
        {
            "local_hour": hours.astype(int),
            "views": views,
            "purchases": purchases,
            "cvr_pct": np.round(purchases / views * 100.0, 3),
        }
    )


def _build_fallback_daily_conversion() -> pd.DataFrame:
    """Synthetic 7-day weekly conversion profile matching Spark dayofweek (1=Minggu..7=Sabtu)."""
    days = [
        (1, "Minggu", 6_185_420, 114_430),
        (2, "Senin", 5_710_230, 102_213),
        (3, "Selasa", 5_540_810, 98_626),
        (4, "Rabu", 5_620_190, 101_163),
        (5, "Kamis", 5_780_450, 104_626),
        (6, "Jumat", 5_912_180, 108_784),
        (7, "Sabtu", 6_030_119, 113_007),
    ]
    rows = [
        {
            "day_of_week_num": day_num,
            "hari": label,
            "views": views,
            "purchases": purchases,
            "cvr_pct": round(purchases / views * 100.0, 3),
        }
        for day_num, label, views, purchases in days
    ]
    return pd.DataFrame(rows)


def _build_fallback_benchmark_metrics() -> pd.DataFrame:
    """PySpark vs single-node Pandas scaling benchmarks matching bighata.ipynb."""
    return pd.DataFrame(
        [
            {
                "skenario": "S1 (1 Juta)",
                "jumlah_baris": 999_036,
                "pyspark_t1_ingest_s": 12.670,
                "pyspark_t2_funnel_s": 3.193,
                "pyspark_t3_hourly_s": 0.683,
                "pyspark_time_s": 16.545,
                "pyspark_throughput_rows_s": 60_383.0,
                "pyspark_peak_ram_gb": 4.205,
                "pandas_status": "Success",
                "pandas_t1_ingest_s": 4.078,
                "pandas_t2_funnel_s": 4.902,
                "pandas_t3_hourly_s": 0.016,
                "pandas_time_s": 9.326,
                "pandas_throughput_rows_s": 107_124.0,
                "pandas_peak_ram_gb": 0.460,
                "speedup_ratio": "0.56x",
            },
            {
                "skenario": "S2 (5 Juta)",
                "jumlah_baris": 5_001_582,
                "pyspark_t1_ingest_s": 61.117,
                "pyspark_t2_funnel_s": 11.233,
                "pyspark_t3_hourly_s": 1.334,
                "pyspark_time_s": 73.805,
                "pyspark_throughput_rows_s": 67_768.0,
                "pyspark_peak_ram_gb": 2.333,
                "pandas_status": "Success",
                "pandas_t1_ingest_s": 20.155,
                "pandas_t2_funnel_s": 23.073,
                "pandas_t3_hourly_s": 0.049,
                "pandas_time_s": 42.182,
                "pandas_throughput_rows_s": 118_571.0,
                "pandas_peak_ram_gb": 1.582,
                "speedup_ratio": "0.57x",
            },
            {
                "skenario": "S3 (10 Juta)",
                "jumlah_baris": 10_003_272,
                "pyspark_t1_ingest_s": 119.516,
                "pyspark_t2_funnel_s": 17.074,
                "pyspark_t3_hourly_s": 2.516,
                "pyspark_time_s": 138.068,
                "pyspark_throughput_rows_s": 72_452.0,
                "pyspark_peak_ram_gb": 2.847,
                "pandas_status": "Success",
                "pandas_t1_ingest_s": 38.874,
                "pandas_t2_funnel_s": 48.498,
                "pandas_t3_hourly_s": 0.123,
                "pandas_time_s": 88.812,
                "pandas_throughput_rows_s": 112_634.0,
                "pandas_peak_ram_gb": 2.827,
                "speedup_ratio": "0.64x",
            },
            {
                "skenario": "S4 (20 Juta)",
                "jumlah_baris": 20_001_337,
                "pyspark_t1_ingest_s": 236.060,
                "pyspark_t2_funnel_s": 27.736,
                "pyspark_t3_hourly_s": 3.834,
                "pyspark_time_s": 269.070,
                "pyspark_throughput_rows_s": 74_335.0,
                "pyspark_peak_ram_gb": 3.914,
                "pandas_status": "Success",
                "pandas_t1_ingest_s": 80.705,
                "pandas_t2_funnel_s": 84.065,
                "pandas_t3_hourly_s": 0.280,
                "pandas_time_s": 164.586,
                "pandas_throughput_rows_s": 121_525.0,
                "pandas_peak_ram_gb": 5.139,
                "speedup_ratio": "0.61x",
            },
            {
                "skenario": "S5 (42,4 Juta)",
                "jumlah_baris": 42_448_762,
                "pyspark_t1_ingest_s": 464.949,
                "pyspark_t2_funnel_s": 47.290,
                "pyspark_t3_hourly_s": 8.617,
                "pyspark_time_s": 521.159,
                "pyspark_throughput_rows_s": 81_451.0,
                "pyspark_peak_ram_gb": 5.263,
                "pandas_status": "OOM Killed (Exit Code -9)",
                "pandas_t1_ingest_s": None,
                "pandas_t2_funnel_s": None,
                "pandas_t3_hourly_s": None,
                "pandas_time_s": None,
                "pandas_throughput_rows_s": None,
                "pandas_peak_ram_gb": 12.670,
                "speedup_ratio": "N/A (Pandas OOM)",
            },
        ]
    )


def _build_fallback_sampling_validation() -> pd.DataFrame:
    """Stratified random sampling fidelity checks matching bighata.ipynb."""
    return pd.DataFrame(
        [
            {
                "skenario": "S1 (1 Juta)",
                "ukuran_file_mb": 127.12,
                "jumlah_baris_aktual": 999_036,
                "view_pct": 96.089,
                "cart_pct": 2.166,
                "purchase_pct": 1.745,
                "awal_bln_pct": 30.31,
                "tengah_bln_pct": 35.22,
                "akhir_bln_pct": 34.46,
                "rentang_tanggal": "2019-10-01 s.d. 2019-10-31",
            },
            {
                "skenario": "S2 (5 Juta)",
                "ukuran_file_mb": 636.48,
                "jumlah_baris_aktual": 5_001_582,
                "view_pct": 96.084,
                "cart_pct": 2.176,
                "purchase_pct": 1.740,
                "awal_bln_pct": 30.27,
                "tengah_bln_pct": 35.28,
                "akhir_bln_pct": 34.44,
                "rentang_tanggal": "2019-10-01 s.d. 2019-10-31",
            },
            {
                "skenario": "S3 (10 Juta)",
                "ukuran_file_mb": 1273.02,
                "jumlah_baris_aktual": 10_003_272,
                "view_pct": 96.077,
                "cart_pct": 2.177,
                "purchase_pct": 1.746,
                "awal_bln_pct": 30.26,
                "tengah_bln_pct": 35.28,
                "akhir_bln_pct": 34.46,
                "rentang_tanggal": "2019-10-01 s.d. 2019-10-31",
            },
            {
                "skenario": "S4 (20 Juta)",
                "ukuran_file_mb": 2545.39,
                "jumlah_baris_aktual": 20_001_337,
                "view_pct": 96.069,
                "cart_pct": 2.181,
                "purchase_pct": 1.751,
                "awal_bln_pct": 30.24,
                "tengah_bln_pct": 35.29,
                "akhir_bln_pct": 34.47,
                "rentang_tanggal": "2019-10-01 s.d. 2019-10-31",
            },
            {
                "skenario": "S5 (42,4 Juta)",
                "ukuran_file_mb": 5406.01,
                "jumlah_baris_aktual": 42_448_762,
                "view_pct": 96.067,
                "cart_pct": 2.183,
                "purchase_pct": 1.750,
                "awal_bln_pct": 30.23,
                "tengah_bln_pct": 35.29,
                "akhir_bln_pct": 34.48,
                "rentang_tanggal": "2019-10-01 s.d. 2019-10-31",
            },
        ]
    )


def _build_fallback_ml_evaluation() -> pd.DataFrame:
    """Synthetic session purchase propensity model metrics and feature importances."""
    features = [
        ("cart_events_count", 0.4125),
        ("session_duration_sec", 0.2140),
        ("unique_products_viewed", 0.1380),
        ("view_events_count", 0.0965),
        ("avg_price_viewed", 0.0680),
        ("unique_categories_viewed", 0.0420),
        ("local_hour", 0.0290),
    ]
    return pd.DataFrame(
        [
            {
                "model_name": "SparkML_RandomForestClassifier",
                "total_sessions": 9_244_421,
                "roc_auc": 0.9142,
                "accuracy": 0.9318,
                "precision_weighted": 0.9284,
                "recall_weighted": 0.9318,
                "f1_score": 0.9296,
                "feature_name": feature_name,
                "importance_score": score,
            }
            for feature_name, score in features
        ]
    )


FALLBACK_GENERATORS: dict[str, Callable[[], pd.DataFrame]] = {
    "funnel_summary": _build_fallback_funnel_summary,
    "hourly_conversion": _build_fallback_hourly_conversion,
    "daily_conversion": _build_fallback_daily_conversion,
    "benchmark_metrics": _build_fallback_benchmark_metrics,
    "sampling_validation": _build_fallback_sampling_validation,
    "ml_evaluation": _build_fallback_ml_evaluation,
}


def load_source_datasets(
    data_dir: Path,
    seed_fallback: bool = False,
) -> dict[str, tuple[pd.DataFrame, str]]:
    """Load CSV datasets from data_dir, falling back to synthetic seeds if absent.

    Returns a mapping of table_name -> (dataframe, source_label).
    """
    existing_csvs = list(data_dir.glob("*.csv")) if data_dir.exists() else []
    use_global_fallback = seed_fallback or len(existing_csvs) == 0

    if seed_fallback:
        logger.info("Flag --seed-fallback enabled; generating synthetic fallback datasets.")
    elif len(existing_csvs) == 0:
        logger.warning(
            "No CSV files found in '%s'; activating automatic synthetic fallback generator.",
            data_dir,
        )

    datasets: dict[str, tuple[pd.DataFrame, str]] = {}
    for spec in TABLE_SPECS:
        matched_path = next(
            (data_dir / fname for fname in spec.csv_filenames if (data_dir / fname).exists()),
            None,
        )
        if not use_global_fallback and matched_path is not None:
            logger.info("[%s] Reading CSV source: %s", spec.table_name, matched_path)
            df = pd.read_csv(matched_path)
            datasets[spec.table_name] = (df, f"csv:{matched_path.name}")
        else:
            if not use_global_fallback and matched_path is None:
                logger.warning(
                    "[%s] None of expected files %s found in '%s'; "
                    "using synthetic fallback for this table.",
                    spec.table_name,
                    spec.csv_filenames,
                    data_dir,
                )
            df = FALLBACK_GENERATORS[spec.table_name]()
            datasets[spec.table_name] = (df, "synthetic_fallback")

    return datasets


def build_sqlalchemy_tables(metadata: Any) -> dict[str, Any]:
    """Build SQLAlchemy Core Table definitions matching schema.sql."""
    return {
        "funnel_summary": Table(
            "funnel_summary",
            metadata,
            Column("tahap_funnel", Text, nullable=False),
            Column("jumlah_sesi_unik", BigInteger, nullable=False),
            Column("retensi_kumulatif_persen", Double, nullable=False),
            Column("konversi_tahap_sebelumnya_persen", Double, nullable=False),
            Column("dropoff_rate_persen", Double, nullable=False),
        ),
        "hourly_conversion": Table(
            "hourly_conversion",
            metadata,
            Column("local_hour", Integer, primary_key=True),
            Column("views", BigInteger, nullable=False),
            Column("purchases", BigInteger, nullable=False),
            Column("cvr_pct", Double, nullable=False),
        ),
        "daily_conversion": Table(
            "daily_conversion",
            metadata,
            Column("day_of_week_num", Integer, primary_key=True),
            Column("hari", Text, nullable=False),
            Column("views", BigInteger, nullable=False),
            Column("purchases", BigInteger, nullable=False),
            Column("cvr_pct", Double, nullable=False),
        ),
        "benchmark_metrics": Table(
            "benchmark_metrics",
            metadata,
            Column("skenario", Text, nullable=False),
            Column("jumlah_baris", BigInteger, nullable=False),
            Column("pyspark_t1_ingest_s", Double),
            Column("pyspark_t2_funnel_s", Double),
            Column("pyspark_t3_hourly_s", Double),
            Column("pyspark_time_s", Double),
            Column("pyspark_throughput_rows_s", Double),
            Column("pyspark_peak_ram_gb", Double),
            Column("pandas_status", Text),
            Column("pandas_t1_ingest_s", Double),
            Column("pandas_t2_funnel_s", Double),
            Column("pandas_t3_hourly_s", Double),
            Column("pandas_time_s", Double),
            Column("pandas_throughput_rows_s", Double),
            Column("pandas_peak_ram_gb", Double),
            Column("speedup_ratio", Text),
        ),
        "sampling_validation": Table(
            "sampling_validation",
            metadata,
            Column("skenario", Text, nullable=False),
            Column("ukuran_file_mb", Double),
            Column("jumlah_baris_aktual", BigInteger),
            Column("view_pct", Double),
            Column("cart_pct", Double),
            Column("purchase_pct", Double),
            Column("awal_bln_pct", Double),
            Column("tengah_bln_pct", Double),
            Column("akhir_bln_pct", Double),
            Column("rentang_tanggal", Text),
        ),
        "ml_evaluation": Table(
            "ml_evaluation",
            metadata,
            Column("model_name", Text, nullable=False),
            Column("total_sessions", BigInteger),
            Column("roc_auc", Double),
            Column("accuracy", Double),
            Column("precision_weighted", Double),
            Column("recall_weighted", Double),
            Column("f1_score", Double),
            Column("feature_name", Text, nullable=False),
            Column("importance_score", Double, nullable=False),
        ),
    }


def resolve_database_url(explicit_url: str | None = None) -> str:
    """Resolve and normalize DATABASE_URL from CLI flag or .env environment."""
    if load_dotenv is not None:
        load_dotenv()

    raw_url = explicit_url or os.getenv("DATABASE_URL")
    if not raw_url:
        raise RuntimeError(
            "DATABASE_URL is not set. Define it in .env (see .env.example) "
            "or pass --database-url."
        )

    if raw_url.startswith("postgres://"):
        raw_url = raw_url.replace("postgres://", "postgresql://", 1)
    return raw_url


def apply_schema_ddl(engine: Engine, schema_path: Path) -> None:
    """Execute schema.sql DDL statements inside a transaction if requested."""
    if not schema_path.exists():
        raise FileNotFoundError(f"Schema DDL file not found: {schema_path}")

    ddl_sql = schema_path.read_text(encoding="utf-8")
    logger.info("Applying PostgreSQL DDL from %s", schema_path)
    with engine.begin() as conn:
        raw_conn = conn.connection
        with raw_conn.cursor() as cursor:
            cursor.execute(ddl_sql)


def push_datasets_to_db(
    validated_payload: dict[str, list[dict[str, Any]]],
    engine: Engine,
) -> None:
    """Atomically truncate and reload all serving tables in one transaction."""
    metadata = MetaData()
    sa_tables = build_sqlalchemy_tables(metadata)
    table_list = ", ".join(spec.table_name for spec in TABLE_SPECS)

    logger.info("Starting atomic transaction for tables: %s", table_list)
    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {table_list} RESTART IDENTITY CASCADE"))
        for spec in TABLE_SPECS:
            records = validated_payload[spec.table_name]
            conn.execute(sa_tables[spec.table_name].insert(), records)
            logger.info(
                "[%s] Inserted %d rows within transaction.",
                spec.table_name,
                len(records),
            )
    logger.info("Transaction committed successfully across all %d tables.", len(TABLE_SPECS))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line options for the ETL loader."""
    parser = argparse.ArgumentParser(
        description=(
            "Validate and atomically load REES46 clickstream summary tables "
            "into PostgreSQL / Supabase."
        )
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=f"Directory containing upstream CSV exports (default: {DEFAULT_DATA_DIR}).",
    )
    parser.add_argument(
        "--seed-fallback",
        action="store_true",
        help="Force synthetic fallback dataset generation instead of reading data/*.csv.",
    )
    parser.add_argument(
        "--init-schema",
        action="store_true",
        help="Execute schema.sql before truncating and loading tables.",
    )
    parser.add_argument(
        "--schema-path",
        type=Path,
        default=DEFAULT_SCHEMA_PATH,
        help=f"Path to PostgreSQL DDL file (default: {DEFAULT_SCHEMA_PATH}).",
    )
    parser.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Override DATABASE_URL from .env/environment.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Normalize and validate all datasets without connecting to PostgreSQL.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity level (default: INFO).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for validating and pushing serving-layer summaries."""
    args = parse_args(argv)
    configure_logging(args.log_level)

    logger.info("Initializing Serving Layer ingestion pipeline.")
    raw_datasets = load_source_datasets(args.data_dir, seed_fallback=args.seed_fallback)

    validated_payload: dict[str, list[dict[str, Any]]] = {}
    for spec in TABLE_SPECS:
        df, source_label = raw_datasets[spec.table_name]
        records = validate_and_prepare_records(df, spec)
        validated_payload[spec.table_name] = records
        logger.info(
            "[%s] Validated %d rows (source=%s).",
            spec.table_name,
            len(records),
            source_label,
        )

    if args.dry_run:
        logger.info(
            "Dry-run completed successfully. All %d table contracts passed validation.",
            len(validated_payload),
        )
        return 0

    if create_engine is None or text is None:
        logger.error(
            "SQLAlchemy is not installed. Run 'pip install -r requirements.txt' before "
            "executing database writes."
        )
        return 1

    database_url = resolve_database_url(args.database_url)
    engine = create_engine(database_url, pool_pre_ping=True)

    try:
        if args.init_schema:
            apply_schema_ddl(engine, args.schema_path)
        push_datasets_to_db(validated_payload, engine)
    finally:
        engine.dispose()

    logger.info("Serving Layer ingestion pipeline finished.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
