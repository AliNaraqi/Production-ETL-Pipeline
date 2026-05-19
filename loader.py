"""
ingestion/loader.py
Load raw Parquet files into DuckDB as raw.* tables.
DuckDB can read Parquet directly — no intermediate step needed.
"""
from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pandas as pd
from loguru import logger

sys.path.insert(0, str(Path(__file__).parent.parent))
import config


def get_connection() -> duckdb.DuckDBPyConnection:
    """Return a DuckDB connection to the persistent warehouse file."""
    conn = duckdb.connect(config.DUCKDB_PATH)
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
    conn.execute("CREATE SCHEMA IF NOT EXISTS staging")
    conn.execute("CREATE SCHEMA IF NOT EXISTS marts")
    return conn


_ALLOWED_TABLES = {"weather", "customers", "products", "orders"}


def load_parquet_to_raw(table: str, parquet_path: Path) -> int:
    """
    Load a Parquet file into raw.<table> in DuckDB.
    Replaces the table on each run (full refresh for raw layer).
    Returns row count.
    """
    if table not in _ALLOWED_TABLES:
        raise ValueError(f"Unknown table {table!r}; expected one of {_ALLOWED_TABLES}")

    conn = get_connection()
    conn.execute(
        f"CREATE OR REPLACE TABLE raw.{table} AS SELECT * FROM read_parquet(?)",
        [str(parquet_path)],
    )
    count = conn.execute(f"SELECT COUNT(*) FROM raw.{table}").fetchone()[0]
    conn.close()
    logger.info(f"Loaded raw.{table}: {count:,} rows")
    return count


def load_all_raw() -> dict[str, int]:
    """Load all raw Parquet files into DuckDB raw schema."""
    tables = {
        "weather":   config.RAW_DIR / "weather.parquet",
        "customers": config.RAW_DIR / "customers.parquet",
        "products":  config.RAW_DIR / "products.parquet",
        "orders":    config.RAW_DIR / "orders.parquet",
    }

    counts = {}
    for table, path in tables.items():
        if not path.exists():
            logger.warning(f"Parquet not found: {path} — skipping")
            continue
        counts[table] = load_parquet_to_raw(table, path)

    return counts


def query(sql: str) -> pd.DataFrame:
    """Run a SQL query against the DuckDB warehouse and return a DataFrame."""
    conn = get_connection()
    df = conn.execute(sql).df()
    conn.close()
    return df


def get_table_stats() -> pd.DataFrame:
    """Return row counts for all tables across all schemas."""
    conn = get_connection()
    rows = []
    for schema in ["raw", "staging", "marts"]:
        try:
            tables = conn.execute(
                f"SELECT table_name FROM information_schema.tables "
                f"WHERE table_schema = '{schema}'"
            ).fetchall()
            for (t,) in tables:
                count = conn.execute(f"SELECT COUNT(*) FROM {schema}.{t}").fetchone()[0]
                rows.append({"schema": schema, "table": t, "row_count": count})
        except Exception:
            pass
    conn.close()
    return pd.DataFrame(rows)
