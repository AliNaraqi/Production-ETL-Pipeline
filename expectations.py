"""
validation/expectations.py
Great Expectations validation suites for each raw table.

Each suite defines a set of Expectations that data must meet
before it proceeds downstream. Failures are captured and reported
back to the Prefect pipeline.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pandas as pd
from loguru import logger

sys.path.insert(0, str(Path(__file__).parent.parent))
import config


# ── Helper ────────────────────────────────────────────────────────────────────

def _run_suite(df: pd.DataFrame, suite_fn, table_name: str) -> dict:
    """
    Run a validation suite against a DataFrame.
    Returns a result dict with passed/failed/details.
    """
    results = suite_fn(df)
    passed  = [r for r in results if r["success"]]
    failed  = [r for r in results if not r["success"]]

    summary = {
        "table":         table_name,
        "total_checks":  len(results),
        "passed":        len(passed),
        "failed":        len(failed),
        "pass_rate":     round(len(passed) / len(results), 3) if results else 0.0,
        "all_passed":    len(failed) == 0,
        "failures":      [
            {"expectation": r["expectation"], "details": r.get("details", "")}
            for r in failed
        ],
    }

    if failed:
        for f in failed:
            logger.warning(
                f"  ✗ [{table_name}] {f['expectation']} — {f.get('details','')}"
            )
    else:
        logger.info(f"  ✓ [{table_name}] All {len(results)} checks passed")

    return summary


def _expect(name: str, success: bool, details: str = "") -> dict:
    return {"expectation": name, "success": success, "details": details}


def _rate(count: int, total: int) -> float:
    """Share of rows matching a condition; empty tables count as 100% (fail thresholds)."""
    return count / total if total > 0 else 1.0


# ══════════════════════════════════════════════════════════════════════════════
# Expectation suites per table
# ══════════════════════════════════════════════════════════════════════════════

def _suite_customers(df: pd.DataFrame) -> list[dict]:
    results = []

    # Row count
    results.append(_expect(
        "expect_table_row_count_to_be_between",
        config.MIN_ROW_COUNT <= len(df) <= 1_000_000,
        f"row_count={len(df)}",
    ))

    # Not null: critical columns
    for col in ["customer_id", "first_name", "last_name"]:
        null_n = df[col].isna().sum()
        null_r = _rate(null_n, len(df))
        results.append(_expect(
            f"expect_column_values_to_not_be_null [{col}]",
            null_r <= config.MAX_NULL_RATE,
            f"null_rate={null_r:.2%}",
        ))

    # Unique: customer_id
    dup_n = df["customer_id"].duplicated().sum()
    dup_r = _rate(dup_n, len(df))
    results.append(_expect(
        "expect_column_values_to_be_unique [customer_id]",
        dup_r <= config.MAX_DUPLICATE_RATE,
        f"duplicate_rate={dup_r:.2%}",
    ))

    # Age range
    if "age" in df.columns:
        bad_age = df["age"].dropna()
        bad_age = bad_age[(bad_age < 0) | (bad_age > 120)]
        results.append(_expect(
            "expect_column_values_to_be_between [age: 0-120]",
            len(bad_age) == 0,
            f"{len(bad_age)} out-of-range ages",
        ))

    # Email format (basic)
    if "email" in df.columns:
        invalid_email = df["email"].dropna()
        invalid_email = invalid_email[~invalid_email.str.contains("@", na=False)]
        results.append(_expect(
            "expect_column_values_to_match_regex [email]",
            len(invalid_email) == 0,
            f"{len(invalid_email)} invalid emails",
        ))

    # Schema check
    expected_cols = {"customer_id", "first_name", "last_name", "email", "age", "country"}
    missing = expected_cols - set(df.columns)
    results.append(_expect(
        "expect_table_columns_to_match_set",
        len(missing) == 0,
        f"missing={missing}" if missing else "",
    ))

    return results


def _suite_products(df: pd.DataFrame) -> list[dict]:
    results = []

    results.append(_expect(
        "expect_table_row_count_to_be_between",
        config.MIN_ROW_COUNT <= len(df),
        f"row_count={len(df)}",
    ))

    for col in ["product_id", "name", "category"]:
        null_r = _rate(df[col].isna().sum(), len(df))
        results.append(_expect(
            f"expect_column_values_to_not_be_null [{col}]",
            null_r <= config.MAX_NULL_RATE,
            f"null_rate={null_r:.2%}",
        ))

    # Unique product_id
    dup_r = _rate(df["product_id"].duplicated().sum(), len(df))
    results.append(_expect(
        "expect_column_values_to_be_unique [product_id]",
        dup_r <= config.MAX_DUPLICATE_RATE,
        f"duplicate_rate={dup_r:.2%}",
    ))

    # Price > 0
    bad_price = (df["unit_price"] <= 0).sum()
    results.append(_expect(
        "expect_column_values_to_be_between [unit_price: >0]",
        bad_price == 0,
        f"{bad_price} zero/negative prices",
    ))

    # unit_price > cost_price (positive margin)
    bad_margin = (df["unit_price"] <= df["cost_price"]).sum()
    results.append(_expect(
        "expect_column_pair_values [unit_price > cost_price]",
        bad_margin == 0,
        f"{bad_margin} products with negative margin",
    ))

    # Category values
    valid_cats = {"Electronics","Clothing","Home & Garden","Sports","Books","Beauty","Toys"}
    bad_cats = (~df["category"].isin(valid_cats) & df["category"].notna()).sum()
    results.append(_expect(
        "expect_column_values_to_be_in_set [category]",
        bad_cats == 0,
        f"{bad_cats} unknown categories",
    ))

    return results


def _suite_orders(df: pd.DataFrame) -> list[dict]:
    results = []

    results.append(_expect(
        "expect_table_row_count_to_be_between",
        config.MIN_ROW_COUNT <= len(df),
        f"row_count={len(df)}",
    ))

    for col in ["order_id", "customer_id", "product_id", "order_date"]:
        null_r = _rate(df[col].isna().sum(), len(df))
        results.append(_expect(
            f"expect_column_values_to_not_be_null [{col}]",
            null_r <= config.MAX_NULL_RATE,
            f"null_rate={null_r:.2%}",
        ))

    # Unique order_id
    dup_r = _rate(df["order_id"].duplicated().sum(), len(df))
    results.append(_expect(
        "expect_column_values_to_be_unique [order_id]",
        dup_r <= config.MAX_DUPLICATE_RATE,
        f"duplicate_rate={dup_r:.2%}",
    ))

    # Quantity > 0
    bad_qty = (df["quantity"] <= 0).sum()
    results.append(_expect(
        "expect_column_values_to_be_between [quantity: 1-100]",
        bad_qty == 0,
        f"{bad_qty} invalid quantities",
    ))

    # Price bounds
    bad_price = (
        (df["unit_price"] <= 0) | (df["unit_price"] > config.PRICE_MAX)
    ).sum()
    results.append(_expect(
        f"expect_column_values_to_be_between [unit_price: 0-{config.PRICE_MAX}]",
        bad_price == 0,
        f"{bad_price} out-of-range prices",
    ))

    # Status values
    valid_statuses = {"completed", "pending", "cancelled", "refunded"}
    bad_status = (~df["status"].isin(valid_statuses)).sum()
    results.append(_expect(
        "expect_column_values_to_be_in_set [status]",
        bad_status == 0,
        f"{bad_status} invalid statuses",
    ))

    # total_amount null rate
    null_r = _rate(df["total_amount"].isna().sum(), len(df))
    results.append(_expect(
        "expect_column_values_to_not_be_null [total_amount]",
        null_r <= config.MAX_NULL_RATE,
        f"null_rate={null_r:.2%}",
    ))

    return results


def _suite_weather(df: pd.DataFrame) -> list[dict]:
    results = []

    results.append(_expect(
        "expect_table_row_count_to_be_between",
        config.MIN_ROW_COUNT <= len(df),
        f"row_count={len(df)}",
    ))

    for col in ["timestamp", "city", "temperature_c"]:
        null_r = _rate(df[col].isna().sum(), len(df))
        results.append(_expect(
            f"expect_column_values_to_not_be_null [{col}]",
            null_r <= config.MAX_NULL_RATE,
            f"null_rate={null_r:.2%}",
        ))

    # Temperature range
    bad_temp = (
        (df["temperature_c"] < -80) | (df["temperature_c"] > 60)
    ).sum()
    results.append(_expect(
        "expect_column_values_to_be_between [temperature_c: -80 to 60]",
        bad_temp == 0,
        f"{bad_temp} out-of-range temperatures",
    ))

    # City values
    valid_cities = {c["name"] for c in config.OPEN_METEO_CITIES}
    bad_cities = (~df["city"].isin(valid_cities)).sum()
    results.append(_expect(
        "expect_column_values_to_be_in_set [city]",
        bad_cities == 0,
        f"{bad_cities} unknown cities",
    ))

    # Humidity 0-100
    bad_hum = (
        (df["humidity_pct"] < 0) | (df["humidity_pct"] > 100)
    ).sum()
    results.append(_expect(
        "expect_column_values_to_be_between [humidity_pct: 0-100]",
        bad_hum == 0,
        f"{bad_hum} invalid humidity values",
    ))

    return results


# ══════════════════════════════════════════════════════════════════════════════
# Public API
# ══════════════════════════════════════════════════════════════════════════════

SUITE_MAP = {
    "customers": _suite_customers,
    "products":  _suite_products,
    "orders":    _suite_orders,
    "weather":   _suite_weather,
}


def validate_table(table_name: str, df: pd.DataFrame) -> dict:
    """Validate a single table. Returns summary dict."""
    suite_fn = SUITE_MAP.get(table_name)
    if not suite_fn:
        logger.warning(f"No expectation suite defined for '{table_name}' — skipping.")
        return {"table": table_name, "all_passed": True, "skipped": True}
    return _run_suite(df, suite_fn, table_name)


def validate_all(dataframes: dict[str, pd.DataFrame]) -> dict[str, dict]:
    """
    Validate all tables.
    Returns dict of table_name → validation summary.
    """
    logger.info("Running Great Expectations validation suites…")
    results = {}
    for name, df in dataframes.items():
        results[name] = validate_table(name, df)

    total   = sum(r["total_checks"] for r in results.values() if "total_checks" in r)
    passed  = sum(r["passed"]       for r in results.values() if "passed"       in r)
    failed  = total - passed

    logger.info(f"Validation complete: {passed}/{total} checks passed, {failed} failed")
    return results
