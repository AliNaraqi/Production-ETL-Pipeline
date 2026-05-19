"""
tests/test_pipeline.py
Unit tests for ingestion, validation, and loader layers.

Run:  pytest tests/ -v
"""
import sys
import pytest
import pandas as pd
import numpy as np
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
import config
from ingestion.sources import extract_customers, extract_products, extract_orders
from validation.expectations import validate_table, validate_all


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture(scope="module")
def customers_df(tmp_path_factory, monkeypatch_module):
    tmp = tmp_path_factory.mktemp("data")
    monkeypatch_module.setattr(config, "RAW_DIR", tmp)
    return extract_customers()


@pytest.fixture(scope="module")
def products_df(tmp_path_factory, monkeypatch_module):
    tmp = tmp_path_factory.mktemp("data")
    monkeypatch_module.setattr(config, "RAW_DIR", tmp)
    return extract_products()


@pytest.fixture(scope="module")
def orders_df(tmp_path_factory, monkeypatch_module):
    tmp = tmp_path_factory.mktemp("data")
    monkeypatch_module.setattr(config, "RAW_DIR", tmp)
    return extract_orders()


@pytest.fixture(scope="module")
def monkeypatch_module():
    from _pytest.monkeypatch import MonkeyPatch
    mp = MonkeyPatch()
    yield mp
    mp.undo()


# ── Ingestion tests ───────────────────────────────────────────────────────────

def test_customers_shape(customers_df):
    assert len(customers_df) == config.N_CUSTOMERS
    assert "customer_id" in customers_df.columns

def test_products_shape(products_df):
    assert len(products_df) == config.N_PRODUCTS
    assert "product_id" in products_df.columns
    assert "unit_price" in products_df.columns

def test_orders_shape(orders_df):
    assert len(orders_df) == config.N_ORDERS
    assert "order_id" in orders_df.columns

def test_customers_has_required_columns(customers_df):
    required = {"customer_id", "first_name", "last_name", "email", "age", "country"}
    assert required.issubset(set(customers_df.columns))

def test_products_prices_mostly_positive(products_df):
    positive = (products_df["unit_price"] > 0).mean()
    assert positive >= 0.95, f"Too many non-positive prices: {1 - positive:.1%}"

def test_orders_status_values(orders_df):
    valid = {"completed", "pending", "cancelled", "refunded"}
    assert set(orders_df["status"].unique()).issubset(valid)


# ── Validation tests ──────────────────────────────────────────────────────────

def test_validate_clean_customers():
    """A perfectly clean customer DataFrame should pass all checks."""
    df = pd.DataFrame({
        "customer_id": [f"C{i:05d}" for i in range(20)],
        "first_name":  ["Alice"] * 20,
        "last_name":   ["Smith"] * 20,
        "email":       [f"user{i}@example.com" for i in range(20)],
        "country":     ["CA"] * 20,
        "age":         [30] * 20,
        "extracted_at": ["2024-01-01"] * 20,
    })
    result = validate_table("customers", df)
    assert result["all_passed"], f"Failures: {result.get('failures')}"


def test_validate_detects_duplicate_pk():
    """Duplicate customer_id should trigger a validation failure."""
    df = pd.DataFrame({
        "customer_id": ["C00001"] * 20,   # all duplicates
        "first_name":  ["Alice"] * 20,
        "last_name":   ["Smith"] * 20,
        "email":       [f"u{i}@test.com" for i in range(20)],
        "country":     ["CA"] * 20,
        "age":         [25] * 20,
        "extracted_at": ["2024-01-01"] * 20,
    })
    result = validate_table("customers", df)
    assert not result["all_passed"]
    names = [f["expectation"] for f in result["failures"]]
    assert any("unique" in n.lower() for n in names)


def test_validate_detects_negative_quantity():
    df = pd.DataFrame({
        "order_id":    [f"O{i}" for i in range(10)],
        "customer_id": [f"C{i}" for i in range(10)],
        "product_id":  [f"P{i}" for i in range(10)],
        "order_date":  ["2024-01-01"] * 10,
        "quantity":    [-1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        "unit_price":  [9.99] * 10,
        "total_amount": [99.9] * 10,
        "status":      ["completed"] * 10,
        "discount_pct": [0] * 10,
        "extracted_at": ["2024-01-01"] * 10,
    })
    result = validate_table("orders", df)
    assert not result["all_passed"]


def test_validate_all_returns_all_tables(customers_df, products_df, orders_df):
    results = validate_all({
        "customers": customers_df,
        "products":  products_df,
        "orders":    orders_df,
    })
    assert set(results.keys()) == {"customers", "products", "orders"}
    for name, r in results.items():
        assert "total_checks" in r
        assert "passed" in r


def test_validate_empty_table():
    """Empty DataFrame should fail the row count check."""
    df = pd.DataFrame(columns=["customer_id", "first_name", "last_name",
                                "email", "country", "age", "extracted_at"])
    result = validate_table("customers", df)
    assert not result["all_passed"]


# ── Config tests ──────────────────────────────────────────────────────────────

def test_config_dirs_exist():
    assert config.RAW_DIR.exists()
    assert config.STAGED_DIR.exists()
    assert config.LOGS_DIR.exists()

def test_thresholds_are_valid():
    assert 0 < config.MAX_NULL_RATE < 1
    assert 0 < config.MAX_DUPLICATE_RATE < 1
    assert config.MIN_ROW_COUNT > 0
    assert config.PRICE_MAX > 0
