"""
ingestion/sources.py
Data ingestion layer.

Sources:
  1. Open Meteo API  → weather observations (real, free, no key)
  2. Synthetic       → e-commerce orders, customers, products

Each extractor returns a pandas DataFrame and saves a raw Parquet file.
"""
from __future__ import annotations

import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from faker import Faker
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

sys.path.insert(0, str(Path(__file__).parent.parent))
import config

fake = Faker()
Faker.seed(config.RANDOM_SEED)
rng = np.random.default_rng(config.RANDOM_SEED)


# ══════════════════════════════════════════════════════════════════════════════
# 1. Weather data from Open Meteo (real API)
# ══════════════════════════════════════════════════════════════════════════════

@retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10))
def _fetch_weather_city(city: dict, days: int = 7) -> pd.DataFrame:
    """Fetch hourly weather data for one city."""
    end_date   = datetime.now(timezone.utc).date()
    start_date = end_date - timedelta(days=days)

    params = {
        "latitude":     city["lat"],
        "longitude":    city["lon"],
        "hourly":       ["temperature_2m", "precipitation", "windspeed_10m",
                         "relativehumidity_2m", "cloudcover"],
        "start_date":   str(start_date),
        "end_date":     str(end_date),
        "timezone":     "UTC",
    }
    resp = requests.get(config.OPEN_METEO_URL, params=params, timeout=15)
    resp.raise_for_status()
    data = resp.json()

    hourly = data["hourly"]
    df = pd.DataFrame({
        "timestamp":        pd.to_datetime(hourly["time"]),
        "city":             city["name"],
        "latitude":         city["lat"],
        "longitude":        city["lon"],
        "temperature_c":    hourly["temperature_2m"],
        "precipitation_mm": hourly["precipitation"],
        "windspeed_kmh":    hourly["windspeed_10m"],
        "humidity_pct":     hourly["relativehumidity_2m"],
        "cloudcover_pct":   hourly["cloudcover"],
    })
    return df


def extract_weather(days: int = 7) -> pd.DataFrame:
    """Fetch weather for all configured cities, save raw parquet."""
    logger.info(f"Extracting weather data for {len(config.OPEN_METEO_CITIES)} cities…")
    frames = []
    for city in config.OPEN_METEO_CITIES:
        try:
            df = _fetch_weather_city(city, days)
            frames.append(df)
            logger.info(f"  ✓ {city['name']}: {len(df):,} rows")
            time.sleep(0.3)   # be polite to the free API
        except Exception as e:
            logger.error(f"  ✗ {city['name']}: {e}")

    if not frames:
        raise RuntimeError("No weather data fetched — check network connectivity.")

    combined = pd.concat(frames, ignore_index=True)
    combined["extracted_at"] = datetime.now(timezone.utc).isoformat()
    combined["source"] = "open_meteo"

    out = config.RAW_DIR / "weather.parquet"
    combined.to_parquet(out, index=False)
    logger.info(f"Weather raw saved → {out}  ({len(combined):,} rows)")
    return combined


# ══════════════════════════════════════════════════════════════════════════════
# 2. Synthetic e-commerce data
# ══════════════════════════════════════════════════════════════════════════════

CATEGORIES = ["Electronics", "Clothing", "Home & Garden", "Sports", "Books", "Beauty", "Toys"]
STATUSES   = ["completed", "pending", "cancelled", "refunded"]


def extract_customers() -> pd.DataFrame:
    """Generate synthetic customer table."""
    logger.info(f"Generating {config.N_CUSTOMERS} customers…")
    rows = []
    for i in range(config.N_CUSTOMERS):
        rows.append({
            "customer_id":     f"C{i+1:05d}",
            "first_name":      fake.first_name(),
            "last_name":       fake.last_name(),
            "email":           fake.email(),
            "country":         fake.country_code(),
            "city":            fake.city(),
            "signup_date":     fake.date_between(start_date="-3y", end_date="today").isoformat(),
            "is_premium":      rng.choice([True, False], p=[0.2, 0.8]),
            "age":             int(rng.integers(18, 75)),
            "extracted_at":    datetime.now(timezone.utc).isoformat(),
        })

    # Inject some known data quality issues (intentional, for GE to catch)
    rows[3]["email"]       = None          # null email
    rows[7]["age"]         = -5            # invalid age
    rows[12]["customer_id"] = rows[0]["customer_id"]  # duplicate PK

    df = pd.DataFrame(rows)
    out = config.RAW_DIR / "customers.parquet"
    df.to_parquet(out, index=False)
    logger.info(f"Customers raw saved → {out}  ({len(df):,} rows)")
    return df


def extract_products() -> pd.DataFrame:
    """Generate synthetic product catalogue."""
    logger.info(f"Generating {config.N_PRODUCTS} products…")
    rows = []
    for i in range(config.N_PRODUCTS):
        cat = rng.choice(CATEGORIES)
        unit_price = round(float(rng.uniform(1.99, 499.99)), 2)
        # cost always below unit_price so only injected rows fail margin checks
        cost_price = round(unit_price * float(rng.uniform(0.2, 0.85)), 2)
        rows.append({
            "product_id":   f"P{i+1:04d}",
            "name":         f"{fake.word().capitalize()} {cat} {i+1}",
            "category":     cat,
            "unit_price":   unit_price,
            "cost_price":   cost_price,
            "stock_qty":    int(rng.integers(0, 500)),
            "is_active":    rng.choice([True, False], p=[0.9, 0.1]),
            "extracted_at": datetime.now(timezone.utc).isoformat(),
        })

    # Inject issue: price < cost (bad margin)
    rows[5]["unit_price"]  = 0.99
    rows[5]["cost_price"]  = 50.00
    # Inject null
    rows[10]["category"]   = None

    df = pd.DataFrame(rows)
    out = config.RAW_DIR / "products.parquet"
    df.to_parquet(out, index=False)
    logger.info(f"Products raw saved → {out}  ({len(df):,} rows)")
    return df


def extract_orders() -> pd.DataFrame:
    """Generate synthetic orders table."""
    logger.info(f"Generating {config.N_ORDERS} orders…")
    customer_ids = [f"C{i+1:05d}" for i in range(config.N_CUSTOMERS)]
    product_ids  = [f"P{i+1:04d}" for i in range(config.N_PRODUCTS)]

    rows = []
    for i in range(config.N_ORDERS):
        qty        = int(rng.integers(1, 15))
        unit_price = round(float(rng.uniform(1.99, 499.99)), 2)
        rows.append({
            "order_id":      f"O{i+1:06d}",
            "customer_id":   rng.choice(customer_ids),
            "product_id":    rng.choice(product_ids),
            "order_date":    fake.date_between(start_date="-1y", end_date="today").isoformat(),
            "quantity":      qty,
            "unit_price":    unit_price,
            "total_amount":  round(qty * unit_price, 2),
            "status":        rng.choice(STATUSES, p=[0.75, 0.1, 0.1, 0.05]),
            "discount_pct":  round(float(rng.choice([0, 5, 10, 15, 20], p=[0.5, 0.2, 0.15, 0.1, 0.05])), 2),
            "extracted_at":  datetime.now(timezone.utc).isoformat(),
        })

    # Inject issues
    rows[0]["quantity"]    = -1        # negative quantity
    rows[1]["total_amount"] = None     # null total
    rows[15]["unit_price"] = 9999.99   # price spike

    df = pd.DataFrame(rows)
    out = config.RAW_DIR / "orders.parquet"
    df.to_parquet(out, index=False)
    logger.info(f"Orders raw saved → {out}  ({len(df):,} rows)")
    return df


def extract_all() -> dict[str, pd.DataFrame]:
    """Run all extractors. Returns dict of table name → DataFrame."""
    results = {}
    results["weather"]   = extract_weather()
    results["customers"] = extract_customers()
    results["products"]  = extract_products()
    results["orders"]    = extract_orders()
    return results
