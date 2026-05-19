"""
config.py
All tuneable settings. Override via environment variables or .env file.
"""
from __future__ import annotations

import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

# ── Paths ─────────────────────────────────────────────────────────────────────
BASE_DIR   = Path(__file__).parent
DATA_DIR   = BASE_DIR / "data"
RAW_DIR    = DATA_DIR / "raw"
STAGED_DIR = DATA_DIR / "staged"
LOGS_DIR   = BASE_DIR / "logs"
GE_DIR     = BASE_DIR / "great_expectations"

for d in [RAW_DIR, STAGED_DIR, LOGS_DIR, GE_DIR]:
    d.mkdir(parents=True, exist_ok=True)

# ── DuckDB ────────────────────────────────────────────────────────────────────
DUCKDB_PATH: str = str(BASE_DIR / "warehouse.duckdb")

# ── dbt ───────────────────────────────────────────────────────────────────────
DBT_PROJECT_DIR: str = str(BASE_DIR / "dbt_project")
DBT_PROFILES_DIR: str = str(BASE_DIR / "dbt_project")

# ── Data sources ──────────────────────────────────────────────────────────────
# We use the Open Meteo API (free, no key) + synthetic e-commerce data
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_CITIES = [
    {"name": "Montreal",   "lat": 45.5017, "lon": -73.5673},
    {"name": "Toronto",    "lat": 43.6532, "lon": -79.3832},
    {"name": "Vancouver",  "lat": 49.2827, "lon": -123.1207},
    {"name": "New York",   "lat": 40.7128, "lon": -74.0060},
    {"name": "London",     "lat": 51.5074, "lon": -0.1278},
]

# ── Synthetic data settings ───────────────────────────────────────────────────
N_CUSTOMERS    = 500
N_PRODUCTS     = 80
N_ORDERS       = 2000
RANDOM_SEED    = 42

# ── Validation thresholds ─────────────────────────────────────────────────────
MAX_NULL_RATE         = 0.02   # fail if >2% nulls in critical columns
MAX_DUPLICATE_RATE    = 0.01   # fail if >1% duplicate primary keys
MIN_ROW_COUNT         = 10     # fail if table has fewer than this many rows
PRICE_MAX             = 5000.0 # reject orders above this price
QUANTITY_MAX          = 100    # reject quantities above this

# ── Prefect ───────────────────────────────────────────────────────────────────
PREFECT_RETRIES       = 3
PREFECT_RETRY_DELAY   = 10     # seconds
PIPELINE_CRON         = "0 6 * * *"   # daily at 06:00 UTC

# ── Pipeline run log ──────────────────────────────────────────────────────────
RUN_LOG_PATH = LOGS_DIR / "pipeline_runs.jsonl"
