"""
pipelines/etl_pipeline.py
============================
Main Prefect 2.x ETL pipeline.

Flow:
  extract → validate → load_raw → transform(dbt) → alert

Run once:  python pipelines/etl_pipeline.py
Schedule:  python scripts/deploy.py
"""
from __future__ import annotations

import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from loguru import logger
from prefect import flow, task, get_run_logger

sys.path.insert(0, str(Path(__file__).parent.parent))
import config
from ingestion.sources import extract_all
from ingestion.loader import load_all_raw, get_table_stats
from validation.expectations import validate_all
from validation.reporter import save_html_report, log_validation_run


# ══════════════════════════════════════════════════════════════════════════════
# TASKS
# ══════════════════════════════════════════════════════════════════════════════

@task(
    name="extract-all-sources",
    retries=config.PREFECT_RETRIES,
    retry_delay_seconds=config.PREFECT_RETRY_DELAY,
)
def task_extract() -> dict[str, pd.DataFrame]:
    """Extract from all sources: Open Meteo API + synthetic e-commerce data."""
    log = get_run_logger()
    log.info("Starting extraction from all sources…")
    data = extract_all()
    log.info(f"Extracted {len(data)} tables: {list(data.keys())}")
    return data


@task(name="validate-raw-data")
def task_validate(data: dict[str, pd.DataFrame], run_id: str) -> dict:
    """Run Great Expectations suites on all raw DataFrames."""
    log = get_run_logger()
    log.info("Running Great Expectations validation…")

    results = validate_all(data)

    # Save HTML report
    report_path = save_html_report(results, run_id)
    log_validation_run(results, run_id)

    failed_tables = [t for t, r in results.items() if not r.get("all_passed", True)]
    if failed_tables:
        log.warning(f"Validation failures in: {failed_tables}")
    else:
        log.info("All validation checks passed.")

    return results


@task(name="load-raw-to-duckdb", retries=2)
def task_load_raw() -> dict[str, int]:
    """Load raw Parquet files into DuckDB raw.* schema."""
    log = get_run_logger()
    log.info("Loading raw data into DuckDB…")
    counts = load_all_raw()
    for table, n in counts.items():
        log.info(f"  raw.{table}: {n:,} rows")
    return counts


@task(name="run-dbt-transformations", retries=1)
def task_dbt_run() -> dict:
    """Execute dbt run + dbt test inside the dbt_project directory."""
    log = get_run_logger()
    log.info("Running dbt transformations…")

    results = {"run": None, "test": None}

    # dbt run
    dbt_run = subprocess.run(
        ["dbt", "run", "--profiles-dir", ".", "--project-dir", "."],
        cwd=config.DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    results["run"] = {
        "returncode": dbt_run.returncode,
        "stdout": dbt_run.stdout[-3000:],  # last 3k chars
    }
    if dbt_run.returncode != 0:
        log.error(f"dbt run failed:\n{dbt_run.stdout}\n{dbt_run.stderr}")
        raise RuntimeError("dbt run failed — check logs above.")
    log.info("dbt run: ✓")

    # dbt test
    dbt_test = subprocess.run(
        ["dbt", "test", "--profiles-dir", ".", "--project-dir", "."],
        cwd=config.DBT_PROJECT_DIR,
        capture_output=True,
        text=True,
    )
    results["test"] = {
        "returncode": dbt_test.returncode,
        "stdout": dbt_test.stdout[-3000:],
    }
    if dbt_test.returncode != 0:
        log.warning(f"dbt test failures:\n{dbt_test.stdout}")
        # Non-fatal — log but don't raise (some tests may intentionally flag known issues)
    else:
        log.info("dbt test: ✓")

    return results


@task(name="collect-pipeline-stats")
def task_collect_stats() -> dict:
    """Query DuckDB for row counts across all schemas."""
    log = get_run_logger()
    stats_df = get_table_stats()
    stats = stats_df.to_dict(orient="records")
    for row in stats:
        log.info(f"  {row['schema']}.{row['table']}: {row['row_count']:,} rows")
    return {"tables": stats}


@task(name="log-pipeline-run")
def task_log_run(run_id: str, summary: dict):
    """Write a structured run log entry to JSONL."""
    import json
    record = {
        "run_id":    run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **summary,
    }
    with open(config.RUN_LOG_PATH, "a") as f:
        f.write(json.dumps(record) + "\n")


# ══════════════════════════════════════════════════════════════════════════════
# FLOW
# ══════════════════════════════════════════════════════════════════════════════

@flow(
    name="etl-pipeline",
    description="Extract → Validate (GE) → Load (DuckDB) → Transform (dbt)",
)
def etl_pipeline(fail_on_validation_errors: bool = False) -> dict:
    """
    Main ETL pipeline.

    Parameters
    ----------
    fail_on_validation_errors : bool
        If True, halt the pipeline when GE validation failures are detected.
        If False (default), log warnings but continue.
    """
    run_id = str(uuid.uuid4())[:12]
    log = get_run_logger()
    log.info(f"ETL pipeline started | run_id={run_id}")

    # ── 1. Extract ────────────────────────────────────────────────────────────
    data = task_extract()

    # ── 2. Validate (can run while extract completes) ─────────────────────────
    validation_results = task_validate(data, run_id)

    # Optional hard stop on validation failure
    if fail_on_validation_errors:
        failed = [t for t, r in validation_results.items() if not r.get("all_passed", True)]
        if failed:
            raise ValueError(
                f"Pipeline halted: validation failures in {failed}. "
                f"Set fail_on_validation_errors=False to continue anyway."
            )

    # ── 3. Load raw into DuckDB ───────────────────────────────────────────────
    raw_counts = task_load_raw()

    # ── 4. Transform with dbt ─────────────────────────────────────────────────
    dbt_results = task_dbt_run()

    # ── 5. Collect stats ──────────────────────────────────────────────────────
    stats = task_collect_stats()

    # ── 6. Build summary and log ──────────────────────────────────────────────
    val_passed = sum(r.get("passed", 0) for r in validation_results.values())
    val_total  = sum(r.get("total_checks", 0) for r in validation_results.values())

    summary = {
        "status":          "success" if dbt_results["run"]["returncode"] == 0 else "partial",
        "rows_extracted":  {t: len(df) for t, df in data.items()},
        "rows_loaded":     raw_counts,
        "validation":      {"passed": val_passed, "total": val_total},
        "dbt_run_ok":      dbt_results["run"]["returncode"] == 0,
        "dbt_test_ok":     dbt_results["test"]["returncode"] == 0,
        "warehouse_tables": stats["tables"],
    }

    task_log_run(run_id, summary)

    log.info(
        f"Pipeline complete | "
        f"validation={val_passed}/{val_total} | "
        f"dbt={'✓' if summary['dbt_run_ok'] else '✗'}"
    )

    return summary


if __name__ == "__main__":
    import json
    result = etl_pipeline(fail_on_validation_errors=False)
    print("\n── ETL Pipeline Summary ──")
    print(json.dumps(result, indent=2, default=str))
