"""
scripts/deploy.py
Build and apply a Prefect scheduled deployment.

Run:  python scripts/deploy.py
Then: prefect worker start -p default-agent-pool
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from prefect.deployments import Deployment
from prefect.server.schemas.schedules import CronSchedule

import config
from pipelines.etl_pipeline import etl_pipeline


def deploy():
    deployment = Deployment.build_from_flow(
        flow=etl_pipeline,
        name="daily-etl",
        schedule=CronSchedule(cron=config.PIPELINE_CRON, timezone="UTC"),
        parameters={"fail_on_validation_errors": False},
        tags=["etl", "production"],
        description=(
            "Daily ETL: extract (Open Meteo + synthetic) → "
            "validate (GE) → load (DuckDB) → transform (dbt)"
        ),
    )
    deployment.apply()
    print(f"✓ Deployed 'daily-etl' — cron: {config.PIPELINE_CRON}")
    print("\nStart your worker with:")
    print("  prefect worker start -p default-agent-pool")


if __name__ == "__main__":
    deploy()
