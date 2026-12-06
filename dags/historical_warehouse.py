from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_seven_day_backfill(**context: object) -> dict[str, str]:
    from simulator.runner import run_backfill_to_files

    logical_date = context["logical_date"]
    if not isinstance(logical_date, datetime):
        raise ValueError("Airflow logical_date must be a datetime")
    logical_utc = logical_date.astimezone(timezone.utc)
    run_id = f"backfill-7d-{logical_utc:%Y%m%dT%H%M%SZ}"
    output_dir = Path(
        os.environ.get("BACKFILL_OUTPUT_DIR", "/opt/airflow/data/generated")
    )
    events_path = output_dir / f"{run_id}.jsonl"
    manifest_path = output_dir / f"{run_id}.manifest.json"
    manifest = run_backfill_to_files(
        output_path=events_path,
        manifest_path=manifest_path,
        seed=42,
        run_id=run_id,
        start_time=datetime(2026, 11, 23, 17, tzinfo=timezone.utc),
        days=7,
    )
    if manifest["total_events"] != 201_600:
        raise ValueError(
            "Seven-day simulator backfill must contain 201600 events; "
            f"got {manifest['total_events']}"
        )
    return {
        "run_id": run_id,
        "events_path": str(events_path),
        "manifest_path": str(manifest_path),
    }


def load_backfill_into_warehouse(**context: object) -> dict[str, object]:
    from etl.historical import run_historical_etl

    task_instance = context["ti"]
    file_paths = task_instance.xcom_pull(task_ids="generate_backfill")
    if not isinstance(file_paths, dict):
        raise ValueError("Backfill task did not return its generated file paths")
    report = run_historical_etl(
        Path(file_paths["events_path"]),
        Path(file_paths["manifest_path"]),
    )
    print(json.dumps(report, indent=2))
    return report


with DAG(
    dag_id="t6_historical_warehouse",
    description="Generate seven days of irrigation telemetry and load the warehouse.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "pidc3b", "retries": 1},
    tags=["pid-c-3b", "historical", "warehouse"],
) as dag:
    generate_task = PythonOperator(
        task_id="generate_backfill",
        python_callable=generate_seven_day_backfill,
    )
    load_task = PythonOperator(
        task_id="load_warehouse",
        python_callable=load_backfill_into_warehouse,
    )

    generate_task >> load_task
