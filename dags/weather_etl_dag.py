"""Hourly OpenWeather ETL DAG using TaskFlow API, staging files, and PostgreSQL upsert."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from include.weather_etl import (
    extract_all_cities,
    load_staged_file_to_postgres,
    parse_cities,
    transform_raw_file,
    validate_staged_file,
)

logger = logging.getLogger(__name__)


def notify_task_failure(context: dict) -> None:
    """Log structured failure context (hook point for Slack/email alerting)."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    logger.error(
        "TASK FAILURE | dag_id=%s task_id=%s run_id=%s try=%s error=%s",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        getattr(ti, "try_number", "unknown"),
        exc,
    )


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="openweather_etl_dag_pipeline",
    default_args=default_args,
    description="Multi-city OpenWeather ETL pipeline with DQ checks and Postgres upsert",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["weather", "etl", "postgres", "data-quality"],
)
def openweather_etl_dag():
    """Orchestrate extract -> transform -> validate -> load."""

    @task
    def extract_weather() -> str:
        context = get_current_context()
        api_key = os.environ.get("OPENWEATHER_API_KEY")
        cities = parse_cities(os.environ.get("WEATHER_CITIES"))
        effective_run_id = context.get("run_id") or "manual"
        return extract_all_cities(
            cities=cities,
            api_key=api_key or "",
            run_id=effective_run_id,
        )

    @task
    def transform_weather(raw_file_path: str) -> str:
        return transform_raw_file(raw_file_path=raw_file_path)

    @task
    def validate_weather(staged_file_path: str) -> str:
        return validate_staged_file(staged_file_path=staged_file_path)

    @task
    def load_weather(validated_file_path: str) -> int:
        return load_staged_file_to_postgres(staged_file_path=validated_file_path)

    raw_path = extract_weather()
    staged_path = transform_weather(raw_path)
    validated_path = validate_weather(staged_path)
    load_weather(validated_path)


openweather_etl_dag()
