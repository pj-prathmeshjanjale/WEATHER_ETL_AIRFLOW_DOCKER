"""Core Extract, Transform, Validate, and Load logic for OpenWeather ETL."""

from __future__ import annotations

import json
import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

OPENWEATHER_BASE_URL = "https://api.openweathermap.org/data/2.5/weather"
DEFAULT_CITIES = ("London", "Mumbai", "New York", "Tokyo", "Singapore")
DEFAULT_SQL_PATH = "/opt/airflow/sql/init_weather_db.sql"
PLACEHOLDER_KEY = "your_openweather_api_key_here"

REQUIRED_RECORD_FIELDS = (
    "city",
    "temp_c",
    "humidity",
    "weather_main",
    "observed_at",
)

UPSERT_WEATHER_SQL = """
INSERT INTO weather_dw.weather_observations (
    city,
    country,
    latitude,
    longitude,
    temp_c,
    feels_like_c,
    humidity,
    pressure_hpa,
    wind_speed_ms,
    weather_main,
    weather_description,
    observed_at,
    ingested_at
)
VALUES (
    %(city)s,
    %(country)s,
    %(latitude)s,
    %(longitude)s,
    %(temp_c)s,
    %(feels_like_c)s,
    %(humidity)s,
    %(pressure_hpa)s,
    %(wind_speed_ms)s,
    %(weather_main)s,
    %(weather_description)s,
    %(observed_at)s,
    %(ingested_at)s
)
ON CONFLICT (city, observed_at) DO UPDATE SET
    country = EXCLUDED.country,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    temp_c = EXCLUDED.temp_c,
    feels_like_c = EXCLUDED.feels_like_c,
    humidity = EXCLUDED.humidity,
    pressure_hpa = EXCLUDED.pressure_hpa,
    wind_speed_ms = EXCLUDED.wind_speed_ms,
    weather_main = EXCLUDED.weather_main,
    weather_description = EXCLUDED.weather_description,
    ingested_at = EXCLUDED.ingested_at;
"""


def parse_cities(raw_cities: str | None) -> list[str]:
    """Parse a comma-separated city list from configuration."""
    source = raw_cities if raw_cities is not None else ",".join(DEFAULT_CITIES)
    cities = [city.strip() for city in source.split(",") if city.strip()]
    if not cities:
        raise ValueError("WEATHER_CITIES must contain at least one city name.")
    return cities


def validate_api_key(api_key: str | None) -> str:
    """Validate that an OpenWeather API key is configured and not a placeholder."""
    if not api_key or not api_key.strip() or api_key.strip() == PLACEHOLDER_KEY:
        raise ValueError(
            "OPENWEATHER_API_KEY is missing or still set to the placeholder value. "
            "Set a valid API key in your .env file."
        )
    return api_key.strip()


def sanitize_run_id(run_id: str) -> str:
    """Make an Airflow run_id safe for use as a filename component."""
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id)


def fetch_city_weather(
    city: str,
    api_key: str,
    timeout: int = 30,
) -> dict[str, Any]:
    """Fetch current weather JSON for a single city in metric units."""
    import requests

    params = {
        "q": city,
        "appid": validate_api_key(api_key),
        "units": "metric",
    }
    response = requests.get(OPENWEATHER_BASE_URL, params=params, timeout=timeout)
    response.raise_for_status()
    return response.json()


def save_json_file(payload: Any, output_path: str) -> str:
    """Persist JSON data to disk and return the resolved path string."""
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return str(target)


def extract_all_cities(
    cities: list[str],
    api_key: str,
    run_id: str,
    raw_dir: str = "/opt/airflow/data/raw",
    timeout: int = 30,
) -> str:
    """Extract weather payloads for all configured cities and stage raw JSON on disk."""
    validated_key = validate_api_key(api_key)
    payloads: list[dict[str, Any]] = []

    for city in cities:
        logger.info("Fetching weather for city=%s", city)
        payloads.append(fetch_city_weather(city, validated_key, timeout=timeout))

    filename = f"weather_{sanitize_run_id(run_id)}.json"
    raw_path = os.path.join(raw_dir, filename)
    saved_path = save_json_file(payloads, raw_path)
    logger.info("Staged %d raw payloads at %s", len(payloads), saved_path)
    return saved_path


def transform_weather_payload(
    raw_data: dict[str, Any],
    ingested_at: str | None = None,
) -> dict[str, Any]:
    """Normalize a single OpenWeather API response into a warehouse row dict."""
    main = raw_data.get("main") or {}
    wind = raw_data.get("wind") or {}
    coord = raw_data.get("coord") or {}
    sys_info = raw_data.get("sys") or {}
    weather_list = raw_data.get("weather") or [{}]
    weather = weather_list[0] if weather_list else {}

    dt_epoch = raw_data.get("dt")
    observed_at = (
        datetime.fromtimestamp(dt_epoch, tz=timezone.utc).isoformat()
        if dt_epoch is not None
        else None
    )
    ingest_ts = ingested_at or datetime.now(tz=timezone.utc).isoformat()

    temp_c = main.get("temp")
    feels_like_c = main.get("feels_like")
    wind_speed = wind.get("speed")

    return {
        "city": raw_data.get("name"),
        "country": sys_info.get("country"),
        "latitude": coord.get("lat"),
        "longitude": coord.get("lon"),
        "temp_c": round(float(temp_c), 2) if temp_c is not None else None,
        "feels_like_c": (
            round(float(feels_like_c), 2) if feels_like_c is not None else None
        ),
        "humidity": int(main["humidity"]) if main.get("humidity") is not None else None,
        "pressure_hpa": (
            int(main["pressure"]) if main.get("pressure") is not None else None
        ),
        "wind_speed_ms": round(float(wind_speed), 2) if wind_speed is not None else None,
        "weather_main": weather.get("main"),
        "weather_description": weather.get("description"),
        "observed_at": observed_at,
        "ingested_at": ingest_ts,
    }


def transform_raw_file(
    raw_file_path: str,
    staged_dir: str = "/opt/airflow/data/staged",
) -> str:
    """Read staged raw JSON payloads, transform them, and write normalized JSON."""
    raw_path = Path(raw_file_path)
    payloads = json.loads(raw_path.read_text(encoding="utf-8"))
    if not isinstance(payloads, list):
        raise ValueError("Raw weather payload file must contain a JSON array.")

    ingested_at = datetime.now(tz=timezone.utc).isoformat()
    records = [
        transform_weather_payload(item, ingested_at=ingested_at) for item in payloads
    ]

    staged_path = os.path.join(staged_dir, raw_path.name)
    saved_path = save_json_file(records, staged_path)
    logger.info("Staged %d transformed records at %s", len(records), saved_path)
    return saved_path


def validate_weather_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Run schema and range data-quality checks before loading to PostgreSQL."""
    if not records:
        raise ValueError("Data quality check failed: record batch is empty.")

    errors: list[str] = []
    for idx, rec in enumerate(records):
        label = f"record[{idx}] ({rec.get('city') or 'unknown'})"

        for field in REQUIRED_RECORD_FIELDS:
            value = rec.get(field)
            if value is None or (isinstance(value, str) and not value.strip()):
                errors.append(f"{label}: missing required field '{field}'")

        temp_c = rec.get("temp_c")
        if temp_c is not None and not (-90.0 <= temp_c <= 60.0):
            errors.append(f"{label}: temp_c={temp_c} out of range [-90, 60]")

        humidity = rec.get("humidity")
        if humidity is not None and not (0 <= humidity <= 100):
            errors.append(f"{label}: humidity={humidity} out of range [0, 100]")

        pressure_hpa = rec.get("pressure_hpa")
        if pressure_hpa is not None and not (800 <= pressure_hpa <= 1100):
            errors.append(
                f"{label}: pressure_hpa={pressure_hpa} out of range [800, 1100]"
            )

        wind_speed_ms = rec.get("wind_speed_ms")
        if wind_speed_ms is not None and wind_speed_ms < 0:
            errors.append(f"{label}: wind_speed_ms={wind_speed_ms} cannot be negative")

        observed_at = rec.get("observed_at")
        if observed_at:
            try:
                datetime.fromisoformat(observed_at)
            except ValueError:
                errors.append(f"{label}: invalid ISO-8601 observed_at='{observed_at}'")

    if errors:
        raise ValueError("Data quality checks failed:\n- " + "\n- ".join(errors))

    return records


def validate_staged_file(staged_file_path: str) -> str:
    """Validate transformed JSON records stored at staged_file_path."""
    records = json.loads(Path(staged_file_path).read_text(encoding="utf-8"))
    if not isinstance(records, list):
        raise ValueError("Staged weather file must contain a JSON array.")
    validate_weather_records(records)
    logger.info("Data quality checks passed for %d records", len(records))
    return staged_file_path


def get_postgres_conn_kwargs() -> dict[str, Any]:
    """Read PostgreSQL connection settings from environment variables."""
    return {
        "host": os.environ.get("POSTGRES_HOST", "postgres"),
        "port": int(os.environ.get("POSTGRES_PORT", "5432")),
        "dbname": os.environ.get("POSTGRES_DB", "airflow"),
        "user": os.environ.get("POSTGRES_USER", "airflow"),
        "password": os.environ.get("POSTGRES_PASSWORD", ""),
    }


def upsert_weather_records(
    records: list[dict[str, Any]],
    conn_kwargs: dict[str, Any],
    sql_init_path: str = DEFAULT_SQL_PATH,
) -> int:
    """Idempotently upsert validated weather records into PostgreSQL."""
    import psycopg2
    from psycopg2.extras import execute_batch

    if not records:
        return 0

    init_sql = Path(sql_init_path).read_text(encoding="utf-8")

    with psycopg2.connect(**conn_kwargs) as conn:
        with conn.cursor() as cur:
            cur.execute(init_sql)
            execute_batch(cur, UPSERT_WEATHER_SQL, records, page_size=50)

    logger.info("Upserted %d weather observations into PostgreSQL", len(records))
    return len(records)


def load_staged_file_to_postgres(
    staged_file_path: str,
    conn_kwargs: dict[str, Any] | None = None,
    sql_init_path: str = DEFAULT_SQL_PATH,
) -> int:
    """Read a validated staged JSON file and upsert rows into PostgreSQL."""
    records = json.loads(Path(staged_file_path).read_text(encoding="utf-8"))
    if not isinstance(records, list):
        raise ValueError("Staged weather file must contain a JSON array.")
    resolved_conn = conn_kwargs or get_postgres_conn_kwargs()
    return upsert_weather_records(
        records=records,
        conn_kwargs=resolved_conn,
        sql_init_path=sql_init_path,
    )
