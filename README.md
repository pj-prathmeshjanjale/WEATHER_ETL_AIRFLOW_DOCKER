# OpenWeather ETL Pipeline (Apache Airflow + PostgreSQL + Docker)

A containerized, hourly ETL data pipeline orchestrated with **Apache Airflow 2.10** (`LocalExecutor`), ingesting multi-city weather data from the **OpenWeatherMap API**, staging raw and transformed JSON payloads on disk, enforcing data-quality checks, and performing **idempotent upserts into PostgreSQL**.

## Architecture

```mermaid
flowchart LR
    API["OpenWeatherMap API<br/>(Metric Units, Multi-City)"] --> E["extract_weather<br/>Stage raw JSON"]
    E -->|file path via XCom| T["transform_weather<br/>Normalize + UTC observed_at"]
    T -->|file path via XCom| V["validate_weather<br/>Schema & range DQ checks"]
    V -->|file path via XCom| L["load_weather<br/>Idempotent UPSERT"]
    L --> PG[("PostgreSQL 16<br/>weather_dw.weather_observations")]
    PG --> VW["weather_dw.latest_city_weather<br/>(Analytical View)"]
```

## Key Features

- **Production-style Docker Compose stack:** Separate `postgres`, `airflow-init`, `airflow-webserver`, and `airflow-scheduler` containers running `LocalExecutor` (no SQLite / `SequentialExecutor`).
- **Secrets management:** API keys and credentials are loaded from environment variables (`.env`), never hardcoded in DAG code.
- **TaskFlow API DAG:** Clean `extract -> transform -> validate -> load` orchestration using `@dag` / `@task`.
- **Lean XCom design:** Raw and transformed JSON payloads are staged under `data/raw/` and `data/staged/`; only file paths are passed via XCom.
- **Data quality gates:** Validates required non-null fields, valid ISO-8601 observation timestamps, and physical ranges (temperature, humidity, pressure, wind speed) before loading.
- **Idempotency:** Uses the API observation timestamp (`dt` → UTC `observed_at`) and `ON CONFLICT (city, observed_at) DO UPDATE` so retries and reruns never create duplicates.
- **Failure visibility:** `on_failure_callback` logs structured task/run error context (ready to plug into Slack or email alerts).
- **Automated testing & CI:** Unit tests (`unittest` / `pytest`) covering parsing, transformation, validation, staging round-trips, and idempotent SQL, plus a GitHub Actions workflow.

## Project Structure

```text
WEATHER_ETL_AIRFLOW_DOCKER/
├── .github/workflows/ci.yml    # GitHub Actions syntax + pytest CI
├── dags/
│   └── weather_etl_dag.py      # Airflow TaskFlow DAG definition
├── include/
│   ├── __init__.py
│   └── weather_etl.py          # Reusable Extract/Transform/Validate/Load logic
├── sql/
│   └── init_weather_db.sql     # PostgreSQL schema, table, index, and view DDL
├── tests/
│   └── test_weather_etl.py     # Unit tests
├── data/                       # Staged raw/transformed JSON (gitignored)
├── .env.example                # Environment variable template
├── .dockerignore
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Quick Start

### 1. Configure environment variables

Copy `.env.example` to `.env` and set your **OpenWeatherMap API key** (plus strong passwords for local/shared setups):

**PowerShell (Windows):**
```powershell
Copy-Item .env.example .env
```

**Bash (Linux/macOS):**
```bash
cp .env.example .env
```

Edit `.env`:
```env
OPENWEATHER_API_KEY=your_real_openweather_api_key
WEATHER_CITIES=London,Mumbai,New York,Tokyo,Singapore
```

### 2. Build and start the stack

```bash
docker compose up --build -d
```

Check container status:
```bash
docker compose ps
```

### 3. Trigger the DAG

1. Open the Airflow UI at `http://localhost:8082`.
2. Log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from your `.env`.
3. Unpause **`openweather_etl_dag_pipeline`** and trigger a manual run (or wait for the `@hourly` schedule).

### 4. Query loaded data in PostgreSQL

```bash
docker exec -it weather_postgres psql -U airflow -d airflow -c "SELECT city, country, temp_c, humidity, wind_speed_ms, weather_main, observed_at FROM weather_dw.latest_city_weather ORDER BY city;"
```

Or check row counts over time:
```sql
SELECT city, COUNT(*) AS observations, MIN(observed_at) AS first_seen, MAX(observed_at) AS latest_seen
FROM weather_dw.weather_observations
GROUP BY city
ORDER BY city;
```

## Running Unit Tests

```bash
python -m unittest discover -s tests -v
```

Or with `pytest`:
```bash
pytest -v
```

## Screenshots

Add screenshots in a `docs/screenshots/` folder and link them here:

- **Airflow DAG Graph View:** `docs/screenshots/airflow_graph.png` *(shows the 4-task ETL flow)*
- **Airflow DAG Details:** *(shows green run history and durations)*

  ![Airflow DAG Details](docs/screenshots/airflow_details.png)

- **PostgreSQL Output:** `docs/screenshots/postgres_query.png` *(shows rows in `weather_dw.latest_city_weather`)*

> Tip: Crop out local filesystem paths or personal account details before committing screenshots.

## Roadmap / Cloud Extensions

- Add a GCS Bronze staging layer and load transformed tables into **Google BigQuery** (for a full GCP pipeline).
- Connect **Looker Studio** or **Streamlit** to visualize temperature/humidity trends across cities.
- Wire `notify_task_failure` to a Slack webhook or email alerting channel.
- Parameterize DAG retries/backfills and add Great Expectations or Soda checks for historical anomaly detection.

## Stopping the Stack

```bash
docker compose down
```

To also remove the persisted PostgreSQL volume:
```bash
docker compose down -v
```
