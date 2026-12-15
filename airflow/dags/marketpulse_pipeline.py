"""
MarketPulse — End-to-End Data Pipeline DAG

Orchestrates 14 tasks in dependency order:

  Task 1  fetch_stock_data        – incremental yfinance ingestion
  Task 2  validate_stock_data     – raw CSV validation
  Task 3  load_postgres           – upsert CSV into stock_prices
  Task 4  run_sql_analytics       – refresh stock_daily_metrics
  Task 5  run_quality_checks      – SQL quality gate
  Task 6  produce_kafka_events    – publish events to stock-prices topic
  Task 7  consume_kafka_events    – process events back into PostgreSQL
  Task 8  run_spark               – PySpark transformations → Parquet
  Task 9  dbt_debug               – verify dbt profile + connection
  Task 10 dbt_run                 – build dbt mart models
  Task 11 dbt_test                – run dbt schema + custom tests
  Task 12 verify_analytics        – final analytics verification
  Task 13 generate_monitoring     – quality monitoring report + history CSV
  Task 14 check_data_freshness    – data freshness report (NYSE holiday-aware)

Trigger: Manual (schedule=None)
Retries: 2 per task with 2-minute backoff (default_args)
"""

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


# ---------------------------------------------------------------------------
# Paths — resolved relative to this file's location
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

PYTHON_BIN = PROJECT_ROOT / "venv" / "bin" / "python"
DBT_BIN = PROJECT_ROOT / "venv" / "bin" / "dbt"

PSQL_BIN = os.environ.get(
    "PSQL_BIN",
    "/opt/homebrew/opt/postgresql@17/bin/psql",
)

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt" / "marketpulse_dbt"
DATABASE_NAME = "marketpulse"

# ---------------------------------------------------------------------------
# Default arguments
# ---------------------------------------------------------------------------

default_args = {
    "owner": "marketpulse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}

# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

with DAG(
    dag_id="marketpulse_stock_pipeline",
    description=(
        "End-to-end stock data pipeline: "
        "ingestion → PostgreSQL → Kafka → Spark → dbt → monitoring"
    ),
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Manual trigger only
    catchup=False,
    max_active_runs=1,
    tags=["marketpulse", "data-engineering", "kafka", "spark", "dbt"],
) as dag:
    # ------------------------------------------------------------------
    # Task 1 — Incremental data ingestion from yfinance
    # ------------------------------------------------------------------
    fetch_stock_data = BashOperator(
        task_id="fetch_stock_data",
        bash_command=(
            f"cd {PROJECT_ROOT} && {PYTHON_BIN} ingestion/incremental_fetch.py"
        ),
        execution_timeout=timedelta(minutes=10),
    )

    # ------------------------------------------------------------------
    # Task 2 — Validate raw CSV
    # ------------------------------------------------------------------
    validate_stock_data = BashOperator(
        task_id="validate_stock_data",
        bash_command=(f"cd {PROJECT_ROOT} && {PYTHON_BIN} ingestion/validate_data.py"),
    )

    # ------------------------------------------------------------------
    # Task 3 — Load validated data into PostgreSQL
    # ------------------------------------------------------------------
    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=(f"cd {PROJECT_ROOT} && {PYTHON_BIN} database/load_data.py"),
        execution_timeout=timedelta(minutes=10),
    )

    # ------------------------------------------------------------------
    # Task 4 — Refresh SQL analytics (stock_daily_metrics)
    # ------------------------------------------------------------------
    run_sql_analytics = BashOperator(
        task_id="run_sql_analytics",
        bash_command=(
            f"{PSQL_BIN} {DATABASE_NAME} "
            f"-v ON_ERROR_STOP=1 "
            f"-f {PROJECT_ROOT}/transformations/daily_stock_metrics.sql"
        ),
    )

    # ------------------------------------------------------------------
    # Task 5 — SQL quality gate
    # ------------------------------------------------------------------
    run_quality_checks = BashOperator(
        task_id="run_quality_checks",
        bash_command=(
            f"{PSQL_BIN} {DATABASE_NAME} "
            f"-v ON_ERROR_STOP=1 "
            f"-f {PROJECT_ROOT}/transformations/quality_checks.sql"
        ),
    )

    # ------------------------------------------------------------------
    # Task 6 — Produce events to Kafka (last 7 days)
    # ------------------------------------------------------------------
    produce_kafka_events = BashOperator(
        task_id="produce_kafka_events",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m streaming.producer "
            f"--since $(date -v-7d +%Y-%m-%d 2>/dev/null || date -d '7 days ago' +%Y-%m-%d)"
        ),
        execution_timeout=timedelta(minutes=5),
    )

    # ------------------------------------------------------------------
    # Task 7 — Consume events from Kafka into PostgreSQL
    # ------------------------------------------------------------------
    consume_kafka_events = BashOperator(
        task_id="consume_kafka_events",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} -m streaming.consumer --max-messages 500"
        ),
        execution_timeout=timedelta(minutes=10),
    )

    # ------------------------------------------------------------------
    # Task 8 — PySpark transformations → Parquet
    # ------------------------------------------------------------------
    run_spark = BashOperator(
        task_id="run_spark",
        bash_command=(
            f"cd {PROJECT_ROOT} && {PYTHON_BIN} spark/stock_transformations.py"
        ),
        execution_timeout=timedelta(minutes=15),
        env={
            "JAVA_HOME": os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@21"),
        },
    )

    # ------------------------------------------------------------------
    # Task 9 — dbt debug (profile + connection check)
    # ------------------------------------------------------------------
    dbt_debug = BashOperator(
        task_id="dbt_debug",
        bash_command=(f"cd {DBT_PROJECT_DIR} && {DBT_BIN} debug"),
    )

    # ------------------------------------------------------------------
    # Task 10 — dbt run (build/refresh models)
    # ------------------------------------------------------------------
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(f"cd {DBT_PROJECT_DIR} && {DBT_BIN} run"),
        execution_timeout=timedelta(minutes=10),
    )

    # ------------------------------------------------------------------
    # Task 11 — dbt test (schema + custom tests)
    # ------------------------------------------------------------------
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(f"cd {DBT_PROJECT_DIR} && {DBT_BIN} test"),
    )

    # ------------------------------------------------------------------
    # Task 12 — Verify final analytics table
    # ------------------------------------------------------------------
    verify_analytics = BashOperator(
        task_id="verify_analytics",
        bash_command=(
            f"cd {PROJECT_ROOT} && {PYTHON_BIN} database/verify_analytics.py"
        ),
    )

    # ------------------------------------------------------------------
    # Task 13 — Generate quality monitoring report
    # ------------------------------------------------------------------
    generate_monitoring = BashOperator(
        task_id="generate_monitoring",
        bash_command=(f"cd {PROJECT_ROOT} && {PYTHON_BIN} quality/monitor_pipeline.py"),
        trigger_rule="all_done",  # Run even if upstream tasks fail (report failures)
    )

    # ------------------------------------------------------------------
    # Task 14 — Data freshness check (NYSE holiday-aware)
    # ------------------------------------------------------------------
    check_data_freshness = BashOperator(
        task_id="check_data_freshness",
        bash_command=(
            f"cd {PROJECT_ROOT} && {PYTHON_BIN} quality/data_freshness.py"
        ),
        trigger_rule="all_done",  # Run even if upstream tasks fail (report state)
    )

    # ------------------------------------------------------------------
    # Task dependency chain
    # ------------------------------------------------------------------
    (
        fetch_stock_data
        >> validate_stock_data
        >> load_postgres
        >> run_sql_analytics
        >> run_quality_checks
        >> produce_kafka_events
        >> consume_kafka_events
        >> run_spark
        >> dbt_debug
        >> dbt_run
        >> dbt_test
        >> verify_analytics
        >> generate_monitoring
        >> check_data_freshness
    )
