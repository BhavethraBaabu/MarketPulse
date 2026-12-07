from datetime import datetime, timedelta
from pathlib import Path
import os

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PYTHON_BIN = PROJECT_ROOT / "venv" / "bin" / "python"
DBT_BIN = PROJECT_ROOT / "venv" / "bin" / "dbt"

PSQL_BIN = os.environ.get(
    "PSQL_BIN",
    "/opt/homebrew/opt/postgresql@17/bin/psql"
)

DBT_PROJECT_DIR = PROJECT_ROOT / "dbt" / "marketpulse_dbt"

DATABASE_NAME = "marketpulse"

default_args = {
    "owner": "marketpulse",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="marketpulse_stock_pipeline",
    description="End-to-end stock data pipeline with PostgreSQL, dbt and Airflow",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["marketpulse", "data-engineering", "dbt"],
) as dag:

    fetch_stock_data = BashOperator(
        task_id="fetch_stock_data",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} ingestion/fetch_market_data.py"
        ),
    )

    validate_stock_data = BashOperator(
        task_id="validate_stock_data",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} ingestion/validate_data.py"
        ),
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} database/load_data.py"
        ),
    )

    run_sql_analytics = BashOperator(
        task_id="run_sql_analytics",
        bash_command=(
            f"{PSQL_BIN} {DATABASE_NAME} "
            f"-v ON_ERROR_STOP=1 "
            f"-f {PROJECT_ROOT}/transformations/daily_stock_metrics.sql"
        ),
    )

    run_quality_checks = BashOperator(
        task_id="run_quality_checks",
        bash_command=(
            f"{PSQL_BIN} {DATABASE_NAME} "
            f"-v ON_ERROR_STOP=1 "
            f"-f {PROJECT_ROOT}/transformations/quality_checks.sql"
        ),
    )

    dbt_debug = BashOperator(
        task_id="dbt_debug",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} debug"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} run"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} test"
        ),
    )

    verify_analytics = BashOperator(
        task_id="verify_analytics",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"{PYTHON_BIN} database/verify_analytics.py"
        ),
    )

    (
        fetch_stock_data
        >> validate_stock_data
        >> load_postgres
        >> run_sql_analytics
        >> run_quality_checks
        >> dbt_debug
        >> dbt_run
        >> dbt_test
        >> verify_analytics
    )
