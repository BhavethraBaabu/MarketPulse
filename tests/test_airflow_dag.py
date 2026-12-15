"""
Tests for the MarketPulse Airflow DAG.

Unit tests: load the DAG via importlib and inspect structure.
No Airflow scheduler or metadata database is required.
"""

import importlib.util
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DAG_FILE = PROJECT_ROOT / "airflow" / "dags" / "marketpulse_pipeline.py"

EXPECTED_TASK_IDS = {
    "fetch_stock_data",
    "validate_stock_data",
    "load_postgres",
    "run_sql_analytics",
    "run_quality_checks",
    "produce_kafka_events",
    "consume_kafka_events",
    "run_spark",
    "dbt_debug",
    "dbt_run",
    "dbt_test",
    "verify_analytics",
    "generate_monitoring",
    "check_data_freshness",
}


# ---------------------------------------------------------------------------
# Fixture — load DAG module
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def dag_module():
    """Load the DAG file as a Python module."""
    if not DAG_FILE.exists():
        pytest.fail(f"DAG file not found: {DAG_FILE}")

    spec = importlib.util.spec_from_file_location("marketpulse_pipeline", DAG_FILE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def dag(dag_module):
    return dag_module.dag


# ---------------------------------------------------------------------------
# DAG loading
# ---------------------------------------------------------------------------


def test_dag_file_exists():
    assert DAG_FILE.exists(), f"DAG file missing: {DAG_FILE}"


def test_dag_loads_without_import_error(dag_module):
    assert hasattr(dag_module, "dag"), "Module must expose a 'dag' variable."


def test_dag_id(dag):
    assert dag.dag_id == "marketpulse_stock_pipeline"


def test_dag_has_correct_schedule(dag):
    # Airflow 3.x removed schedule_interval; check the timetable class instead.
    # schedule=None results in a NullTimetable (manual-trigger-only DAG).
    timetable_name = dag.timetable.__class__.__name__
    assert timetable_name == "NullTimetable", (
        f"Expected NullTimetable (schedule=None), got {timetable_name}"
    )


def test_dag_catchup_disabled(dag):
    assert dag.catchup is False


def test_dag_max_active_runs(dag):
    assert dag.max_active_runs == 1


def test_dag_has_marketpulse_tag(dag):
    assert "marketpulse" in dag.tags


# ---------------------------------------------------------------------------
# Task definitions
# ---------------------------------------------------------------------------


def test_dag_has_14_tasks(dag):
    assert len(dag.tasks) == 14, (
        f"Expected 14 tasks, got {len(dag.tasks)}: {[t.task_id for t in dag.tasks]}"
    )


def test_all_expected_tasks_present(dag):
    actual = {t.task_id for t in dag.tasks}
    missing = EXPECTED_TASK_IDS - actual
    extra = actual - EXPECTED_TASK_IDS
    assert not missing, f"Missing tasks: {missing}"
    assert not extra, f"Unexpected tasks: {extra}"


def test_all_tasks_are_bash_operators(dag):
    for task in dag.tasks:
        assert task.__class__.__name__ == "BashOperator", (
            f"Task {task.task_id} is {task.__class__.__name__}, expected BashOperator"
        )


def test_default_retries(dag):
    for task in dag.tasks:
        # generate_monitoring uses trigger_rule=all_done; retries still from default_args
        assert task.retries == 2, (
            f"Task {task.task_id} has retries={task.retries}, expected 2"
        )


# ---------------------------------------------------------------------------
# Task dependencies
# ---------------------------------------------------------------------------


def _task(dag, task_id):
    for t in dag.tasks:
        if t.task_id == task_id:
            return t
    pytest.fail(f"Task not found: {task_id}")


def _downstream_ids(task):
    return {t.task_id for t in task.downstream_list}


def _upstream_ids(task):
    return {t.task_id for t in task.upstream_list}


def test_fetch_has_no_upstream(dag):
    assert _upstream_ids(_task(dag, "fetch_stock_data")) == set()


def test_validate_depends_on_fetch(dag):
    assert "fetch_stock_data" in _upstream_ids(_task(dag, "validate_stock_data"))


def test_load_postgres_depends_on_validate(dag):
    assert "validate_stock_data" in _upstream_ids(_task(dag, "load_postgres"))


def test_sql_analytics_depends_on_load(dag):
    assert "load_postgres" in _upstream_ids(_task(dag, "run_sql_analytics"))


def test_quality_checks_depends_on_analytics(dag):
    assert "run_sql_analytics" in _upstream_ids(_task(dag, "run_quality_checks"))


def test_produce_kafka_depends_on_quality(dag):
    assert "run_quality_checks" in _upstream_ids(_task(dag, "produce_kafka_events"))


def test_consume_kafka_depends_on_produce(dag):
    assert "produce_kafka_events" in _upstream_ids(_task(dag, "consume_kafka_events"))


def test_spark_depends_on_consume(dag):
    assert "consume_kafka_events" in _upstream_ids(_task(dag, "run_spark"))


def test_dbt_debug_depends_on_spark(dag):
    assert "run_spark" in _upstream_ids(_task(dag, "dbt_debug"))


def test_dbt_run_depends_on_debug(dag):
    assert "dbt_debug" in _upstream_ids(_task(dag, "dbt_run"))


def test_dbt_test_depends_on_run(dag):
    assert "dbt_run" in _upstream_ids(_task(dag, "dbt_test"))


def test_verify_depends_on_dbt_test(dag):
    assert "dbt_test" in _upstream_ids(_task(dag, "verify_analytics"))


def test_monitoring_upstream_is_verify_analytics(dag):
    assert "verify_analytics" in _upstream_ids(_task(dag, "generate_monitoring"))


def test_freshness_depends_on_monitoring(dag):
    assert "generate_monitoring" in _upstream_ids(_task(dag, "check_data_freshness"))


def test_freshness_is_last_task(dag):
    assert _downstream_ids(_task(dag, "check_data_freshness")) == set()


def test_no_cycles(dag):
    """Verify the DAG is acyclic by checking topological sort works."""
    visited = set()
    stack = set()

    def dfs(task_id):
        visited.add(task_id)
        stack.add(task_id)
        t = _task(dag, task_id)
        for downstream in t.downstream_list:
            if downstream.task_id not in visited:
                dfs(downstream.task_id)
            elif downstream.task_id in stack:
                pytest.fail(f"Cycle detected involving task: {downstream.task_id}")
        stack.discard(task_id)

    for task in dag.tasks:
        if task.task_id not in visited:
            dfs(task.task_id)


# ---------------------------------------------------------------------------
# Required configuration
# ---------------------------------------------------------------------------


def test_python_bin_path_configured(dag_module):
    assert dag_module.PYTHON_BIN is not None
    # Path points to the MarketPulse venv
    assert "venv" in str(dag_module.PYTHON_BIN)


def test_dbt_bin_path_configured(dag_module):
    assert dag_module.DBT_BIN is not None
    assert "venv" in str(dag_module.DBT_BIN)


def test_project_root_resolves_correctly(dag_module):
    root = dag_module.PROJECT_ROOT
    assert (root / "dbt" / "marketpulse_dbt").exists(), (
        f"PROJECT_ROOT {root} does not contain dbt/marketpulse_dbt"
    )
    assert (root / "streaming" / "producer.py").exists()
