# MarketPulse - Day 10: Airflow and dbt Integration

## Objective
Integrate dbt transformations and automated tests
into the existing Apache Airflow pipeline.

## Pipeline Tasks

1. fetch_stock_data
   - Downloads historical stock market data.

2. validate_stock_data
   - Validates downloaded records.

3. load_postgres
   - Loads data into PostgreSQL.

4. run_sql_analytics
   - Calculates stock analytics.

5. run_quality_checks
   - Executes SQL quality checks.

6. dbt_debug
   - Checks dbt project and database connectivity.

7. dbt_run
   - Executes staging and mart models.

8. dbt_test
   - Executes dbt data quality tests.

9. verify_analytics
   - Verifies the final analytics output.

## Technologies

- Python
- Apache Airflow
- PostgreSQL
- dbt Core
- SQL
- BashOperator

## Orchestration Features

- Sequential task dependencies
- Automatic retries
- Failure propagation
- dbt model execution
- Automated dbt testing
- Database verification

## Current Status

- Airflow DAG updated.
- dbt tasks integrated into the DAG.
- Runtime execution pending.
