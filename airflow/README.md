# MarketPulse - Day 6: Airflow Orchestration

## Objective
Automate the MarketPulse stock market data engineering pipeline
using Apache Airflow.

## DAG
marketpulse_stock_pipeline

## Pipeline Tasks

1. fetch_stock_data
   - Downloads historical stock market data using yfinance.

2. validate_stock_data
   - Checks missing values, duplicate records, and invalid prices.

3. load_postgres
   - Loads stock data into PostgreSQL.

4. run_sql_analytics
   - Calculates daily returns, moving averages,
     volatility, and volume anomalies.

5. run_quality_checks
   - Executes SQL data quality checks.

6. verify_analytics
   - Verifies the analytics output.

## Airflow Features
- Task dependencies
- Automatic retries
- Retry delays
- Sequential task execution
- Failure propagation
- Manual pipeline triggering

## Current Status
- DAG source code created.
- Existing Python ingestion scripts connected.
- PostgreSQL loading connected.
- SQL transformations connected.
- Airflow installation pending.
- DAG execution pending.

## Execution
The DAG is configured for manual triggering.
Airflow runtime setup is required before execution.
