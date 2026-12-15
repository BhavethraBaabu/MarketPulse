# MarketPulse

A production-style, end-to-end Data Engineering portfolio project.

---

## Project Overview

MarketPulse ingests historical stock market data for five tickers (AAPL, AMZN, GOOGL, MSFT, NVDA), processes it through a full modern data stack, and surfaces results on an interactive analytics dashboard.

---

## Architecture

```mermaid
flowchart TD
    A([yfinance API]) -->|historical OHLCV| B[incremental_fetch.py\ndata/raw/stock_prices.csv]
    B --> C[(PostgreSQL\npublic.stock_prices)]
    C -->|window functions / CTEs| D[(PostgreSQL\npublic.stock_daily_metrics)]
    D -->|read rows| E[Kafka Producer\nstreaming/producer.py]
    E -->|stock-prices topic| F[[Apache Kafka 4.4\nKRaft mode]]
    F -->|consume + validate| G[Kafka Consumer\nstreaming/consumer.py]
    G -->|ON CONFLICT upsert| C
    F -->|failed events| H[[stock-prices-dlq\nDead-Letter Queue]]
    C -->|read stock_prices| I[PySpark 4.0\nspark/stock_transformations.py]
    I -->|Parquet / Snappy| J[(data/processed/\nspark_stock_metrics/)]
    C -->|stg_stock_prices| K[dbt staging\nstg_stock_prices\nstg_stock_daily_metrics]
    D -->|stg_stock_daily_metrics| K
    K -->|mart model| L[(analytics.\nfct_stock_daily_metrics)]
    C -->|validate| M[Data Quality\nquality/validate_pipeline.py]
    L -->|monitor| M
    M -->|JSON + CSV| N[(data/quality_reports/)]
    L -->|JOIN stock_prices| O[Streamlit Dashboard\ndashboard/app.py]
    C -->|volume / OHLC| O

    P[[Airflow DAG\n13 tasks]] -.->|orchestrates| B
    P -.->|orchestrates| E
    P -.->|orchestrates| G
    P -.->|orchestrates| I
    P -.->|orchestrates| K
    P -.->|orchestrates| M

    style A fill:#f0f4ff,stroke:#4a6cf7
    style F fill:#fff3e0,stroke:#ff9800
    style H fill:#fce4ec,stroke:#e91e63
    style P fill:#e8f5e9,stroke:#43a047
    style O fill:#f3e5f5,stroke:#9c27b0
```

---

## Technology Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.13 |
| Data ingestion | yfinance, pandas |
| Database | PostgreSQL 17 (Homebrew) |
| SQL analytics | Window functions, CTEs |
| Event streaming | Apache Kafka 4.4 (KRaft), confluent-kafka |
| Batch processing | Apache Spark 4.0 / PySpark |
| Data transformation | dbt 1.13 (dbt-postgres) |
| Orchestration | Apache Airflow 3.0 |
| Dashboard | Streamlit 1.67, Plotly |
| Quality monitoring | Custom Python framework |
| Testing | pytest |
| Output format | Parquet (snappy) |

---

## Folder Structure

```
MarketPulse/
├── airflow/
│   └── dags/
│       └── marketpulse_pipeline.py   # 13-task Airflow DAG
├── dashboard/
│   └── app.py                        # Streamlit dashboard
├── data/
│   ├── raw/                          # CSV ingestion output (gitignored)
│   ├── processed/                    # Spark Parquet output (gitignored)
│   └── quality_reports/              # JSON / CSV monitoring reports
├── database/
│   ├── schema.sql                    # PostgreSQL table definitions
│   ├── load_data.py                  # CSV → PostgreSQL loader
│   └── verify_analytics.py          # Analytics verification
├── dbt/
│   └── marketpulse_dbt/
│       ├── models/
│       │   ├── staging/              # stg_stock_prices, stg_stock_daily_metrics
│       │   └── marts/                # fct_stock_daily_metrics
│       └── tests/                    # unique_stock_date.sql
├── ingestion/
│   ├── fetch_market_data.py         # Full historical fetch
│   ├── incremental_fetch.py         # Incremental fetch with overlap
│   └── validate_data.py             # CSV validation
├── quality/
│   ├── validate_pipeline.py         # PostgreSQL quality checks
│   ├── monitor_pipeline.py          # Monitoring + JSON/CSV reports
│   └── data_freshness.py            # Data freshness (NYSE holiday-aware)
├── spark/
│   └── stock_transformations.py     # PySpark analytics → Parquet
├── streaming/
│   ├── config.py                    # Kafka configuration
│   ├── create_topics.py             # Topic creation
│   ├── producer.py                  # Stock price event producer
│   ├── consumer.py                  # Event consumer + PostgreSQL upsert
│   └── dlq.py                       # Dead-letter queue handling
├── tests/
│   ├── test_spark_transformations.py  # 22 Spark tests
│   ├── test_dashboard.py              # 21 dashboard tests
│   ├── test_kafka.py                  # 29 Kafka tests
│   ├── test_airflow_dag.py            # 29 Airflow DAG tests
│   └── test_data_freshness.py         # 71 data freshness tests
├── transformations/
│   ├── daily_stock_metrics.sql      # Analytics SQL
│   ├── analysis_queries.sql         # Ad-hoc queries
│   └── quality_checks.sql           # Quality gate SQL
├── .env.example                     # Environment variable template
├── .gitignore
├── requirements.txt                 # MarketPulse venv dependencies
└── README.md
```

---

## Installation

### Prerequisites

- macOS (Apple Silicon or Intel)
- Python 3.12 or 3.13
- Homebrew
- Java 21 (for Spark): `brew install openjdk@21`
- PostgreSQL 17: `brew install postgresql@17`
- Kafka 4.4: `brew install kafka`

### 1. Clone the repository

```bash
git clone https://github.com/BhavethraBaabu/MarketPulse.git
cd MarketPulse
```

### 2. Create the MarketPulse virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure environment variables

```bash
cp .env.example .env
# Edit .env as needed (default works for local Homebrew PostgreSQL)
```

---

## PostgreSQL Setup

```bash
# Start PostgreSQL
brew services start postgresql@17

# Create the database
createdb marketpulse

# Create tables
psql marketpulse -f database/schema.sql

# Ingest historical data
python ingestion/fetch_market_data.py

# Load into PostgreSQL
python database/load_data.py

# Run SQL analytics
psql marketpulse -f transformations/daily_stock_metrics.sql
```

---

## Kafka Setup

```bash
# Start the Kafka broker (KRaft mode — no ZooKeeper required)
brew services start kafka

# Create topics
python -m streaming.create_topics

# Produce events (last 7 days)
python -m streaming.producer --since 2026-11-01

# Consume events (bounded run)
python -m streaming.consumer --max-messages 100
```

---

## Spark Setup

Spark runs locally — no cluster needed.

```bash
# Java must be on PATH
export JAVA_HOME=$(/usr/libexec/java_home)

# Run PySpark transformations
python spark/stock_transformations.py

# Output: data/processed/spark_stock_metrics/*.parquet
```

---

## dbt Execution

dbt is installed in the MarketPulse venv. The profile is at `~/.dbt/profiles.yml`.

```bash
cd dbt/marketpulse_dbt

# Verify connection
dbt debug

# Build models
dbt run

# Run tests
dbt test
```

---

## Airflow Setup

Airflow runs in a **separate** virtual environment to avoid dependency conflicts.

```bash
# Create the Airflow venv (Python 3.12 required)
python3.12 -m venv ~/airflow-venv
source ~/airflow-venv/bin/activate
pip install "apache-airflow==3.0.0" "apache-airflow-providers-standard" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.0/constraints-3.12.txt"

# Initialise the metadata database
export AIRFLOW_HOME=~/airflow-home
export AIRFLOW__CORE__DAGS_FOLDER=/path/to/MarketPulse/airflow/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////Users/yourname/airflow-home/airflow.db
airflow db migrate

# List DAGs
/Users/yourname/airflow-venv/bin/airflow dags list

# Trigger a full pipeline run
/Users/yourname/airflow-venv/bin/airflow dags test marketpulse_stock_pipeline
```

---

## Streamlit Dashboard

```bash
source venv/bin/activate
streamlit run dashboard/app.py
# Opens at http://localhost:8501
```

Features:
- Ticker and date range filters
- KPI summary cards (stocks, records, avg return, anomalies)
- Latest closing prices table
- Historical price chart
- Daily returns chart
- Moving average chart (MA-7 and MA-30 per stock)
- 30-day rolling volatility chart
- Trading volume chart with anomaly highlighting
- Volume anomaly scatter plot and table
- Normalised stock comparison chart
- Volatility comparison bar chart
- Raw data explorer

---

## Data Quality Monitoring

```bash
# Run quality checks directly
python quality/validate_pipeline.py

# Run with monitoring report (JSON + CSV history)
python quality/monitor_pipeline.py

# Reports saved to: data/quality_reports/
```

---

## Data Freshness Monitoring

Queries PostgreSQL to determine whether each ticker's data is current,
correctly accounting for US NYSE weekends and market holidays.

| Status | Meaning |
|--------|---------|
| `FRESH` | Latest date equals the expected trading day (0 days behind) |
| `STALE` | Latest date is behind by one or more trading days |
| `MISSING` | No rows in the database for the ticker |
| **`HEALTHY`** | All tickers are fresh |
| **`DEGRADED`** | At least one ticker is stale or missing |
| **`CRITICAL`** | All tickers are missing |

```bash
source venv/bin/activate
python quality/data_freshness.py
# Reports saved to: data/freshness_reports/
```

The Streamlit dashboard includes a **Data Freshness Monitor** section with
colour-coded per-ticker rows (green=FRESH, yellow=STALE, red=MISSING).
The Airflow DAG runs `check_data_freshness` as Task 14 (the final task).

---

## Testing

### MarketPulse venv tests (Spark, Dashboard, Kafka)

```bash
source venv/bin/activate
python -m pytest tests/test_spark_transformations.py tests/test_dashboard.py tests/test_kafka.py tests/test_data_freshness.py -v
```

### Airflow DAG tests (requires airflow-venv)

```bash
AIRFLOW_HOME=~/airflow-home \
AIRFLOW__CORE__DAGS_FOLDER=/path/to/MarketPulse/airflow/dags \
AIRFLOW__CORE__LOAD_EXAMPLES=False \
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////Users/yourname/airflow-home/airflow.db \
/Users/yourname/airflow-venv/bin/python -m pytest tests/test_airflow_dag.py -v
```

### Test results (verified)

| Test file | Tests | Result |
|-----------|-------|--------|
| test_spark_transformations.py | 22 | 22 passed |
| test_dashboard.py | 21 | 21 passed |
| test_kafka.py | 29 | 29 passed |
| test_airflow_dag.py | 29 | 29 passed |
| test_data_freshness.py | 71 | 71 passed |
| **Total** | **172** | **172 passed** |

---

## Pipeline Execution (Full End-to-End)

```bash
# Start services
brew services start postgresql@17
brew services start kafka

# Activate MarketPulse venv
source venv/bin/activate

# Run the full pipeline via Airflow
AIRFLOW_HOME=~/airflow-home \
AIRFLOW__CORE__DAGS_FOLDER=/path/to/MarketPulse/airflow/dags \
AIRFLOW__CORE__LOAD_EXAMPLES=False \
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////Users/yourname/airflow-home/airflow.db \
/Users/yourname/airflow-venv/bin/airflow dags test marketpulse_stock_pipeline
```

Or run components individually in order:
1. `python ingestion/incremental_fetch.py`
2. `python ingestion/validate_data.py`
3. `python database/load_data.py`
4. `psql marketpulse -f transformations/daily_stock_metrics.sql`
5. `python quality/validate_pipeline.py`
6. `python -m streaming.producer --since $(date -v-7d +%Y-%m-%d)`
7. `python -m streaming.consumer --max-messages 500`
8. `python spark/stock_transformations.py`
9. `cd dbt/marketpulse_dbt && dbt run && dbt test`
10. `python database/verify_analytics.py`
11. `python quality/monitor_pipeline.py`
12. `streamlit run dashboard/app.py`

---

## Data Quality Results (Latest Run)

| Check | Status |
|-------|--------|
| raw_missing_prices | PASS |
| raw_invalid_prices | PASS |
| raw_invalid_ohlc | PASS |
| raw_negative_volume | PASS |
| raw_duplicate_ticker_dates | PASS |
| metrics_duplicate_ticker_dates | PASS |
| metrics_invalid_returns | PASS |
| metrics_invalid_moving_averages | PASS |
| metrics_invalid_volatility | PASS |
| raw_analytics_count_mismatch | PASS |

---

## Known Limitations

1. **Kafka historical replay** is a replay of database records, not a live market data feed.
2. **Airflow** uses a SQLite metadata database (suitable for development; use PostgreSQL for production).
3. **Airflow** is configured for manual triggers only (`schedule=None`). Add a cron schedule for production.
4. **Spark** runs in local mode (`local[*]`). For large datasets, configure a cluster.
5. **dbt** writes to the `analytics` schema; the dashboard reads from that schema via a JOIN with `public.stock_prices` for volume data.
6. **Data freshness**: run `python quality/data_freshness.py` to generate a JSON freshness report. The Streamlit dashboard shows a live freshness panel. The Airflow DAG runs `check_data_freshness` as the final task (Task 14).
7. **Python 3.13 / Airflow**: Airflow 3.0 officially supports Python 3.9-3.12. The Airflow venv uses Python 3.12.
