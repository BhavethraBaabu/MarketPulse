# MarketPulse - Day 8: Incremental Data Ingestion

## Objective
Implement incremental stock market data ingestion using Python,
yfinance, and PostgreSQL.

## Features
- Reads the latest stored trading date for each ticker.
- Fetches recent data instead of downloading the full history.
- Uses a five-calendar-day overlap to capture late updates.
- Removes duplicate ticker-date records from the fetched batch.
- Saves the batch as a CSV for the existing PostgreSQL loader.
- Reuses the existing upsert process to update stored records.

## Technology
- Python
- yfinance
- Pandas
- SQLAlchemy
- PostgreSQL

## Execution

1. Run incremental_fetch.py.
2. Run database/load_data.py.
3. Recalculate SQL analytics.
4. Execute quality checks.
5. Verify analytics records.

## Current Status
- Incremental ingestion source code created.
- PostgreSQL latest-date lookup implemented.
- Runtime testing pending.
