# MarketPulse - Day 11: Automated Data Quality Framework

## Objective
Build a reusable data quality validation framework for
the MarketPulse stock market data engineering pipeline.

## Technology
- Python
- PostgreSQL
- SQLAlchemy
- SQL
- python-dotenv

## Data Quality Checks

### Raw Stock Prices
1. Missing OHLC prices
2. Non-positive prices
3. Invalid OHLC price ranges
4. Missing or negative trading volume
5. Duplicate ticker-date records

### Transformed Analytics
6. Duplicate ticker-date records
7. Incorrect daily return calculations
8. Invalid moving averages
9. Negative rolling volatility
10. Raw-to-analytics record count consistency

## Execution

Run from the MarketPulse project root:

python quality/validate_pipeline.py

## Current Status
- Validation framework created.
- SQL quality checks implemented.
- Runtime testing pending.
