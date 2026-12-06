# MarketPulse - Day 9: dbt Transformations

## Objective
Implement modular SQL transformations and automated data testing
using dbt and PostgreSQL.

## Architecture

PostgreSQL
    |
    v
Source Tables
    |
    v
Staging Models
    |
    v
Gold Analytics Model
    |
    v
Automated dbt Tests

## Models

### Staging
- stg_stock_prices
- stg_stock_daily_metrics

### Marts
- fct_stock_daily_metrics

## Features
- dbt source definitions
- Modular SQL models
- View and table materializations
- Model dependencies using ref()
- Automated not-null tests
- Custom duplicate stock-date test
- Model documentation

## Technology
- dbt Core
- dbt-postgres
- PostgreSQL
- SQL

## Execution

Run dbt debug, dbt run, dbt test, and dbt docs generate
from the dbt/marketpulse_dbt directory.

## Current Status
- dbt project source files created.
- PostgreSQL profile configured.
- Runtime validation pending.
