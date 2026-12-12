# MarketPulse - Day 12: Data Quality Monitoring

## Objective

Extend the Day 11 data quality framework with automated
monitoring, timestamped reports, and validation history.

## Technology

- Python
- PostgreSQL
- SQL
- CSV
- JSON
- Python logging

## Features

1. Automatically executes the Day 11 validation framework.
2. Captures validation output and execution status.
3. Generates timestamped JSON reports.
4. Maintains a CSV history of validation runs.
5. Records monitoring activity in a log file.
6. Returns a non-zero exit code when validation fails.

## Generated Files

Runtime reports are saved under:

data/quality_reports/

- quality_report_<timestamp>.json
- quality_history.csv
- quality_monitor.log

## Execution

From the MarketPulse project root:

python quality/monitor_pipeline.py

## Validation

The monitoring script runs all 10 checks from
quality/validate_pipeline.py.

Runtime reports are generated locally and are not committed
to the Git repository.
