import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text


PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")


QUALITY_CHECKS = text("""
    SELECT
        'raw_missing_prices' AS check_name,
        COUNT(*) FILTER (
            WHERE open IS NULL
               OR high IS NULL
               OR low IS NULL
               OR close IS NULL
        ) AS failed_records
    FROM public.stock_prices

    UNION ALL

    SELECT
        'raw_invalid_prices',
        COUNT(*) FILTER (
            WHERE open <= 0
               OR high <= 0
               OR low <= 0
               OR close <= 0
        )
    FROM public.stock_prices

    UNION ALL

    SELECT
        'raw_invalid_ohlc',
        COUNT(*) FILTER (
            WHERE high < low
               OR high < open
               OR high < close
               OR low > open
               OR low > close
        )
    FROM public.stock_prices

    UNION ALL

    SELECT
        'raw_negative_volume',
        COUNT(*) FILTER (
            WHERE volume IS NULL OR volume < 0
        )
    FROM public.stock_prices

    UNION ALL

    SELECT
        'raw_duplicate_ticker_dates',
        COUNT(*)
    FROM (
        SELECT ticker, date
        FROM public.stock_prices
        GROUP BY ticker, date
        HAVING COUNT(*) > 1
    ) duplicates

    UNION ALL

    SELECT
        'metrics_duplicate_ticker_dates',
        COUNT(*)
    FROM (
        SELECT ticker, date
        FROM public.stock_daily_metrics
        GROUP BY ticker, date
        HAVING COUNT(*) > 1
    ) duplicates

    UNION ALL

    SELECT
        'metrics_invalid_returns',
        COUNT(*)
    FROM public.stock_daily_metrics
    WHERE previous_close IS NOT NULL
      AND (
          daily_return_pct IS NULL
          OR ABS(
              daily_return_pct -
              ROUND(
                  ((close - previous_close) / previous_close) * 100,
                  6
              )
          ) > 0.00001
      )

    UNION ALL

    SELECT
        'metrics_invalid_moving_averages',
        COUNT(*)
    FROM public.stock_daily_metrics
    WHERE (moving_avg_7 IS NOT NULL AND moving_avg_7 <= 0)
       OR (moving_avg_30 IS NOT NULL AND moving_avg_30 <= 0)

    UNION ALL

    SELECT
        'metrics_invalid_volatility',
        COUNT(*)
    FROM public.stock_daily_metrics
    WHERE volatility_30d_pct < 0

    UNION ALL

    SELECT
        'raw_analytics_count_mismatch',
        ABS(
            (SELECT COUNT(*) FROM public.stock_prices) -
            (SELECT COUNT(*) FROM public.stock_daily_metrics)
        )
""")


def main():
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL missing from .env")

    engine = create_engine(
        DATABASE_URL,
        pool_pre_ping=True
    )

    try:
        print("\n========== MARKETPULSE DATA QUALITY ==========")

        with engine.connect() as connection:
            results = connection.execute(
                QUALITY_CHECKS
            ).fetchall()

        failures = 0

        for check_name, failed_records in results:
            status = "PASS" if failed_records == 0 else "FAIL"

            print(
                f"{status:5} | "
                f"{check_name:40} | "
                f"Failed records: {failed_records}"
            )

            if failed_records > 0:
                failures += 1

        print("\n========== QUALITY SUMMARY ==========")
        print(f"Total checks: {len(results)}")
        print(f"Passed checks: {len(results) - failures}")
        print(f"Failed checks: {failures}")

        if failures:
            print("\nDATA QUALITY VALIDATION FAILED.")
            sys.exit(1)

        print("\nALL DATA QUALITY CHECKS PASSED.")

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
