"""
Automated tests for spark/stock_transformations.py

These tests run PySpark in local mode (no cluster needed) and cover:
  - Schema correctness
  - Row count and ticker coverage
  - Null value expectations
  - Daily return calculation accuracy
  - Moving average window correctness
  - Volatility calculation correctness
  - Volume z-score and anomaly flag logic
  - No duplicate ticker-date records
  - Comparison against PostgreSQL analytics
"""

import os
import math
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "spark_stock_metrics"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def spark_df():
    """Load the Spark Parquet output once per test session."""
    if not PARQUET_PATH.exists():
        pytest.skip(
            "Parquet output not found. Run spark/stock_transformations.py first."
        )
    df = pd.read_parquet(PARQUET_PATH)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df = df.sort_values(["ticker", "date"]).reset_index(drop=True)
    return df


@pytest.fixture(scope="session")
def pg_df():
    """Load PostgreSQL analytics for comparison. Skip if DB unavailable."""
    try:
        from dotenv import load_dotenv
        from sqlalchemy import create_engine, text

        load_dotenv(PROJECT_ROOT / ".env")
        url = os.getenv("DATABASE_URL")
        if not url:
            pytest.skip("DATABASE_URL not set.")

        engine = create_engine(url, pool_pre_ping=True)
        with engine.connect() as conn:
            df = pd.read_sql(
                text(
                    """
                    SELECT ticker, date, close, daily_return_pct,
                           moving_avg_7, moving_avg_30, volatility_30d_pct,
                           volume_zscore, volume_anomaly
                    FROM stock_daily_metrics
                    ORDER BY ticker, date
                    """
                ),
                conn,
            )
        df["date"] = pd.to_datetime(df["date"]).dt.date
        engine.dispose()
        return df
    except Exception as exc:
        pytest.skip(f"PostgreSQL unavailable: {exc}")


# ---------------------------------------------------------------------------
# Schema and shape tests
# ---------------------------------------------------------------------------


EXPECTED_COLUMNS = {
    "ticker", "date", "open", "high", "low", "close", "adj_close",
    "volume", "ingested_at", "previous_close", "daily_return_pct",
    "moving_avg_7", "moving_avg_30", "volatility_30d_pct",
    "avg_volume_prev_30d", "volume_stddev_prev_30d",
    "volume_zscore", "volume_anomaly",
}

EXPECTED_TICKERS = {"AAPL", "AMZN", "GOOGL", "MSFT", "NVDA"}


def test_parquet_output_exists():
    assert PARQUET_PATH.exists(), "Parquet output directory does not exist."
    parquet_files = list(PARQUET_PATH.glob("*.parquet"))
    assert len(parquet_files) >= 1, "No .parquet files found in output directory."


def test_schema_has_required_columns(spark_df):
    missing = EXPECTED_COLUMNS - set(spark_df.columns)
    assert not missing, f"Missing columns: {missing}"


def test_total_row_count(spark_df):
    # Row count grows as new data is ingested; must be a multiple of 5 (one per ticker)
    n = len(spark_df)
    assert n >= 3655, f"Expected at least 3655 rows, got {n}."
    assert n % 5 == 0, f"Row count {n} is not a multiple of 5 (one per ticker)."


def test_ticker_coverage(spark_df):
    actual = set(spark_df["ticker"].unique())
    assert actual == EXPECTED_TICKERS, (
        f"Ticker mismatch. Expected {EXPECTED_TICKERS}, got {actual}."
    )


def test_rows_per_ticker(spark_df):
    counts = spark_df.groupby("ticker").size()
    # All tickers must have equal row counts (balanced dataset)
    ticker_counts = [counts[t] for t in EXPECTED_TICKERS]
    assert len(set(ticker_counts)) == 1, (
        f"Unequal rows per ticker: { {t: counts[t] for t in EXPECTED_TICKERS} }"
    )
    assert ticker_counts[0] >= 731, (
        f"Each ticker must have at least 731 rows, got {ticker_counts[0]}."
    )


# ---------------------------------------------------------------------------
# Data integrity tests
# ---------------------------------------------------------------------------


def test_no_duplicate_ticker_date(spark_df):
    dups = spark_df.duplicated(subset=["ticker", "date"]).sum()
    assert dups == 0, f"Found {dups} duplicate ticker-date records."


def test_null_counts_as_expected(spark_df):
    # First row per ticker has no previous close -> 5 nulls (one per ticker)
    assert spark_df["previous_close"].isna().sum() == 5
    assert spark_df["daily_return_pct"].isna().sum() == 5

    # Volatility needs >=2 return observations -> first 2 rows per ticker null
    assert spark_df["volatility_30d_pct"].isna().sum() == 10

    # Volume stddev also needs >=2 observations
    assert spark_df["volume_stddev_prev_30d"].isna().sum() == 10

    # No nulls in core price or ticker/date fields
    for col in ["ticker", "date", "open", "high", "low", "close", "volume"]:
        assert spark_df[col].isna().sum() == 0, f"Unexpected nulls in {col}."


def test_no_negative_or_zero_prices(spark_df):
    for col in ["open", "high", "low", "close"]:
        assert (spark_df[col] <= 0).sum() == 0, (
            f"Non-positive values found in {col}."
        )


def test_volume_non_negative(spark_df):
    assert (spark_df["volume"] < 0).sum() == 0, "Negative volume found."


def test_volume_anomaly_is_boolean(spark_df):
    assert spark_df["volume_anomaly"].dtype == bool, (
        "volume_anomaly should be boolean."
    )


# ---------------------------------------------------------------------------
# Calculation accuracy tests (manual verification against known values)
# ---------------------------------------------------------------------------


def _aapl(spark_df):
    return spark_df[spark_df["ticker"] == "AAPL"].reset_index(drop=True)


def test_first_row_has_null_return(spark_df):
    aapl = _aapl(spark_df)
    assert pd.isna(aapl.loc[0, "daily_return_pct"]), (
        "First AAPL row should have null daily_return_pct (no prior close)."
    )


def test_daily_return_calculation(spark_df):
    """Verify daily return formula: (close - prev_close) / prev_close * 100."""
    aapl = _aapl(spark_df)
    for i in range(1, min(50, len(aapl))):
        prev = aapl.loc[i - 1, "close"]
        curr = aapl.loc[i, "close"]
        expected = (curr - prev) / prev * 100
        actual = aapl.loc[i, "daily_return_pct"]
        if pd.isna(actual):
            continue
        assert abs(actual - expected) < 0.001, (
            f"Row {i}: expected return {expected:.6f}, got {actual:.6f}."
        )


def test_moving_avg_7_window(spark_df):
    """7-day MA should equal mean of current + 6 prior close prices."""
    aapl = _aapl(spark_df)
    for i in range(6, min(50, len(aapl))):
        window_prices = aapl.loc[max(0, i - 6):i, "close"].values
        expected = window_prices.mean()
        actual = aapl.loc[i, "moving_avg_7"]
        assert abs(actual - expected) < 0.0001, (
            f"Row {i}: MA7 expected {expected:.6f}, got {actual:.6f}."
        )


def test_moving_avg_30_window(spark_df):
    """30-day MA should equal mean of current + 29 prior close prices."""
    aapl = _aapl(spark_df)
    for i in range(29, min(80, len(aapl))):
        window_prices = aapl.loc[max(0, i - 29):i, "close"].values
        expected = window_prices.mean()
        actual = aapl.loc[i, "moving_avg_30"]
        assert abs(actual - expected) < 0.0001, (
            f"Row {i}: MA30 expected {expected:.6f}, got {actual:.6f}."
        )


def test_volume_anomaly_threshold(spark_df):
    """volume_anomaly must be True iff volume_zscore >= 3.0."""
    valid = spark_df.dropna(subset=["volume_zscore"])
    should_be_anomaly = valid["volume_zscore"] >= 3.0
    assert (valid["volume_anomaly"] == should_be_anomaly).all(), (
        "volume_anomaly flag does not match zscore >= 3 threshold."
    )


def test_volume_anomaly_count_reasonable(spark_df):
    """At least some volume anomalies expected; rate should not exceed 10%."""
    total = len(spark_df)
    anomaly_count = int(spark_df["volume_anomaly"].sum())
    ratio = anomaly_count / total
    assert anomaly_count > 0, "Expected at least one volume anomaly."
    assert ratio <= 0.10, (
        f"Volume anomaly rate {ratio:.4f} is implausibly high (>10%)."
    )


# ---------------------------------------------------------------------------
# Comparison against PostgreSQL analytics
# ---------------------------------------------------------------------------


def test_row_count_matches_postgres(spark_df, pg_df):
    # Compare only rows present in both (inner join), since ingestion may add rows
    # between Spark run and test execution
    merged = pd.merge(
        spark_df[["ticker","date"]],
        pg_df[["ticker","date"]],
        on=["ticker","date"],
    )
    assert len(merged) >= 3655, (
        f"Inner-join row count {len(merged)} is below expected minimum 3655."
    )


def test_daily_return_matches_postgres(spark_df, pg_df):
    """Max absolute difference in daily_return_pct must be < 0.001."""
    merged = pd.merge(
        spark_df[["ticker", "date", "daily_return_pct"]],
        pg_df[["ticker", "date", "daily_return_pct"]],
        on=["ticker", "date"],
        suffixes=("_spark", "_pg"),
    )
    diff = (merged["daily_return_pct_spark"] - merged["daily_return_pct_pg"]).abs()
    max_diff = diff.dropna().max()
    assert max_diff < 0.001, (
        f"daily_return_pct max diff vs PostgreSQL: {max_diff:.8f}"
    )


def test_moving_avg_7_matches_postgres(spark_df, pg_df):
    merged = pd.merge(
        spark_df[["ticker", "date", "moving_avg_7"]],
        pg_df[["ticker", "date", "moving_avg_7"]],
        on=["ticker", "date"],
        suffixes=("_spark", "_pg"),
    )
    diff = (merged["moving_avg_7_spark"] - merged["moving_avg_7_pg"]).abs()
    max_diff = diff.dropna().max()
    assert max_diff < 0.001, (
        f"moving_avg_7 max diff vs PostgreSQL: {max_diff:.8f}"
    )


def test_moving_avg_30_matches_postgres(spark_df, pg_df):
    merged = pd.merge(
        spark_df[["ticker", "date", "moving_avg_30"]],
        pg_df[["ticker", "date", "moving_avg_30"]],
        on=["ticker", "date"],
        suffixes=("_spark", "_pg"),
    )
    diff = (merged["moving_avg_30_spark"] - merged["moving_avg_30_pg"]).abs()
    max_diff = diff.dropna().max()
    assert max_diff < 0.001, (
        f"moving_avg_30 max diff vs PostgreSQL: {max_diff:.8f}"
    )


def test_volatility_matches_postgres(spark_df, pg_df):
    merged = pd.merge(
        spark_df[["ticker", "date", "volatility_30d_pct"]],
        pg_df[["ticker", "date", "volatility_30d_pct"]],
        on=["ticker", "date"],
        suffixes=("_spark", "_pg"),
    )
    diff = (
        merged["volatility_30d_pct_spark"] - merged["volatility_30d_pct_pg"]
    ).abs()
    max_diff = diff.dropna().max()
    assert max_diff < 0.001, (
        f"volatility_30d_pct max diff vs PostgreSQL: {max_diff:.8f}"
    )


def test_volume_anomaly_matches_postgres(spark_df, pg_df):
    merged = pd.merge(
        spark_df[["ticker", "date", "volume_anomaly"]],
        pg_df[["ticker", "date", "volume_anomaly"]],
        on=["ticker", "date"],
        suffixes=("_spark", "_pg"),
    )
    mismatch = merged[
        merged["volume_anomaly_spark"] != merged["volume_anomaly_pg"]
    ]
    assert len(mismatch) == 0, (
        f"volume_anomaly disagrees with PostgreSQL on {len(mismatch)} rows:\n"
        f"{mismatch[['ticker','date']].head(5).to_string()}"
    )
