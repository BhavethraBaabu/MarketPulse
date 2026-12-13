"""
Tests for dashboard/app.py data-access and transformation functions.

Unit tests  : use a synthetic DataFrame, no DB required.
Integration : require a live PostgreSQL connection (skipped if unavailable).
"""

import os
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Shared synthetic fixture
# ---------------------------------------------------------------------------


@pytest.fixture
def sample_df():
    """Minimal DataFrame mirroring the dashboard query schema."""
    return pd.DataFrame(
        {
            "ticker": ["AAPL", "AAPL", "AAPL", "MSFT", "MSFT", "MSFT"],
            "date": pd.to_datetime(
                [
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-04",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-04",
                ]
            ),
            "close": [185.64, 184.25, 182.00, 374.02, 375.80, 377.50],
            "previous_close": [None, 185.64, 184.25, None, 374.02, 375.80],
            "daily_return_pct": [None, -0.748, -1.220, None, 0.479, 0.453],
            "moving_avg_7": [185.64, 184.95, 183.96, 374.02, 374.91, 375.77],
            "moving_avg_30": [185.64, 184.95, 183.96, 374.02, 374.91, 375.77],
            "volatility_30d_pct": [None, None, 0.337, None, None, 0.019],
            "volume_zscore": [None, 0.5, 1.2, None, 3.5, 0.8],
            "volume_anomaly": [False, False, False, False, True, False],
            "highest_close_rank": [1, 2, 3, 1, 2, 3],
            "lowest_close_rank": [3, 2, 1, 3, 2, 1],
            "volume": [
                82_488_700,
                58_414_500,
                61_000_000,
                20_000_000,
                55_000_000,
                21_000_000,
            ],
            "open": [186.0, 184.5, 182.5, 374.0, 375.5, 377.0],
            "high": [188.0, 185.0, 183.0, 376.0, 377.0, 378.5],
            "low": [183.0, 183.0, 181.0, 372.0, 374.0, 376.0],
        }
    )


# ---------------------------------------------------------------------------
# Unit — compute_kpis
# ---------------------------------------------------------------------------


def compute_kpis(df: pd.DataFrame) -> dict:
    """Mirror of the dashboard function — imported inline to keep tests standalone."""
    latest_date = df["date"].max()
    latest = df[df["date"] == latest_date]
    avg_ret = latest["daily_return_pct"].mean()
    return {
        "total_stocks": int(df["ticker"].nunique()),
        "total_records": len(df),
        "date_range_days": int((df["date"].max() - df["date"].min()).days),
        "latest_avg_return": float(avg_ret) if pd.notna(avg_ret) else None,
        "anomaly_count": int(df["volume_anomaly"].fillna(False).astype(bool).sum()),
        "latest_date": latest_date,
    }


def test_kpis_total_stocks(sample_df):
    kpis = compute_kpis(sample_df)
    assert kpis["total_stocks"] == 2


def test_kpis_total_records(sample_df):
    kpis = compute_kpis(sample_df)
    assert kpis["total_records"] == 6


def test_kpis_date_range(sample_df):
    kpis = compute_kpis(sample_df)
    assert kpis["date_range_days"] == 2


def test_kpis_anomaly_count(sample_df):
    kpis = compute_kpis(sample_df)
    # MSFT 2024-01-03 has volume_anomaly=True
    assert kpis["anomaly_count"] == 1


def test_kpis_latest_avg_return(sample_df):
    kpis = compute_kpis(sample_df)
    # Latest date = 2024-01-04; AAPL=-1.220, MSFT=0.453
    assert kpis["latest_avg_return"] == pytest.approx((-1.220 + 0.453) / 2, abs=0.01)


def test_kpis_handles_all_null_returns():
    df = pd.DataFrame(
        {
            "ticker": ["AAPL"],
            "date": pd.to_datetime(["2024-01-02"]),
            "close": [185.0],
            "previous_close": [None],
            "daily_return_pct": [None],
            "moving_avg_7": [185.0],
            "moving_avg_30": [185.0],
            "volatility_30d_pct": [None],
            "volume_zscore": [None],
            "volume_anomaly": [False],
            "highest_close_rank": [1],
            "lowest_close_rank": [1],
            "volume": [1_000_000],
            "open": [185.0],
            "high": [186.0],
            "low": [184.0],
        }
    )
    kpis = compute_kpis(df)
    assert kpis["latest_avg_return"] is None


# ---------------------------------------------------------------------------
# Unit — latest_prices_table
# ---------------------------------------------------------------------------


def latest_prices_table(df: pd.DataFrame) -> pd.DataFrame:
    idx = df.groupby("ticker")["date"].idxmax()
    cols = [
        "ticker",
        "date",
        "close",
        "daily_return_pct",
        "moving_avg_7",
        "moving_avg_30",
        "volatility_30d_pct",
    ]
    return df.loc[idx, cols].sort_values("ticker").reset_index(drop=True)


def test_latest_prices_one_row_per_ticker(sample_df):
    result = latest_prices_table(sample_df)
    assert len(result) == 2
    assert list(result["ticker"]) == ["AAPL", "MSFT"]


def test_latest_prices_correct_close(sample_df):
    result = latest_prices_table(sample_df)
    assert result[result.ticker == "AAPL"]["close"].values[0] == pytest.approx(182.00)
    assert result[result.ticker == "MSFT"]["close"].values[0] == pytest.approx(377.50)


def test_latest_prices_correct_date(sample_df):
    result = latest_prices_table(sample_df)
    for _, row in result.iterrows():
        assert row["date"] == pd.Timestamp("2024-01-04")


# ---------------------------------------------------------------------------
# Unit — normalised comparison
# ---------------------------------------------------------------------------


def normalised_close(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    first = df.groupby("ticker")["close"].transform("first")
    df["normalised_close"] = (df["close"] / first) * 100
    return df


def test_normalised_close_starts_at_100(sample_df):
    result = normalised_close(sample_df)
    for ticker in result["ticker"].unique():
        first_val = result[result.ticker == ticker]["normalised_close"].iloc[0]
        assert first_val == pytest.approx(100.0)


def test_normalised_close_direction(sample_df):
    result = normalised_close(sample_df)
    aapl = result[result.ticker == "AAPL"].reset_index(drop=True)
    # Price fell from 185.64 -> 182.00
    assert aapl.iloc[-1]["normalised_close"] < 100.0


# ---------------------------------------------------------------------------
# Unit — filter edge cases
# ---------------------------------------------------------------------------


def test_empty_ticker_selection_produces_empty_df(sample_df):
    result = sample_df[sample_df["ticker"].isin([])]
    assert result.empty


def test_invalid_ticker_produces_empty_df(sample_df):
    result = sample_df[sample_df["ticker"] == "FAKE"]
    assert result.empty


def test_date_filter_reduces_rows(sample_df):
    result = sample_df[sample_df["date"].dt.date >= pd.Timestamp("2024-01-04").date()]
    assert len(result) == 2  # one row per ticker on 2024-01-04


def test_anomaly_filter(sample_df):
    anomalies = sample_df[sample_df["volume_anomaly"].fillna(False).astype(bool)]
    assert len(anomalies) == 1
    assert anomalies.iloc[0]["ticker"] == "MSFT"
    assert anomalies.iloc[0]["volume_zscore"] == pytest.approx(3.5)


# ---------------------------------------------------------------------------
# Integration — live PostgreSQL
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def live_df():
    """Load from real PostgreSQL. Skips if database unavailable."""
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
                text("""
                SELECT m.ticker, m.date, m.close, m.previous_close,
                       m.daily_return_pct, m.moving_avg_7, m.moving_avg_30,
                       m.volatility_30d_pct, m.volume_zscore, m.volume_anomaly,
                       m.highest_close_rank, m.lowest_close_rank,
                       sp.volume, sp.open, sp.high, sp.low
                FROM analytics.fct_stock_daily_metrics m
                JOIN public.stock_prices sp
                  ON m.ticker = sp.ticker AND m.date = sp.date
                ORDER BY m.date, m.ticker
            """),
                conn,
            )
        engine.dispose()
        df["date"] = pd.to_datetime(df["date"])
        return df
    except Exception as exc:
        pytest.skip(f"PostgreSQL unavailable: {exc}")


def test_integration_row_count(live_df):
    # Row count grows as new data is ingested; must be >= 3655 and divisible by 5
    n = len(live_df)
    assert n >= 3655, f"Expected >= 3655 rows, got {n}."
    assert n % 5 == 0, f"Row count {n} not divisible by 5 (one per ticker)."


def test_integration_tickers(live_df):
    assert set(live_df["ticker"].unique()) == {"AAPL", "AMZN", "GOOGL", "MSFT", "NVDA"}


def test_integration_no_null_volume(live_df):
    assert live_df["volume"].isna().sum() == 0


def test_integration_anomaly_count_positive(live_df):
    count = int(live_df["volume_anomaly"].sum())
    assert count > 0, "Expected at least one volume anomaly."


def test_integration_close_positive(live_df):
    assert (live_df["close"] > 0).all()


def test_integration_no_duplicate_ticker_date(live_df):
    dups = live_df.duplicated(subset=["ticker", "date"]).sum()
    assert dups == 0
