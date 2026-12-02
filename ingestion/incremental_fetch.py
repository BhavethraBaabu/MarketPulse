import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import yfinance as yf
from dotenv import load_dotenv
from sqlalchemy import create_engine, text


PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")

TICKERS = ["AAPL", "MSFT", "NVDA", "AMZN", "GOOGL"]
INITIAL_START_DATE = date(2024, 1, 1)
OUTPUT_FILE = PROJECT_ROOT / "data" / "raw" / "stock_prices.csv"

OVERLAP_DAYS = 5

REQUIRED_PRICE_COLUMNS = ["open", "high", "low", "close"]


def get_latest_date(engine, ticker):
    query = text("""
        SELECT MAX(date)
        FROM stock_prices
        WHERE ticker = :ticker
    """)

    with engine.connect() as connection:
        return connection.execute(
            query, {"ticker": ticker}
        ).scalar()


def fetch_ticker_data(ticker, start_date, end_date):
    print(f"\nFetching {ticker}: {start_date} to {end_date}")

    df = yf.download(
        ticker,
        start=start_date.isoformat(),
        end=end_date.isoformat(),
        interval="1d",
        auto_adjust=False,
        progress=False,
        threads=False
    )

    if df.empty:
        print(f"No data available for {ticker}.")
        return pd.DataFrame()

    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)

    df = df.reset_index()

    df.columns = [
        str(column).lower().replace(" ", "_")
        for column in df.columns
    ]

    required_columns = [
        "date", "open", "high", "low",
        "close", "adj_close", "volume"
    ]

    missing = set(required_columns) - set(df.columns)

    if missing:
        raise ValueError(
            f"{ticker}: missing columns {missing}"
        )

    df["ticker"] = ticker
    df["ingested_at"] = datetime.now(timezone.utc)

    df = df[
        [
            "ticker", "date", "open", "high",
            "low", "close", "adj_close",
            "volume", "ingested_at"
        ]
    ]

    # Remove incomplete market-price records.
    invalid_count = df[REQUIRED_PRICE_COLUMNS].isna().any(axis=1).sum()

    if invalid_count:
        print(
            f"{ticker}: skipping {invalid_count} "
            "records with incomplete prices."
        )

    df = df.dropna(subset=REQUIRED_PRICE_COLUMNS)

    # Validate positive prices and nonnegative volume.
    df = df[
        (df[REQUIRED_PRICE_COLUMNS] > 0).all(axis=1)
        & (df["volume"].notna())
        & (df["volume"] >= 0)
    ]

    return df


def main():
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL missing from .env")

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    engine = create_engine(
        DATABASE_URL,
        pool_pre_ping=True
    )

    all_data = []

    try:
        for ticker in TICKERS:
            latest_date = get_latest_date(engine, ticker)

            if latest_date is None:
                start_date = INITIAL_START_DATE
            else:
                start_date = (
                    latest_date - timedelta(days=OVERLAP_DAYS)
                )

            end_date = date.today() + timedelta(days=1)

            ticker_df = fetch_ticker_data(
                ticker,
                start_date,
                end_date
            )

            if not ticker_df.empty:
                all_data.append(ticker_df)

    finally:
        engine.dispose()

    if not all_data:
        print("\nNo valid market data returned.")
        print("Existing database records were not changed.")
        return

    combined = pd.concat(
        all_data,
        ignore_index=True
    )

    combined["date"] = pd.to_datetime(
        combined["date"]
    ).dt.date

    combined = combined.drop_duplicates(
        subset=["ticker", "date"],
        keep="last"
    )

    combined = combined.sort_values(
        ["ticker", "date"]
    )

    combined.to_csv(
        OUTPUT_FILE,
        index=False
    )

    print("\n========== INCREMENTAL INGESTION ==========")
    print(f"Tickers fetched: {combined['ticker'].nunique()}")
    print(f"Valid records: {len(combined)}")
    print(f"Output file: {OUTPUT_FILE}")
    print("\nIncremental ingestion completed.")


if __name__ == "__main__":
    main()
