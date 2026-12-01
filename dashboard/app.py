import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")

st.set_page_config(
    page_title="MarketPulse | Stock Analytics",
    page_icon="📈",
    layout="wide"
)

st.title("MarketPulse")
st.caption("Stock Market Data Engineering & Analytics Platform")


@st.cache_resource
def get_engine():
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL is missing from .env")

    return create_engine(DATABASE_URL, pool_pre_ping=True)


@st.cache_data(ttl=60)
def load_stock_metrics():
    query = text("""
        SELECT
            ticker,
            date,
            close,
            daily_return_pct,
            moving_avg_7,
            moving_avg_30,
            volatility_30d_pct,
            volume_zscore,
            volume_anomaly
        FROM stock_daily_metrics
        ORDER BY date, ticker
    """)

    with get_engine().connect() as connection:
        df = pd.read_sql(query, connection)

    if df.empty:
        raise ValueError("No analytics records found.")

    df["date"] = pd.to_datetime(df["date"])
    return df


try:
    df = load_stock_metrics()
except Exception as error:
    st.error(f"Unable to load analytics data: {error}")
    st.stop()


st.sidebar.header("Dashboard Filters")

tickers = sorted(df["ticker"].dropna().unique().tolist())

selected_tickers = st.sidebar.multiselect(
    "Select stocks",
    options=tickers,
    default=tickers
)

min_date = df["date"].min().date()
max_date = df["date"].max().date()

date_range = st.sidebar.date_input(
    "Select date range",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date
)

if len(date_range) != 2:
    st.warning("Select both a start date and an end date.")
    st.stop()

start_date, end_date = date_range

if start_date > end_date:
    st.error("Start date must be before end date.")
    st.stop()

filtered_df = df[
    (df["ticker"].isin(selected_tickers))
    & (df["date"].dt.date >= start_date)
    & (df["date"].dt.date <= end_date)
].copy()

if filtered_df.empty:
    st.warning("No records found for the selected filters.")
    st.stop()


st.subheader("Market Overview")

latest_date = filtered_df["date"].max()
latest_data = filtered_df[filtered_df["date"] == latest_date]

total_stocks = filtered_df["ticker"].nunique()
total_records = len(filtered_df)
latest_return = latest_data["daily_return_pct"].mean()

anomaly_count = int(
    filtered_df["volume_anomaly"]
    .fillna(False)
    .astype(bool)
    .sum()
)

col1, col2, col3, col4 = st.columns(4)

col1.metric("Stocks Selected", total_stocks)
col2.metric("Records Analyzed", f"{total_records:,}")
col3.metric(
    "Average Latest Return",
    f"{latest_return:.2f}%"
    if pd.notna(latest_return) else "N/A"
)
col4.metric("Volume Anomalies", anomaly_count)

st.divider()

st.subheader("Stock Price Trends")

price_chart = px.line(
    filtered_df,
    x="date",
    y="close",
    color="ticker",
    title="Historical Closing Prices",
    labels={
        "date": "Trading Date",
        "close": "Closing Price ($)",
        "ticker": "Stock"
    }
)

st.plotly_chart(price_chart, use_container_width=True)

st.subheader("Daily Stock Returns")

returns_chart = px.line(
    filtered_df,
    x="date",
    y="daily_return_pct",
    color="ticker",
    title="Daily Returns (%)"
)

st.plotly_chart(returns_chart, use_container_width=True)

st.subheader("Moving Average Analysis")

selected_stock = st.selectbox(
    "Choose a stock",
    options=sorted(filtered_df["ticker"].unique())
)

stock_df = filtered_df[
    filtered_df["ticker"] == selected_stock
].sort_values("date")

moving_avg_chart = px.line(
    stock_df,
    x="date",
    y=["close", "moving_avg_7", "moving_avg_30"],
    title=f"{selected_stock}: Closing Price vs Moving Averages"
)

st.plotly_chart(moving_avg_chart, use_container_width=True)

st.subheader("Volume Anomaly Detection")

anomalies = filtered_df[
    filtered_df["volume_anomaly"].fillna(False).astype(bool)
].sort_values("date", ascending=False)

st.write(f"Detected volume anomaly records: {len(anomalies)}")

if anomalies.empty:
    st.info("No volume anomalies found.")
else:
    st.dataframe(
        anomalies[
            [
                "ticker",
                "date",
                "close",
                "volume_zscore",
                "volume_anomaly"
            ]
        ],
        use_container_width=True,
        hide_index=True
    )

st.subheader("Stock Volatility")

volatility_chart = px.line(
    filtered_df,
    x="date",
    y="volatility_30d_pct",
    color="ticker",
    title="30-Day Rolling Volatility (%)",
    labels={
        "date": "Trading Date",
        "volatility_30d_pct": "Volatility (%)",
        "ticker": "Stock"
    }
)

st.plotly_chart(volatility_chart, use_container_width=True)

with st.expander("View Analytics Dataset"):
    st.dataframe(
        filtered_df.sort_values("date", ascending=False),
        use_container_width=True,
        hide_index=True
    )

st.caption(
    "MarketPulse | Data source: Historical stock market data | "
    "Analytics: PostgreSQL"
)
