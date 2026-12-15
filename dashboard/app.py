"""
MarketPulse — Interactive Stock Market Analytics Dashboard

Data source : analytics.fct_stock_daily_metrics  (dbt mart)
              joined with public.stock_prices      (volume)
"""

import os
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# Project root on sys.path so quality.data_freshness can be imported.
_PROJ = Path(__file__).resolve().parent.parent
if str(_PROJ) not in sys.path:
    sys.path.insert(0, str(_PROJ))

from quality.data_freshness import (  # noqa: E402
    TICKERS as _FRESHNESS_TICKERS,
    evaluate_freshness,
    fetch_ticker_freshness,
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")

st.set_page_config(
    page_title="MarketPulse | Stock Analytics",
    page_icon="📈",
    layout="wide",
)

st.title("MarketPulse")
st.caption("Stock Market Data Engineering & Analytics Platform")


# ---------------------------------------------------------------------------
# Database helpers
# ---------------------------------------------------------------------------


@st.cache_resource
def get_engine():
    if not DATABASE_URL:
        raise ValueError("DATABASE_URL is missing from .env")
    return create_engine(DATABASE_URL, pool_pre_ping=True)


@st.cache_data(ttl=60)
def load_stock_metrics() -> pd.DataFrame:
    """
    Load all analytics from the dbt mart, joined with stock_prices for volume.
    Returns an empty DataFrame on failure — callers must check .empty.
    """
    query = text("""
        SELECT
            m.ticker,
            m.date,
            m.close,
            m.previous_close,
            m.daily_return_pct,
            m.moving_avg_7,
            m.moving_avg_30,
            m.volatility_30d_pct,
            m.volume_zscore,
            m.volume_anomaly,
            m.highest_close_rank,
            m.lowest_close_rank,
            sp.volume,
            sp.open,
            sp.high,
            sp.low
        FROM analytics.fct_stock_daily_metrics m
        JOIN public.stock_prices sp
          ON m.ticker = sp.ticker
         AND m.date   = sp.date
        ORDER BY m.date, m.ticker
    """)
    with get_engine().connect() as conn:
        df = pd.read_sql(query, conn)
    df["date"] = pd.to_datetime(df["date"])
    return df


def compute_kpis(df: pd.DataFrame) -> dict:
    """Compute summary KPIs for a filtered dataframe."""
    latest_date = df["date"].max()
    latest = df[df["date"] == latest_date]
    return {
        "total_stocks": int(df["ticker"].nunique()),
        "total_records": len(df),
        "date_range_days": int((df["date"].max() - df["date"].min()).days),
        "latest_avg_return": float(latest["daily_return_pct"].mean())
        if pd.notna(latest["daily_return_pct"].mean())
        else None,
        "anomaly_count": int(df["volume_anomaly"].fillna(False).astype(bool).sum()),
        "latest_date": latest_date,
    }


def latest_prices_table(df: pd.DataFrame) -> pd.DataFrame:
    """Return one row per ticker with the most recent closing price."""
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


# ---------------------------------------------------------------------------
# Load data — fail gracefully
# ---------------------------------------------------------------------------

try:
    df_all = load_stock_metrics()
except Exception as exc:
    st.error(f"**Database connection failed:** {exc}")
    st.info("Ensure PostgreSQL is running and DATABASE_URL is set in `.env`.")
    st.stop()

if df_all.empty:
    st.error("No analytics records found in `analytics.fct_stock_daily_metrics`.")
    st.info("Run `dbt run` to populate the mart table.")
    st.stop()

# ---------------------------------------------------------------------------
# Sidebar — filters
# ---------------------------------------------------------------------------

st.sidebar.header("Dashboard Filters")

tickers = sorted(df_all["ticker"].dropna().unique().tolist())

selected_tickers = st.sidebar.multiselect(
    "Select stocks",
    options=tickers,
    default=tickers,
)

if not selected_tickers:
    st.warning("Select at least one stock from the sidebar.")
    st.stop()

min_date = df_all["date"].min().date()
max_date = df_all["date"].max().date()

date_range = st.sidebar.date_input(
    "Select date range",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
)

if not isinstance(date_range, (list, tuple)) or len(date_range) != 2:
    st.warning("Select both a start date and an end date.")
    st.stop()

start_date, end_date = date_range

if start_date > end_date:
    st.error("Start date must be before end date.")
    st.stop()

# Apply filters
df = df_all[
    df_all["ticker"].isin(selected_tickers)
    & (df_all["date"].dt.date >= start_date)
    & (df_all["date"].dt.date <= end_date)
].copy()

if df.empty:
    st.warning(
        "No records found for the selected stocks and date range. "
        "Adjust the filters and try again."
    )
    st.stop()

# ---------------------------------------------------------------------------
# KPI Summary Cards
# ---------------------------------------------------------------------------

kpis = compute_kpis(df)

st.subheader("Market Overview")

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Stocks Selected", kpis["total_stocks"])
k2.metric("Records Analyzed", f"{kpis['total_records']:,}")
k3.metric("Date Range (days)", kpis["date_range_days"])
k4.metric(
    "Avg Latest Return",
    f"{kpis['latest_avg_return']:.2f}%"
    if kpis["latest_avg_return"] is not None
    else "N/A",
)
k5.metric("Volume Anomalies", kpis["anomaly_count"])

# Latest price per ticker
st.markdown("**Latest Closing Prices**")
price_table = latest_prices_table(df)
price_table.columns = [
    "Ticker",
    "Date",
    "Close ($)",
    "Daily Return (%)",
    "MA-7 ($)",
    "MA-30 ($)",
    "30d Volatility (%)",
]
st.dataframe(price_table, use_container_width=True, hide_index=True)

st.divider()

# ---------------------------------------------------------------------------
# Historical Closing Prices
# ---------------------------------------------------------------------------

st.subheader("Historical Closing Prices")

price_chart = px.line(
    df,
    x="date",
    y="close",
    color="ticker",
    title="Historical Closing Prices",
    labels={"date": "Trading Date", "close": "Closing Price ($)", "ticker": "Stock"},
)
price_chart.update_layout(hovermode="x unified")
st.plotly_chart(price_chart, use_container_width=True)

# ---------------------------------------------------------------------------
# Daily Returns
# ---------------------------------------------------------------------------

st.subheader("Daily Stock Returns")

returns_chart = px.line(
    df,
    x="date",
    y="daily_return_pct",
    color="ticker",
    title="Daily Returns (%)",
    labels={
        "date": "Trading Date",
        "daily_return_pct": "Daily Return (%)",
        "ticker": "Stock",
    },
)
returns_chart.update_layout(hovermode="x unified")
st.plotly_chart(returns_chart, use_container_width=True)

# ---------------------------------------------------------------------------
# Moving Averages (per-stock)
# ---------------------------------------------------------------------------

st.subheader("Moving Average Analysis")

ma_ticker = st.selectbox(
    "Select a stock for moving average detail",
    options=sorted(df["ticker"].unique()),
    key="ma_ticker",
)

stock_df = df[df["ticker"] == ma_ticker].sort_values("date")

ma_fig = go.Figure()
ma_fig.add_trace(
    go.Scatter(
        x=stock_df["date"],
        y=stock_df["close"],
        name="Close",
        line=dict(color="#1f77b4", width=1.5),
    )
)
ma_fig.add_trace(
    go.Scatter(
        x=stock_df["date"],
        y=stock_df["moving_avg_7"],
        name="MA-7",
        line=dict(color="#ff7f0e", width=1.5, dash="dot"),
    )
)
ma_fig.add_trace(
    go.Scatter(
        x=stock_df["date"],
        y=stock_df["moving_avg_30"],
        name="MA-30",
        line=dict(color="#2ca02c", width=1.5, dash="dash"),
    )
)
ma_fig.update_layout(
    title=f"{ma_ticker}: Close Price vs 7-day and 30-day Moving Averages",
    xaxis_title="Trading Date",
    yaxis_title="Price ($)",
    hovermode="x unified",
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
)
st.plotly_chart(ma_fig, use_container_width=True)

# ---------------------------------------------------------------------------
# Rolling Volatility
# ---------------------------------------------------------------------------

st.subheader("30-Day Rolling Volatility")

vol_chart = px.line(
    df,
    x="date",
    y="volatility_30d_pct",
    color="ticker",
    title="30-Day Rolling Volatility (%)",
    labels={
        "date": "Trading Date",
        "volatility_30d_pct": "Volatility (%)",
        "ticker": "Stock",
    },
)
vol_chart.update_layout(hovermode="x unified")
st.plotly_chart(vol_chart, use_container_width=True)

# ---------------------------------------------------------------------------
# Trading Volume
# ---------------------------------------------------------------------------

st.subheader("Trading Volume")

vol_ticker = st.selectbox(
    "Select a stock for volume detail",
    options=sorted(df["ticker"].unique()),
    key="vol_ticker",
)

vol_df = df[df["ticker"] == vol_ticker].sort_values("date")
anomaly_df = vol_df[vol_df["volume_anomaly"].fillna(False).astype(bool)]

volume_fig = go.Figure()
volume_fig.add_trace(
    go.Bar(
        x=vol_df["date"],
        y=vol_df["volume"],
        name="Daily Volume",
        marker_color="#aec7e8",
    )
)
if not anomaly_df.empty:
    volume_fig.add_trace(
        go.Bar(
            x=anomaly_df["date"],
            y=anomaly_df["volume"],
            name="Volume Anomaly (z≥3)",
            marker_color="#d62728",
        )
    )
volume_fig.update_layout(
    title=f"{vol_ticker}: Daily Trading Volume",
    xaxis_title="Trading Date",
    yaxis_title="Volume (shares)",
    barmode="overlay",
    hovermode="x unified",
    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
)
st.plotly_chart(volume_fig, use_container_width=True)

# ---------------------------------------------------------------------------
# Volume Anomalies
# ---------------------------------------------------------------------------

st.subheader("Volume Anomaly Detection")

anomalies = df[df["volume_anomaly"].fillna(False).astype(bool)].sort_values(
    "volume_zscore", ascending=False
)

st.write(
    f"**{len(anomalies)}** anomaly events detected "
    f"(volume z-score ≥ 3.0) across the selected period."
)

if anomalies.empty:
    st.info("No volume anomalies found in the selected date range.")
else:
    anomaly_fig = px.scatter(
        anomalies,
        x="date",
        y="volume_zscore",
        color="ticker",
        size="volume_zscore",
        title="Volume Anomalies — Z-Score by Date",
        labels={
            "date": "Trading Date",
            "volume_zscore": "Volume Z-Score",
            "ticker": "Stock",
        },
        hover_data=["close", "volume"],
    )
    anomaly_fig.add_hline(
        y=3.0,
        line_dash="dash",
        line_color="red",
        annotation_text="Anomaly threshold (z=3)",
    )
    st.plotly_chart(anomaly_fig, use_container_width=True)

    display_cols = {
        "ticker": "Ticker",
        "date": "Date",
        "close": "Close ($)",
        "volume": "Volume",
        "volume_zscore": "Z-Score",
    }
    st.dataframe(
        anomalies[list(display_cols.keys())].rename(columns=display_cols),
        use_container_width=True,
        hide_index=True,
    )

# ---------------------------------------------------------------------------
# Stock Comparison
# ---------------------------------------------------------------------------

st.subheader("Stock Comparison")

compare_tickers = st.multiselect(
    "Select stocks to compare",
    options=tickers,
    default=selected_tickers[:2] if len(selected_tickers) >= 2 else selected_tickers,
    key="compare_tickers",
)

if compare_tickers:
    compare_df = df[df["ticker"].isin(compare_tickers)].copy()

    # Normalise close to 100 at first date per ticker for fair comparison
    first_close = compare_df.groupby("ticker")["close"].transform("first")
    compare_df["normalised_close"] = (compare_df["close"] / first_close) * 100

    norm_fig = px.line(
        compare_df,
        x="date",
        y="normalised_close",
        color="ticker",
        title="Normalised Price Performance (base = 100 at start of period)",
        labels={
            "date": "Trading Date",
            "normalised_close": "Normalised Price",
            "ticker": "Stock",
        },
    )
    norm_fig.update_layout(hovermode="x unified")
    st.plotly_chart(norm_fig, use_container_width=True)

    # Side-by-side volatility bars
    latest_vol = (
        compare_df.dropna(subset=["volatility_30d_pct"])
        .groupby("ticker")["volatility_30d_pct"]
        .last()
        .reset_index()
    )
    vol_bar = px.bar(
        latest_vol,
        x="ticker",
        y="volatility_30d_pct",
        color="ticker",
        title="Latest 30-Day Volatility Comparison",
        labels={"volatility_30d_pct": "Volatility (%)", "ticker": "Stock"},
    )
    st.plotly_chart(vol_bar, use_container_width=True)
else:
    st.info("Select at least one stock above to see the comparison.")

# ---------------------------------------------------------------------------
# Raw Data Explorer
# ---------------------------------------------------------------------------

with st.expander("View Analytics Dataset"):
    st.dataframe(
        df.sort_values("date", ascending=False),
        use_container_width=True,
        hide_index=True,
    )

st.divider()

# ---------------------------------------------------------------------------
# Data Freshness Monitor
# ---------------------------------------------------------------------------

st.subheader("Data Freshness Monitor")



@st.cache_data(ttl=300)
def load_freshness_summary() -> dict:
    """Query the database for freshness data and evaluate all tickers."""
    try:
        engine = get_engine()
        ticker_data = fetch_ticker_freshness(engine)
        return evaluate_freshness(ticker_data, _FRESHNESS_TICKERS)
    except Exception as exc:
        return {"error": str(exc)}


freshness = load_freshness_summary()

if "error" in freshness:
    st.warning(f"Freshness check unavailable: {freshness['error']}")
else:
    _summary = freshness["summary"]
    _status = _summary["overall_status"]

    _status_color = {"HEALTHY": "🟢", "DEGRADED": "🟡", "CRITICAL": "🔴"}.get(
        _status, "⚪"
    )

    fc1, fc2, fc3, fc4 = st.columns(4)
    fc1.metric("Overall Status", f"{_status_color} {_status}")
    fc2.metric("Fresh Tickers", _summary["fresh"])
    fc3.metric("Stale Tickers", _summary["stale"])
    fc4.metric("Missing Tickers", _summary["missing"])

    _ticker_rows = []
    for _t in freshness["tickers"]:
        _behind = _t["trading_days_behind"]
        _ticker_rows.append(
            {
                "Ticker": _t["ticker"],
                "Status": _t["status"],
                "Latest Date": _t["latest_date"] or "—",
                "Expected Trading Date": _t["expected_trading_date"],
                "Trading Days Behind": _behind if _behind is not None else "N/A",
                "Last Ingested At": (
                    _t["latest_ingested_at"][:19].replace("T", " ")
                    if _t["latest_ingested_at"]
                    else "—"
                ),
            }
        )

    _freshness_df = pd.DataFrame(_ticker_rows)

    def _highlight_status(row):
        color = {"FRESH": "#d4edda", "STALE": "#fff3cd", "MISSING": "#f8d7da"}.get(
            row["Status"], ""
        )
        return [f"background-color: {color}"] * len(row)

    st.dataframe(
        _freshness_df.style.apply(_highlight_status, axis=1),
        use_container_width=True,
        hide_index=True,
    )

    st.caption(
        f"Reference trading date: **{freshness['reference_date']}** | "
        f"Stale threshold: {freshness['stale_threshold_trading_days']} trading day(s) | "
        f"Checked at: {freshness['timestamp_utc'][:19].replace('T', ' ')} UTC"
    )

st.caption(
    "MarketPulse | Data source: PostgreSQL — analytics.fct_stock_daily_metrics | "
    f"Last refreshed: {kpis['latest_date'].strftime('%Y-%m-%d')}"
)
