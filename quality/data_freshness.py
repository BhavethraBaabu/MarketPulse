"""
MarketPulse — Data Freshness Monitor

Queries PostgreSQL to determine the latest available trading date and last
successful ingestion timestamp for each expected ticker.  Compares against
the most recent US NYSE trading day and classifies each ticker as:

  FRESH   – data is at or within tolerance of the latest expected trading day
  STALE   – data exists but is behind by more than STALE_TRADING_DAYS
  MISSING – no records found for the ticker at all

Accounts for US NYSE weekends and market holidays so that non-trading days
are never flagged as missing data.

Output: timestamped JSON report written to data/freshness_reports/.
"""

import json
import logging
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")

TICKERS = ["AAPL", "AMZN", "GOOGL", "MSFT", "NVDA"]
REPORT_DIR = PROJECT_ROOT / "data" / "freshness_reports"

# A ticker is considered STALE when its data is behind by more than this many
# trading days.  Set to 1 so that 0-day lag = FRESH, 1+-day lag = STALE.
STALE_TRADING_DAYS = 1

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("MarketPulseFreshness")


# ---------------------------------------------------------------------------
# US NYSE holiday calendar (pure Python, no external library required)
# ---------------------------------------------------------------------------


def _easter(year: int) -> date:
    """Return the date of Easter Sunday for the given year (Gregorian)."""
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    ll = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * ll) // 451
    month = (h + ll - 7 * m + 114) // 31
    day = ((h + ll - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _observed(holiday: date) -> date:
    """Shift a weekend holiday to the nearest weekday (Friday or Monday)."""
    if holiday.weekday() == 5:   # Saturday → Friday
        return holiday - timedelta(days=1)
    if holiday.weekday() == 6:   # Sunday → Monday
        return holiday + timedelta(days=1)
    return holiday


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    """Return the nth occurrence of weekday (Mon=0 … Sun=6) in month/year."""
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (n - 1) * 7)


def _last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    """Return the last occurrence of weekday (Mon=0 … Sun=6) in month/year."""
    next_month_first = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    last = next_month_first - timedelta(days=1)
    offset = (last.weekday() - weekday) % 7
    return last - timedelta(days=offset)


def us_nyse_holidays(year: int) -> frozenset:
    """Return a frozenset of US NYSE market holiday dates for the given year."""
    good_friday = _easter(year) - timedelta(days=2)
    holidays = {
        _observed(date(year, 1, 1)),          # New Year's Day
        _nth_weekday(year, 1, 0, 3),          # MLK Day          (3rd Mon Jan)
        _nth_weekday(year, 2, 0, 3),          # Presidents' Day  (3rd Mon Feb)
        good_friday,                           # Good Friday      (Fri before Easter)
        _last_weekday_of_month(year, 5, 0),   # Memorial Day     (last Mon May)
        _observed(date(year, 7, 4)),           # Independence Day
        _nth_weekday(year, 9, 0, 1),           # Labor Day        (1st Mon Sep)
        _nth_weekday(year, 11, 3, 4),          # Thanksgiving     (4th Thu Nov)
        _observed(date(year, 12, 25)),         # Christmas Day
    }
    # Juneteenth National Independence Day (June 19) — observed from 2022
    if year >= 2022:
        holidays.add(_observed(date(year, 6, 19)))
    return frozenset(holidays)


def is_trading_day(d: date) -> bool:
    """Return True if *d* is a US NYSE trading day (weekday and not a holiday)."""
    if d.weekday() >= 5:                      # Saturday (5) or Sunday (6)
        return False
    return d not in us_nyse_holidays(d.year)


def last_expected_trading_day(reference: date | None = None) -> date:
    """
    Return the most recent US NYSE trading day on or before *reference*.
    Uses today (UTC) when *reference* is None.
    """
    if reference is None:
        reference = datetime.now(timezone.utc).date()
    d = reference
    while not is_trading_day(d):
        d -= timedelta(days=1)
    return d


def trading_days_between(start: date, end: date) -> int:
    """
    Count US NYSE trading days in the half-open interval (start, end].
    Returns 0 when start >= end (data is current or in the future).
    """
    if start >= end:
        return 0
    count = 0
    d = start + timedelta(days=1)
    while d <= end:
        if is_trading_day(d):
            count += 1
        d += timedelta(days=1)
    return count


# ---------------------------------------------------------------------------
# PostgreSQL query
# ---------------------------------------------------------------------------

_FRESHNESS_QUERY = text("""
    SELECT
        ticker,
        MAX(date)         AS latest_date,
        MAX(ingested_at)  AS latest_ingested_at
    FROM public.stock_prices
    WHERE ticker = ANY(:tickers)
    GROUP BY ticker
    ORDER BY ticker
""")


def fetch_ticker_freshness(engine) -> dict:
    """
    Query the database for the latest trading date and ingestion timestamp
    per ticker.

    Returns
    -------
    dict[str, tuple[date, datetime]]
        Maps ticker -> (latest_date, latest_ingested_at).
        Tickers absent from the database are not included.
    """
    with engine.connect() as conn:
        rows = conn.execute(_FRESHNESS_QUERY, {"tickers": TICKERS}).fetchall()
    return {
        row.ticker: (row.latest_date, row.latest_ingested_at)
        for row in rows
    }


# ---------------------------------------------------------------------------
# Freshness evaluation (pure function — no I/O, fully testable)
# ---------------------------------------------------------------------------


def evaluate_freshness(
    ticker_data: dict,
    expected_tickers: list,
    reference_date: date | None = None,
    stale_days: int = STALE_TRADING_DAYS,
) -> dict:
    """
    Classify each expected ticker as FRESH, STALE, or MISSING.

    Parameters
    ----------
    ticker_data:
        Dict returned by :func:`fetch_ticker_freshness`.
    expected_tickers:
        List of ticker symbols that should have data.
    reference_date:
        The date to evaluate freshness against.  Defaults to the most
        recent trading day before or on today (UTC).
    stale_days:
        Maximum number of trading days a ticker may be behind before it
        is classified as STALE.  With the default of 1, a ticker whose
        latest date equals the expected trading day is FRESH; any lag at
        all makes it STALE.

    Returns
    -------
    dict
        Full freshness report (suitable for JSON serialisation).
    """
    expected_trading_day = last_expected_trading_day(reference_date)
    now_utc = datetime.now(timezone.utc)

    ticker_reports: list[dict] = []
    fresh_count = stale_count = missing_count = 0

    for ticker in sorted(expected_tickers):
        if ticker not in ticker_data:
            ticker_reports.append(
                {
                    "ticker": ticker,
                    "latest_date": None,
                    "latest_ingested_at": None,
                    "expected_trading_date": expected_trading_day.isoformat(),
                    "trading_days_behind": None,
                    "status": "MISSING",
                }
            )
            missing_count += 1
            continue

        latest_date, latest_ingested_at = ticker_data[ticker]

        # Coerce to date if the driver returns datetime
        if hasattr(latest_date, "date"):
            latest_date = latest_date.date()

        days_behind = trading_days_between(latest_date, expected_trading_day)

        if days_behind < stale_days:
            status = "FRESH"
            fresh_count += 1
        else:
            status = "STALE"
            stale_count += 1

        # Serialise ingested_at timestamp
        if latest_ingested_at is not None:
            ingested_str = (
                latest_ingested_at.isoformat()
                if hasattr(latest_ingested_at, "isoformat")
                else str(latest_ingested_at)
            )
        else:
            ingested_str = None

        ticker_reports.append(
            {
                "ticker": ticker,
                "latest_date": latest_date.isoformat(),
                "latest_ingested_at": ingested_str,
                "expected_trading_date": expected_trading_day.isoformat(),
                "trading_days_behind": days_behind,
                "status": status,
            }
        )

    total = len(expected_tickers)
    if total == 0 or missing_count == total:
        overall_status = "CRITICAL"
    elif missing_count > 0 or stale_count > 0:
        overall_status = "DEGRADED"
    else:
        overall_status = "HEALTHY"

    return {
        "pipeline": "MarketPulse",
        "report_type": "data_freshness",
        "timestamp_utc": now_utc.isoformat(),
        "reference_date": expected_trading_day.isoformat(),
        "stale_threshold_trading_days": stale_days,
        "summary": {
            "total_tickers": total,
            "fresh": fresh_count,
            "stale": stale_count,
            "missing": missing_count,
            "overall_status": overall_status,
        },
        "tickers": ticker_reports,
    }


# ---------------------------------------------------------------------------
# Report generation (I/O layer)
# ---------------------------------------------------------------------------


def generate_freshness_report(engine=None) -> tuple[dict, Path]:
    """
    Run the full freshness check against the database and persist the result.

    Parameters
    ----------
    engine:
        Optional SQLAlchemy engine.  Created from DATABASE_URL when None.

    Returns
    -------
    (report_dict, report_path)
    """
    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    _dispose = False
    if engine is None:
        if not DATABASE_URL:
            raise ValueError("DATABASE_URL missing from .env")
        engine = create_engine(DATABASE_URL, pool_pre_ping=True)
        _dispose = True

    try:
        ticker_data = fetch_ticker_freshness(engine)
    finally:
        if _dispose:
            engine.dispose()

    report = evaluate_freshness(ticker_data, TICKERS)

    timestamp_label = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    report_path = REPORT_DIR / f"freshness_report_{timestamp_label}.json"

    with report_path.open("w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=4)

    return report, report_path


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def main() -> int:
    logger.info("Starting MarketPulse data freshness check.")

    try:
        report, report_path = generate_freshness_report()
    except Exception as exc:
        logger.error("Freshness check failed: %s", exc)
        return 1

    summary = report["summary"]
    logger.info("Reference trading date : %s", report["reference_date"])
    logger.info("Overall status         : %s", summary["overall_status"])
    logger.info(
        "Tickers — Fresh: %d  Stale: %d  Missing: %d",
        summary["fresh"],
        summary["stale"],
        summary["missing"],
    )

    for t in report["tickers"]:
        behind = t["trading_days_behind"]
        behind_str = (
            f"{behind} trading day(s) behind" if behind is not None else "not found"
        )
        logger.info(
            "  %-6s  %-8s  latest=%-12s  %s",
            t["ticker"],
            t["status"],
            t["latest_date"] or "N/A",
            behind_str,
        )

    logger.info("Freshness report saved: %s", report_path)

    if summary["overall_status"] == "CRITICAL":
        logger.error("CRITICAL: All tickers are missing from the database.")
        return 1

    if summary["overall_status"] == "DEGRADED":
        logger.warning("DEGRADED: Some tickers are stale or missing.")
        return 1

    logger.info("All tickers are fresh.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
