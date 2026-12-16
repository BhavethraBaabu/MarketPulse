"""
Tests for quality/data_freshness.py

Unit tests cover:
  - Holiday calendar accuracy
  - is_trading_day for weekdays, weekends, and known holidays
  - last_expected_trading_day across weekends and holidays
  - trading_days_between counts
  - evaluate_freshness for all four scenarios:
      • all tickers fresh
      • stale tickers
      • missing tickers
      • empty dataset (no tickers in DB)
  - JSON report generation (write path, structure)

No live database connection is required for any unit test.
Integration tests (skipped when DATABASE_URL unavailable) query the real DB.
"""

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------------------
# Import the module under test
# ---------------------------------------------------------------------------

from quality.data_freshness import (  # noqa: E402
    TICKERS,
    evaluate_freshness,
    is_trading_day,
    last_expected_trading_day,
    trading_days_between,
    us_nyse_holidays,
)


# ---------------------------------------------------------------------------
# Holiday calendar
# ---------------------------------------------------------------------------


class TestUsNyseHolidays:
    def test_new_years_day_2024(self):
        # Jan 1 2024 is a Monday → no shift
        assert date(2024, 1, 1) in us_nyse_holidays(2024)

    def test_new_years_day_2022_observed_monday(self):
        # Jan 1 2022 is a Saturday → observed on Jan 3 (Monday) for NYSE
        # but actually for NYSE it's observed on Monday Dec 31 or Jan 3?
        # NYSE observes Saturday holidays on the preceding Friday.
        # Jan 1 2022 = Saturday → observed Dec 31 2021 (Friday)
        # However our implementation shifts Saturday → Friday
        # Jan 1 2022 = Saturday → observed Dec 31 2021 (Friday, prior year)
        # Our implementation shifts Saturday→Friday, so the holiday moves to 2021.
        # Confirm Jan 3, 2022 (Monday) is a normal trading day.
        assert is_trading_day(date(2022, 1, 3))

    def test_mlk_day_2024(self):
        # 3rd Monday of January 2024 = Jan 15
        assert date(2024, 1, 15) in us_nyse_holidays(2024)

    def test_presidents_day_2024(self):
        # 3rd Monday of February 2024 = Feb 19
        assert date(2024, 2, 19) in us_nyse_holidays(2024)

    def test_good_friday_2024(self):
        # Easter 2024 = March 31; Good Friday = March 29
        assert date(2024, 3, 29) in us_nyse_holidays(2024)

    def test_memorial_day_2024(self):
        # Last Monday of May 2024 = May 27
        assert date(2024, 5, 27) in us_nyse_holidays(2024)

    def test_juneteenth_2024(self):
        # June 19 2024 = Wednesday (no shift)
        assert date(2024, 6, 19) in us_nyse_holidays(2024)

    def test_juneteenth_not_in_2021(self):
        # Juneteenth became a federal holiday in 2022
        assert date(2021, 6, 19) not in us_nyse_holidays(2021)

    def test_independence_day_2024(self):
        # July 4 2024 = Thursday (no shift)
        assert date(2024, 7, 4) in us_nyse_holidays(2024)

    def test_independence_day_2026_observed(self):
        # July 4 2026 = Saturday → observed July 3 (Friday)
        assert date(2026, 7, 3) in us_nyse_holidays(2026)
        assert date(2026, 7, 4) not in us_nyse_holidays(2026)

    def test_labor_day_2024(self):
        # 1st Monday of September 2024 = Sep 2
        assert date(2024, 9, 2) in us_nyse_holidays(2024)

    def test_thanksgiving_2024(self):
        # 4th Thursday of November 2024 = Nov 28
        assert date(2024, 11, 28) in us_nyse_holidays(2024)

    def test_christmas_2024(self):
        # Dec 25 2024 = Wednesday (no shift)
        assert date(2024, 12, 25) in us_nyse_holidays(2024)

    def test_christmas_2021_observed(self):
        # Dec 25 2021 = Saturday → observed Dec 24 (Friday)
        assert date(2021, 12, 24) in us_nyse_holidays(2021)

    def test_returns_frozenset(self):
        h = us_nyse_holidays(2024)
        assert isinstance(h, frozenset)

    def test_ten_holidays_per_year_post_2022(self):
        # 10 NYSE holidays from 2022 onwards (Juneteenth added)
        assert len(us_nyse_holidays(2024)) == 10

    def test_nine_holidays_before_2022(self):
        assert len(us_nyse_holidays(2020)) == 9


# ---------------------------------------------------------------------------
# is_trading_day
# ---------------------------------------------------------------------------


class TestIsTradingDay:
    def test_monday_non_holiday(self):
        # 2024-01-08 is a Monday, not a holiday
        assert is_trading_day(date(2024, 1, 8))

    def test_friday_non_holiday(self):
        assert is_trading_day(date(2024, 1, 5))

    def test_saturday_not_trading(self):
        assert not is_trading_day(date(2024, 1, 6))

    def test_sunday_not_trading(self):
        assert not is_trading_day(date(2024, 1, 7))

    def test_mlk_day_not_trading(self):
        assert not is_trading_day(date(2024, 1, 15))

    def test_christmas_not_trading(self):
        assert not is_trading_day(date(2024, 12, 25))

    def test_good_friday_not_trading(self):
        assert not is_trading_day(date(2024, 3, 29))

    def test_day_after_thanksgiving_is_trading(self):
        # Friday after Thanksgiving 2024 is NOT a NYSE holiday (half day, but open)
        assert is_trading_day(date(2024, 11, 29))


# ---------------------------------------------------------------------------
# last_expected_trading_day
# ---------------------------------------------------------------------------


class TestLastExpectedTradingDay:
    def test_weekday_returns_same_day(self):
        # 2024-01-08 is Monday, not a holiday
        assert last_expected_trading_day(date(2024, 1, 8)) == date(2024, 1, 8)

    def test_saturday_returns_friday(self):
        # 2024-01-06 is Saturday → last trading day is Friday Jan 5
        assert last_expected_trading_day(date(2024, 1, 6)) == date(2024, 1, 5)

    def test_sunday_returns_friday(self):
        # 2024-01-07 is Sunday → last trading day is Friday Jan 5
        assert last_expected_trading_day(date(2024, 1, 7)) == date(2024, 1, 5)

    def test_holiday_returns_prior_trading_day(self):
        # Christmas 2024 = Wednesday Dec 25 → prior trading day = Tue Dec 24
        assert last_expected_trading_day(date(2024, 12, 25)) == date(2024, 12, 24)

    def test_monday_after_holiday_weekend(self):
        # MLK Day 2024 = Mon Jan 15 → last trading day = Fri Jan 12
        assert last_expected_trading_day(date(2024, 1, 15)) == date(2024, 1, 12)


# ---------------------------------------------------------------------------
# trading_days_between
# ---------------------------------------------------------------------------


class TestTradingDaysBetween:
    def test_same_date_returns_zero(self):
        d = date(2024, 1, 8)
        assert trading_days_between(d, d) == 0

    def test_start_after_end_returns_zero(self):
        assert trading_days_between(date(2024, 1, 10), date(2024, 1, 8)) == 0

    def test_one_trading_day_apart(self):
        # Monday Jan 8 to Tuesday Jan 9 = 1 trading day
        assert trading_days_between(date(2024, 1, 8), date(2024, 1, 9)) == 1

    def test_friday_to_monday_is_one(self):
        # Fri Jan 5 to Mon Jan 8 = 1 trading day (weekend skipped)
        assert trading_days_between(date(2024, 1, 5), date(2024, 1, 8)) == 1

    def test_spans_holiday(self):
        # Fri Jan 12 to Tue Jan 16 2024 (Mon Jan 15 = MLK Day)
        # Tue Jan 16 is the only trading day in (Jan 12, Jan 16]
        assert trading_days_between(date(2024, 1, 12), date(2024, 1, 16)) == 1

    def test_one_full_week(self):
        # Mon Jan 8 to Mon Jan 15 2024 (Jan 15 = MLK Day, non-trading)
        # Trading days: Tue 9, Wed 10, Thu 11, Fri 12 = 4
        assert trading_days_between(date(2024, 1, 8), date(2024, 1, 15)) == 4

    def test_across_weekend_and_holiday(self):
        # Thu Jan 11 to Wed Jan 17 2024
        # Fri 12, (Sat 13 skip), (Sun 14 skip), (Mon 15 holiday skip), Tue 16, Wed 17
        # = 3 trading days
        assert trading_days_between(date(2024, 1, 11), date(2024, 1, 17)) == 3


# ---------------------------------------------------------------------------
# evaluate_freshness — fresh data
# ---------------------------------------------------------------------------


class TestEvaluateFreshnessAllFresh:
    """All tickers present with data at the expected trading day."""

    @pytest.fixture
    def fresh_ticker_data(self):
        expected_day = date(2024, 1, 8)  # Monday, trading day
        ingested = datetime(2024, 1, 8, 20, 0, 0, tzinfo=timezone.utc)
        return {t: (expected_day, ingested) for t in TICKERS}

    def test_overall_status_healthy(self, fresh_ticker_data):
        report = evaluate_freshness(
            fresh_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        assert report["summary"]["overall_status"] == "HEALTHY"

    def test_all_tickers_fresh(self, fresh_ticker_data):
        report = evaluate_freshness(
            fresh_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        for t in report["tickers"]:
            assert t["status"] == "FRESH", f"{t['ticker']} should be FRESH"

    def test_zero_days_behind(self, fresh_ticker_data):
        report = evaluate_freshness(
            fresh_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        for t in report["tickers"]:
            assert t["trading_days_behind"] == 0

    def test_summary_counts(self, fresh_ticker_data):
        report = evaluate_freshness(
            fresh_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        s = report["summary"]
        assert s["fresh"] == len(TICKERS)
        assert s["stale"] == 0
        assert s["missing"] == 0

    def test_report_has_reference_date(self, fresh_ticker_data):
        report = evaluate_freshness(
            fresh_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        assert report["reference_date"] == "2024-01-08"


# ---------------------------------------------------------------------------
# evaluate_freshness — stale data
# ---------------------------------------------------------------------------


class TestEvaluateFreshnessStaleData:
    """Some tickers have data that is behind the expected trading day."""

    @pytest.fixture
    def stale_ticker_data(self):
        # Expected trading day = 2024-01-08 (Monday)
        # AAPL fresh (at expected day), others 3 trading days behind (Jan 3)
        expected_day = date(2024, 1, 8)
        stale_day = date(2024, 1, 3)  # Wednesday; 3 trading days before Jan 8
        ingested_fresh = datetime(2024, 1, 8, 20, 0, 0, tzinfo=timezone.utc)
        ingested_stale = datetime(2024, 1, 3, 20, 0, 0, tzinfo=timezone.utc)
        data = {
            "AAPL": (expected_day, ingested_fresh),
            "AMZN": (stale_day, ingested_stale),
            "GOOGL": (stale_day, ingested_stale),
            "MSFT": (expected_day, ingested_fresh),
            "NVDA": (stale_day, ingested_stale),
        }
        return data

    def test_overall_status_degraded(self, stale_ticker_data):
        report = evaluate_freshness(
            stale_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        assert report["summary"]["overall_status"] == "DEGRADED"

    def test_fresh_tickers_classified_correctly(self, stale_ticker_data):
        report = evaluate_freshness(
            stale_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        statuses = {t["ticker"]: t["status"] for t in report["tickers"]}
        assert statuses["AAPL"] == "FRESH"
        assert statuses["MSFT"] == "FRESH"

    def test_stale_tickers_classified_correctly(self, stale_ticker_data):
        report = evaluate_freshness(
            stale_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        statuses = {t["ticker"]: t["status"] for t in report["tickers"]}
        assert statuses["AMZN"] == "STALE"
        assert statuses["GOOGL"] == "STALE"
        assert statuses["NVDA"] == "STALE"

    def test_stale_days_behind(self, stale_ticker_data):
        report = evaluate_freshness(
            stale_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        stale = {t["ticker"]: t["trading_days_behind"] for t in report["tickers"]}
        assert stale["AMZN"] == 3
        assert stale["GOOGL"] == 3
        assert stale["NVDA"] == 3

    def test_summary_counts(self, stale_ticker_data):
        report = evaluate_freshness(
            stale_ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        s = report["summary"]
        assert s["fresh"] == 2
        assert s["stale"] == 3
        assert s["missing"] == 0


# ---------------------------------------------------------------------------
# evaluate_freshness — missing tickers
# ---------------------------------------------------------------------------


class TestEvaluateFreshnessMissingTickers:
    """Some or all tickers are absent from the database."""

    def test_missing_ticker_status(self):
        # Only AAPL in the database; rest are missing
        ingested = datetime(2024, 1, 8, 20, 0, 0, tzinfo=timezone.utc)
        ticker_data = {"AAPL": (date(2024, 1, 8), ingested)}
        report = evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        statuses = {t["ticker"]: t["status"] for t in report["tickers"]}
        for ticker in ["AMZN", "GOOGL", "MSFT", "NVDA"]:
            assert statuses[ticker] == "MISSING"

    def test_missing_ticker_latest_date_is_none(self):
        ticker_data = {"AAPL": (date(2024, 1, 8), None)}
        report = evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        for t in report["tickers"]:
            if t["ticker"] != "AAPL":
                assert t["latest_date"] is None

    def test_overall_status_degraded_with_one_missing(self):
        ticker_data = {t: (date(2024, 1, 8), None) for t in TICKERS if t != "NVDA"}
        report = evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        assert report["summary"]["overall_status"] == "DEGRADED"

    def test_overall_status_critical_all_missing(self):
        report = evaluate_freshness(
            {},
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        assert report["summary"]["overall_status"] == "CRITICAL"

    def test_missing_count(self):
        report = evaluate_freshness(
            {},
            TICKERS,
            reference_date=date(2024, 1, 8),
        )
        assert report["summary"]["missing"] == len(TICKERS)
        assert report["summary"]["fresh"] == 0


# ---------------------------------------------------------------------------
# evaluate_freshness — empty dataset
# ---------------------------------------------------------------------------


class TestEvaluateFreshnessEmptyDataset:
    """No expected tickers defined (pathological edge case)."""

    def test_empty_tickers_list(self):
        report = evaluate_freshness({}, [], reference_date=date(2024, 1, 8))
        assert report["summary"]["total_tickers"] == 0
        assert report["summary"]["overall_status"] == "CRITICAL"
        assert report["tickers"] == []

    def test_no_tickers_in_db_but_expected(self):
        report = evaluate_freshness(
            {},
            ["AAPL", "MSFT"],
            reference_date=date(2024, 1, 8),
        )
        assert report["summary"]["overall_status"] == "CRITICAL"
        assert len(report["tickers"]) == 2
        for t in report["tickers"]:
            assert t["status"] == "MISSING"


# ---------------------------------------------------------------------------
# evaluate_freshness — reference date on a weekend / holiday
# ---------------------------------------------------------------------------


class TestEvaluateFreshnessNonTradingReferenceDate:
    """When reference_date is a weekend, freshness is evaluated against the
    preceding Friday."""

    def test_saturday_reference_uses_friday(self):
        # Sat 2024-01-06 → Friday 2024-01-05
        ingested = datetime(2024, 1, 5, 20, 0, 0, tzinfo=timezone.utc)
        ticker_data = {t: (date(2024, 1, 5), ingested) for t in TICKERS}
        report = evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 6),  # Saturday
        )
        assert report["reference_date"] == "2024-01-05"
        assert report["summary"]["overall_status"] == "HEALTHY"

    def test_sunday_reference_uses_friday(self):
        ingested = datetime(2024, 1, 5, 20, 0, 0, tzinfo=timezone.utc)
        ticker_data = {t: (date(2024, 1, 5), ingested) for t in TICKERS}
        report = evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 7),  # Sunday
        )
        assert report["reference_date"] == "2024-01-05"

    def test_data_on_friday_not_flagged_on_saturday(self):
        """Data current through Friday should not be flagged when checked on Saturday."""
        ingested = datetime(2024, 1, 5, 20, 0, 0, tzinfo=timezone.utc)
        ticker_data = {t: (date(2024, 1, 5), ingested) for t in TICKERS}
        report = evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 6),  # Saturday
        )
        for t in report["tickers"]:
            assert t["status"] == "FRESH", (
                f"{t['ticker']} should be FRESH when checked on Saturday "
                f"with Friday data"
            )


# ---------------------------------------------------------------------------
# Report structure validation
# ---------------------------------------------------------------------------


class TestReportStructure:
    @pytest.fixture
    def sample_report(self):
        ticker_data = {t: (date(2024, 1, 8), None) for t in TICKERS}
        return evaluate_freshness(
            ticker_data,
            TICKERS,
            reference_date=date(2024, 1, 8),
        )

    def test_top_level_keys(self, sample_report):
        required = {
            "pipeline",
            "report_type",
            "timestamp_utc",
            "reference_date",
            "stale_threshold_trading_days",
            "summary",
            "tickers",
        }
        assert required.issubset(sample_report.keys())

    def test_report_type(self, sample_report):
        assert sample_report["report_type"] == "data_freshness"

    def test_pipeline_name(self, sample_report):
        assert sample_report["pipeline"] == "MarketPulse"

    def test_summary_keys(self, sample_report):
        required = {"total_tickers", "fresh", "stale", "missing", "overall_status"}
        assert required.issubset(sample_report["summary"].keys())

    def test_ticker_entry_keys(self, sample_report):
        required = {
            "ticker",
            "latest_date",
            "latest_ingested_at",
            "expected_trading_date",
            "trading_days_behind",
            "status",
        }
        for t in sample_report["tickers"]:
            assert required.issubset(t.keys())

    def test_ticker_count_matches_expected(self, sample_report):
        assert len(sample_report["tickers"]) == len(TICKERS)

    def test_tickers_sorted_alphabetically(self, sample_report):
        ticker_names = [t["ticker"] for t in sample_report["tickers"]]
        assert ticker_names == sorted(ticker_names)

    def test_report_is_json_serialisable(self, sample_report):
        serialised = json.dumps(sample_report)
        parsed = json.loads(serialised)
        assert parsed["pipeline"] == "MarketPulse"


# ---------------------------------------------------------------------------
# JSON report file generation
# ---------------------------------------------------------------------------


class TestGenerateFreshnessReport:
    def test_report_file_created(self, tmp_path):
        """generate_freshness_report writes a JSON file to REPORT_DIR."""
        from quality import data_freshness as df_mod

        # Patch REPORT_DIR to a temp directory and DB query
        mock_engine = MagicMock()
        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        mock_engine.connect.return_value = mock_conn

        # Build rows that look like SQLAlchemy RowProxy objects
        Row = type(
            "Row",
            (),
            {
                "__init__": lambda self, ticker, ld, ia: (
                    setattr(self, "ticker", ticker)
                    or setattr(self, "latest_date", ld)
                    or setattr(self, "latest_ingested_at", ia)
                ),
            },
        )

        d = date(2024, 1, 8)
        ia = datetime(2024, 1, 8, 20, 0, tzinfo=timezone.utc)
        mock_rows = [Row(t, d, ia) for t in TICKERS]
        mock_conn.execute.return_value.fetchall.return_value = mock_rows

        orig_report_dir = df_mod.REPORT_DIR
        df_mod.REPORT_DIR = tmp_path
        try:
            report, report_path = df_mod.generate_freshness_report(engine=mock_engine)
        finally:
            df_mod.REPORT_DIR = orig_report_dir

        assert report_path.exists()
        assert report_path.suffix == ".json"

    def test_report_file_has_valid_json(self, tmp_path):
        from quality import data_freshness as df_mod

        mock_engine = MagicMock()
        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        mock_engine.connect.return_value = mock_conn

        Row = type(
            "Row",
            (),
            {
                "__init__": lambda self, ticker, ld, ia: (
                    setattr(self, "ticker", ticker)
                    or setattr(self, "latest_date", ld)
                    or setattr(self, "latest_ingested_at", ia)
                ),
            },
        )
        d = date(2024, 1, 8)
        ia = datetime(2024, 1, 8, 20, 0, tzinfo=timezone.utc)
        mock_rows = [Row(t, d, ia) for t in TICKERS]
        mock_conn.execute.return_value.fetchall.return_value = mock_rows

        orig_report_dir = df_mod.REPORT_DIR
        df_mod.REPORT_DIR = tmp_path
        try:
            report, report_path = df_mod.generate_freshness_report(engine=mock_engine)
        finally:
            df_mod.REPORT_DIR = orig_report_dir

        with report_path.open() as fh:
            data = json.load(fh)
        assert data["pipeline"] == "MarketPulse"
        assert len(data["tickers"]) == len(TICKERS)


# ---------------------------------------------------------------------------
# Integration tests — live PostgreSQL (skipped when unavailable)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def live_engine():
    """Return a live SQLAlchemy engine. Skip when DATABASE_URL is not set."""
    from dotenv import load_dotenv

    load_dotenv(PROJECT_ROOT / ".env")
    url = os.getenv("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL not set.")
    try:
        from sqlalchemy import create_engine

        engine = create_engine(url, pool_pre_ping=True)
        with engine.connect():
            pass
        yield engine
        engine.dispose()
    except Exception as exc:
        pytest.skip(f"PostgreSQL unavailable: {exc}")


def test_integration_fetch_returns_known_tickers(live_engine):
    from quality.data_freshness import fetch_ticker_freshness

    data = fetch_ticker_freshness(live_engine)
    assert len(data) > 0
    for ticker in data:
        assert ticker in TICKERS


def test_integration_latest_date_is_valid_date(live_engine):
    from quality.data_freshness import fetch_ticker_freshness

    data = fetch_ticker_freshness(live_engine)
    for ticker, (latest_date, _) in data.items():
        # Accept both date and datetime objects from different drivers
        d = latest_date.date() if hasattr(latest_date, "date") else latest_date
        assert isinstance(d, date), f"{ticker}: latest_date is not a date"


def test_integration_freshness_report_overall_status(live_engine):
    from quality.data_freshness import evaluate_freshness, fetch_ticker_freshness

    data = fetch_ticker_freshness(live_engine)
    report = evaluate_freshness(data, TICKERS)
    assert report["summary"]["overall_status"] in {"HEALTHY", "DEGRADED", "CRITICAL"}


def test_integration_all_expected_tickers_in_report(live_engine):
    from quality.data_freshness import evaluate_freshness, fetch_ticker_freshness

    data = fetch_ticker_freshness(live_engine)
    report = evaluate_freshness(data, TICKERS)
    reported = {t["ticker"] for t in report["tickers"]}
    assert reported == set(TICKERS)
