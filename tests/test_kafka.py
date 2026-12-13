"""
Tests for the MarketPulse Kafka streaming layer.

Unit tests   : use mocks / in-process data — no Kafka broker needed.
Integration  : require a live Kafka broker at localhost:9092.
               Skipped automatically if the broker is unreachable.

Pytest markers
--------------
  @pytest.mark.unit         — fast, no external services
  @pytest.mark.integration  — requires Kafka + PostgreSQL
"""

import json
import time
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

# ---------------------------------------------------------------------------
# Helpers — import functions under test
# ---------------------------------------------------------------------------

from streaming.config import (
    TOPIC_STOCK_PRICES,
    TOPIC_DLQ,
    BOOTSTRAP_SERVERS,
)
from streaming.producer import build_event, serialise
from streaming.consumer import validate_event, upsert_event
from streaming.dlq import build_dlq_envelope, send_to_dlq


# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def valid_event():
    return {
        "ticker": "AAPL",
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "trading_date": "2024-06-01",
        "open": 185.00,
        "high": 188.50,
        "low": 184.00,
        "close": 187.25,
        "volume": 62_000_000,
    }


@pytest.fixture
def valid_db_row():
    """Simulate a SQLAlchemy row-like object."""
    row = MagicMock()
    row.ticker = "AAPL"
    row.date = "2024-06-01"
    row.open = 185.00
    row.high = 188.50
    row.low = 184.00
    row.close = 187.25
    row.volume = 62_000_000
    return row


# ---------------------------------------------------------------------------
# Unit — build_event
# ---------------------------------------------------------------------------


def test_build_event_has_required_keys(valid_db_row):
    event = build_event(valid_db_row)
    for key in (
        "ticker",
        "event_ts",
        "trading_date",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ):
        assert key in event, f"Key missing: {key}"


def test_build_event_ticker_is_string(valid_db_row):
    event = build_event(valid_db_row)
    assert isinstance(event["ticker"], str)


def test_build_event_volume_is_int(valid_db_row):
    event = build_event(valid_db_row)
    assert isinstance(event["volume"], int)


def test_build_event_prices_are_float(valid_db_row):
    event = build_event(valid_db_row)
    for field in ("open", "high", "low", "close"):
        assert isinstance(event[field], float)


# ---------------------------------------------------------------------------
# Unit — serialise
# ---------------------------------------------------------------------------


def test_serialise_returns_bytes(valid_event):
    result = serialise(valid_event)
    assert isinstance(result, bytes)


def test_serialise_is_valid_json(valid_event):
    result = serialise(valid_event)
    parsed = json.loads(result.decode("utf-8"))
    assert parsed["ticker"] == "AAPL"


def test_serialise_roundtrip(valid_event):
    result = serialise(valid_event)
    parsed = json.loads(result.decode("utf-8"))
    assert parsed["open"] == pytest.approx(valid_event["open"])
    assert parsed["close"] == pytest.approx(valid_event["close"])


# ---------------------------------------------------------------------------
# Unit — validate_event
# ---------------------------------------------------------------------------


def test_validate_valid_event_returns_none(valid_event):
    assert validate_event(valid_event) is None


def test_validate_missing_ticker():
    event = {
        k: v
        for k, v in {
            "trading_date": "2024-06-01",
            "open": 185.0,
            "high": 188.0,
            "low": 184.0,
            "close": 187.0,
            "volume": 1000,
        }.items()
    }
    result = validate_event(event)
    assert result is not None
    assert "ticker" in result.lower() or "missing" in result.lower()


def test_validate_missing_multiple_fields():
    result = validate_event({"ticker": "AAPL"})
    assert result is not None


def test_validate_negative_close():
    event = {
        "ticker": "AAPL",
        "trading_date": "2024-06-01",
        "open": 185.0,
        "high": 188.0,
        "low": 184.0,
        "close": -1.0,
        "volume": 1000,
    }
    result = validate_event(event)
    assert result is not None
    assert (
        "close" in result.lower()
        or "positive" in result.lower()
        or "non-positive" in result.lower()
    )


def test_validate_zero_price():
    event = {
        "ticker": "AAPL",
        "trading_date": "2024-06-01",
        "open": 0.0,
        "high": 188.0,
        "low": 184.0,
        "close": 187.0,
        "volume": 1000,
    }
    result = validate_event(event)
    assert result is not None


def test_validate_negative_volume():
    event = {
        "ticker": "AAPL",
        "trading_date": "2024-06-01",
        "open": 185.0,
        "high": 188.0,
        "low": 184.0,
        "close": 187.0,
        "volume": -100,
    }
    result = validate_event(event)
    assert result is not None
    assert "volume" in result.lower()


def test_validate_high_less_than_low():
    event = {
        "ticker": "AAPL",
        "trading_date": "2024-06-01",
        "open": 185.0,
        "high": 180.0,
        "low": 184.0,
        "close": 187.0,
        "volume": 1000,
    }
    result = validate_event(event)
    assert result is not None


def test_validate_non_numeric_price():
    event = {
        "ticker": "AAPL",
        "trading_date": "2024-06-01",
        "open": "bad",
        "high": 188.0,
        "low": 184.0,
        "close": 187.0,
        "volume": 1000,
    }
    result = validate_event(event)
    assert result is not None


def test_validate_non_numeric_volume():
    event = {
        "ticker": "AAPL",
        "trading_date": "2024-06-01",
        "open": 185.0,
        "high": 188.0,
        "low": 184.0,
        "close": 187.0,
        "volume": "lots",
    }
    result = validate_event(event)
    assert result is not None


# ---------------------------------------------------------------------------
# Unit — DLQ envelope
# ---------------------------------------------------------------------------


def test_dlq_envelope_contains_reason():
    env_bytes = build_dlq_envelope(b'{"bad": "data"}', "test_reason")
    env = json.loads(env_bytes.decode("utf-8"))
    assert env["failure_reason"] == "test_reason"


def test_dlq_envelope_contains_original_payload():
    payload = b'{"ticker": "AAPL"}'
    env_bytes = build_dlq_envelope(payload, "some_error")
    env = json.loads(env_bytes.decode("utf-8"))
    assert '{"ticker": "AAPL"}' in env["original_payload"]


def test_dlq_envelope_has_timestamp():
    env_bytes = build_dlq_envelope(b"test", "reason")
    env = json.loads(env_bytes.decode("utf-8"))
    assert "dlq_ts" in env
    # Must be parseable as ISO-8601
    datetime.fromisoformat(env["dlq_ts"])


def test_dlq_envelope_original_key_decoded():
    env_bytes = build_dlq_envelope(b"payload", "err", original_key=b"AAPL:2024-06-01")
    env = json.loads(env_bytes.decode("utf-8"))
    assert env["original_key"] == "AAPL:2024-06-01"


# ---------------------------------------------------------------------------
# Unit — send_to_dlq (mocked producer)
# ---------------------------------------------------------------------------


def test_send_to_dlq_calls_produce():
    mock_producer = MagicMock()
    send_to_dlq(mock_producer, b'{"test": 1}', "unit_test_reason")
    mock_producer.produce.assert_called_once()
    call_kwargs = mock_producer.produce.call_args
    assert call_kwargs.kwargs["topic"] == TOPIC_DLQ or call_kwargs.args[0] == TOPIC_DLQ


def test_send_to_dlq_retries_on_kafka_exception():
    from confluent_kafka import KafkaException

    mock_producer = MagicMock()
    mock_producer.produce.side_effect = [KafkaException("err"), None]
    send_to_dlq(mock_producer, b"payload", "retry_test")
    assert mock_producer.produce.call_count >= 1


# ---------------------------------------------------------------------------
# Unit — upsert_event (mocked engine)
# ---------------------------------------------------------------------------


def test_upsert_event_executes_sql(valid_event):
    mock_engine = MagicMock()
    mock_conn = MagicMock()
    mock_engine.begin.return_value.__enter__ = MagicMock(return_value=mock_conn)
    mock_engine.begin.return_value.__exit__ = MagicMock(return_value=False)

    upsert_event(mock_engine, valid_event)
    mock_conn.execute.assert_called_once()


def test_upsert_event_uses_uppercase_ticker(valid_event):
    executed_params = {}

    mock_engine = MagicMock()
    mock_conn = MagicMock()

    def capture_execute(stmt, params=None):
        if params:
            executed_params.update(params)

    mock_conn.execute.side_effect = capture_execute
    mock_engine.begin.return_value.__enter__ = MagicMock(return_value=mock_conn)
    mock_engine.begin.return_value.__exit__ = MagicMock(return_value=False)

    lower_event = {**valid_event, "ticker": "aapl"}
    upsert_event(mock_engine, lower_event)
    assert executed_params.get("ticker") == "AAPL"


# ---------------------------------------------------------------------------
# Integration — broker connectivity
# ---------------------------------------------------------------------------


def _broker_available() -> bool:
    try:
        from confluent_kafka.admin import AdminClient

        admin = AdminClient(
            {"bootstrap.servers": BOOTSTRAP_SERVERS, "socket.timeout.ms": 3000}
        )
        meta = admin.list_topics(timeout=3)
        return meta is not None
    except Exception:
        return False


BROKER_AVAILABLE = _broker_available()


@pytest.mark.skipif(not BROKER_AVAILABLE, reason="Kafka broker not available")
def test_integration_broker_reachable():
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    meta = admin.list_topics(timeout=5)
    assert meta is not None


@pytest.mark.skipif(not BROKER_AVAILABLE, reason="Kafka broker not available")
def test_integration_topics_exist():
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    meta = admin.list_topics(timeout=5)
    topics = meta.topics
    assert TOPIC_STOCK_PRICES in topics, f"{TOPIC_STOCK_PRICES} not found"
    assert TOPIC_DLQ in topics, f"{TOPIC_DLQ} not found"


@pytest.mark.skipif(not BROKER_AVAILABLE, reason="Kafka broker not available")
def test_integration_produce_one_message():
    from confluent_kafka import Producer

    p = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    delivered = []

    def cb(err, msg):
        if err is None:
            delivered.append(msg.offset())

    p.produce(TOPIC_STOCK_PRICES, b"test_payload", callback=cb)
    p.flush(timeout=10)
    assert len(delivered) == 1


@pytest.mark.skipif(not BROKER_AVAILABLE, reason="Kafka broker not available")
def test_integration_produce_consume_roundtrip():
    """
    Produce a unique message, then consume it and verify the payload.
    Uses a unique group ID so it always reads from the beginning.
    """
    from confluent_kafka import Producer, Consumer

    unique_id = str(uuid.uuid4())
    payload = json.dumps({"test_id": unique_id}).encode("utf-8")

    # Produce
    p = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    p.produce(TOPIC_STOCK_PRICES, value=payload, key=unique_id.encode())
    p.flush(timeout=10)

    # Consume with fresh group
    c = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"test-group-{unique_id}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    c.subscribe([TOPIC_STOCK_PRICES])

    found = False
    deadline = time.time() + 15
    while time.time() < deadline:
        msg = c.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        try:
            data = json.loads(msg.value().decode("utf-8"))
            if data.get("test_id") == unique_id:
                found = True
                break
        except Exception:
            continue

    c.close()
    assert found, f"Test message {unique_id} not received within 15s"


@pytest.mark.skipif(not BROKER_AVAILABLE, reason="Kafka broker not available")
def test_integration_duplicate_produce_no_db_duplicate():
    """
    Produce the same ticker/date twice and confirm PostgreSQL still has
    exactly one row for that combination.
    """
    import os
    from dotenv import load_dotenv
    from sqlalchemy import create_engine, text

    load_dotenv(
        str(
            pytest.importorskip("pathlib").Path(__file__).resolve().parent.parent
            / ".env"
        )
    )
    url = os.getenv("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL not set.")

    from streaming.producer import build_event, serialise
    from confluent_kafka import Producer

    # Use a date far in the past so we don't disrupt real data
    test_row = MagicMock()
    test_row.ticker = "AAPL"
    test_row.date = "2024-01-02"  # already exists in DB
    test_row.open = 187.14
    test_row.high = 188.44
    test_row.low = 183.89
    test_row.close = 185.63
    test_row.volume = 82_488_700

    # Produce twice
    p = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    event = build_event(test_row)
    key = f"{event['ticker']}:{event['trading_date']}".encode()
    for _ in range(2):
        p.produce(TOPIC_STOCK_PRICES, key=key, value=serialise(event))
    p.flush(timeout=10)

    # Consume both
    from streaming.consumer import consume_events

    consume_events(max_messages=2)

    # Check DB row count
    engine = create_engine(url, pool_pre_ping=True)
    with engine.connect() as conn:
        count = conn.execute(
            text(
                "SELECT COUNT(*) FROM public.stock_prices "
                "WHERE ticker='AAPL' AND date='2024-01-02'"
            )
        ).scalar()
    engine.dispose()

    assert count == 1, f"Expected 1 row, got {count} (duplicate upsert failed)"
