"""
MarketPulse Kafka Consumer

Reads stock price events from 'stock-prices', validates them,
and upserts them into public.stock_prices in PostgreSQL.

Duplicate handling
------------------
The PostgreSQL upsert uses ON CONFLICT (ticker, date) DO UPDATE,
so re-processing the same event is safe and idempotent.
Kafka's idempotent producer prevents duplicate delivery at the
broker level; the upsert handles any that reach the consumer.

Dead-letter queue
-----------------
Events that fail validation or cannot be processed after MAX_RETRIES
are routed to 'stock-prices-dlq' via streaming.dlq.send_to_dlq().

Usage:
  # Run until manually stopped  (Ctrl-C)
  python streaming/consumer.py

  # Process at most N messages then stop
  python streaming/consumer.py --max-messages 100
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, Producer, KafkaError
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from streaming.config import (
    CONSUMER_CONFIG,
    PRODUCER_CONFIG,
    TOPIC_STOCK_PRICES,
    POLL_TIMEOUT_S,
    MAX_RETRIES,
    RETRY_BACKOFF_S,
)
from streaming.dlq import send_to_dlq

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("consumer")

# Required fields in every stock price event
REQUIRED_FIELDS = {"ticker", "trading_date", "open", "high", "low", "close", "volume"}


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def validate_event(event: dict) -> str | None:
    """
    Validate a parsed event dict.

    Returns None if valid, or a human-readable failure reason.
    """
    missing = REQUIRED_FIELDS - set(event.keys())
    if missing:
        return f"Missing required fields: {missing}"

    for field in ("open", "high", "low", "close"):
        try:
            val = float(event[field])
        except (TypeError, ValueError):
            return f"Non-numeric value in {field}: {event[field]!r}"
        if val <= 0:
            return f"Non-positive price in {field}: {val}"

    try:
        vol = int(event["volume"])
    except (TypeError, ValueError):
        return f"Non-numeric volume: {event['volume']!r}"
    if vol < 0:
        return f"Negative volume: {vol}"

    if float(event["high"]) < float(event["low"]):
        return f"high ({event['high']}) < low ({event['low']})"

    return None


# ---------------------------------------------------------------------------
# PostgreSQL upsert
# ---------------------------------------------------------------------------

UPSERT_SQL = text("""
    INSERT INTO public.stock_prices
        (ticker, date, open, high, low, close, adj_close, volume, ingested_at)
    VALUES
        (:ticker, :date, :open, :high, :low, :close, :close, :volume, :ingested_at)
    ON CONFLICT (ticker, date)
    DO UPDATE SET
        open        = EXCLUDED.open,
        high        = EXCLUDED.high,
        low         = EXCLUDED.low,
        close       = EXCLUDED.close,
        adj_close   = EXCLUDED.close,
        volume      = EXCLUDED.volume,
        ingested_at = EXCLUDED.ingested_at
""")


def upsert_event(engine, event: dict) -> None:
    with engine.begin() as conn:
        conn.execute(
            UPSERT_SQL,
            {
                "ticker": event["ticker"].upper(),
                "date": event["trading_date"],
                "open": float(event["open"]),
                "high": float(event["high"]),
                "low": float(event["low"]),
                "close": float(event["close"]),
                "volume": int(event["volume"]),
                "ingested_at": datetime.now(timezone.utc),
            },
        )


# ---------------------------------------------------------------------------
# Consumer loop
# ---------------------------------------------------------------------------


def consume_events(max_messages: int | None = None) -> dict:
    """
    Consume stock price events and upsert them into PostgreSQL.

    Parameters
    ----------
    max_messages : int | None
        Stop after consuming this many messages. None = run indefinitely.

    Returns
    -------
    dict  with keys: processed, skipped_validation, dlq_sent, db_errors
    """
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise ValueError("DATABASE_URL missing from .env")

    engine = create_engine(database_url, pool_pre_ping=True)
    consumer = Consumer(CONSUMER_CONFIG)
    dlq_producer = Producer(PRODUCER_CONFIG)

    consumer.subscribe([TOPIC_STOCK_PRICES])

    stats = {
        "processed": 0,
        "skipped_validation": 0,
        "dlq_sent": 0,
        "db_errors": 0,
    }

    empty_polls = 0
    MAX_EMPTY_POLLS = 10  # stop after 10 consecutive empty polls in bounded mode

    logger.info(
        "Consumer started. Topic=%s max_messages=%s",
        TOPIC_STOCK_PRICES,
        max_messages or "unlimited",
    )

    try:
        while True:
            if max_messages and stats["processed"] >= max_messages:
                logger.info("Reached max_messages=%d. Stopping.", max_messages)
                break

            msg = consumer.poll(timeout=POLL_TIMEOUT_S)

            if msg is None:
                if max_messages:
                    empty_polls += 1
                    if empty_polls >= MAX_EMPTY_POLLS:
                        logger.info(
                            "No new messages after %d polls. Stopping.", MAX_EMPTY_POLLS
                        )
                        break
                continue

            empty_polls = 0

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug("Partition EOF: %s [%d]", msg.topic(), msg.partition())
                    continue
                logger.error("Consumer error: %s", msg.error())
                continue

            raw = msg.value()
            key = msg.key()

            # 1. Deserialise
            try:
                event = json.loads(raw.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                logger.error("Deserialisation failed: %s", exc)
                send_to_dlq(
                    dlq_producer,
                    raw,
                    reason=f"deserialisation_error: {exc}",
                    original_key=key,
                    original_topic=msg.topic(),
                    original_partition=msg.partition(),
                    original_offset=msg.offset(),
                )
                stats["dlq_sent"] += 1
                consumer.commit(message=msg, asynchronous=False)
                continue

            # 2. Validate
            failure = validate_event(event)
            if failure:
                logger.warning("Validation failed: %s | key=%s", failure, key)
                send_to_dlq(
                    dlq_producer,
                    raw,
                    reason=f"validation_error: {failure}",
                    original_key=key,
                    original_topic=msg.topic(),
                    original_partition=msg.partition(),
                    original_offset=msg.offset(),
                )
                stats["skipped_validation"] += 1
                stats["dlq_sent"] += 1
                consumer.commit(message=msg, asynchronous=False)
                continue

            # 3. Upsert with retry
            db_success = False
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    upsert_event(engine, event)
                    db_success = True
                    break
                except Exception as exc:
                    logger.warning(
                        "DB upsert attempt %d failed for %s/%s: %s",
                        attempt,
                        event.get("ticker"),
                        event.get("trading_date"),
                        exc,
                    )
                    if attempt < MAX_RETRIES:
                        time.sleep(RETRY_BACKOFF_S * attempt)

            if not db_success:
                logger.error(
                    "DB upsert failed after %d attempts: %s/%s",
                    MAX_RETRIES,
                    event.get("ticker"),
                    event.get("trading_date"),
                )
                send_to_dlq(
                    dlq_producer,
                    raw,
                    reason=f"db_error: upsert failed after {MAX_RETRIES} attempts",
                    original_key=key,
                    original_topic=msg.topic(),
                    original_partition=msg.partition(),
                    original_offset=msg.offset(),
                )
                stats["db_errors"] += 1
                stats["dlq_sent"] += 1
            else:
                stats["processed"] += 1
                logger.debug("Processed: %s %s", event["ticker"], event["trading_date"])

            # Commit offset only after successful handling
            consumer.commit(message=msg, asynchronous=False)

    except KeyboardInterrupt:
        logger.info("Consumer interrupted by user.")
    finally:
        consumer.close()
        dlq_producer.flush(timeout=10)
        engine.dispose()

    logger.info(
        "Consumer finished. processed=%d  validation_skipped=%d  "
        "dlq_sent=%d  db_errors=%d",
        stats["processed"],
        stats["skipped_validation"],
        stats["dlq_sent"],
        stats["db_errors"],
    )
    return stats


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args():
    p = argparse.ArgumentParser(description="MarketPulse Kafka consumer")
    p.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Stop after processing this many messages (default: run indefinitely).",
    )
    return p.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    stats = consume_events(max_messages=args.max_messages)
    if stats["processed"] == 0 and stats["skipped_validation"] == 0:
        sys.exit(1)
