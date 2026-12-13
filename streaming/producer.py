"""
MarketPulse Kafka Producer

Publishes stock price events from the existing PostgreSQL database
(public.stock_prices) to the 'stock-prices' Kafka topic.

Each event is a JSON-serialised dict with the following schema:
  {
    "ticker"       : str,
    "event_ts"     : str  (ISO-8601, UTC — when the event was produced),
    "trading_date" : str  (YYYY-MM-DD),
    "open"         : float,
    "high"         : float,
    "low"          : float,
    "close"        : float,
    "volume"       : int,
  }

NOTE: This replays historical records from the database.
      It is NOT a live market data feed.

Usage:
  # Produce all records
  python streaming/producer.py

  # Produce only a specific ticker
  python streaming/producer.py --ticker AAPL

  # Produce records after a given date (historical replay)
  python streaming/producer.py --since 2026-01-01
"""

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer, KafkaException
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from streaming.config import (
    PRODUCER_CONFIG,
    TOPIC_STOCK_PRICES,
    BATCH_SIZE,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("producer")


# ---------------------------------------------------------------------------
# Event serialisation
# ---------------------------------------------------------------------------


def build_event(row) -> dict:
    """Convert a database row to a Kafka event dict."""
    return {
        "ticker": str(row.ticker),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "trading_date": str(row.date),
        "open": float(row.open),
        "high": float(row.high),
        "low": float(row.low),
        "close": float(row.close),
        "volume": int(row.volume),
    }


def serialise(event: dict) -> bytes:
    return json.dumps(event, default=str).encode("utf-8")


# ---------------------------------------------------------------------------
# Delivery callbacks
# ---------------------------------------------------------------------------


def on_delivery(err, msg):
    if err:
        logger.error(
            "Delivery failed | topic=%s key=%s error=%s", msg.topic(), msg.key(), err
        )
    else:
        logger.debug(
            "Delivered | topic=%s partition=%d offset=%d key=%s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            msg.key(),
        )


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------


def produce_events(
    ticker: str | None = None,
    since: str | None = None,
) -> int:
    """
    Produce stock price events to Kafka.

    Parameters
    ----------
    ticker : str | None
        If set, only events for this ticker are produced.
    since  : str | None
        If set (YYYY-MM-DD), only records on or after this date are produced.

    Returns
    -------
    int
        Number of events produced.
    """
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise ValueError("DATABASE_URL missing from .env")

    engine = create_engine(database_url, pool_pre_ping=True)

    # Build parameterised query
    filters = []
    params: dict = {}
    if ticker:
        filters.append("ticker = :ticker")
        params["ticker"] = ticker.upper()
    if since:
        filters.append("date >= :since")
        params["since"] = since

    where_clause = ("WHERE " + " AND ".join(filters)) if filters else ""
    query = text(f"""
        SELECT ticker, date, open, high, low, close, volume
        FROM public.stock_prices
        {where_clause}
        ORDER BY date, ticker
    """)

    producer = Producer(PRODUCER_CONFIG)
    total_produced = 0
    total_errors = 0

    try:
        with engine.connect() as conn:
            rows = conn.execute(query, params).fetchall()

        logger.info("Records to produce: %d", len(rows))

        for i, row in enumerate(rows, 1):
            event = build_event(row)
            key = f"{event['ticker']}:{event['trading_date']}".encode("utf-8")
            payload = serialise(event)

            # Retry loop per message
            delivered = False
            for attempt in range(1, 4):
                try:
                    producer.produce(
                        topic=TOPIC_STOCK_PRICES,
                        key=key,
                        value=payload,
                        callback=on_delivery,
                    )
                    delivered = True
                    break
                except BufferError:
                    logger.warning(
                        "Producer buffer full, polling… (attempt %d)", attempt
                    )
                    producer.poll(1)
                except KafkaException as exc:
                    logger.error("KafkaException on attempt %d: %s", attempt, exc)
                    time.sleep(1)

            if delivered:
                total_produced += 1
            else:
                total_errors += 1
                logger.error("Failed to enqueue event: %s", key)

            # Poll every BATCH_SIZE messages to trigger delivery callbacks
            if i % BATCH_SIZE == 0:
                producer.poll(0)
                logger.info("Progress: %d / %d", i, len(rows))

        # Flush remaining messages
        logger.info("Flushing producer…")
        undelivered = producer.flush(timeout=30)
        if undelivered > 0:
            logger.warning(
                "%d messages not delivered within flush timeout.", undelivered
            )

    finally:
        engine.dispose()

    logger.info(
        "Producer finished. Produced=%d  Errors=%d  Undelivered=%d",
        total_produced,
        total_errors,
        undelivered if "undelivered" in dir() else 0,
    )
    return total_produced


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args():
    p = argparse.ArgumentParser(description="MarketPulse Kafka producer")
    p.add_argument("--ticker", help="Produce events for one ticker only")
    p.add_argument(
        "--since",
        help="Produce events on or after this date (YYYY-MM-DD). "
        "Useful for historical replay.",
    )
    return p.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    count = produce_events(ticker=args.ticker, since=args.since)
    if count == 0:
        logger.error("No events produced.")
        sys.exit(1)
    logger.info("Done. %d events produced.", count)
