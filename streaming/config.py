"""
Kafka configuration for MarketPulse streaming pipeline.

All settings come from environment variables with safe defaults
for local development.  Never put real credentials here.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


# ---------------------------------------------------------------------------
# Broker
# ---------------------------------------------------------------------------

BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# ---------------------------------------------------------------------------
# Topics
# ---------------------------------------------------------------------------

TOPIC_STOCK_PRICES: str = os.getenv("KAFKA_TOPIC_STOCK_PRICES", "stock-prices")
TOPIC_DLQ: str = os.getenv("KAFKA_TOPIC_DLQ", "stock-prices-dlq")

# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

PRODUCER_CONFIG: dict = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    # Acknowledgement from all in-sync replicas
    "acks": "all",
    # Retry on transient errors
    "retries": 5,
    "retry.backoff.ms": 500,
    # Idempotent delivery — prevents duplicates from retries
    "enable.idempotence": True,
    "compression.type": "snappy",
}

# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

CONSUMER_GROUP_ID: str = os.getenv(
    "KAFKA_CONSUMER_GROUP_ID", "marketpulse-stock-consumer"
)

CONSUMER_CONFIG: dict = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": CONSUMER_GROUP_ID,
    # Start from earliest on a fresh group
    "auto.offset.reset": "earliest",
    # Manual commit — only after successful DB write
    "enable.auto.commit": False,
}

# ---------------------------------------------------------------------------
# Retry / DLQ
# ---------------------------------------------------------------------------

MAX_RETRIES: int = int(os.getenv("KAFKA_MAX_RETRIES", "3"))
RETRY_BACKOFF_S: float = float(os.getenv("KAFKA_RETRY_BACKOFF_S", "1.0"))

# ---------------------------------------------------------------------------
# Batch / poll
# ---------------------------------------------------------------------------

POLL_TIMEOUT_S: float = float(os.getenv("KAFKA_POLL_TIMEOUT_S", "2.0"))
BATCH_SIZE: int = int(os.getenv("KAFKA_BATCH_SIZE", "50"))
