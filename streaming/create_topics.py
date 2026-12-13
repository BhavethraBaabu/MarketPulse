"""
Create required Kafka topics for the MarketPulse pipeline.

Topics created:
  stock-prices       — live and historical stock price events
  stock-prices-dlq   — dead-letter queue for unprocessable events

Run once before starting producer / consumer:
  python streaming/create_topics.py
"""

import logging
import sys

from confluent_kafka.admin import AdminClient, NewTopic

from streaming.config import (
    BOOTSTRAP_SERVERS,
    TOPIC_STOCK_PRICES,
    TOPIC_DLQ,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("create_topics")

TOPICS = [
    NewTopic(
        TOPIC_STOCK_PRICES,
        num_partitions=3,
        replication_factor=1,
        config={"retention.ms": str(7 * 24 * 60 * 60 * 1000)},  # 7 days
    ),
    NewTopic(
        TOPIC_DLQ,
        num_partitions=1,
        replication_factor=1,
        config={"retention.ms": str(30 * 24 * 60 * 60 * 1000)},  # 30 days
    ),
]


def create_topics() -> bool:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    futures = admin.create_topics(TOPICS)
    success = True

    for topic, future in futures.items():
        try:
            future.result()
            logger.info("Topic created: %s", topic)
        except Exception as exc:
            if (
                "TOPIC_ALREADY_EXISTS" in str(exc)
                or "already exists" in str(exc).lower()
            ):
                logger.info("Topic already exists (skipping): %s", topic)
            else:
                logger.error("Failed to create topic %s: %s", topic, exc)
                success = False

    return success


if __name__ == "__main__":
    logger.info("Connecting to Kafka at %s", BOOTSTRAP_SERVERS)
    ok = create_topics()
    if not ok:
        logger.error("Topic creation failed.")
        sys.exit(1)
    logger.info("All topics ready.")
