"""
MarketPulse Dead-Letter Queue helpers.

Provides:
  - send_to_dlq()   — route a failed event to stock-prices-dlq
  - replay_dlq()    — reprocess messages from the DLQ

A message ends up in the DLQ when:
  1. JSON deserialisation fails.
  2. Schema validation fails (missing required fields, non-positive prices…).
  3. PostgreSQL upsert fails after MAX_RETRIES attempts.

The DLQ envelope wraps the original raw payload with a failure reason
and timestamp so issues can be diagnosed and replayed later.
"""

import json
import logging
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, KafkaException

from streaming.config import (
    BOOTSTRAP_SERVERS,
    CONSUMER_CONFIG,
    PRODUCER_CONFIG,
    TOPIC_DLQ,
    POLL_TIMEOUT_S,
    MAX_RETRIES,
    RETRY_BACKOFF_S,
)

logger = logging.getLogger("dlq")


# ---------------------------------------------------------------------------
# DLQ envelope
# ---------------------------------------------------------------------------


def build_dlq_envelope(
    original_payload: bytes,
    reason: str,
    original_key: bytes | None = None,
    original_topic: str | None = None,
    original_partition: int | None = None,
    original_offset: int | None = None,
) -> bytes:
    envelope = {
        "dlq_ts":             datetime.now(timezone.utc).isoformat(),
        "failure_reason":     reason,
        "original_topic":     original_topic,
        "original_partition": original_partition,
        "original_offset":    original_offset,
        "original_key":       original_key.decode("utf-8") if original_key else None,
        "original_payload":   original_payload.decode("utf-8", errors="replace"),
    }
    return json.dumps(envelope, default=str).encode("utf-8")


# ---------------------------------------------------------------------------
# Send a failed event to the DLQ
# ---------------------------------------------------------------------------


def send_to_dlq(
    producer: Producer,
    original_payload: bytes,
    reason: str,
    original_key: bytes | None = None,
    original_topic: str | None = None,
    original_partition: int | None = None,
    original_offset: int | None = None,
) -> None:
    envelope = build_dlq_envelope(
        original_payload=original_payload,
        reason=reason,
        original_key=original_key,
        original_topic=original_topic,
        original_partition=original_partition,
        original_offset=original_offset,
    )

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            producer.produce(
                topic=TOPIC_DLQ,
                key=original_key,
                value=envelope,
            )
            producer.poll(0)
            logger.warning(
                "Event routed to DLQ | reason=%s key=%s",
                reason,
                original_key.decode("utf-8") if original_key else None,
            )
            return
        except (KafkaException, BufferError) as exc:
            logger.error(
                "DLQ send attempt %d failed: %s", attempt, exc
            )
            time.sleep(RETRY_BACKOFF_S)

    logger.critical(
        "Failed to send event to DLQ after %d attempts. "
        "Event is permanently lost. key=%s",
        MAX_RETRIES,
        original_key,
    )


# ---------------------------------------------------------------------------
# Replay DLQ messages
# ---------------------------------------------------------------------------


def replay_dlq(
    target_producer: Producer,
    target_topic: str,
    max_messages: int = 1000,
) -> int:
    """
    Read up to `max_messages` from the DLQ and republish them to `target_topic`.

    Returns the number of messages replayed.

    NOTE: This creates a temporary consumer group for the replay operation.
          It does NOT commit offsets in the DLQ consumer group, so you can
          replay the same messages multiple times if needed.
    """
    replay_config = {
        **CONSUMER_CONFIG,
        "group.id": "marketpulse-dlq-replay",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }

    consumer = Consumer(replay_config)
    consumer.subscribe([TOPIC_DLQ])

    replayed = 0

    try:
        logger.info(
            "Starting DLQ replay. Target topic: %s. Max messages: %d",
            target_topic,
            max_messages,
        )

        empty_polls = 0
        while replayed < max_messages and empty_polls < 5:
            msg = consumer.poll(timeout=POLL_TIMEOUT_S)

            if msg is None:
                empty_polls += 1
                continue

            if msg.error():
                logger.error("DLQ consumer error: %s", msg.error())
                continue

            empty_polls = 0

            try:
                envelope = json.loads(msg.value().decode("utf-8"))
                original_payload = envelope.get("original_payload", "")
                original_key = envelope.get("original_key", "")

                target_producer.produce(
                    topic=target_topic,
                    key=original_key.encode("utf-8") if original_key else None,
                    value=original_payload.encode("utf-8"),
                )
                target_producer.poll(0)
                replayed += 1
                logger.info(
                    "Replayed DLQ message %d | key=%s", replayed, original_key
                )

            except (json.JSONDecodeError, KeyError, UnicodeDecodeError) as exc:
                logger.error("Cannot parse DLQ envelope: %s", exc)

    finally:
        consumer.close()

    target_producer.flush(timeout=30)
    logger.info("DLQ replay complete. Messages replayed: %d", replayed)
    return replayed
