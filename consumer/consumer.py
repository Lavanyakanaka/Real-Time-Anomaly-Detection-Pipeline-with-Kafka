"""
Consumer / Anomaly Detector Service
====================================
Reads events from the ``raw_events`` Kafka topic, maintains a per-device
rolling window, detects statistical anomalies using a z-score test, and
publishes each detected anomaly to the ``anomalies`` topic.

Algorithm
---------
For every incoming event (device_id, metric):
  1. Retrieve (or initialise) a deque of the last ROLLING_WINDOW_SIZE values
     for that device_id.
  2. Only attempt detection once MIN_WINDOW_SIZE samples have accumulated.
  3. Compute the sample mean µ and sample standard deviation σ of the window.
  4. If |metric − µ| / σ > Z_SCORE_THRESHOLD → anomaly.
  5. Append the new value to the window (after detection so the reference
     distribution is uncontaminated by the current observation).
  6. Publish the enriched anomaly event to the output topic.

Anomaly event schema
--------------------
{
    "device_id":  "device_003",
    "timestamp":  "<original event timestamp>",
    "metric":     <original metric value>,
    "unit":       "units",
    "source":     "synthetic",
    "mean":       <window mean at detection time>,
    "std_dev":    <window sample std-dev at detection time>,
    "z_score":    <calculated z-score>,
    "detected_at": "<ISO-8601 UTC timestamp>"
}

Environment variables
---------------------
KAFKA_BOOTSTRAP_SERVERS   broker list             (default: localhost:9092)
INPUT_TOPIC               source topic            (default: raw_events)
OUTPUT_TOPIC              destination topic        (default: anomalies)
CONSUMER_GROUP            consumer group id        (default: anomaly-detector-group)
ROLLING_WINDOW_SIZE       max window depth         (default: 100)
MIN_WINDOW_SIZE           samples before detection (default: 30)
Z_SCORE_THRESHOLD         anomaly z-score cutoff   (default: 3.0)
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from collections import deque
from datetime import datetime, timezone
from typing import Deque

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] consumer – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ─── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC: str = os.environ.get("INPUT_TOPIC", "raw_events")
OUTPUT_TOPIC: str = os.environ.get("OUTPUT_TOPIC", "anomalies")
CONSUMER_GROUP: str = os.environ.get("CONSUMER_GROUP", "anomaly-detector-group")
ROLLING_WINDOW_SIZE: int = int(os.environ.get("ROLLING_WINDOW_SIZE", "100"))
MIN_WINDOW_SIZE: int = int(os.environ.get("MIN_WINDOW_SIZE", "30"))
Z_SCORE_THRESHOLD: float = float(os.environ.get("Z_SCORE_THRESHOLD", "3.0"))


# ─── Kafka helpers ────────────────────────────────────────────────────────────

def _on_send_error(exc: Exception) -> None:
    logger.error("Failed to deliver anomaly message: %s", exc)


def _retry(label: str, factory, max_retries: int = 12):
    """Call factory() with exponential back-off until it succeeds."""
    attempt = 0
    while True:
        attempt += 1
        try:
            result = factory()
            logger.info("%s connected.", label)
            return result
        except (KafkaError, NoBrokersAvailable, Exception) as exc:
            wait = min(2**attempt, 60)
            logger.warning(
                "%s connection attempt %d/%d failed: %s — retrying in %ds",
                label,
                attempt,
                max_retries,
                exc,
                wait,
            )
            if attempt >= max_retries:
                raise
            time.sleep(wait)


def create_consumer() -> KafkaConsumer:
    return _retry(
        "KafkaConsumer",
        lambda: KafkaConsumer(
            INPUT_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
            group_id=CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            auto_commit_interval_ms=1000,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            max_poll_records=500,
            session_timeout_ms=30_000,
            heartbeat_interval_ms=10_000,
        ),
    )


def create_producer() -> KafkaProducer:
    return _retry(
        "KafkaProducer (anomalies)",
        lambda: KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=5,
            compression_type="gzip",
            linger_ms=5,
        ),
    )


# ─── Statistical detection ────────────────────────────────────────────────────

def _sample_mean_std(values: Deque[float]) -> tuple[float, float]:
    """Return (mean, sample_std_dev) using Welford-style single-pass algorithm."""
    n = len(values)
    if n == 0:
        return 0.0, 0.0

    mean = sum(values) / n

    if n < 2:
        return mean, 0.0

    variance = sum((x - mean) ** 2 for x in values) / (n - 1)  # Bessel's correction
    return mean, math.sqrt(variance)


def detect_anomaly(
    value: float,
    window: Deque[float],
) -> tuple[bool, float, float, float]:
    """
    Returns (is_anomaly, mean, std_dev, z_score).

    Detection is skipped (returns False) when the window has fewer than
    MIN_WINDOW_SIZE samples, or when std_dev is effectively zero.
    """
    if len(window) < MIN_WINDOW_SIZE:
        return False, 0.0, 0.0, 0.0

    mean, std_dev = _sample_mean_std(window)

    if std_dev < 1e-9:
        # Constant signal — no meaningful variance to test against
        return False, mean, std_dev, 0.0

    z_score = abs(value - mean) / std_dev
    return z_score > Z_SCORE_THRESHOLD, mean, std_dev, z_score


# ─── Main loop ────────────────────────────────────────────────────────────────

def main() -> None:
    logger.info(
        "Starting anomaly consumer | input=%s | output=%s | group=%s | "
        "window=%d | min_window=%d | threshold=%.1f σ",
        INPUT_TOPIC,
        OUTPUT_TOPIC,
        CONSUMER_GROUP,
        ROLLING_WINDOW_SIZE,
        MIN_WINDOW_SIZE,
        Z_SCORE_THRESHOLD,
    )

    # State: per-device rolling window
    windows: dict[str, Deque[float]] = {}

    consumer = create_consumer()
    producer = create_producer()

    total_messages = 0
    total_anomalies = 0

    try:
        for message in consumer:
            try:
                event: dict = message.value

                device_id: str | None = event.get("device_id")
                metric_raw = event.get("metric")

                # ── Validation ────────────────────────────────────────────────
                if not isinstance(device_id, str) or not device_id:
                    logger.warning("Skipping message with missing device_id: %s", event)
                    continue
                if metric_raw is None:
                    logger.warning("Skipping message with missing metric: %s", event)
                    continue
                try:
                    metric_value = float(metric_raw)
                except (ValueError, TypeError):
                    logger.warning("Skipping message with non-numeric metric: %s", event)
                    continue
                if not math.isfinite(metric_value):
                    logger.warning("Skipping message with non-finite metric: %s", event)
                    continue

                # ── Per-device rolling window ──────────────────────────────────
                if device_id not in windows:
                    windows[device_id] = deque(maxlen=ROLLING_WINDOW_SIZE)

                window = windows[device_id]

                # Run detection BEFORE adding the new value so the reference
                # distribution is not contaminated by the observation under test.
                is_anomaly, mean, std_dev, z_score = detect_anomaly(metric_value, window)

                # Now commit the value to the window
                window.append(metric_value)

                total_messages += 1
                if total_messages % 1000 == 0:
                    logger.info(
                        "Processed %d messages | anomalies detected: %d | "
                        "active devices: %d",
                        total_messages,
                        total_anomalies,
                        len(windows),
                    )

                # ── Publish anomaly ────────────────────────────────────────────
                if is_anomaly:
                    total_anomalies += 1
                    anomaly_event = {
                        **event,
                        "mean": round(mean, 6),
                        "std_dev": round(std_dev, 6),
                        "z_score": round(z_score, 6),
                        "detected_at": datetime.now(timezone.utc).isoformat(),
                    }
                    producer.send(
                        OUTPUT_TOPIC,
                        key=device_id,
                        value=anomaly_event,
                    ).add_errback(_on_send_error)

                    logger.info(
                        "ANOMALY | device=%-12s metric=%10.4f  µ=%10.4f  σ=%9.4f  z=%.4f",
                        device_id,
                        metric_value,
                        mean,
                        std_dev,
                        z_score,
                    )

            except json.JSONDecodeError as exc:
                logger.error("Could not decode message at offset %d: %s", message.offset, exc)
            except Exception as exc:  # noqa: BLE001
                logger.error("Unexpected error processing message: %s", exc, exc_info=True)

    except KeyboardInterrupt:
        logger.info("Shutdown signal received.")
    finally:
        logger.info(
            "Closing consumer | messages processed: %d | anomalies detected: %d",
            total_messages,
            total_anomalies,
        )
        consumer.close()
        producer.flush(timeout=30)
        producer.close()
        logger.info("Consumer closed.")


if __name__ == "__main__":
    main()
