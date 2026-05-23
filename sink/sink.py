"""
PostgreSQL Sink Service
========================
Consumes the ``anomalies`` Kafka topic and durably persists each record into
the ``anomalies`` table in PostgreSQL.

Exactly-once semantics are approximated by:
  • Using ``enable_auto_commit=False`` on the Kafka consumer.
  • Committing the Kafka offset only *after* a successful database COMMIT.
  • Reconnecting and retrying the DB insert on transient errors.

Table schema (see init-db/init.sql):
    id              BIGSERIAL PRIMARY KEY
    device_id       VARCHAR(128)
    event_timestamp TIMESTAMPTZ
    metric_value    DOUBLE PRECISION
    mean_value      DOUBLE PRECISION
    std_dev         DOUBLE PRECISION
    z_score         DOUBLE PRECISION
    detected_at     TIMESTAMPTZ
    processed_at    TIMESTAMPTZ  DEFAULT NOW()

Environment variables
---------------------
KAFKA_BOOTSTRAP_SERVERS   broker list            (default: localhost:9092)
KAFKA_TOPIC               source topic           (default: anomalies)
CONSUMER_GROUP            consumer group id       (default: anomaly-sink-group)
POSTGRES_HOST             host                   (default: localhost)
POSTGRES_PORT             port                   (default: 5432)
POSTGRES_DB               database name          (default: anomaly_db)
POSTGRES_USER             username               (default: postgres)
POSTGRES_PASSWORD         password               (default: postgres)
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] sink – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ─── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC: str = os.environ.get("KAFKA_TOPIC", "anomalies")
CONSUMER_GROUP: str = os.environ.get("CONSUMER_GROUP", "anomaly-sink-group")
POSTGRES_HOST: str = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT: int = int(os.environ.get("POSTGRES_PORT", "5432"))
POSTGRES_DB: str = os.environ.get("POSTGRES_DB", "anomaly_db")
POSTGRES_USER: str = os.environ.get("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD: str = os.environ.get("POSTGRES_PASSWORD", "postgres")

# SQL
_INSERT_SQL = """
    INSERT INTO anomalies (
        device_id,
        event_timestamp,
        metric_value,
        mean_value,
        std_dev,
        z_score,
        detected_at,
        processed_at
    ) VALUES (
        %(device_id)s,
        %(event_timestamp)s,
        %(metric_value)s,
        %(mean_value)s,
        %(std_dev)s,
        %(z_score)s,
        %(detected_at)s,
        %(processed_at)s
    )
"""


# ─── Connection helpers ───────────────────────────────────────────────────────

def _pg_dsn() -> dict:
    return dict(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        connect_timeout=10,
    )


def connect_postgres(max_retries: int = 12) -> psycopg2.extensions.connection:
    """Connect to PostgreSQL with exponential back-off."""
    attempt = 0
    while True:
        attempt += 1
        try:
            conn = psycopg2.connect(**_pg_dsn())
            conn.autocommit = False
            logger.info(
                "Connected to PostgreSQL at %s:%d/%s",
                POSTGRES_HOST,
                POSTGRES_PORT,
                POSTGRES_DB,
            )
            return conn
        except psycopg2.OperationalError as exc:
            wait = min(2**attempt, 60)
            logger.warning(
                "PostgreSQL connection attempt %d/%d failed: %s — retrying in %ds",
                attempt,
                max_retries,
                exc,
                wait,
            )
            if attempt >= max_retries:
                raise
            time.sleep(wait)


def create_consumer(max_retries: int = 12) -> KafkaConsumer:
    """Connect Kafka consumer with exponential back-off."""
    attempt = 0
    while True:
        attempt += 1
        try:
            consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=False,   # manual commit for at-least-once delivery
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                max_poll_records=100,
                session_timeout_ms=30_000,
                heartbeat_interval_ms=10_000,
            )
            logger.info("Kafka sink consumer connected (topic: %s, group: %s)", KAFKA_TOPIC, CONSUMER_GROUP)
            return consumer
        except (KafkaError, NoBrokersAvailable, Exception) as exc:
            wait = min(2**attempt, 60)
            logger.warning(
                "Kafka connection attempt %d/%d failed: %s — retrying in %ds",
                attempt,
                max_retries,
                exc,
                wait,
            )
            if attempt >= max_retries:
                raise
            time.sleep(wait)


# ─── Record mapping ───────────────────────────────────────────────────────────

def _map_record(anomaly: dict) -> dict | None:
    """
    Extract and validate the fields we need from an anomaly event dict.
    Returns None if the record is too malformed to persist.
    """
    device_id = anomaly.get("device_id")
    if not isinstance(device_id, str) or not device_id:
        logger.warning("Ignoring anomaly with missing device_id: %s", anomaly)
        return None

    try:
        metric_value = float(anomaly["metric"])
        mean_value = float(anomaly["mean"])
        std_dev = float(anomaly["std_dev"])
        z_score = float(anomaly["z_score"])
    except (KeyError, TypeError, ValueError) as exc:
        logger.warning("Ignoring anomaly with invalid numeric fields (%s): %s", exc, anomaly)
        return None

    # Parse timestamps; fall back to NOW() on failure
    def _parse_ts(key: str) -> datetime:
        raw = anomaly.get(key)
        if raw:
            try:
                return datetime.fromisoformat(raw)
            except ValueError:
                pass
        return datetime.now(timezone.utc)

    return {
        "device_id": device_id,
        "event_timestamp": _parse_ts("timestamp"),
        "metric_value": metric_value,
        "mean_value": mean_value,
        "std_dev": std_dev,
        "z_score": z_score,
        "detected_at": _parse_ts("detected_at"),
        "processed_at": datetime.now(timezone.utc),
    }


# ─── Main loop ────────────────────────────────────────────────────────────────

def main() -> None:
    logger.info(
        "Starting sink service | topic=%s | group=%s | target=%s@%s:%d/%s",
        KAFKA_TOPIC,
        CONSUMER_GROUP,
        POSTGRES_USER,
        POSTGRES_HOST,
        POSTGRES_PORT,
        POSTGRES_DB,
    )

    consumer = create_consumer()
    conn = connect_postgres()

    total_persisted = 0
    total_skipped = 0

    try:
        for message in consumer:
            anomaly: dict = message.value

            record = _map_record(anomaly)
            if record is None:
                total_skipped += 1
                consumer.commit()
                continue

            # ── Database write with reconnect on failure ───────────────────────
            written = False
            for _attempt in range(3):
                try:
                    with conn.cursor() as cur:
                        cur.execute(_INSERT_SQL, record)
                    conn.commit()
                    written = True
                    break
                except psycopg2.OperationalError as exc:
                    logger.error("DB write failed (attempt %d/3): %s — reconnecting…", _attempt + 1, exc)
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = connect_postgres()
                except psycopg2.Error as exc:
                    logger.error("Non-recoverable DB error (attempt %d/3): %s", _attempt + 1, exc)
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    break

            if written:
                # Commit offset only after successful DB write
                consumer.commit()
                total_persisted += 1
                if total_persisted % 10 == 0:
                    logger.info(
                        "Persisted %d anomalies | skipped: %d | latest device: %s (z=%.2f)",
                        total_persisted,
                        total_skipped,
                        record["device_id"],
                        record["z_score"],
                    )
            else:
                total_skipped += 1
                logger.warning(
                    "Could not persist anomaly for device %s after 3 attempts — skipping.",
                    record["device_id"],
                )
                consumer.commit()  # advance offset to avoid infinite retry loop

    except KeyboardInterrupt:
        logger.info("Shutdown signal received.")
    finally:
        logger.info(
            "Sink closing | persisted: %d | skipped: %d",
            total_persisted,
            total_skipped,
        )
        consumer.close()
        try:
            conn.close()
        except Exception:
            pass
        logger.info("Sink closed.")


if __name__ == "__main__":
    main()
