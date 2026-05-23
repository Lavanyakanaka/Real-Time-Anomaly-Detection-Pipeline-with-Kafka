"""
Producer Service
================
Continuously generates synthetic sensor events and publishes them to the
``raw_events`` Kafka topic.

Each event is a JSON payload:
    {
        "device_id":  "device_003",
        "timestamp":  "2024-01-01T12:00:00.000123+00:00",
        "metric":     102.4581,
        "unit":       "units",
        "source":     "synthetic"   # or "openweather" when API key is set
    }

Environment variables
---------------------
KAFKA_BOOTSTRAP_SERVERS          comma-separated broker list (default: localhost:9092)
KAFKA_TOPIC                      target topic name            (default: raw_events)
EVENT_RATE                       events/sec per device        (default: 1.0)
NUM_DEVICES                      virtual device count         (default: 10)
ANOMALY_INJECTION_PROBABILITY    probability an event is an   (default: 0.05)
                                 intentionally injected anomaly
OPENWEATHER_API_KEY              optional: real weather metrics (default: empty)
"""

from __future__ import annotations

import json
import logging
import os
import random
import time
import urllib.request
import urllib.error
from collections import defaultdict
from datetime import datetime, timezone
from typing import Optional

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] producer – %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ─── Configuration ────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC: str = os.environ.get("KAFKA_TOPIC", "raw_events")
EVENT_RATE: float = float(os.environ.get("EVENT_RATE", "1.0"))
NUM_DEVICES: int = int(os.environ.get("NUM_DEVICES", "10"))
ANOMALY_INJECTION_PROBABILITY: float = float(
    os.environ.get("ANOMALY_INJECTION_PROBABILITY", "0.05")
)
OPENWEATHER_API_KEY: str = os.environ.get("OPENWEATHER_API_KEY", "")

# Cities used when OpenWeather integration is enabled
OW_CITIES = [
    "London", "New York", "Tokyo", "Sydney", "Paris",
    "Berlin", "Mumbai", "Cairo", "Toronto", "Seoul",
]

# ─── Kafka helpers ────────────────────────────────────────────────────────────

def _on_send_error(exc: Exception) -> None:
    logger.error("Failed to deliver message: %s", exc)


def create_producer(max_retries: int = 10) -> KafkaProducer:
    """Connect to Kafka with exponential back-off retry logic."""
    attempt = 0
    while True:
        attempt += 1
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=5,
                max_in_flight_requests_per_connection=1,
                compression_type="gzip",
                linger_ms=5,
            )
            logger.info(
                "Connected to Kafka at %s (topic: %s)",
                KAFKA_BOOTSTRAP_SERVERS,
                KAFKA_TOPIC,
            )
            return producer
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
                logger.critical("Could not connect to Kafka after %d attempts.", max_retries)
                raise
            time.sleep(wait)


# ─── OpenWeather integration ──────────────────────────────────────────────────

def _fetch_weather_metric(city: str) -> Optional[float]:
    """
    Fetch current temperature (°C) for a city via OpenWeather free API.
    Returns None on any error so the caller can fall back to synthetic data.
    """
    url = (
        f"http://api.openweathermap.org/data/2.5/weather"
        f"?q={city}&appid={OPENWEATHER_API_KEY}&units=metric"
    )
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:  # noqa: S310
            data = json.loads(resp.read())
            return float(data["main"]["temp"])
    except (urllib.error.URLError, KeyError, ValueError, json.JSONDecodeError) as exc:
        logger.debug("OpenWeather fetch failed for %s: %s", city, exc)
        return None


# ─── Event generation ─────────────────────────────────────────────────────────

class DeviceProfile:
    """Holds per-device Gaussian parameters and tracks seasonal drift."""

    def __init__(self, device_id: str) -> None:
        self.device_id = device_id
        self.baseline = random.uniform(40.0, 160.0)
        self.noise_std = random.uniform(5.0, 25.0)
        # Slow sinusoidal drift to mimic realistic sensor behaviour
        self._phase = random.uniform(0, 2 * 3.14159)

    def normal_value(self, t: float) -> float:
        drift = 5.0 * (0.5 + 0.5 * __import__("math").sin(t / 300.0 + self._phase))
        return random.gauss(self.baseline + drift, self.noise_std)

    def anomaly_value(self) -> float:
        direction = random.choice([-1, 1])
        magnitude = random.uniform(4.0, 8.0)  # 4–8 σ spike
        return self.baseline + direction * magnitude * self.noise_std


def build_event(
    device_id: str,
    metric: float,
    source: str = "synthetic",
    unit: str = "units",
) -> dict:
    return {
        "device_id": device_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "metric": round(metric, 6),
        "unit": unit,
        "source": source,
    }


# ─── Main loop ────────────────────────────────────────────────────────────────

def main() -> None:
    logger.info(
        "Starting producer | devices=%d | rate=%.2f events/s/device | "
        "anomaly_prob=%.2f | openweather=%s",
        NUM_DEVICES,
        EVENT_RATE,
        ANOMALY_INJECTION_PROBABILITY,
        "enabled" if OPENWEATHER_API_KEY else "disabled",
    )

    # Initialise per-device state
    devices: dict[str, DeviceProfile] = {
        f"device_{i:03d}": DeviceProfile(f"device_{i:03d}")
        for i in range(NUM_DEVICES)
    }

    # When OpenWeather is enabled we pair cities with devices
    city_map: dict[str, str] = {}
    if OPENWEATHER_API_KEY:
        for i, (did, _) in enumerate(devices.items()):
            city_map[did] = OW_CITIES[i % len(OW_CITIES)]
        logger.info("OpenWeather integration active for %d devices.", len(city_map))

    producer = create_producer()

    # Inter-event sleep: divide 1-second budget across all devices
    sleep_per_event = 1.0 / (EVENT_RATE * NUM_DEVICES) if EVENT_RATE > 0 else 1.0

    total_sent = 0
    t0 = time.monotonic()

    try:
        while True:
            t_now = time.monotonic()

            for device_id, profile in devices.items():
                inject = random.random() < ANOMALY_INJECTION_PROBABILITY
                source = "synthetic"
                unit = "units"

                if inject:
                    metric = profile.anomaly_value()
                elif OPENWEATHER_API_KEY and device_id in city_map:
                    city = city_map[device_id]
                    fetched = _fetch_weather_metric(city)
                    if fetched is not None:
                        metric = fetched
                        source = "openweather"
                        unit = "celsius"
                    else:
                        metric = profile.normal_value(t_now - t0)
                else:
                    metric = profile.normal_value(t_now - t0)

                event = build_event(device_id, metric, source, unit)
                producer.send(
                    KAFKA_TOPIC,
                    key=device_id,
                    value=event,
                ).add_errback(_on_send_error)

                total_sent += 1
                if total_sent % 200 == 0:
                    logger.info(
                        "Events published: %d (last device=%s, metric=%.4f, anomaly=%s)",
                        total_sent,
                        device_id,
                        metric,
                        inject,
                    )

                time.sleep(sleep_per_event)

    except KeyboardInterrupt:
        logger.info("Shutdown signal received.")
    finally:
        logger.info("Flushing producer buffer…")
        producer.flush(timeout=30)
        producer.close()
        logger.info("Producer closed. Total events sent: %d", total_sent)


if __name__ == "__main__":
    main()
