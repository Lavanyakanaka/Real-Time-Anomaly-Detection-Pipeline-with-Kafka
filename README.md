# Real-Time Anomaly Detection Pipeline with Kafka

An end-to-end, fully containerised streaming pipeline that detects statistical anomalies in synthetic sensor data in real time using Apache Kafka, Python, PostgreSQL, Streamlit, and Grafana.

---

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Project Structure](#project-structure)
3. [Prerequisites](#prerequisites)
4. [Quick Start](#quick-start)
5. [Service Descriptions](#service-descriptions)
   - [Zookeeper](#zookeeper)
   - [Kafka Broker](#kafka-broker)
   - [Kafka UI](#kafka-ui)
   - [Producer](#producer)
   - [Consumer / Anomaly Detector](#consumer--anomaly-detector)
   - [PostgreSQL Sink](#postgresql-sink)
   - [Streamlit Dashboard](#streamlit-dashboard)
   - [Grafana Dashboard](#grafana-dashboard)
6. [Anomaly Detection Algorithm](#anomaly-detection-algorithm)
7. [Data Flow](#data-flow)
8. [Configuration Reference](#configuration-reference)
9. [Database Schema](#database-schema)
10. [Kafka Topics](#kafka-topics)
11. [Accessing the Services](#accessing-the-services)
12. [OpenWeather Integration (Optional)](#openweather-integration-optional)
13. [Troubleshooting](#troubleshooting)
14. [Extending the Pipeline](#extending-the-pipeline)

---

## Architecture Overview

```
 ┌──────────────────────────────────────────────────────────────────────────┐
 │                          Docker Network: pipeline-net                    │
 │                                                                          │
 │  ┌──────────┐   ┌──────────┐                                            │
 │  │ZooKeeper │◄──│  Kafka   │◄─────────────────────────────────┐        │
 │  └──────────┘   │ Broker   │                                   │        │
 │                 └────┬─────┘                                   │        │
 │                      │ raw_events topic                        │        │
 │                      ▼                                         │        │
 │              ┌───────────────┐   anomalies topic    ┌──────────┴──────┐ │
 │              │   Consumer /  │─────────────────────►│   PostgreSQL    │ │
 │              │  Anomaly Det. │                       │     Sink        │ │
 │              └───────────────┘                       └────────┬────────┘ │
 │                                                               │          │
 │  ┌──────────┐                                       ┌─────────▼────────┐ │
 │  │ Producer │──────────────────────────────────────►│   PostgreSQL DB  │ │
 │  └──────────┘  raw_events topic                     └────┬────────┬───┘ │
 │                                                          │        │      │
 │                                               ┌──────────▼──┐ ┌──▼──┐  │
 │                                               │  Streamlit  │ │Gfna │  │
 │                                               │  Dashboard  │ │     │  │
 │                                               └─────────────┘ └─────┘  │
 └──────────────────────────────────────────────────────────────────────────┘
```

### Key design principles

| Principle | Implementation |
|---|---|
| **Decoupling** | Each service communicates only through Kafka topics or the database — no direct service-to-service calls |
| **Stateful detection** | Per-device rolling window held in-memory using `collections.deque` |
| **At-least-once delivery** | Sink commits Kafka offsets only after a successful PostgreSQL `COMMIT` |
| **Graceful shutdown** | All services use `try…finally` to flush/close Kafka clients cleanly |
| **Configurability** | Every tunable is an environment variable; no values are hard-coded |
| **Resilience** | All services implement exponential back-off reconnection to both Kafka and PostgreSQL |

---

## Project Structure

```
.
├── docker-compose.yml           # Orchestrates all services
├── .env                         # Environment variable defaults (edit before running)
├── README.md
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py              # Synthetic event generator → raw_events
│
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py              # Rolling-window z-score detector → anomalies
│
├── sink/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── sink.py                  # Kafka consumer → PostgreSQL writer
│
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py                   # Streamlit real-time dashboard
│
├── init-db/
│   └── init.sql                 # PostgreSQL schema (auto-executed on first start)
│
└── grafana/
    └── provisioning/
        ├── datasources/
        │   └── datasource.yml   # Auto-configures PostgreSQL datasource
        └── dashboards/
            ├── dashboard.yml    # Dashboard provider config
            └── anomaly_dashboard.json  # Pre-built Grafana dashboard
```

---

## Prerequisites

| Tool | Minimum version |
|---|---|
| Docker | 24.x |
| Docker Compose (plugin) | v2.x (`docker compose`) |
| RAM available to Docker | ≥ 4 GB recommended |

No local Python installation is required — everything runs inside Docker containers.

---

## Quick Start

```bash
# 1. Clone / enter the project directory
cd "Build a Real-Time Anomaly Detection Pipeline with Kafka"

# 2. (Optional) Customise .env before starting
#    e.g. set OPENWEATHER_API_KEY, change NUM_DEVICES, etc.

# 3. Launch the entire pipeline
docker compose up --build

# 4. Open the dashboards (wait ~60 s for Kafka to be ready)
#    Streamlit:  http://localhost:8501
#    Grafana:    http://localhost:3001  (admin / admin)
#    Kafka UI:   http://localhost:8081

# 5. Tear down (removes containers but keeps named volumes)
docker compose down

# 6. Full reset including all persisted data
docker compose down -v
```

> **Tip:** On the first run Docker must pull images and build Python containers. Subsequent starts are much faster.

---

## Service Descriptions

### Zookeeper

Standard Apache Zookeeper instance required for Kafka broker coordination.

- Image: `confluentinc/cp-zookeeper:7.6.0`
- Internal port: `2181`

### Kafka Broker

Single-node Confluent Kafka broker. Exposes two listeners:

| Listener | Address | Purpose |
|---|---|---|
| `PLAINTEXT` | `kafka:9092` | Container-to-container (used by all Python services) |
| `PLAINTEXT_HOST` | `localhost:29092` | Host machine access (e.g. for `kafka-console-consumer`) |

Auto topic creation is enabled. Default partition count: **3**.

### Kafka UI

Lightweight web interface for inspecting topics, consumer groups, and individual messages.

- URL: `http://localhost:8080`

### Producer

Generates a continuous stream of JSON events for `NUM_DEVICES` virtual sensors and publishes them to the `raw_events` topic.

**Event payload:**
```json
{
  "device_id":  "device_003",
  "timestamp":  "2024-01-15T12:34:56.789012+00:00",
  "metric":     102.458100,
  "unit":       "units",
  "source":     "synthetic"
}
```

Each device has a randomly-assigned Gaussian baseline and noise level. A configurable fraction of events are **intentionally injected anomalies** (4–8 σ spikes, alternating direction) to guarantee the detector is exercised even at low `EVENT_RATE`.

Sensors also drift slowly via a sinusoidal signal to mimic realistic long-running processes.

### Consumer / Anomaly Detector

Reads from `raw_events`, maintains an in-memory rolling window per device using `collections.deque(maxlen=ROLLING_WINDOW_SIZE)`, and publishes anomaly events to the `anomalies` topic.

See [Anomaly Detection Algorithm](#anomaly-detection-algorithm) for the full explanation.

**Anomaly event payload:**
```json
{
  "device_id":   "device_003",
  "timestamp":   "2024-01-15T12:34:56.789012+00:00",
  "metric":      145.221000,
  "unit":        "units",
  "source":      "synthetic",
  "mean":        100.523400,
  "std_dev":     12.334100,
  "z_score":     3.624200,
  "detected_at": "2024-01-15T12:34:56.890000+00:00"
}
```

### PostgreSQL Sink

Consumes the `anomalies` topic with **manual offset commit** (commit after DB `COMMIT`) to provide at-least-once persistence guarantees. Persists records to the `anomalies` table.

### Streamlit Dashboard

Live dashboard that auto-reruns every `REFRESH_INTERVAL` seconds.

**Panels:**
- KPI row: total anomalies, affected devices, average / max z-score, last anomaly time
- Full anomaly log table (last 500 records, sortable)
- Bar chart: anomalies per device
- Line chart: z-score over time for the top 6 most active devices
- Summary table: per-device metric statistics

URL: `http://localhost:8501`

### Grafana Dashboard

Pre-provisioned dashboard using the PostgreSQL datasource.

**Panels:**
- Stat panels: total anomalies, average z-score, affected devices, last anomaly timestamp
- Time-series: z-score over time per device (last 1 hour, 5-second auto-refresh)
- Bar chart: anomalies per device (top 15)
- Table: recent anomaly events with heat-map colouring on z-score

URL: `http://localhost:3001` — log in with `admin` / `admin` (configurable via `.env`).

---

## Anomaly Detection Algorithm

The consumer implements a **streaming z-score test** over a per-device sliding window.

### Steps per incoming event

1. Look up (or initialise) the `deque` for `device_id`.
2. **Skip detection** if the window has fewer than `MIN_WINDOW_SIZE` (default: 30) samples — the estimate is not yet reliable.
3. Compute statistics from the **current window** (without the new value):

$$\mu = \frac{1}{n}\sum_{i=1}^{n} x_i \qquad \sigma = \sqrt{\frac{\sum_{i=1}^{n}(x_i - \mu)^2}{n-1}}$$

4. Compute the **z-score** for the incoming value $v$:

$$z = \frac{|v - \mu|}{\sigma}$$

5. If $z > \theta$ (default $\theta = 3.0$), emit an anomaly event.
6. Append $v$ to the window (the reference distribution is never contaminated by the observation under test).

> Detection is skipped when $\sigma < 10^{-9}$ (effectively constant signal) to avoid division-by-zero.

### Why z-score = 3?

Under a normal distribution, $|z| > 3$ occurs with probability ≈ 0.27 % per sample. This is a widely-used threshold in industrial sensor monitoring and SPC (Statistical Process Control).

---

## Data Flow

```
Producer
  │  JSON event @ EVENT_RATE × NUM_DEVICES msgs/s
  ▼
Kafka topic: raw_events  (3 partitions)
  │  subscribed by consumer group: anomaly-detector-group
  ▼
Consumer (stateful z-score detection)
  │  anomaly JSON enriched with µ, σ, z
  ▼
Kafka topic: anomalies  (3 partitions)
  │  subscribed by consumer group: anomaly-sink-group
  ▼
Sink → PostgreSQL table: anomalies
  │
  ├──► Streamlit Dashboard  (polls every REFRESH_INTERVAL s)
  └──► Grafana Dashboard    (polls every 5 s via built-in panel refresh)
```

---

## Configuration Reference

All values can be overridden in the `.env` file or as environment variables passed to `docker compose up`.

| Variable | Default | Description |
|---|---|---|
| `KAFKA_RAW_TOPIC` | `raw_events` | Source topic name |
| `KAFKA_ANOMALIES_TOPIC` | `anomalies` | Anomaly output topic name |
| `CONSUMER_GROUP` | `anomaly-detector-group` | Consumer group for the detector |
| `SINK_CONSUMER_GROUP` | `anomaly-sink-group` | Consumer group for the sink |
| `EVENT_RATE` | `1.0` | Events per second **per device** |
| `NUM_DEVICES` | `10` | Number of simulated devices |
| `ANOMALY_INJECTION_PROBABILITY` | `0.05` | Fraction of events that are forced anomalies |
| `ROLLING_WINDOW_SIZE` | `100` | Max window depth per device |
| `MIN_WINDOW_SIZE` | `30` | Minimum samples before detection begins |
| `Z_SCORE_THRESHOLD` | `3.0` | Z-score cut-off for anomaly classification |
| `POSTGRES_DB` | `anomaly_db` | Database name |
| `POSTGRES_USER` | `postgres` | Database user |
| `POSTGRES_PASSWORD` | `postgres` | Database password |
| `DASHBOARD_REFRESH_INTERVAL` | `5` | Streamlit auto-refresh interval (seconds) |
| `GRAFANA_ADMIN_USER` | `admin` | Grafana admin username |
| `GRAFANA_ADMIN_PASSWORD` | `admin` | Grafana admin password |
| `OPENWEATHER_API_KEY` | _(empty)_ | Optional OpenWeather API key |

---

## Database Schema

```sql
CREATE TABLE anomalies (
    id              BIGSERIAL       PRIMARY KEY,
    device_id       VARCHAR(128)    NOT NULL,
    event_timestamp TIMESTAMPTZ     NOT NULL,   -- original event time
    metric_value    DOUBLE PRECISION NOT NULL,  -- raw sensor reading
    mean_value      DOUBLE PRECISION NOT NULL,  -- window µ at detection
    std_dev         DOUBLE PRECISION NOT NULL,  -- window σ at detection
    z_score         DOUBLE PRECISION NOT NULL,  -- |metric − µ| / σ
    detected_at     TIMESTAMPTZ     NOT NULL,   -- when consumer flagged it
    processed_at    TIMESTAMPTZ     NOT NULL    -- when sink wrote to DB
);
```

**Indices:** `processed_at DESC`, `event_timestamp DESC`, `device_id`, `(device_id, processed_at DESC)`

**Views:**
- `anomaly_summary` — per-device aggregate statistics
- `hourly_anomaly_counts` — 1-minute buckets with count and avg z-score

---

## Kafka Topics

| Topic | Partitions | Producers | Consumers |
|---|---|---|---|
| `raw_events` | 3 | `producer` | `consumer` |
| `anomalies` | 3 (auto-created) | `consumer` | `sink` |

---

## Accessing the Services

| Service | URL | Credentials |
|---|---|---|
| Streamlit Dashboard | http://localhost:8501 | — |
| Grafana | http://localhost:3001 | admin / admin |
| Kafka UI | http://localhost:8081 | — |
| PostgreSQL | localhost:5432 | postgres / postgres |
| Kafka (external) | localhost:29092 | — |

### Connect to PostgreSQL from your host machine

```bash
psql -h localhost -p 5432 -U postgres -d anomaly_db
```

### Inspect Kafka topics from your host machine

```bash
# List topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list

# Tail the raw_events topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic raw_events \
  --from-beginning

# Tail the anomalies topic
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic anomalies \
  --from-beginning
```

---

## OpenWeather Integration (Optional)

The producer can supplement synthetic events with real-time temperature data from the [OpenWeather free API](https://openweathermap.org/api).

1. Sign up at https://openweathermap.org/ and obtain a free API key.
2. Add the key to `.env`:
   ```
   OPENWEATHER_API_KEY=your_key_here
   ```
3. Restart the producer:
   ```bash
   docker compose up -d --no-deps --build producer
   ```

When enabled, one event per second per city (mapped round-robin to device IDs) will carry `"source": "openweather"` and `"unit": "celsius"`. Synthetic fallback is used automatically on any API failure.

---

## Troubleshooting

### Pipeline produces no anomalies for the first ~30 seconds

This is expected. The consumer requires `MIN_WINDOW_SIZE` (default: 30) samples per device before the z-score test is reliable. With `EVENT_RATE=1.0` and `NUM_DEVICES=10`, all devices accumulate 30 samples within ~30 seconds.

### Kafka services are slow to start

Kafka waits for Zookeeper, and the Python services wait for Kafka (via Docker health checks + internal retry logic). On first run allow 60–90 seconds for everything to be healthy.

### "NoBrokersAvailable" in producer/consumer logs

Normal during startup. All Python services retry with exponential back-off up to 12 times. If the error persists beyond 2–3 minutes, check:
```bash
docker compose logs kafka
docker compose ps
```

### Streamlit shows "No anomalies detected yet"

Either:
- The window hasn't accumulated yet (wait 30 s).
- The sink hasn't written to PostgreSQL yet — watch `docker compose logs sink`.

### Grafana datasource shows "connection refused"

Grafana uses environment variable interpolation for the PostgreSQL host. Ensure `.env` is present and `POSTGRES_PASSWORD` is set.

### Reset everything

```bash
docker compose down -v   # removes all containers AND named volumes
docker compose up --build
```

---

## Extending the Pipeline

| Idea | Where to change |
|---|---|
| Add more metrics per event | `producer/producer.py` → `build_event()` |
| Change anomaly definition | `consumer/consumer.py` → `detect_anomaly()` |
| Write anomalies to S3 / BigQuery | Add a new sink service with its own consumer group |
| Add KSQL / Flink processing | Connect to the `raw_events` or `anomalies` topic |
| Scale producers / devices | Increase `NUM_DEVICES` or run multiple producer replicas |
| Persist raw events too | Add a raw-events sink service mirroring the `sink/` pattern |
| Multi-broker Kafka cluster | Set `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3` and add broker services |
| Replace Zookeeper with KRaft | Swap to `bitnami/kafka:3.6` with KRaft environment variables |
