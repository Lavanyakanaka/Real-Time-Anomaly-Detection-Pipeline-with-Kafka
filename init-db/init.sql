-- ════════════════════════════════════════════════════════════════════════════
-- Anomaly Detection Pipeline – PostgreSQL schema initialisation
-- Executed automatically by the postgres container on first start
-- ════════════════════════════════════════════════════════════════════════════

-- ─────────────────────────────────────────────────────────────────────────────
-- Table: anomalies
-- Stores every detected anomaly persisted by the sink service.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS anomalies (
    id              BIGSERIAL       PRIMARY KEY,
    device_id       VARCHAR(128)    NOT NULL,
    event_timestamp TIMESTAMPTZ     NOT NULL,
    metric_value    DOUBLE PRECISION NOT NULL,
    mean_value      DOUBLE PRECISION NOT NULL,
    std_dev         DOUBLE PRECISION NOT NULL,
    z_score         DOUBLE PRECISION NOT NULL,
    detected_at     TIMESTAMPTZ     NOT NULL,      -- when the consumer flagged it
    processed_at    TIMESTAMPTZ     NOT NULL DEFAULT NOW(),  -- when sink wrote it

    CONSTRAINT anomalies_device_id_nonempty CHECK (char_length(device_id) > 0),
    CONSTRAINT anomalies_std_dev_nonneg     CHECK (std_dev >= 0),
    CONSTRAINT anomalies_z_score_nonneg     CHECK (z_score >= 0)
);

-- Indices optimised for the dashboard query patterns
CREATE INDEX IF NOT EXISTS idx_anomalies_processed_at
    ON anomalies (processed_at DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_event_timestamp
    ON anomalies (event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_device_id
    ON anomalies (device_id);

CREATE INDEX IF NOT EXISTS idx_anomalies_device_processed
    ON anomalies (device_id, processed_at DESC);

-- ─────────────────────────────────────────────────────────────────────────────
-- View: anomaly_summary
-- Convenience view used by the Grafana dashboard
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW anomaly_summary AS
SELECT
    device_id,
    COUNT(*)                                        AS total_anomalies,
    ROUND(AVG(z_score)::NUMERIC, 4)                AS avg_z_score,
    ROUND(MAX(z_score)::NUMERIC, 4)                AS max_z_score,
    ROUND(AVG(metric_value)::NUMERIC, 4)           AS avg_metric_value,
    MIN(event_timestamp)                            AS first_anomaly,
    MAX(event_timestamp)                            AS last_anomaly
FROM anomalies
GROUP BY device_id
ORDER BY total_anomalies DESC;

-- ─────────────────────────────────────────────────────────────────────────────
-- View: hourly_anomaly_counts
-- Time-bucketed counts for time-series visualisations
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW hourly_anomaly_counts AS
SELECT
    date_trunc('minute', processed_at)  AS bucket,
    device_id,
    COUNT(*)                             AS anomaly_count,
    ROUND(AVG(z_score)::NUMERIC, 4)     AS avg_z_score
FROM anomalies
GROUP BY 1, 2
ORDER BY 1 DESC, 2;

-- Notify
DO $$
BEGIN
    RAISE NOTICE 'Anomaly detection schema initialised successfully.';
END $$;
