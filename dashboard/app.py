"""
Real-Time Anomaly Detection Dashboard
======================================
Streamlit application that connects to PostgreSQL and surfaces detected
anomalies in near-real-time. The page reruns automatically every
REFRESH_INTERVAL seconds.

Layout
------
  ┌──────────────────── KPI row ─────────────────────────────┐
  │  Total Anomalies │ Affected Devices │ Avg Z-Score │ Last  │
  └──────────────────────────────────────────────────────────┘
  ┌─────────────── Recent Anomalies table ──────────────────┐
  │  id │ device_id │ timestamp │ metric │ mean │ σ │ z │ …  │
  └──────────────────────────────────────────────────────────┘
  ┌─── Anomalies per Device ──┐  ┌── Z-Score Timeline ───────┐
  │  horizontal bar chart      │  │  line chart (per device)  │
  └───────────────────────────┘  └───────────────────────────┘

Environment variables
---------------------
POSTGRES_HOST        (default: localhost)
POSTGRES_PORT        (default: 5432)
POSTGRES_DB          (default: anomaly_db)
POSTGRES_USER        (default: postgres)
POSTGRES_PASSWORD    (default: postgres)
REFRESH_INTERVAL     seconds between page re-runs (default: 5)
"""

from __future__ import annotations

import os
import time
import logging
from datetime import datetime

import pandas as pd
import psycopg2
import psycopg2.extras
import streamlit as st

# ─── Configuration ────────────────────────────────────────────────────────────
POSTGRES_HOST: str = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT: int = int(os.environ.get("POSTGRES_PORT", "5432"))
POSTGRES_DB: str = os.environ.get("POSTGRES_DB", "anomaly_db")
POSTGRES_USER: str = os.environ.get("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD: str = os.environ.get("POSTGRES_PASSWORD", "postgres")
REFRESH_INTERVAL: int = int(os.environ.get("REFRESH_INTERVAL", "5"))

logging.basicConfig(level=logging.WARNING)

# ─── Page config (must be first Streamlit call) ─────────────────────────────
st.set_page_config(
    page_title="Anomaly Detection Pipeline",
    page_icon="🚨",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ─── Custom CSS ───────────────────────────────────────────────────────────────
st.markdown(
    """
    <style>
        .block-container { padding-top: 1rem; padding-bottom: 0; }
        h1 { color: #FF4B4B; }
        .stMetric label { font-size: 0.85rem !important; }
        footer { visibility: hidden; }
    </style>
    """,
    unsafe_allow_html=True,
)


# ─── Database helpers ─────────────────────────────────────────────────────────

def _get_conn() -> psycopg2.extensions.connection:
    """Open a new short-lived database connection."""
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        connect_timeout=5,
    )


@st.cache_data(ttl=REFRESH_INTERVAL)
def fetch_recent_anomalies(limit: int = 500) -> pd.DataFrame:
    """Return the most recent anomaly rows as a DataFrame."""
    sql = """
        SELECT
            id,
            device_id,
            event_timestamp  AT TIME ZONE 'UTC' AS event_time,
            metric_value,
            mean_value,
            std_dev,
            z_score,
            processed_at     AT TIME ZONE 'UTC' AS processed_time
        FROM anomalies
        ORDER BY processed_at DESC
        LIMIT %s
    """
    try:
        conn = _get_conn()
        df = pd.read_sql_query(sql, conn, params=(limit,))
        conn.close()
        return df
    except Exception as exc:
        st.error(f"Database error: {exc}")
        return pd.DataFrame()


@st.cache_data(ttl=REFRESH_INTERVAL)
def fetch_kpi_stats() -> dict:
    """Return scalar KPI metrics."""
    sql = """
        SELECT
            COUNT(*)                              AS total_anomalies,
            COUNT(DISTINCT device_id)             AS affected_devices,
            ROUND(AVG(z_score)::NUMERIC, 3)       AS avg_z_score,
            ROUND(MAX(z_score)::NUMERIC, 3)       AS max_z_score,
            MAX(processed_at) AT TIME ZONE 'UTC'  AS last_anomaly_at
        FROM anomalies
    """
    try:
        conn = _get_conn()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            row = cur.fetchone()
        conn.close()
        return dict(row) if row else {}
    except Exception as exc:
        st.error(f"Database error (KPIs): {exc}")
        return {}


@st.cache_data(ttl=REFRESH_INTERVAL)
def fetch_device_counts() -> pd.DataFrame:
    """Anomaly counts per device, descending."""
    sql = """
        SELECT device_id, COUNT(*) AS anomaly_count
        FROM anomalies
        GROUP BY device_id
        ORDER BY anomaly_count DESC
    """
    try:
        conn = _get_conn()
        df = pd.read_sql_query(sql, conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=REFRESH_INTERVAL)
def fetch_timeline(n_devices: int = 6) -> pd.DataFrame:
    """Per-device z-score over the last 200 anomaly events (top N devices only)."""
    sql = """
        WITH top_devices AS (
            SELECT device_id
            FROM anomalies
            GROUP BY device_id
            ORDER BY COUNT(*) DESC
            LIMIT %s
        )
        SELECT
            a.processed_at AT TIME ZONE 'UTC' AS ts,
            a.device_id,
            a.z_score
        FROM anomalies a
        JOIN top_devices td ON a.device_id = td.device_id
        ORDER BY a.processed_at DESC
        LIMIT 300
    """
    try:
        conn = _get_conn()
        df = pd.read_sql_query(sql, conn, params=(n_devices,))
        conn.close()
        if not df.empty:
            df["ts"] = pd.to_datetime(df["ts"], utc=True)
            df = df.sort_values("ts")
        return df
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=REFRESH_INTERVAL)
def fetch_metric_distribution() -> pd.DataFrame:
    """Aggregate stats by device for a small summary table."""
    sql = """
        SELECT
            device_id,
            ROUND(AVG(metric_value)::NUMERIC, 3)  AS avg_metric,
            ROUND(MIN(metric_value)::NUMERIC, 3)  AS min_metric,
            ROUND(MAX(metric_value)::NUMERIC, 3)  AS max_metric,
            ROUND(AVG(z_score)::NUMERIC, 3)       AS avg_z,
            COUNT(*)                               AS count
        FROM anomalies
        GROUP BY device_id
        ORDER BY avg_z DESC
    """
    try:
        conn = _get_conn()
        df = pd.read_sql_query(sql, conn)
        conn.close()
        return df
    except Exception:
        return pd.DataFrame()


# ─── Render helpers ───────────────────────────────────────────────────────────

def _fmt_ts(val) -> str:
    if val is None:
        return "—"
    try:
        return pd.Timestamp(val).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(val)


def render_kpis(stats: dict) -> None:
    col1, col2, col3, col4, col5 = st.columns(5)
    with col1:
        st.metric("🔴 Total Anomalies", int(stats.get("total_anomalies") or 0))
    with col2:
        st.metric("📡 Affected Devices", int(stats.get("affected_devices") or 0))
    with col3:
        avg_z = stats.get("avg_z_score")
        st.metric("📊 Avg Z-Score", f"{float(avg_z):.3f}" if avg_z is not None else "—")
    with col4:
        max_z = stats.get("max_z_score")
        st.metric("⚡ Max Z-Score", f"{float(max_z):.3f}" if max_z is not None else "—")
    with col5:
        last_at = stats.get("last_anomaly_at")
        st.metric("🕐 Last Anomaly", _fmt_ts(last_at))


def render_recent_table(df: pd.DataFrame) -> None:
    st.subheader("Recent Anomalies")
    if df.empty:
        st.info("No anomalies detected yet. Waiting for data…")
        return

    display = df.copy()
    for col in ("event_time", "processed_time"):
        if col in display.columns:
            display[col] = display[col].apply(_fmt_ts)

    for col in ("metric_value", "mean_value", "std_dev", "z_score"):
        if col in display.columns:
            display[col] = display[col].apply(lambda v: f"{v:.4f}" if pd.notna(v) else "—")

    st.dataframe(
        display.rename(columns={
            "id": "ID",
            "device_id": "Device",
            "event_time": "Event Time (UTC)",
            "metric_value": "Metric",
            "mean_value": "Window Mean",
            "std_dev": "Window σ",
            "z_score": "Z-Score",
            "processed_time": "Persisted At (UTC)",
        }),
        use_container_width=True,
        hide_index=True,
        height=350,
    )


def render_device_bar(df: pd.DataFrame) -> None:
    st.subheader("Anomalies per Device")
    if df.empty:
        st.info("No data yet.")
        return
    st.bar_chart(df.set_index("device_id")["anomaly_count"], use_container_width=True, height=300)


def render_timeline(df: pd.DataFrame) -> None:
    st.subheader("Z-Score Timeline (top devices)")
    if df.empty or "ts" not in df.columns:
        st.info("Not enough data yet.")
        return

    pivot = df.pivot_table(index="ts", columns="device_id", values="z_score", aggfunc="mean")
    st.line_chart(pivot, use_container_width=True, height=300)


def render_distribution(df: pd.DataFrame) -> None:
    st.subheader("Device Anomaly Summary")
    if df.empty:
        st.info("No data yet.")
        return
    st.dataframe(
        df.rename(columns={
            "device_id": "Device",
            "avg_metric": "Avg Metric",
            "min_metric": "Min Metric",
            "max_metric": "Max Metric",
            "avg_z": "Avg Z-Score",
            "count": "Anomaly Count",
        }),
        use_container_width=True,
        hide_index=True,
    )


# ─── Main ─────────────────────────────────────────────────────────────────────

def main() -> None:
    st.title("🚨 Real-Time Anomaly Detection Dashboard")
    st.caption(
        f"Connected to **{POSTGRES_DB}** @ `{POSTGRES_HOST}:{POSTGRES_PORT}` · "
        f"Auto-refreshes every **{REFRESH_INTERVAL}s**"
    )

    # ── KPIs ──────────────────────────────────────────────────────────────────
    stats = fetch_kpi_stats()
    render_kpis(stats)

    st.divider()

    # ── Recent anomalies table ────────────────────────────────────────────────
    recent_df = fetch_recent_anomalies(limit=500)
    render_recent_table(recent_df)

    st.divider()

    # ── Charts ────────────────────────────────────────────────────────────────
    col_left, col_right = st.columns([1, 2])

    with col_left:
        device_df = fetch_device_counts()
        render_device_bar(device_df)

    with col_right:
        timeline_df = fetch_timeline()
        render_timeline(timeline_df)

    st.divider()

    # ── Per-device stats ──────────────────────────────────────────────────────
    dist_df = fetch_metric_distribution()
    render_distribution(dist_df)

    # ── Footer / refresh counter ──────────────────────────────────────────────
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    st.caption(f"Last rendered: {now} UTC · Next refresh in ~{REFRESH_INTERVAL}s")

    # ── Auto-rerun ────────────────────────────────────────────────────────────
    time.sleep(REFRESH_INTERVAL)
    st.rerun()


if __name__ == "__main__":
    main()
