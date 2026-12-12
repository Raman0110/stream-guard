"""Prometheus metrics for API requests and pipeline health."""

from datetime import UTC, datetime, timedelta

from prometheus_client import Counter, Gauge, Histogram
from sqlalchemy import Engine, func, select

from common.config import load_settings
from common.tables import dlq_events, predictions, readings

api_requests = Counter(
    "streamguard_api_requests_total",
    "HTTP requests handled by the StreamGuard API.",
    ["method", "path", "status"],
)
api_latency = Histogram(
    "streamguard_api_request_duration_seconds",
    "HTTP request duration in seconds.",
    ["method", "path"],
)
dlq_size = Gauge("streamguard_dlq_size", "Unreplayed messages in the dead-letter queue.")
invalid_rate = Gauge(
    "streamguard_invalid_message_rate", "Invalid messages as a fraction of recent events."
)
anomaly_rate = Gauge(
    "streamguard_anomaly_rate", "Anomalous readings as a fraction of recent readings."
)
stale_sensor_count = Gauge("streamguard_stale_sensor_count", "Sensors beyond the stale threshold.")
invalid_by_category = Gauge(
    "streamguard_invalid_messages_total",
    "Invalid messages by validation category.",
    ["category"],
)


def refresh_database_metrics(engine: Engine) -> None:
    """Refresh gauges from a bounded recent database window."""
    settings = load_settings()
    cutoff = func.now() - timedelta(hours=24)
    with engine.connect() as conn:
        pending = conn.execute(
            select(func.count()).select_from(dlq_events).where(dlq_events.c.replayed_at.is_(None))
        ).scalar_one()
        recent_readings = conn.execute(
            select(func.count()).select_from(readings).where(readings.c.ingested_at >= cutoff)
        ).scalar_one()
        recent_invalid = conn.execute(
            select(func.count()).select_from(dlq_events).where(dlq_events.c.received_at >= cutoff)
        ).scalar_one()
        recent_anomalies = conn.execute(
            select(func.count())
            .select_from(predictions.join(readings, predictions.c.reading_id == readings.c.id))
            .where(readings.c.ingested_at >= cutoff, predictions.c.is_anomaly)
        ).scalar_one()
        latest = conn.execute(
            select(readings.c.sensor_id, func.max(readings.c.ts).label("last_seen")).group_by(
                readings.c.sensor_id
            )
        )
        now = datetime.now(UTC)
        stale = sum(
            (now - last_seen).total_seconds() > settings.sensor_stale_after_seconds
            for _sensor_id, last_seen in latest
        )
        categories = conn.execute(
            select(dlq_events.c.category, func.count())
            .where(dlq_events.c.received_at >= cutoff)
            .group_by(dlq_events.c.category)
        )
    total_events = recent_readings + recent_invalid
    dlq_size.set(pending)
    invalid_rate.set(recent_invalid / total_events if total_events else 0.0)
    anomaly_rate.set(recent_anomalies / recent_readings if recent_readings else 0.0)
    stale_sensor_count.set(stale)
    for category, count in categories:
        invalid_by_category.labels(category=category).set(count)
