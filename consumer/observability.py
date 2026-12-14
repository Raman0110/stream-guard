"""Prometheus metrics exported by the Kafka consumer."""

from __future__ import annotations

from typing import TYPE_CHECKING

from prometheus_client import CollectorRegistry, Counter, Gauge

if TYPE_CHECKING:
    from consumer.service import ConsumerService

consumer_registry = CollectorRegistry()
consumer_processed = Counter(
    "streamguard_consumer_processed_total",
    "Valid readings persisted.",
    registry=consumer_registry,
)
consumer_invalid = Counter(
    "streamguard_consumer_invalid_total",
    "Messages routed to the DLQ.",
    registry=consumer_registry,
)
consumer_anomalies = Counter(
    "streamguard_consumer_anomalies_total",
    "Anomalies detected.",
    registry=consumer_registry,
)
consumer_duplicates = Counter(
    "streamguard_consumer_duplicates_total",
    "Duplicate readings skipped.",
    registry=consumer_registry,
)
consumer_lag = Gauge(
    "streamguard_consumer_lag_messages",
    "Estimated Kafka messages behind.",
    registry=consumer_registry,
)


def update_service_metrics(service: ConsumerService) -> None:
    """Update counters and estimate lag from assigned Kafka partitions."""
    consumer_processed._value.set(service.processed)
    consumer_invalid._value.set(service.dead_lettered)
    consumer_anomalies._value.set(service.anomalies)
    consumer_duplicates._value.set(service.duplicates)
    lag = 0
    try:
        assignments = service.consumer.assignment()
        for partition in assignments:
            low, high = service.consumer.get_watermark_offsets(partition, timeout=0.2)
            position = service.consumer.position([partition])[0].offset
            if position >= 0:
                lag += max(high - position, 0)
            else:
                lag += max(high - low, 0)
    except Exception:
        lag = 0
    consumer_lag.set(lag)
