"""Validation categorization and sensor-specific rule checks."""

import json
from collections.abc import Mapping

from common.schema import SensorReading

Rules = Mapping[str, Mapping[str, Mapping[str, float]]]


def sensor_id_from_payload(raw: bytes) -> str | None:
    """Best-effort sensor ID extraction for invalid payload reporting."""
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    sensor_id = value.get("sensor_id") if isinstance(value, dict) else None
    return sensor_id if isinstance(sensor_id, str) and sensor_id else None


def category_for_error(error: str) -> str:
    """Map a validation message to a stable category for metrics and operations."""
    lowered = error.lower()
    if "invalid json" in lowered or "json" in lowered and "expected" in lowered:
        return "malformed_json"
    if "field required" in lowered or "missing" in lowered:
        return "missing_field"
    if "extra inputs" in lowered or "extra fields" in lowered:
        return "unexpected_field"
    if "greater than" in lowered or "less than" in lowered or "finite" in lowered:
        return "out_of_range"
    if "timestamp" in lowered:
        return "invalid_timestamp"
    if "sensor_rule" in lowered:
        return "sensor_rule_violation"
    return "schema_violation"


def sensor_rule_violation(reading: SensorReading, rules: Rules) -> str | None:
    """Return a stable error when a sensor-specific bound is exceeded."""
    sensor_rules = rules.get(reading.sensor_id, rules.get("*", {}))
    for field, bounds in sensor_rules.items():
        value = getattr(reading, field, None)
        if value is None:
            continue
        if "min" in bounds and value < bounds["min"]:
            return f"sensor_rule.{field}: value {value} is below minimum {bounds['min']}"
        if "max" in bounds and value > bounds["max"]:
            return f"sensor_rule.{field}: value {value} is above maximum {bounds['max']}"
    return None
