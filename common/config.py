"""Central configuration, read from environment variables.

Every service imports `load_settings()` instead of calling os.environ itself,
so defaults and variable names live in exactly one place.
"""

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_dlq_topic: str
    postgres_user: str
    postgres_password: str
    postgres_db: str
    postgres_host: str
    postgres_port: int
    num_sensors: int
    events_per_second: float
    random_seed: int
    anomaly_rate: float
    drift_per_reading: float
    invalid_rate: float
    model_path: str = "models/model.joblib"
    baseline_features_path: str = "models/baseline_features.csv"
    drift_window_size: int = 1000
    drift_check_interval_seconds: float = 30.0
    sensor_stale_after_seconds: float = 60.0
    sensor_validation_rules: dict[str, dict[str, dict[str, float]]] = field(default_factory=dict)
    alert_webhook_enabled: bool = False
    alert_webhook_url: str = ""
    alert_cooldown_seconds: float = 300.0
    alert_escalation_rules: dict[str, dict[str, str | float]] = field(default_factory=dict)
    db_pool_size: int = 5
    db_max_overflow: int = 10
    db_pool_timeout_seconds: float = 30.0
    db_pool_recycle_seconds: int = 1800
    readings_retention_days: int = 90
    dlq_retention_days: int = 30
    drift_retention_days: int = 90
    outbox_retention_days: int = 7
    retention_batch_size: int = 10_000
    api_auth_enabled: bool = False
    api_key: str = ""

    @property
    def database_url(self) -> str:
        """SQLAlchemy connection URL built from the Postgres settings."""
        return (
            f"postgresql+psycopg2://{quote(self.postgres_user, safe='')}:"
            f"{quote(self.postgres_password, safe='')}@{self.postgres_host}:{self.postgres_port}/"
            f"?dbname={quote(self.postgres_db, safe='')}"
        )


def load_settings() -> Settings:
    """Build Settings from the current environment (re-read on every call)."""
    env = os.environ
    auth_enabled = _as_bool(env.get("API_AUTH_ENABLED", "false"))
    return Settings(
        kafka_bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        kafka_topic=env.get("KAFKA_TOPIC", "sensor-readings"),
        kafka_dlq_topic=env.get("KAFKA_DLQ_TOPIC", "sensor-readings-dlq"),
        postgres_user=env.get("POSTGRES_USER", "streamguard"),
        # No real default for the password: an empty value fails loudly at connect time.
        postgres_password=env.get("POSTGRES_PASSWORD", ""),
        postgres_db=env.get("POSTGRES_DB", "streamguard"),
        postgres_host=env.get("POSTGRES_HOST", "localhost"),
        postgres_port=int(env.get("POSTGRES_PORT", "5432")),
        num_sensors=int(env.get("NUM_SENSORS", "5")),
        events_per_second=float(env.get("EVENTS_PER_SECOND", "10")),
        random_seed=int(env.get("RANDOM_SEED", "42")),
        anomaly_rate=float(env.get("ANOMALY_RATE", "0")),
        drift_per_reading=float(env.get("DRIFT_PER_READING", "0")),
        invalid_rate=float(env.get("INVALID_RATE", "0")),
        model_path=env.get("MODEL_PATH", "models/model.joblib"),
        baseline_features_path=env.get("BASELINE_FEATURES_PATH", "models/baseline_features.csv"),
        drift_window_size=int(env.get("DRIFT_WINDOW_SIZE", "1000")),
        drift_check_interval_seconds=float(env.get("DRIFT_CHECK_INTERVAL_SECONDS", "30")),
        sensor_stale_after_seconds=float(env.get("SENSOR_STALE_AFTER_SECONDS", "60")),
        sensor_validation_rules=_load_sensor_rules(env.get("SENSOR_VALIDATION_RULES", "{}")),
        alert_webhook_enabled=_as_bool(env.get("ALERT_WEBHOOK_ENABLED", "false")),
        alert_webhook_url=env.get("ALERT_WEBHOOK_URL", ""),
        alert_cooldown_seconds=float(env.get("ALERT_COOLDOWN_SECONDS", "300")),
        alert_escalation_rules=_load_alert_escalation_rules(
            env.get("ALERT_ESCALATION_RULES", "{}")
        ),
        db_pool_size=int(env.get("DB_POOL_SIZE", "5")),
        db_max_overflow=int(env.get("DB_MAX_OVERFLOW", "10")),
        db_pool_timeout_seconds=float(env.get("DB_POOL_TIMEOUT_SECONDS", "30")),
        db_pool_recycle_seconds=int(env.get("DB_POOL_RECYCLE_SECONDS", "1800")),
        readings_retention_days=int(env.get("READINGS_RETENTION_DAYS", "90")),
        dlq_retention_days=int(env.get("DLQ_RETENTION_DAYS", "30")),
        drift_retention_days=int(env.get("DRIFT_RETENTION_DAYS", "90")),
        outbox_retention_days=int(env.get("OUTBOX_RETENTION_DAYS", "7")),
        retention_batch_size=int(env.get("RETENTION_BATCH_SIZE", "10000")),
        api_auth_enabled=auth_enabled,
        api_key=_load_api_key(env) if auth_enabled else "",
    )


def _as_bool(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"invalid boolean value: {value!r}")


def _load_sensor_rules(value: str) -> dict[str, dict[str, dict[str, float]]]:
    try:
        raw = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError("SENSOR_VALIDATION_RULES must be valid JSON") from exc
    if not isinstance(raw, dict):
        raise ValueError("SENSOR_VALIDATION_RULES must be a JSON object")
    return raw


def _load_alert_escalation_rules(value: str) -> dict[str, dict[str, str | float]]:
    try:
        raw = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError("ALERT_ESCALATION_RULES must be valid JSON") from exc
    if not isinstance(raw, dict):
        raise ValueError("ALERT_ESCALATION_RULES must be a JSON object")
    rules: dict[str, dict[str, str | float]] = {}
    for code, rule in raw.items():
        if not isinstance(code, str) or not isinstance(rule, dict):
            raise ValueError("ALERT_ESCALATION_RULES must map alert codes to objects")
        after_seconds = rule.get("after_seconds")
        severity = rule.get("severity")
        if not isinstance(after_seconds, int | float) or after_seconds <= 0:
            raise ValueError(f"alert escalation rule {code!r} needs positive after_seconds")
        if severity not in {"warning", "critical"}:
            raise ValueError(f"alert escalation rule {code!r} has invalid severity")
        rules[code] = {"after_seconds": float(after_seconds), "severity": severity}
    return rules


def _load_api_key(env: os._Environ[str]) -> str:
    direct = env.get("API_KEY", "").strip()
    key_file = env.get("API_KEY_FILE", "").strip()
    if direct and key_file:
        raise ValueError("configure only one of API_KEY or API_KEY_FILE")
    if key_file:
        try:
            return Path(key_file).read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise ValueError(f"cannot read API key file: {key_file}") from exc
    return direct
