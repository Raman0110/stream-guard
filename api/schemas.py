"""Response models. They define the JSON shape and feed the OpenAPI docs."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ReadingOut(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    sensor_id: str
    ts: datetime
    temperature: float
    humidity: float
    vibration: float
    anomaly_score: float
    is_anomaly: bool
    model_version: str


class SensorStatusOut(BaseModel):
    sensor_id: str
    last_seen: datetime
    reading_count: int
    anomaly_count: int
    latest_anomaly_score: float
    latest_is_anomaly: bool
    freshness_seconds: float
    state: Literal["active", "stale"]


class SensorSummaryOut(BaseModel):
    sensor_id: str
    reading_count: int
    anomaly_count: int
    anomaly_rate: float
    average_temperature: float
    average_humidity: float
    average_vibration: float
    peak_anomaly_score: float
    latest_reading_at: datetime


class AlertOut(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    id: int | None = None
    code: str
    severity: Literal["warning", "critical"]
    message: str
    sensor_id: str | None = None
    first_seen: datetime | None = None
    last_seen: datetime | None = None
    acknowledged_at: datetime | None = None
    acknowledged_by: str | None = None
    resolved_at: datetime | None = None
    resolved_by: str | None = None
    model_version: str | None = None
    feedback_label: Literal["false_positive", "confirmed_anomaly"] | None = None
    feedback_by: str | None = None
    feedback_at: datetime | None = None


class AlertActionOut(BaseModel):
    id: int
    status: Literal["acknowledged", "resolved", "feedback_recorded"]


class AlertActionRequest(BaseModel):
    actor: str = Field(min_length=1, max_length=100)


class AlertFeedbackRequest(BaseModel):
    actor: str = Field(min_length=1, max_length=100)
    label: Literal["false_positive", "confirmed_anomaly"]


class ModelPerformanceOut(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    model_version: str
    evaluated_at: datetime
    sample_count: int
    precision: float
    recall: float
    f1: float
    baseline_version: str | None
    promoted: bool
    reviewed_alerts: int
    false_positive_feedback: int
    false_positive_rate: float


class DataQualityBucketOut(BaseModel):
    bucket: datetime
    category: str
    sensor_id: str | None = None
    count: int


class DataQualityOut(BaseModel):
    window_hours: int
    total_invalid: int
    buckets: list[DataQualityBucketOut]


class HealthOut(BaseModel):
    model_config = ConfigDict(protected_namespaces=())  # allow the field name `model_version`

    status: Literal["ok"]
    database: Literal["ok"]
    model_version: str
    anomaly_threshold: float
    model_trained_at: datetime


class LiveOut(BaseModel):
    status: Literal["ok"]


class ReadyOut(HealthOut):
    """Dependency readiness response used by orchestration and operators."""


class PipelineMetricsOut(BaseModel):
    window_seconds: int
    readings_in_window: int
    throughput_per_sec: float
    latency_p50_s: float | None  # None when there is no data in the window
    latency_p95_s: float | None
    anomalies_in_window: int
    readings_total: int
    dlq_total: int


class DriftFeatureOut(BaseModel):
    feature: str
    ks_statistic: float
    ks_pvalue: float
    psi: float
    drift_detected: bool


class DriftOut(BaseModel):
    status: Literal["no_data", "ok", "drift"]
    computed_at: datetime | None
    features: list[DriftFeatureOut]


class PredictOut(BaseModel):
    model_config = ConfigDict(protected_namespaces=())

    anomaly_score: float
    is_anomaly: bool
    threshold: float
    model_version: str
    history_readings_used: int  # stored readings of this sensor used to fill the rolling window


class DlqEventOut(BaseModel):
    id: int
    received_at: datetime
    error: str
    replay_attempts: int
    replay_last_error: str | None
    payload_preview: str
    raw_payload: str


class DlqReplayRequest(BaseModel):
    payload: dict[str, object] | None = None


class DlqReplayOut(BaseModel):
    id: int
    status: Literal["delivered"]


class DlqValidationOut(BaseModel):
    valid: bool
    errors: list[str]
