"""Small, typed HTTP client for the StreamGuard dashboard.

Keeping API access outside the Streamlit page makes failures predictable and the
data-contract code independently testable.
"""

from collections.abc import Mapping
from typing import Any, TypedDict, cast

import requests

QueryValue = str | bytes | int | float | None
JsonValue = None | bool | int | float | str | list["JsonValue"] | dict[str, "JsonValue"]


class HealthResponse(TypedDict):
    status: str
    database: str
    model_version: str
    anomaly_threshold: float
    model_trained_at: str


class PipelineMetricsResponse(TypedDict):
    window_seconds: int
    readings_in_window: int
    throughput_per_sec: float
    latency_p50_s: float | None
    latency_p95_s: float | None
    anomalies_in_window: int
    readings_total: int
    dlq_total: int


class ReadingResponse(TypedDict):
    sensor_id: str
    ts: str
    temperature: float
    humidity: float
    vibration: float
    anomaly_score: float
    is_anomaly: bool
    model_version: str


class SensorStatusResponse(TypedDict):
    sensor_id: str
    last_seen: str
    reading_count: int
    anomaly_count: int
    latest_anomaly_score: float
    latest_is_anomaly: bool
    freshness_seconds: float
    state: str


class SensorSummaryResponse(TypedDict):
    sensor_id: str
    reading_count: int
    anomaly_count: int
    anomaly_rate: float
    average_temperature: float
    average_humidity: float
    average_vibration: float
    peak_anomaly_score: float
    latest_reading_at: str


class AlertResponse(TypedDict):
    id: int | None
    code: str
    severity: str
    message: str
    sensor_id: str | None
    acknowledged_at: str | None
    resolved_at: str | None
    acknowledged_by: str | None
    resolved_by: str | None
    model_version: str | None
    feedback_label: str | None
    feedback_by: str | None
    feedback_at: str | None


class ModelPerformanceResponse(TypedDict):
    model_version: str
    evaluated_at: str
    sample_count: int
    precision: float
    recall: float
    f1: float
    baseline_version: str | None
    promoted: bool
    reviewed_alerts: int
    false_positive_feedback: int
    false_positive_rate: float


class DataQualityBucketResponse(TypedDict):
    bucket: str
    category: str
    sensor_id: str | None
    count: int


class DataQualityResponse(TypedDict):
    window_hours: int
    total_invalid: int
    buckets: list[DataQualityBucketResponse]


class DriftFeatureResponse(TypedDict):
    feature: str
    ks_statistic: float
    ks_pvalue: float
    psi: float
    drift_detected: bool


class DriftResponse(TypedDict):
    status: str
    computed_at: str | None
    features: list[DriftFeatureResponse]


class PredictResponse(TypedDict):
    anomaly_score: float
    is_anomaly: bool
    threshold: float
    model_version: str
    history_readings_used: int


class DlqEventResponse(TypedDict):
    id: int
    received_at: str
    error: str
    replay_attempts: int
    replay_last_error: str | None
    payload_preview: str
    raw_payload: str


class StreamGuardAPI:
    def __init__(
        self,
        base_url: str,
        timeout: float = 3.0,
        api_key: str = "",
        operator_name: str = "dashboard-operator",
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.operator_name = operator_name
        self.headers = {"X-API-Key": api_key} if api_key else {}

    def get(self, path: str, **params: QueryValue) -> Any:
        response = requests.get(
            f"{self.base_url}{path}",
            params=params,
            headers=self.headers,
            timeout=self.timeout,
        )
        response.raise_for_status()
        return response.json()

    def post(self, path: str, payload: Mapping[str, JsonValue]) -> Any:
        response = requests.post(
            f"{self.base_url}{path}",
            json=payload,
            headers=self.headers,
            timeout=self.timeout,
        )
        response.raise_for_status()
        return response.json()

    def health(self) -> HealthResponse:
        return cast(HealthResponse, self.get("/health"))

    def metrics(self, window_seconds: int = 60) -> PipelineMetricsResponse:
        return cast(
            PipelineMetricsResponse,
            self.get("/metrics/pipeline", window_seconds=window_seconds),
        )

    def readings(self, limit: int = 500) -> list[ReadingResponse]:
        return cast(list[ReadingResponse], self.get("/readings/recent", limit=limit))

    def export_readings_csv(
        self,
        *,
        sensor_id: str | None = None,
        since: str | None = None,
        until: str | None = None,
        limit: int = 100_000,
    ) -> bytes:
        """Download historical readings directly from the API as CSV."""
        response = requests.get(
            f"{self.base_url}/readings/export",
            params={"sensor_id": sensor_id, "since": since, "until": until, "limit": limit},
            headers=self.headers,
            timeout=max(self.timeout, 10.0),
        )
        response.raise_for_status()
        return response.content

    def sensor_status(self) -> list[SensorStatusResponse]:
        return cast(list[SensorStatusResponse], self.get("/sensors/status"))

    def sensor_summary(self, sensor_id: str) -> SensorSummaryResponse:
        return cast(SensorSummaryResponse, self.get(f"/sensors/{sensor_id}/summary"))

    def alerts(self) -> list[AlertResponse]:
        return cast(list[AlertResponse], self.get("/alerts"))

    def model_performance(self, limit: int = 20) -> list[ModelPerformanceResponse]:
        return cast(list[ModelPerformanceResponse], self.get("/models/performance", limit=limit))

    def alert_history(
        self,
        limit: int = 100,
        severity: str | None = None,
        sensor_id: str | None = None,
        since: str | None = None,
    ) -> list[AlertResponse]:
        return cast(
            list[AlertResponse],
            self.get(
                "/alerts/history",
                limit=limit,
                severity=severity,
                sensor_id=sensor_id,
                since=since,
            ),
        )

    def acknowledge_alert(self, alert_id: int, actor: str | None = None) -> dict[str, int | str]:
        return cast(
            dict[str, int | str],
            self.post(
                f"/alerts/{alert_id}/acknowledge",
                {"actor": actor or self.operator_name},
            ),
        )

    def resolve_alert(self, alert_id: int, actor: str | None = None) -> dict[str, int | str]:
        return cast(
            dict[str, int | str],
            self.post(f"/alerts/{alert_id}/resolve", {"actor": actor or self.operator_name}),
        )

    def alert_feedback(
        self, alert_id: int, label: str, actor: str | None = None
    ) -> dict[str, int | str]:
        return cast(
            dict[str, int | str],
            self.post(
                f"/alerts/{alert_id}/feedback",
                {"actor": actor or self.operator_name, "label": label},
            ),
        )

    def data_quality(self, hours: int = 24) -> DataQualityResponse:
        return cast(DataQualityResponse, self.get("/metrics/data-quality", hours=hours))

    def anomalies(self, limit: int = 100) -> list[ReadingResponse]:
        return cast(list[ReadingResponse], self.get("/anomalies", limit=limit))

    def drift(self) -> DriftResponse:
        return cast(DriftResponse, self.get("/metrics/drift"))

    def predict(self, payload: Mapping[str, JsonValue]) -> PredictResponse:
        return cast(PredictResponse, self.post("/predict", payload))

    def dlq_events(self, limit: int = 50) -> list[DlqEventResponse]:
        return cast(list[DlqEventResponse], self.get("/dlq", limit=limit))

    def replay_dlq(
        self, event_id: int, payload: dict[str, JsonValue] | None = None
    ) -> dict[str, int | str]:
        body: dict[str, JsonValue] = {} if payload is None else {"payload": payload}
        return cast(dict[str, int | str], self.post(f"/dlq/{event_id}/replay", body))

    def validate_dlq(self, event_id: int, payload: dict[str, JsonValue]) -> dict[str, object]:
        return cast(dict[str, object], self.post(f"/dlq/{event_id}/validate", {"payload": payload}))
