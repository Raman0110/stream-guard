"""Unified operational alert routes."""

import json
import logging
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from urllib import request as urlrequest

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import Engine, func, select

from api.dependencies import get_engine
from api.schemas import (
    AlertActionOut,
    AlertActionRequest,
    AlertFeedbackRequest,
    AlertOut,
)
from common.alert_store import (
    acknowledge_alert,
    load_alert_history,
    record_feedback,
    resolve_alert,
    sync_alerts,
)
from common.config import load_settings
from common.tables import dlq_events, drift_metrics, predictions, readings

router = APIRouter(prefix="/alerts", tags=["system"])
log = logging.getLogger("api.alerts")


def _notify_webhook(alerts: list[AlertOut]) -> None:
    settings = load_settings()
    if not settings.alert_webhook_enabled or not settings.alert_webhook_url:
        return
    for alert in alerts:
        body = json.dumps(alert.model_dump(mode="json")).encode()
        try:
            req = urlrequest.Request(
                settings.alert_webhook_url,
                data=body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlrequest.urlopen(req, timeout=3):
                pass
        except Exception:
            log.exception("alert webhook delivery failed", extra={"alert_id": alert.id})


@router.get("", response_model=list[AlertOut])
def active_alerts(db: Engine = Depends(get_engine)) -> list[AlertOut]:
    """Return current conditions that require operator attention."""
    settings = load_settings()
    now = datetime.now(UTC)
    alerts: list[AlertOut] = []
    with db.connect() as conn:
        pending_dlq = conn.execute(
            select(func.count()).select_from(dlq_events).where(dlq_events.c.replayed_at.is_(None))
        ).scalar_one()
        if pending_dlq:
            alerts.append(
                AlertOut(
                    code="pending_dlq",
                    severity="warning",
                    message=f"{pending_dlq} rejected message(s) await review or replay.",
                )
            )

        latest_readings = conn.execute(
            select(readings.c.sensor_id, func.max(readings.c.ts).label("last_seen")).group_by(
                readings.c.sensor_id
            )
        )
        for sensor_id, last_seen in latest_readings:
            age = (now - last_seen).total_seconds()
            if age > settings.sensor_stale_after_seconds:
                alerts.append(
                    AlertOut(
                        code="stale_sensor",
                        severity="warning",
                        sensor_id=sensor_id,
                        message=f"{sensor_id} has not reported for {age:.0f} seconds.",
                    )
                )

        drift_rows = conn.execute(
            select(drift_metrics.c.feature, drift_metrics.c.drift_detected)
            .distinct(drift_metrics.c.feature)
            .order_by(drift_metrics.c.feature, drift_metrics.c.computed_at.desc())
        )
        drifted = [feature for feature, detected in drift_rows if detected]
        if drifted:
            alerts.append(
                AlertOut(
                    code="feature_drift",
                    severity="critical",
                    message=f"Distribution drift detected in: {', '.join(drifted)}.",
                )
            )

        latest_rank = (
            func.row_number()
            .over(
                partition_by=readings.c.sensor_id,
                order_by=readings.c.ts.desc(),
            )
            .label("sensor_rank")
        )
        latest_readings_query = (
            select(
                readings.c.sensor_id,
                readings.c.ts,
                predictions.c.anomaly_score,
                predictions.c.is_anomaly,
                predictions.c.model_version,
                latest_rank,
            )
            .select_from(readings.join(predictions, predictions.c.reading_id == readings.c.id))
            .where(readings.c.ts >= now - timedelta(hours=24))
        ).subquery()
        anomaly_rows = conn.execute(
            select(
                latest_readings_query.c.sensor_id,
                latest_readings_query.c.anomaly_score,
                latest_readings_query.c.model_version,
            ).where(latest_readings_query.c.sensor_rank == 1, latest_readings_query.c.is_anomaly)
        )
        for sensor_id, score, model_version in anomaly_rows:
            alerts.append(
                AlertOut(
                    code="anomaly_detected",
                    severity="warning",
                    sensor_id=sensor_id,
                    message=f"{sensor_id} has a flagged reading (score {score:.3f}).",
                    model_version=model_version,
                )
            )
    records = sync_alerts(
        db,
        [
            alert.model_dump(
                exclude={"id", "first_seen", "last_seen", "acknowledged_at", "resolved_at"}
            )
            for alert in alerts
        ],
        cooldown_seconds=settings.alert_cooldown_seconds,
        escalation_rules=settings.alert_escalation_rules,
    )
    response = [
        AlertOut(
            id=record.id,
            code=record.code,
            severity=record.severity,  # type: ignore[arg-type]
            message=record.message,
            sensor_id=record.sensor_id,
            first_seen=record.first_seen,
            last_seen=record.last_seen,
            acknowledged_at=record.acknowledged_at,
            acknowledged_by=record.acknowledged_by,
            resolved_at=record.resolved_at,
            resolved_by=record.resolved_by,
            model_version=record.model_version,
            feedback_label=cast(
                Literal["false_positive", "confirmed_anomaly"] | None,
                record.feedback_label,
            ),
            feedback_by=record.feedback_by,
            feedback_at=record.feedback_at,
        )
        for record in records
    ]
    due_ids = {record.id for record in records if record.notification_due}
    _notify_webhook([alert for alert in response if alert.id in due_ids])
    return response


@router.get("/history", response_model=list[AlertOut])
def alert_history(
    limit: int = 100,
    severity: str | None = None,
    sensor_id: str | None = None,
    since: datetime | None = None,
    db: Engine = Depends(get_engine),
) -> list[AlertOut]:
    """Return recent alert lifecycle records."""
    if limit < 1 or limit > 500:
        raise HTTPException(status_code=422, detail="limit must be between 1 and 500")
    records = load_alert_history(db, limit)
    if severity:
        records = [record for record in records if record.severity == severity]
    if sensor_id:
        records = [record for record in records if record.sensor_id == sensor_id]
    if since:
        records = [record for record in records if record.last_seen >= since]
    return [
        AlertOut(
            id=record.id,
            code=record.code,
            severity=record.severity,  # type: ignore[arg-type]
            message=record.message,
            sensor_id=record.sensor_id,
            first_seen=record.first_seen,
            last_seen=record.last_seen,
            acknowledged_at=record.acknowledged_at,
            acknowledged_by=record.acknowledged_by,
            resolved_at=record.resolved_at,
            resolved_by=record.resolved_by,
            model_version=record.model_version,
            feedback_label=cast(
                Literal["false_positive", "confirmed_anomaly"] | None,
                record.feedback_label,
            ),
            feedback_by=record.feedback_by,
            feedback_at=record.feedback_at,
        )
        for record in records
    ]


@router.post("/{alert_id}/acknowledge", response_model=AlertActionOut)
def acknowledge(
    alert_id: int,
    body: AlertActionRequest,
    db: Engine = Depends(get_engine),
) -> AlertActionOut:
    if not acknowledge_alert(db, alert_id, body.actor):
        raise HTTPException(status_code=404, detail="open alert not found")
    return AlertActionOut(id=alert_id, status="acknowledged")


@router.post("/{alert_id}/resolve", response_model=AlertActionOut)
def resolve(
    alert_id: int,
    body: AlertActionRequest,
    db: Engine = Depends(get_engine),
) -> AlertActionOut:
    if not resolve_alert(db, alert_id, body.actor):
        raise HTTPException(status_code=404, detail="open alert not found")
    return AlertActionOut(id=alert_id, status="resolved")


@router.post("/{alert_id}/feedback", response_model=AlertActionOut)
def feedback(
    alert_id: int,
    body: AlertFeedbackRequest,
    db: Engine = Depends(get_engine),
) -> AlertActionOut:
    if not record_feedback(db, alert_id, body.label, body.actor):
        raise HTTPException(status_code=404, detail="alert not found")
    return AlertActionOut(id=alert_id, status="feedback_recorded")
