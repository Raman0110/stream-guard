"""Unified operational alert routes."""

from datetime import UTC, datetime

from fastapi import APIRouter, Depends
from sqlalchemy import Engine, func, select

from api.dependencies import get_engine
from api.schemas import AlertOut
from common.config import load_settings
from common.tables import dlq_events, drift_metrics, readings

router = APIRouter(prefix="/alerts", tags=["system"])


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
    return alerts
