"""Reading, anomaly, and historical export routes."""

import csv
import io
from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import Engine
from starlette.responses import Response

from api.dependencies import get_engine
from api.queries import readings_with_predictions
from api.schemas import ReadingOut
from common.tables import predictions, readings

router = APIRouter(tags=["data"])


def _utc(value: datetime | None) -> datetime | None:
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


@router.get("/readings/recent", response_model=list[ReadingOut])
def recent_readings(
    sensor_id: str | None = Query(None, description="Only this sensor"),
    limit: int = Query(50, ge=1, le=1000),
    db: Engine = Depends(get_engine),
) -> list[ReadingOut]:
    """Return recent readings with anomaly scores, newest first."""
    stmt = readings_with_predictions().order_by(readings.c.ts.desc()).limit(limit)
    if sensor_id:
        stmt = stmt.where(readings.c.sensor_id == sensor_id)
    with db.connect() as conn:
        return [ReadingOut(**row._mapping) for row in conn.execute(stmt)]


@router.get("/anomalies", response_model=list[ReadingOut])
def anomalies(
    since: datetime | None = Query(None, description="ISO timestamp; default: last 24 hours"),
    limit: int = Query(100, ge=1, le=1000),
    db: Engine = Depends(get_engine),
) -> list[ReadingOut]:
    """Return flagged readings since a selected time, newest first."""
    if since is None:
        since = datetime.now(UTC) - timedelta(hours=24)
    elif since.tzinfo is None:
        since = since.replace(tzinfo=UTC)
    stmt = (
        readings_with_predictions()
        .where(predictions.c.is_anomaly, readings.c.ts >= since)
        .order_by(readings.c.ts.desc())
        .limit(limit)
    )
    with db.connect() as conn:
        return [ReadingOut(**row._mapping) for row in conn.execute(stmt)]


@router.get("/readings/export", response_class=Response)
def export_readings(
    sensor_id: str | None = Query(None, description="Only this sensor"),
    since: datetime | None = Query(None, description="Inclusive ISO timestamp"),
    until: datetime | None = Query(None, description="Exclusive ISO timestamp"),
    limit: int = Query(100_000, ge=1, le=100_000),
    db: Engine = Depends(get_engine),
) -> Response:
    """Export historical readings and prediction context as a CSV document."""
    start = _utc(since)
    end = _utc(until)
    if start is not None and end is not None and start >= end:
        raise HTTPException(status_code=422, detail="since must be before until")
    stmt = readings_with_predictions().order_by(readings.c.ts.asc()).limit(limit)
    if sensor_id:
        stmt = stmt.where(readings.c.sensor_id == sensor_id)
    if start is not None:
        stmt = stmt.where(readings.c.ts >= start)
    if end is not None:
        stmt = stmt.where(readings.c.ts < end)
    columns = [
        "sensor_id",
        "ts",
        "temperature",
        "humidity",
        "vibration",
        "anomaly_score",
        "is_anomaly",
        "model_version",
    ]
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=columns)
    writer.writeheader()
    with db.connect() as conn:
        for row in conn.execute(stmt):
            values = dict(row._mapping)
            values["ts"] = values["ts"].isoformat()
            writer.writerow({column: values[column] for column in columns})
    return Response(
        content=output.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=streamguard-readings.csv"},
    )
