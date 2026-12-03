"""Sensor-level health and freshness routes."""

from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import Engine, func, select

from api.dependencies import get_engine
from api.schemas import SensorStatusOut, SensorSummaryOut
from common.config import load_settings
from common.tables import predictions, readings

router = APIRouter(prefix="/sensors", tags=["data"])


@router.get("/status", response_model=list[SensorStatusOut])
def sensor_status(db: Engine = Depends(get_engine)) -> list[SensorStatusOut]:
    """Return freshness and anomaly summaries for every sensor."""
    stale_after_seconds = load_settings().sensor_stale_after_seconds
    rank = func.row_number().over(
        partition_by=readings.c.sensor_id,
        order_by=readings.c.ts.desc(),
    )
    latest = (
        select(
            readings.c.sensor_id,
            readings.c.ts.label("last_seen"),
            predictions.c.anomaly_score.label("latest_anomaly_score"),
            predictions.c.is_anomaly.label("latest_is_anomaly"),
            rank.label("recency_rank"),
        )
        .join(predictions, predictions.c.reading_id == readings.c.id)
        .subquery()
    )
    totals = (
        select(
            readings.c.sensor_id,
            func.count().label("reading_count"),
            func.count().filter(predictions.c.is_anomaly).label("anomaly_count"),
        )
        .select_from(readings.join(predictions, predictions.c.reading_id == readings.c.id))
        .group_by(readings.c.sensor_id)
        .subquery()
    )
    stmt = (
        select(
            latest.c.sensor_id,
            latest.c.last_seen,
            totals.c.reading_count,
            totals.c.anomaly_count,
            latest.c.latest_anomaly_score,
            latest.c.latest_is_anomaly,
        )
        .join(totals, totals.c.sensor_id == latest.c.sensor_id)
        .where(latest.c.recency_rank == 1)
        .order_by(latest.c.sensor_id)
    )
    now = datetime.now(UTC)
    with db.connect() as conn:
        results = []
        for row in conn.execute(stmt):
            values = dict(row._mapping)
            last_seen = values["last_seen"]
            freshness = max(0.0, (now - last_seen).total_seconds())
            values["freshness_seconds"] = freshness
            values["state"] = "stale" if freshness > stale_after_seconds else "active"
            results.append(SensorStatusOut(**values))
        return results


@router.get("/{sensor_id}/summary", response_model=SensorSummaryOut)
def sensor_summary(sensor_id: str, db: Engine = Depends(get_engine)) -> SensorSummaryOut:
    """Return aggregate readings and anomaly statistics for one sensor."""
    stmt = (
        select(
            func.count().label("reading_count"),
            func.count().filter(predictions.c.is_anomaly).label("anomaly_count"),
            func.avg(readings.c.temperature).label("average_temperature"),
            func.avg(readings.c.humidity).label("average_humidity"),
            func.avg(readings.c.vibration).label("average_vibration"),
            func.max(predictions.c.anomaly_score).label("peak_anomaly_score"),
            func.max(readings.c.ts).label("latest_reading_at"),
        )
        .select_from(readings.join(predictions, predictions.c.reading_id == readings.c.id))
        .where(readings.c.sensor_id == sensor_id)
    )
    with db.connect() as conn:
        row = conn.execute(stmt).one()
    if row.reading_count == 0:
        raise HTTPException(status_code=404, detail="sensor has no readings")
    anomaly_count = int(row.anomaly_count)
    return SensorSummaryOut(
        sensor_id=sensor_id,
        reading_count=int(row.reading_count),
        anomaly_count=anomaly_count,
        anomaly_rate=anomaly_count / int(row.reading_count),
        average_temperature=float(row.average_temperature),
        average_humidity=float(row.average_humidity),
        average_vibration=float(row.average_vibration),
        peak_anomaly_score=float(row.peak_anomaly_score),
        latest_reading_at=row.latest_reading_at,
    )
