"""Sensor-level health and freshness routes."""

from fastapi import APIRouter, Depends
from sqlalchemy import Engine, func, select

from api.dependencies import get_engine
from api.schemas import SensorStatusOut
from common.tables import predictions, readings

router = APIRouter(prefix="/sensors", tags=["data"])


@router.get("/status", response_model=list[SensorStatusOut])
def sensor_status(db: Engine = Depends(get_engine)) -> list[SensorStatusOut]:
    """Return freshness and anomaly summaries for every sensor."""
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
    with db.connect() as conn:
        return [SensorStatusOut(**row._mapping) for row in conn.execute(stmt)]
