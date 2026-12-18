"""Model evaluation history and operator feedback routes."""

from fastapi import APIRouter, Depends, Query
from sqlalchemy import Engine, func, select

from api.dependencies import get_engine
from api.schemas import ModelPerformanceOut
from common.tables import alert_events, model_evaluations

router = APIRouter(prefix="/models", tags=["model"])


@router.get("/performance", response_model=list[ModelPerformanceOut])
def model_performance(
    limit: int = Query(20, ge=1, le=100), db: Engine = Depends(get_engine)
) -> list[ModelPerformanceOut]:
    """Return recorded evaluation results with operator feedback signals."""
    evaluations = (
        select(model_evaluations).order_by(model_evaluations.c.evaluated_at.desc()).limit(limit)
    )
    with db.connect() as conn:
        rows = list(conn.execute(evaluations))
        result: list[ModelPerformanceOut] = []
        for row in rows:
            feedback = conn.execute(
                select(
                    func.count(alert_events.c.feedback_label).label("reviewed"),
                    func.count()
                    .filter(alert_events.c.feedback_label == "false_positive")
                    .label("false_positives"),
                )
                .select_from(alert_events)
                .where(alert_events.c.model_version == row.model_version)
            ).one()
            reviewed = int(feedback.reviewed)
            false_positives = int(feedback.false_positives)
            result.append(
                ModelPerformanceOut(
                    model_version=row.model_version,
                    evaluated_at=row.evaluated_at,
                    sample_count=row.sample_count,
                    precision=row.precision,
                    recall=row.recall,
                    f1=row.f1,
                    baseline_version=row.baseline_version,
                    promoted=row.promoted,
                    reviewed_alerts=reviewed,
                    false_positive_feedback=false_positives,
                    false_positive_rate=false_positives / reviewed if reviewed else 0.0,
                )
            )
    return result
