"""System health routes."""

import logging
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import Engine, text

from api.dependencies import get_engine, get_scorer
from api.schemas import HealthOut, LiveOut, ReadyOut
from ml.model import Scorer

router = APIRouter(tags=["system"])
log = logging.getLogger("api")


@router.get("/live", response_model=LiveOut)
def live() -> LiveOut:
    """Confirm that the HTTP process is running without checking dependencies."""
    return LiveOut(status="ok")


@router.get("/health", response_model=HealthOut)
def health(db: Engine = Depends(get_engine), model: Scorer = Depends(get_scorer)) -> HealthOut:
    """Verify that the database answers and a model is loaded."""
    try:
        with db.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        log.error("health check failed", extra={"error": str(exc)})
        raise HTTPException(status_code=503, detail="database unavailable") from exc
    return HealthOut(
        status="ok",
        database="ok",
        model_version=model.version,
        anomaly_threshold=model.artifact.threshold,
        model_trained_at=datetime.fromisoformat(model.artifact.metadata["trained_at"]),
    )


@router.get("/ready", response_model=ReadyOut)
def ready(db: Engine = Depends(get_engine), model: Scorer = Depends(get_scorer)) -> ReadyOut:
    """Confirm that database and model dependencies are ready to serve traffic."""
    try:
        with db.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:
        log.warning("readiness check failed", extra={"error": str(exc)})
        raise HTTPException(status_code=503, detail="database unavailable") from exc
    return ReadyOut(
        status="ok",
        database="ok",
        model_version=model.version,
        anomaly_threshold=model.artifact.threshold,
        model_trained_at=datetime.fromisoformat(model.artifact.metadata["trained_at"]),
    )
