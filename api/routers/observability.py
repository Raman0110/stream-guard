"""Prometheus scrape endpoint."""

from fastapi import APIRouter, Depends
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import Engine
from starlette.responses import Response

from api.dependencies import get_engine
from api.observability import refresh_database_metrics

router = APIRouter(tags=["observability"])


@router.get("/metrics", include_in_schema=False)
def metrics(db: Engine = Depends(get_engine)) -> Response:
    refresh_database_metrics(db)
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
