"""FastAPI application factory and process composition root."""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from fastapi import Depends, FastAPI, Request
from sqlalchemy import Engine
from starlette.responses import Response

from api.observability import api_latency, api_requests
from api.rate_limit import RateLimiter, rate_limit_response
from api.routers import (
    alerts,
    dlq,
    metrics,
    models,
    observability,
    prediction,
    readings,
    sensors,
    system,
)
from api.security import require_api_key, validate_auth_config
from common.config import load_settings
from common.logging_setup import setup_logging
from common.tables import connect_from_settings
from ml.model import Scorer, load_artifact

log = logging.getLogger("api")


def create_app(
    engine: Engine | None = None,
    scorer: Scorer | None = None,
    *,
    auth_enabled: bool | None = None,
    api_key: str | None = None,
) -> FastAPI:
    """Build the API; tests can inject isolated database and model dependencies."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        created_engine: Engine | None = None
        try:
            cfg = None
            if engine is None or scorer is None:
                setup_logging()
                cfg = load_settings()
            if engine is None:
                assert cfg is not None
                created_engine = connect_from_settings(cfg)
                app.state.engine = created_engine
            if scorer is None:
                assert cfg is not None
                app.state.scorer = Scorer(load_artifact(Path(cfg.model_path)))
            enabled = cfg.api_auth_enabled if auth_enabled is None and cfg else bool(auth_enabled)
            configured_key = cfg.api_key if api_key is None and cfg else (api_key or "")
            validate_auth_config(enabled, configured_key)
            app.state.auth_enabled = enabled
            app.state.api_key = configured_key
            yield
        finally:
            if created_engine is not None:
                created_engine.dispose()

    app = FastAPI(
        title="StreamGuard API",
        description="Anomaly detection pipeline: readings, anomalies, metrics, drift, scoring.",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def request_rate_limit(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        return await rate_limit_response(request, call_next)

    @app.middleware("http")
    async def request_observability(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        request_id = request.headers.get("X-Request-ID") or uuid4().hex
        started = perf_counter()
        try:
            response = await call_next(request)
        except Exception:
            log.exception(
                "request failed",
                extra={
                    "request_id": request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "duration_ms": round((perf_counter() - started) * 1000, 2),
                },
            )
            raise
        response.headers["X-Request-ID"] = request_id
        api_requests.labels(request.method, request.url.path, str(response.status_code)).inc()
        api_latency.labels(request.method, request.url.path).observe(perf_counter() - started)
        log.info(
            "request complete",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "status_code": response.status_code,
                "duration_ms": round((perf_counter() - started) * 1000, 2),
            },
        )
        return response

    app.state.engine = engine
    app.state.scorer = scorer
    app.state.auth_enabled = False
    app.state.api_key = ""
    app.state.rate_limiter = RateLimiter()
    app.include_router(system.router)
    protected = [Depends(require_api_key)]
    app.include_router(readings.router, dependencies=protected)
    app.include_router(metrics.router, dependencies=protected)
    app.include_router(prediction.router, dependencies=protected)
    app.include_router(dlq.router, dependencies=protected)
    app.include_router(sensors.router, dependencies=protected)
    app.include_router(alerts.router, dependencies=protected)
    app.include_router(models.router, dependencies=protected)
    app.include_router(observability.router, dependencies=protected)
    return app


app = create_app()
