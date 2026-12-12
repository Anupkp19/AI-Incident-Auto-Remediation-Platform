"""FastAPI app factory: health/readiness probes, Prometheus metrics, request logging."""

from __future__ import annotations

import time
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

from . import __version__
from .logging import bind_context, clear_context, configure_logging, get_logger

HTTP_REQUESTS = Counter("iar_http_requests_total", "HTTP requests", ["service", "method", "path", "status"])
HTTP_LATENCY = Histogram("iar_http_request_seconds", "HTTP latency", ["service", "path"])

ReadinessCheck = Callable[[], Awaitable[bool]]


def create_app(
    service_name: str,
    lifespan: Callable[[FastAPI], AbstractAsyncContextManager] | None = None,
    readiness: dict[str, ReadinessCheck] | None = None,
    description: str = "",
) -> FastAPI:
    configure_logging(service_name)
    log = get_logger("http")
    app = FastAPI(title=f"iar-{service_name}", version=__version__, description=description, lifespan=lifespan)
    app.state.readiness = readiness or {}

    @app.middleware("http")
    async def observe(request: Request, call_next):
        start = time.perf_counter()
        incident = request.headers.get("x-incident-id")
        if incident:
            bind_context(incident_id=incident)
        try:
            response = await call_next(request)
        finally:
            if incident:
                clear_context("incident_id")
        route = request.scope.get("route")
        path = getattr(route, "path", request.url.path)
        HTTP_REQUESTS.labels(service_name, request.method, path, response.status_code).inc()
        HTTP_LATENCY.labels(service_name, path).observe(time.perf_counter() - start)
        if path not in ("/healthz", "/readyz", "/metrics"):
            log.info("http.request", method=request.method, path=path, status=response.status_code,
                     ms=round((time.perf_counter() - start) * 1000, 1))
        return response

    @app.get("/healthz", tags=["ops"])
    async def healthz():
        return {"status": "ok", "service": service_name, "version": __version__}

    @app.get("/readyz", tags=["ops"])
    async def readyz():
        results = {}
        for name, check in app.state.readiness.items():
            try:
                results[name] = bool(await check())
            except Exception:  # noqa: BLE001
                results[name] = False
        ok = all(results.values())
        return JSONResponse({"ready": ok, "checks": results}, status_code=200 if ok else 503)

    @app.get("/metrics", tags=["ops"])
    async def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app
