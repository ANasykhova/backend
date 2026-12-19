import asyncio
from time import perf_counter

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from observability import metrics

router = APIRouter()


class RequestMetrics:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in {"/metrics", "/health/live", "/health/ready"}:
            return await self.app(scope, receive, send)
        started = perf_counter()
        finished = None
        status = 500
        method = scope["method"]
        if method not in {"GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"}:
            method = "OTHER"

        async def capture(message):
            nonlocal status, finished
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                finished = perf_counter()

        with metrics.in_flight.track_inprogress():
            try:
                await self.app(scope, receive, capture)
            finally:
                path = getattr(scope.get("route"), "path", "unmatched")
                metrics.requests.labels(method, path, str(status)).inc()
                metrics.latency.labels(method, path).observe((finished or perf_counter()) - started)


@router.get("/metrics", include_in_schema=False)
async def export_metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@router.get("/health/live")
async def live():
    return {"status": "ok"}


@router.get("/health/ready")
async def ready(request: Request):
    async def check(operation):
        try:
            async with asyncio.timeout(.5):
                await operation()
            return "up"
        except Exception:
            return "down"

    db, redis = await asyncio.gather(
        check(lambda: request.app.state.database_pool.fetchval("SELECT 1")),
        check(request.app.state.prediction_cache.client.ping),
    )
    status = "unavailable" if db == "down" else "degraded" if redis == "down" else "ok"
    return JSONResponse({"status": status, "postgres": db, "redis": redis}, status_code=503 if db == "down" else 200)
