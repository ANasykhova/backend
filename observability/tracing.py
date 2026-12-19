import json
import logging
import re
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from uuid import uuid4

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import PlainTextResponse

trace_id = ContextVar("trace_id", default=None)
HEADER = "X-Request-ID"


@contextmanager
def bind_trace(value):
    if isinstance(value, bytes):
        value = value.decode("ascii", errors="replace")
    if not value or not re.fullmatch(r"[A-Za-z0-9._:/-]{1,128}", value):
        value = uuid4().hex
    token = trace_id.set(value)
    try:
        yield value
    finally:
        trace_id.reset(token)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        data = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname, "logger": record.name,
            "trace_id": trace_id.get(), "message": record.getMessage(),
        }
        if record.exc_info:
            data["exception"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False)


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logger = logging.getLogger(name)
        logger.handlers.clear()
        logger.propagate = True


class TraceRequests:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        with bind_trace(Headers(scope=scope).get(HEADER)) as current:
            started = False

            async def with_header(message):
                nonlocal started
                if message["type"] == "http.response.start":
                    MutableHeaders(scope=message)[HEADER] = current
                    started = True
                await send(message)

            try:
                await self.app(scope, receive, with_header)
            except Exception:
                logging.getLogger(__name__).exception("Unhandled request error")
                if started:
                    raise
                await PlainTextResponse("Internal Server Error", status_code=500)(scope, receive, with_header)
