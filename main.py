from math import isfinite

from fastapi import FastAPI, Request, status
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from observability.tracing import TraceRequests, configure_logging
from observability.http import RequestMetrics, router as health_router
from db.pool import database_lifespan
from routers.moderation_tasks import router as moderation_tasks_router
from routers.predict import router as predict_router


class ModerationAPI(FastAPI):
    def openapi(self) -> dict:
        if self.openapi_schema is not None:
            return self.openapi_schema

        schema = super().openapi()
        for path in schema.get("paths", {}).values():
            for operation in path.values():
                if not isinstance(operation, dict):
                    continue
                responses = operation.get("responses", {})
                validation = responses.get("422", {})
                content = validation.get("content", {})
                if content.get("application/json", {}).get("schema") != {
                    "$ref": "#/components/schemas/HTTPValidationError"
                }:
                    continue
                responses.pop("422")
                bad_request = responses.setdefault(
                    "400", {"description": "Невалидные входные данные"}
                )
                bad_request.setdefault("content", content)
        return schema


configure_logging()
app = ModerationAPI(title="Ad moderation service", lifespan=database_lifespan)
app.add_middleware(RequestMetrics)
app.add_middleware(TraceRequests)
app.include_router(health_router)
app.include_router(predict_router)
app.include_router(moderation_tasks_router)


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = jsonable_encoder(
        exc.errors(), custom_encoder={float: lambda value: value if isfinite(value) else str(value)}
    )
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": errors},
    )


@app.get("/")
async def root():
    return {"message": "Hello World"}
