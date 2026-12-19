import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, HTTPException, Request

from observability.metrics import pool_waiters

from db.prediction_cache import PredictionCache
from services.model_gate import ModelGate

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


def database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def create_database_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        database_url(), min_size=0, max_size=int(os.getenv("DB_POOL_MAX_SIZE", "10")),
        timeout=5, command_timeout=10,
    )


@asynccontextmanager
async def database_lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.model_gate = ModelGate.from_env()
    cache = PredictionCache.from_env()
    try:
        async with create_database_pool() as pool:
            app.state.database_pool = pool
            app.state.prediction_cache = cache
            yield
    finally:
        await cache.close()


def get_database_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.database_pool


def get_prediction_cache(request: Request) -> PredictionCache:
    return request.app.state.prediction_cache


@asynccontextmanager
async def acquire_api(pool):
    try:
        with pool_waiters.track_inprogress():
            connection = await pool.acquire(timeout=float(os.getenv("DB_POOL_TIMEOUT_S", "0.5")))
    except (TimeoutError, OSError, asyncpg.PostgresConnectionError) as exc:
        raise HTTPException(503, "PostgreSQL connection unavailable") from exc
    try:
        yield connection
    finally:
        await pool.release(connection)
