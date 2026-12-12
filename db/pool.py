import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"


def database_url() -> str:
    return os.getenv("DATABASE_URL", DEFAULT_DATABASE_URL)


def create_database_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        database_url(), min_size=0, timeout=5, command_timeout=5,
    )


@asynccontextmanager
async def database_lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with create_database_pool() as pool:
        app.state.database_pool = pool
        yield


def get_database_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.database_pool
