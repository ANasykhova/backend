import asyncio
import math
import os
from contextlib import asynccontextmanager

from fastapi import HTTPException, Request

from observability.metrics import model_in_flight, model_rejected


class ModelGate:
    def __init__(self, capacity: int, queue_timeout: float):
        if capacity < 0 or not math.isfinite(queue_timeout) or queue_timeout <= 0:
            raise ValueError("Invalid model concurrency or queue timeout")
        self.slots = asyncio.Semaphore(capacity) if capacity else None
        self.queue_timeout = queue_timeout

    @classmethod
    def from_env(cls):
        return cls(int(os.getenv("MODEL_MAX_CONCURRENCY", "10")),
                   float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05")))

    @asynccontextmanager
    async def slot(self):
        if self.slots is not None:
            try:
                async with asyncio.timeout(self.queue_timeout):
                    await self.slots.acquire()
            except TimeoutError as exc:
                model_rejected.inc()
                raise HTTPException(503, "Model busy; retry or use /async_predict",
                                    headers={"Retry-After": "1"}) from exc
        try:
            with model_in_flight.track_inprogress():
                yield
        finally:
            if self.slots is not None:
                self.slots.release()


def get_model_gate(request: Request) -> ModelGate:
    return request.app.state.model_gate
