"""Run: python -m uvicorn examples.fastapi_app:app --workers 1.

Install pycompute-guard[fastapi] and uvicorn first. Configure an application
or upstream payload-size limit; field validation alone cannot bound raw bodies.
"""
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from pydantic import BaseModel, Field

from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.fastapi import FastAPIAdapter


class Input(BaseModel):
    n: int = Field(ge=0, le=2_000_000)


def sum_squares(n: int) -> int:
    return sum(i * i for i in range(n))


@asynccontextmanager
async def existing_resources(app: FastAPI) -> AsyncIterator[None]:
    app.state.service_name = "example"
    try:
        yield
    finally:
        del app.state.service_name


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # Existing independent resources open first; put resources that depend on
    # the guard inside its context so they close before the guard drains.
    async with existing_resources(app):
        async with ComputeGuard(GuardConfig(
            max_queue=2, queue_timeout=0.25, response_timeout=3.0,
        )) as guard:
            app.state.compute = FastAPIAdapter(guard)
            try:
                yield
            finally:
                del app.state.compute


app = FastAPI(lifespan=lifespan)


@app.post("/compute")
async def compute(payload: Input, request: Request) -> dict[str, int]:
    # FastAPI consumed the complete JSON body before calling this handler.
    # No other consumer may read receive during this guarded wait.
    adapter: FastAPIAdapter = request.app.state.compute
    result = await adapter.run_after_body(request, sum_squares, payload.n)
    return {"result": result}


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
