"""Check the public FastAPI adapter's ParamSpec signatures with mypy."""
from typing import assert_type

from fastapi import Request

from pycompute_guard import RunOptions
from pycompute_guard.fastapi import FastAPIAdapter


def work(value: int, *, fn: int, options: int, request: int, response_timeout: float) -> str:
    return str(value + fn + options + request + response_timeout)


async def check(adapter: FastAPIAdapter, req: Request) -> None:
    assert_type(await adapter.run(
        work, 1, fn=2, options=3, request=4, response_timeout=5.0), str)
    assert_type(await adapter.run_with(
        RunOptions(), work, 1, fn=2, options=3, request=4, response_timeout=5.0), str)
    assert_type(await adapter.run_after_body(
        req, work, 1, fn=2, options=3, request=4, response_timeout=5.0), str)
    assert_type(await adapter.run_after_body_with(
        req, RunOptions(), work, 1, fn=2, options=3, request=4, response_timeout=5.0), str)
