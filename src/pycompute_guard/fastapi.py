"""Explicit FastAPI integration for a guard owned by the application's lifespan."""
from __future__ import annotations

import asyncio
from typing import Callable, ParamSpec, TypeVar

try:
    from fastapi import HTTPException, Request
except ModuleNotFoundError as exc:
    if exc.name != "fastapi":
        raise
    raise ImportError(
        'FastAPI integration requires pip install "pycompute-guard[fastapi]"'
    ) from exc

from .config import RunOptions
from .errors import (
    ComputeGuardError,
    ConfigurationError,
    InvalidCallableError,
    LifecycleError,
    OverloadedError,
    QueueTimeoutError,
    ResponseTimeoutError,
    SerializationError,
    ShutdownError,
    SubmissionError,
    UnavailableError,
    WorkerError,
)
from .guard import ComputeGuard

__all__ = ["FastAPIAdapter"]

P = ParamSpec("P")
R = TypeVar("R")

# Never render exception messages, payloads, or transported worker exceptions.
_ERRORS: dict[type[ComputeGuardError], tuple[int, str, str]] = {
    ConfigurationError: (500, "invalid_configuration", "Invalid compute configuration"),
    LifecycleError: (500, "invalid_lifecycle", "Invalid compute lifecycle"),
    InvalidCallableError: (500, "invalid_callable", "Invalid compute callable"),
    SubmissionError: (500, "submission_failed", "Compute submission failed"),
    SerializationError: (500, "serialization_failed", "Compute serialization failed"),
    WorkerError: (500, "worker_error", "Compute callable failed"),
    ShutdownError: (500, "shutdown_failed", "Compute shutdown failed"),
    OverloadedError: (503, "overloaded", "Compute capacity unavailable"),
    QueueTimeoutError: (503, "queue_timeout", "Compute queue deadline expired"),
    ResponseTimeoutError: (503, "response_timeout", "Compute response deadline expired"),
    UnavailableError: (503, "unavailable", "Compute capacity unavailable"),
}


async def _watch_disconnect(request: Request) -> None:
    # The caller has consumed the final body message and has transferred
    # exclusive access to receive. No body buffering or polling is needed.
    message = await request.receive()
    if message["type"] != "http.disconnect":
        raise HTTPException(
            status_code=500,
            detail={"code": "invalid_lifecycle", "message": "Compute receive ownership violated"},
        )


async def _cancel_and_join(*tasks: asyncio.Task[object]) -> None:
    for task in tasks:
        if not task.done():
            task.cancel()
    # Retrieve all outcomes (even if both completed together). Shield the
    # join so repeated cancellation of the request does not interrupt cleanup.
    joined = asyncio.gather(*tasks, return_exceptions=True)
    cancelled = False
    while not joined.done():
        try:
            await asyncio.shield(joined)
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError


class FastAPIAdapter:
    """HTTP error translation and opt-in, exclusive-receive disconnect detection.

    The application owns guard startup and shutdown. Plain run methods never
    read receive; use them for handlers with concurrent readers or streaming.
    """

    def __init__(self, guard: ComputeGuard, *,
                 retry_after_seconds: int | None = None) -> None:
        if retry_after_seconds is not None and (
            type(retry_after_seconds) is not int or not 1 <= retry_after_seconds <= 86400
        ):
            raise ConfigurationError("retry_after_seconds must be an integer from 1 to 86400")
        self._guard = guard
        self._retry_after = retry_after_seconds

    async def run(self, fn: Callable[P, R], /,
                  *args: P.args, **kwargs: P.kwargs) -> R:
        return await self.run_with(RunOptions(), fn, *args, **kwargs)

    async def run_with(self, options: RunOptions, fn: Callable[P, R], /,
                       *args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return await self._guard.run_with(options, fn, *args, **kwargs)
        except ComputeGuardError as exc:
            status, code, message = _ERRORS.get(
                type(exc), (500, "guard_error", "Compute request failed")
            )
            headers = None
            if self._retry_after is not None and code in ("overloaded", "queue_timeout"):
                headers = {"Retry-After": str(self._retry_after)}
            raise HTTPException(
                status_code=status, detail={"code": code, "message": message},
                headers=headers,
            ) from None

    async def run_after_body(self, request: Request, fn: Callable[P, R], /,
                             *args: P.args, **kwargs: P.kwargs) -> R:
        """Call only after full body consumption and exclusive receive handoff."""
        return await self.run_after_body_with(request, RunOptions(), fn, *args, **kwargs)

    async def run_after_body_with(self, request: Request, options: RunOptions,
                                  fn: Callable[P, R], /,
                                  *args: P.args, **kwargs: P.kwargs) -> R:
        """Race the guarded caller wait against a single disconnect reader.

        Once submitted, work remains owned by the guard until retirement.
        Cancellation here abandons only the caller's wait.
        """
        watcher = asyncio.create_task(_watch_disconnect(request))
        waiter = asyncio.create_task(self.run_with(options, fn, *args, **kwargs))
        try:
            await asyncio.wait((watcher, waiter), return_when=asyncio.FIRST_COMPLETED)
            if watcher.done():
                # If both completed, do not promise a response to a known
                # disconnected peer. Propagate misuse or receive failures.
                watcher.result()
                raise asyncio.CancelledError
            return waiter.result()
        finally:
            await _cancel_and_join(watcher, waiter)
