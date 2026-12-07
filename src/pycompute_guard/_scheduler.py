"""Loop-owned admission records; no backend futures are cancelled."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, Callable

from ._trace import _TraceKey
from .errors import QueueTimeoutError, ResponseTimeoutError


@dataclass(eq=False)
class Record:
    fn: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    result: asyncio.Future[tuple[Any, Exception | None]]
    queue_deadline: float | None
    response_deadline: float | None
    trace_key: _TraceKey | None = None

    def expiry(self, now: float, *, queued: bool) -> Exception | None:
        q, r = self.queue_deadline, self.response_deadline
        if queued and q is not None and q <= now and (r is None or q <= r):
            return QueueTimeoutError("Compute queue deadline expired")
        if r is not None and r <= now:
            return ResponseTimeoutError("Compute response deadline expired")
        return None

    def deliver(self, value: Any = None, error: Exception | None = None) -> None:
        if not self.result.done():
            self.result.set_result((value, error))
