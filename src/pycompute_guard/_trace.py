"""Private, bounded owner-loop evidence for synthetic benchmark requests.

This is not a public telemetry API. Only the owner loop writes or drains
the buffer; lane/backend observations travel to the owner via callbacks.
"""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass
from typing import NamedTuple

_TRACE_SCHEMA_VERSION = 1

# The harness sets and resets this around a synthetic request. Strictly
# bounded integers only; do not coerce, stringify or retain other objects.
_trace_request_id: ContextVar[int | None] = ContextVar("_trace_request_id", default=None)


class _TraceKey(NamedTuple):
    attempt: int
    request_id: int | None


@dataclass(frozen=True, slots=True)
class _TraceEvent:
    sequence: int
    time: float
    attempt: int | None
    request_id: int | None
    event: str
    reason: str | None
    state: str
    waiting: int
    active: int
    pending: int
    queue_deadline: float | None
    response_deadline: float | None
    lane_taken_at: float | None
    backend_at: float | None


class _GuardTrace:
    def __init__(self, capacity: int) -> None:
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Trace capacity must be a positive integer")
        self._capacity = capacity
        self._events: list[_TraceEvent] = []
        self._sequence = 0
        self._attempt = 0
        self._dropped = 0

    def _new_attempt(self) -> _TraceKey:
        self._attempt += 1
        request = _trace_request_id.get()
        if type(request) is not int or not 0 <= request < 2**63:
            request = None
        return _TraceKey(self._attempt, request)

    def _append(self, time: float, key: _TraceKey | None, event: str, reason: str | None,
                state: str, waiting: int, active: int, pending: int,
                queue_deadline: float | None, response_deadline: float | None,
                lane_taken_at: float | None, backend_at: float | None) -> None:
        self._sequence += 1
        if len(self._events) >= self._capacity:
            self._dropped += 1
            return
        self._events.append(_TraceEvent(
            self._sequence, time, key.attempt if key else None, key.request_id if key else None,
            event, reason, state, waiting, active, pending, queue_deadline, response_deadline,
            lane_taken_at, backend_at,
        ))

    @property
    def dropped(self) -> int:
        return self._dropped

    def drain(self) -> list[_TraceEvent]:
        """Detach the collected batch in O(1) on the owner loop."""
        batch = self._events
        self._events = []
        return batch
