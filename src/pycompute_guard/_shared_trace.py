"""Private, opt-in shared client owner evidence; independent of standalone trace.

Append/drain on the guard owner loop only. All times belong to that loop's
monotonic clock; never compare against coordinator process timestamps.
`time` is the owner observation (or same-transaction admission/claim sample);
`observed_at` is an earlier same-clock sample where one is available: a decision
clock for application/delivery, or typed fake emission before owner receipt.
Use `time` for real transport tap events and actual owner application.
HTTP send is entry to the accounted library send, not on-wire transmission. A
validated receipt is completed response parsing/identity checking, not proof
of timely physical join or owner application.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from ._trace import _TraceKey, _trace_request_id

_SHARED_CLIENT_TRACE_SCHEMA_VERSION = 1
_MAX_ID = 2**63 - 1

# Real RPC observations carry only fixed categories, no request or reply data.
_RpcTraceTap = Callable[[str, str | None, float], None]


@dataclass(frozen=True, slots=True)
class _SharedLaneKey:
    lane: int
    seq: int
    wait_ms: int | None


@dataclass(frozen=True, slots=True)
class _SharedClientEvent:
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
    slot_id: str | None
    generation: int | None
    lane: int | None
    seq: int | None
    wait_ms: int | None
    rpc_attempt: int | None
    operation: str | None
    queue_deadline: float | None
    response_deadline: float | None
    observed_at: float | None
    lane_taken_at: float | None
    backend_at: float | None
    row_state: str | None


class _SharedClientTrace:
    """One bounded batch with monotone epoch-local identifiers.

    Full buffers drop observations, never block the owner. An exhausted
    identifier cannot wrap or alias: further observations are dropped.
    Collectors must invalidate evidence on any nonzero drop count.
    """

    def __init__(self, capacity: int) -> None:
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Trace capacity must be a positive integer")
        self._capacity = capacity
        self._events: list[_SharedClientEvent] = []
        self._sequence = 0
        self._attempt = 0
        self._rpc_attempt = 0
        self._dropped = 0

    def _drop(self) -> None:
        self._dropped = min(_MAX_ID, self._dropped + 1)

    def _new_attempt(self) -> _TraceKey | None:
        if self._attempt == _MAX_ID:
            self._drop()
            return None
        self._attempt += 1
        request = _trace_request_id.get()
        if type(request) is not int or not 0 <= request <= _MAX_ID:
            request = None
        return _TraceKey(self._attempt, request)

    def _new_rpc(self) -> int | None:
        if self._rpc_attempt == _MAX_ID:
            self._drop()
            return None
        self._rpc_attempt += 1
        return self._rpc_attempt

    def _append(self, time: float, key: _TraceKey | None, event: str, reason: str | None,
                state: str, waiting: int, active: int, pending: int,
                slot_id: str | None, generation: int | None, lane: _SharedLaneKey | None,
                rpc_attempt: int | None, operation: str | None,
                queue_deadline: float | None, response_deadline: float | None,
                observed_at: float | None, lane_taken_at: float | None, backend_at: float | None,
                row_state: str | None) -> None:
        if self._sequence == _MAX_ID:
            self._drop()
            return
        self._sequence += 1
        if (len(self._events) >= self._capacity
                or key is not None and not 0 < key.attempt <= _MAX_ID):
            self._drop()
            return
        self._events.append(_SharedClientEvent(
            self._sequence, time, key.attempt if key else None, key.request_id if key else None,
            event, reason, state, waiting, active, pending, slot_id, generation,
            lane.lane if lane else None, lane.seq if lane else None, lane.wait_ms if lane else None,
            rpc_attempt, operation, queue_deadline, response_deadline, observed_at,
            lane_taken_at, backend_at, row_state,
        ))

    @property
    def dropped(self) -> int:
        return self._dropped

    def drain(self) -> list[_SharedClientEvent]:
        batch = self._events
        self._events = []
        return batch
