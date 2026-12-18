"""Loop-owned admission records; no backend futures are cancelled."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import TYPE_CHECKING, Any, Callable

from ._trace import _TraceKey
from .errors import QueueTimeoutError, ResponseTimeoutError


if TYPE_CHECKING:
    from ._guard_telemetry import _AdmissionTiming


class _ClaimPhase(Enum):
    UNCLAIMED = auto()
    PRECLAIM = auto()
    AUTHORIZED = auto()
    DISPATCHING = auto()  # command published; take/withdraw is under the handoff lock
    SUBMITTED = auto()
    UNCERTAIN = auto()
    RETIRED = auto()
    RELEASED = auto()


class _RetirementProof(Enum):
    NOT_SUBMITTED = auto()
    RETIRED = auto()
    GENERATION_TERMINATED = auto()


def _discarded_callable() -> None:
    raise AssertionError("Retired payload cannot be submitted")


@dataclass(eq=False)
class Record:
    fn: Callable[..., Any]
    args: tuple[Any, ...]
    kwargs: dict[str, Any]
    result: asyncio.Future[tuple[Any, Exception | None]]
    queue_deadline: float | None
    response_deadline: float | None
    trace_key: _TraceKey | None = None

    # Caller lifetime, queue deadline and the occupied claim are independent.
    # The zero queue policy is a no-wait requirement, not an elapsed deadline
    # once an immediate claim has been obtained.
    queue_nowait: bool = False
    queue_armed: bool = True
    phase: _ClaimPhase = _ClaimPhase.UNCLAIMED
    retirement: _RetirementProof | None = None
    result_detached: bool = False
    estimated_bytes: int | None = None
    _metrics_timing: _AdmissionTiming | None = field(init=False, default=None, repr=False)

    @property
    def armed_queue_deadline(self) -> float | None:
        if self.queue_armed and not (self.queue_nowait and self.phase is not _ClaimPhase.UNCLAIMED):
            return self.queue_deadline
        return None

    def expiry(self, now: float, *, immediate: bool = False) -> Exception | None:
        q, r = self.armed_queue_deadline, self.response_deadline
        if immediate and self.queue_nowait:
            q = None
        if q is not None and q <= now and (r is None or q <= r):
            return QueueTimeoutError("Compute queue deadline expired")
        if r is not None and r <= now:
            return ResponseTimeoutError("Compute response deadline expired")
        return None

    def deliver(self, value: Any = None, error: Exception | None = None) -> None:
        if not self.result.done():
            self.result.set_result((value, error))

    def drop_payload(self) -> None:
        self.fn = _discarded_callable
        self.args = ()
        self.kwargs = {}

    def detach_result(self) -> None:
        assert self.result.done()
        # The original future belongs to the caller; this retains only the
        # terminal flag, never its user value or exception traceback.
        self.result = self.result.get_loop().create_future()
        self.result.set_result((None, None))
        self.result_detached = True
