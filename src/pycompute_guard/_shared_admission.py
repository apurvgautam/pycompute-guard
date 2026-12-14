"""Pure shared-mode admission policy for the existing synchronous loop owner.

No queue, claim, clock, future or protocol ownership lives here. The owner
validates callables/options and readiness, purges and promotes older waiting
entries, and applies the decision against its current counts without awaiting.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from enum import Enum, auto

from ._scheduler import Record, _ClaimPhase
from .config import deadline
from .errors import ConfigurationError, OverloadedError, QueueTimeoutError

_MAX_WAIT_MS = 30_000


class AdmissionMode(Enum):
    WAIT = auto()    # Charge one W entry; claim oldest eligible work in FIFO order.
    NOWAIT = auto()  # Claim a free pair now; do not charge W or seek remote waiting.


@dataclass(frozen=True)
class AdmissionDeadlines:
    queue_deadline: float | None
    response_deadline: float | None
    queue_nowait: bool


def _check_clock(now: float) -> None:
    if not math.isfinite(now):
        raise ConfigurationError("Invalid monotonic clock sample")


def admission_deadlines(
    now: float, queue_timeout: float | None, response_timeout: float | None,
) -> AdmissionDeadlines:
    """Use the owner's sample, and existing deadline representation validation.

    Like standalone, validate representations before readiness/capacity checks;
    use a fresh accepted-admission sample to build the final deadlines if the
    owner promotes older entries in between. Never reconstruct accepted
    deadlines on promotion, RPC retry or grant observation. Explicit zero is
    distinct from capacity-forced no-wait even though both send wait_ms=0.
    """
    _check_clock(now)
    return AdmissionDeadlines(
        deadline(now, queue_timeout), deadline(now, response_timeout),
        queue_timeout == 0,
    )


def admission_mode(
    *, waiting: int, queue_capacity: int, active: int, slots: int, lanes: int,
    older_unclaimed: bool, queue_nowait: bool, memory_available: bool = True,
) -> AdmissionMode:
    """Choose how to charge an arrival, after purge/promotion and gate checks.

    The owner supplies W (including ordinary preclaims, not just FIFO length),
    Q, A (all occupied claims, not just submitted work), S, L, and whether any
    older eligible unclaimed waiter remains. Existing claimed waiters do not
    compete for another pair. Immediate claims also require sufficient bytes.
    Capacity rejection precedes zero response expiry.
    """
    assert 0 <= waiting <= queue_capacity
    assert 0 <= active <= min(slots, lanes)
    assert not older_unclaimed or waiting > 0
    immediate = active < min(slots, lanes) and not older_unclaimed and memory_available
    full = waiting == queue_capacity

    if full:
        if immediate:
            return AdmissionMode.NOWAIT
        raise OverloadedError("Compute capacity unavailable")
    if queue_nowait:
        if immediate:
            return AdmissionMode.NOWAIT
        raise QueueTimeoutError("Compute queue deadline expired")
    return AdmissionMode.WAIT


def check_admission(record: Record, mode: AdmissionMode, *, now: float) -> None:
    """Check initial eligibility after capacity decisions, without mutation.

    Record.queue_nowait reflects only the resolved explicit zero timeout.
    Record.expiry owns queue/response precedence (including exact ties).
    """
    _check_clock(now)
    assert not record.queue_nowait or mode is AdmissionMode.NOWAIT
    error = record.expiry(now, immediate=mode is AdmissionMode.NOWAIT)
    if error is not None:
        raise error


def claim_wait_ms(record: Record, mode: AdmissionMode, *, now: float) -> int:
    """Select the wire wait at first claim only, using applicable local time.

    The owner stores the resulting integer in immutable acquire metadata for
    all attempts at that sequence. No identity should be allocated using an
    already expired record. This does not arm/disarm or extend either deadline.
    """
    assert record.phase in (_ClaimPhase.UNCLAIMED, _ClaimPhase.PRECLAIM)
    assert record.queue_armed
    check_admission(record, mode, now=now)
    if mode is AdmissionMode.NOWAIT:
        return 0

    # Expiry above ensures all applicable remaining times are strictly positive.
    # Bound seconds before multiplication to handle extremely large finite
    # absolute deadlines without overflowing the millisecond conversion.
    remaining = _MAX_WAIT_MS / 1000.0
    for end in (record.armed_queue_deadline, record.response_deadline):
        if end is not None:
            remaining = min(remaining, end - now)
    # Compute the ceil in represented seconds. Multiplication by 1000 can
    # round a fractional millisecond down to an integer (or an exact
    # represented millisecond up). Compare in the original units to avoid
    # either rounding artefact at that boundary.
    ms = math.floor(remaining * 1000.0)
    return ms + int(ms / 1000.0 < remaining)
