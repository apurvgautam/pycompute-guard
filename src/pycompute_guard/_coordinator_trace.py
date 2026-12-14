"""Private opt-in coordinator trace, not a ledger, log or wire protocol.

Each retained event describes one attempted owner write transaction (even
a no-op timer commit, but no read or idempotent replay). Sequence is
local to this trace's single owner epoch, not a durable commit identifier.
Lane deltas describe committed *net* changes in canonical slot/lane order
(including changes to lanes other than the command target); this is not the
order of individual writes/grants inside a transaction.
Weighted transactions also carry the individual grants in scheduler order.
Pre-grant eligibility describes queued FIFO heads at that decision, so an
immediate acquisition can be a grant with no eligible queued projects.

Clock samples use the same coordinator monotonic clock domain when used by
the service. Receipt is entry to the framed-request admission adapter for a
request subsequently authenticated, scoped and rate-admitted, not packet or
socket arrival. Owner entry is the ordered owner call boundary. Commit time
is sampled after COMMIT returns and the owner confirms the transaction is
closed, not the exact storage/fsync instant. No cross-host subtraction is
valid without separately established clock correspondence/error. Missing or
nonordered samples cannot establish elapsed times.

Only the owner writes trace history, after a transaction attempt is
resolved or abandoned (an uncertain transaction might remain open). Inspect
on the owner or after its caller has positively joined the service. No I/O,
callbacks to consumers, retained requests/snapshots, or durable trace state.
"""
from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from threading import Thread, current_thread
from time import monotonic_ns
from typing import TYPE_CHECKING, cast

from ._coordinator_protocol import Operation
from ._coordinator_schema import MAX_RANK, MIN_CLOCK, LaneRow, LedgerSnapshot

if TYPE_CHECKING:
    from ._coordinator_dispatch import AuthenticatedRequest


class TraceOutcome(StrEnum):
    COMMITTED = "COMMITTED"
    PRECOMMIT_FAILED = "PRECOMMIT_FAILED"
    ROLLBACK_UNCERTAIN = "ROLLBACK_UNCERTAIN"
    COMMIT_UNCERTAIN = "COMMIT_UNCERTAIN"


@dataclass(frozen=True, slots=True)
class LaneTraceState:
    generation: int
    seq: int
    state: str
    uncertain: bool
    rank: int | None


def _lane_state(row: LaneRow) -> LaneTraceState:
    return LaneTraceState(row.generation, row.seq, row.state, bool(row.uncertain), row.rank)


@dataclass(frozen=True, slots=True)
class LaneTraceChange:
    slot_id: str
    project_id: str
    lane: int
    before: LaneTraceState
    after: LaneTraceState


@dataclass(frozen=True, slots=True)
class GrantTrace:
    project_id: str
    slot_id: str
    generation: int
    lane: int
    seq: int
    decision_ns: int
    queued_deadline_ns: int | None
    token_index: int
    eligible_projects: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class TransactionTrace:
    sequence: int
    operation: str
    slot_id: str | None
    generation: int | None
    expected_generation: int | None
    lane: int | None
    seq: int | None
    framed_receipt_ns: int | None
    owner_entry_ns: int | None
    commit_confirmed_ns: int | None
    outcome: TraceOutcome
    changes: tuple[LaneTraceChange, ...]


@dataclass(frozen=True, slots=True)
class WeightedTransactionTrace(TransactionTrace):
    grants: tuple[GrantTrace, ...]


class CoordinatorTrace:
    """One epoch's bounded whole-event ring, owned by one coordinator.

    Capacity counts one unit per event, changed lane and weighted grant.
    Each unit contains only fixed fields and bounded enrolled identifiers.
    The ring drops oldest whole events or an event too large to fit; no
    partial delta may be mistaken for a complete commit. Sequence gaps and
    dropped count include failed trace records.
    The caller must choose capacity for its measurement window; absent or
    dropped trace is unavailable evidence, not proof of absent transactions.

    Listener threads only sample the optional clock, never write history.
    A supplied test clock must be safe across these threads.
    """

    def __init__(self, capacity: int, *, clock_ns: Callable[[], int] = monotonic_ns) -> None:
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Invalid coordinator trace capacity")
        self._capacity = capacity
        self._clock_ns = clock_ns
        self._events: deque[TransactionTrace] = deque()
        self._units = 0
        self._sequence = 0
        self._dropped = 0
        self._owner: Thread | None = None
        self._weighted_policy = False

    def _bind(self, *, weighted_policy: bool = False) -> None:
        if self._owner is not None:
            raise ValueError("Coordinator trace already bound to an owner")
        self._owner = current_thread()
        self._weighted_policy = weighted_policy

    @property
    def grant_limit(self) -> int | None:
        return self._capacity - 1 if self._weighted_policy else None

    @property
    def dropped(self) -> int:
        return self._dropped

    def snapshot(self) -> tuple[TransactionTrace, ...]:
        """Inspect on the owner or after the service has joined; no live reader."""
        return tuple(self._events)

    def sample_ns(self) -> int | None:
        try:
            value = self._clock_ns()
            return value if type(value) is int and MIN_CLOCK <= value <= MAX_RANK else None
        except BaseException:
            # Diagnostic sampling must never alter admission, ledger decisions
            # or the already-established outcome of an owner transaction.
            return None

    def _record(
        self, operation: Operation | str, admitted: AuthenticatedRequest | None,
        owner_entry_ns: int | None, outcome: TraceOutcome,
        before: LedgerSnapshot | None = None, after: LedgerSnapshot | None = None,
        *, grants: tuple[GrantTrace, ...] | None = (),
    ) -> None:
        try:
            assert self._owner is current_thread()
            self._sequence += 1
            if grants is None or len(grants) >= self._capacity:
                self._dropped += 1
                return
            base_units = 1 + len(grants)
            confirmed_ns = self.sample_ns() if outcome == TraceOutcome.COMMITTED else None
            changes: list[LaneTraceChange] = []
            if before is not None and after is not None:
                for old, new in zip(before.lanes, after.lanes, strict=True):
                    if old == new:
                        continue
                    if base_units + len(changes) + 1 > self._capacity:
                        self._dropped += 1
                        return
                    changes.append(LaneTraceChange(new.slot_id, new.project_id, new.lane,
                                                  _lane_state(old), _lane_state(new)))
            slot_id: str | None = None
            generation = expected_generation = lane = seq = receipt_ns = None
            if admitted is not None:
                # Only after owner scope validation. Copy a strict allowlist;
                # never retain the request/principal, nonce or arbitrary fields.
                fields = admitted.request.fields
                slot_id = admitted.principal.slot_id or cast(str | None, fields.get("slot_id"))
                generation = cast(int | None, fields.get("generation"))
                expected_generation = cast(int | None, fields.get("expected_generation"))
                lane = cast(int | None, fields.get("lane"))
                seq = cast(int | None, fields.get("seq"))
                receipt_ns = admitted.framed_receipt_ns
                if type(receipt_ns) is not int or not MIN_CLOCK <= receipt_ns <= MAX_RANK:
                    receipt_ns = None
            event_fields = (
                self._sequence, str(operation), slot_id, generation, expected_generation,
                lane, seq, receipt_ns, owner_entry_ns, confirmed_ns, outcome, tuple(changes),
            )
            event = (WeightedTransactionTrace(*event_fields, grants) if self._weighted_policy
                     else TransactionTrace(*event_fields))
            units = base_units + len(changes)
            while self._units + units > self._capacity:
                removed = self._events.popleft()
                self._units -= 1 + len(removed.changes)
                if isinstance(removed, WeightedTransactionTrace):
                    self._units -= len(removed.grants)
                self._dropped += 1
            self._events.append(event)
            self._units += units
        except BaseException:
            # Loss of instrumentation is not loss of the committed reply,
            # nor proof of a rollback or successful commit on error.
            self._dropped += 1
