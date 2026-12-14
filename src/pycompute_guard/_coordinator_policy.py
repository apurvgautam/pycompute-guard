"""Pure scheduling decisions for an owner-validated immutable ledger.

No clock, connection, or request authority is acquired here. The serialized
READY owner must validate identity and operation preconditions *before* calling
these functions, supply its checked decision time, apply the ordered plan in
one write transaction, and validate and commit before reporting success. No
scheduling pass is appropriate for observational retries, shutdown or startup.
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass, replace

from ._coordinator_schema import (
    MAX_RANK,
    MAX_SEQUENCE,
    MIN_CLOCK,
    LaneRow,
    LedgerError,
    LedgerSnapshot,
)
from ._coordinator_trace import GrantTrace

LaneKey = tuple[str, int]
_NS_PER_MS = 1_000_000


@dataclass(frozen=True)
class SchedulingPlan:
    """Final proposed ledger and ordered lane replacements, not a commit.

    Apply replacements in the given order (including each intermediate rank
    rebase) to preserve the partial per-project UNIQUE rank index. Persist the
    final scheduling position in the same transaction. The supplied snapshot's
    project, slot and administrative recovery rows are unchanged.
    A missing grants tuple means the trace could not capture the whole plan.
    """

    snapshot: LedgerSnapshot
    lane_updates: tuple[LaneRow, ...]
    grants: tuple[GrantTrace, ...] | None = ()


def validate_clock_ns(value: object, previous_ns: int | None = None) -> int:
    """Check an exact signed owner-clock sample, including nondecrease.

    The owner must retain its last valid sample within the service incarnation
    and pass it here for every new sample; no process-global clock state exists.
    """
    if type(value) is not int or not MIN_CLOCK <= value <= MAX_RANK:
        raise LedgerError("Invalid scheduling clock sample")
    if previous_ns is not None and (
        type(previous_ns) is not int
        or not MIN_CLOCK <= previous_ns <= MAX_RANK
        or value < previous_ns
    ):
        raise LedgerError("Invalid scheduling clock progression")
    return value


def _deadline_ns(admitted_ns: int, wait_ms: int) -> int:
    deadline = admitted_ns + wait_ms * _NS_PER_MS
    if not MIN_CLOCK <= deadline <= MAX_RANK:
        raise LedgerError("Queue deadline overflow")
    return deadline


def _key(row: LaneRow) -> LaneKey:
    return row.slot_id, row.lane


def _rank(row: LaneRow) -> int:
    if row.rank is None:
        raise LedgerError("Missing queue rank")
    return row.rank


def _transition(row: LaneRow, state: str, reason: str | None = None) -> LaneRow:
    return replace(row, state=state, reason=reason, completion_origin=None,
                   uncertain=0, rank=None, deadline_ns=None)


class _Pass:
    """Working indexes derived solely from this transaction's input rows."""

    def __init__(
        self, snapshot: LedgerSnapshot, now_ns: int, grant_trace_limit: int | None,
        admission_limit: int | None,
    ) -> None:
        hard_cap = snapshot.domain.global_limit
        self.admission_limit = hard_cap if admission_limit is None else admission_limit
        if type(self.admission_limit) is not int or not 0 <= self.admission_limit <= hard_cap:
            raise LedgerError("Invalid effective admission limit")
        self.original = snapshot
        self.now_ns = now_ns
        self.rows = {_key(row): row for row in snapshot.lanes}
        self.updates: list[LaneRow] = []
        self.projects = {row.project_id: row for row in snapshot.projects}
        project_ids = tuple(sorted(self.projects))
        if snapshot.weighted_cycle is None:
            self.ring = project_ids
            project_cursor = snapshot.domain.project_cursor
            if project_cursor is None:
                raise LedgerError("Missing project cursor")
            self.cursor = self.ring.index(project_cursor)
        else:
            self.ring = snapshot.weighted_cycle
            position = snapshot.domain.weighted_position
            if position is None:
                raise LedgerError("Missing weighted position")
            self.cursor = position
        self.grant_trace_limit = grant_trace_limit
        self.grant_trace: list[GrantTrace] | None = [] if grant_trace_limit is not None else None
        self.slots = {row.slot_id: row for row in snapshot.slots}
        self.grants: Counter[str] = Counter()
        self.slot_queued: Counter[str] = Counter()
        outstanding: dict[str, list[LaneRow]] = {p: [] for p in project_ids}
        for row in snapshot.lanes:
            if row.state == "GRANTED":
                self.grants[row.project_id] += 1
            elif row.state == "QUEUED":
                if row.deadline_ns is None:
                    raise LedgerError("Missing queue deadline")
                if now_ns >= row.deadline_ns:
                    self._record(_transition(row, "EXPIRED", "QUEUE_DEADLINE"))
                else:
                    outstanding[row.project_id].append(row)
                    self.slot_queued[row.slot_id] += 1
        self.queues = {p: deque(sorted(rows, key=_rank)) for p, rows in outstanding.items()}
        self.total_grants = sum(self.grants.values())
        self.total_queued = sum(len(q) for q in self.queues.values())

    def _record(self, row: LaneRow) -> None:
        self.rows[_key(row)] = row
        self.updates.append(row)

    def _capacity(self, project_id: str) -> bool:
        return (self.total_grants < self.admission_limit
                and self.grants[project_id] < self.projects[project_id].cap)

    def _grant(self, row: LaneRow, token_index: int) -> None:
        if self.grant_trace_limit is not None and self.grant_trace is not None:
            if len(self.grant_trace) >= self.grant_trace_limit:
                self.grant_trace = None
            else:
                try:
                    eligible_projects = tuple(
                        project for project, queue in self.queues.items()
                        if queue and self._capacity(project)
                    )
                    self.grant_trace.append(GrantTrace(
                        row.project_id, row.slot_id, row.generation, row.lane, row.seq,
                        self.now_ns, row.deadline_ns, token_index, eligible_projects,
                    ))
                except Exception:
                    # Represent lost instrumentation as a whole-event drop.
                    self.grant_trace = None
        self._record(_transition(row, "GRANTED"))
        self.total_grants += 1
        self.grants[row.project_id] += 1
        self.cursor = (token_index + 1) % len(self.ring)

    def promote(self) -> None:
        while self.total_grants < self.admission_limit:
            for offset in range(len(self.ring)):
                index = (self.cursor + offset) % len(self.ring)
                project_id = self.ring[index]
                queue = self.queues[project_id]
                if queue and self._capacity(project_id):
                    row = queue[0]
                    self._grant(row, index)
                    queue.popleft()
                    self.total_queued -= 1
                    self.slot_queued[row.slot_id] -= 1
                    break
            else:
                # No eligible demand; cursor moves only on grant.
                return

    def admit(self, candidate: LaneRow, now_ns: int, deadline: int | None) -> None:
        project_id = candidate.project_id
        queue = self.queues[project_id]
        if deadline is not None and now_ns >= deadline:
            self._record(_transition(candidate, "EXPIRED", "QUEUE_DEADLINE"))
        elif self._capacity(project_id):
            try:
                index = self.ring.index(project_id, self.cursor)
            except ValueError:
                index = self.ring.index(project_id)
            self._grant(candidate, index)
        elif deadline is None:
            self._record(_transition(candidate, "REJECTED", "CAPACITY"))
        elif (self.total_queued >= self.original.domain.global_queue_limit
              or len(queue) >= self.projects[project_id].queue_limit
              or self.slot_queued[candidate.slot_id] >= self.slots[candidate.slot_id].queue_limit):
            self._record(_transition(candidate, "REJECTED", "QUEUE_FULL"))
        else:
            last_rank = _rank(queue[-1]) if queue else 0
            if last_rank == MAX_RANK:
                # All remaining old ranks are distinct positive integers, so
                # each old rank >= its new dense rank. Ascending replacements
                # cannot collide with a later, still unchanged rank.
                for rank, row in enumerate(queue, start=1):
                    if _rank(row) != rank:
                        self._record(replace(row, rank=rank))
                last_rank = len(queue)
            self._record(replace(candidate, state="QUEUED", rank=last_rank + 1,
                                 deadline_ns=deadline))

    def plan(self) -> SchedulingPlan:
        domain = self.original.domain
        if self.original.weighted_cycle is None:
            domain = replace(domain, project_cursor=self.ring[self.cursor])
        else:
            domain = replace(domain, weighted_position=self.cursor)
        snapshot = replace(
            self.original,
            domain=domain,
            lanes=tuple(self.rows[_key(row)] for row in self.original.lanes),
        )
        grants: tuple[GrantTrace, ...] | None = () if self.grant_trace_limit is None else None
        if self.grant_trace is not None:
            try:
                grants = tuple(self.grant_trace)
            except Exception:
                # Trace materialization must not invalidate a scheduling plan.
                pass
        return SchedulingPlan(snapshot, tuple(self.updates), grants)


def schedule(
    snapshot: LedgerSnapshot, *, now_ns: int, grant_trace_limit: int | None = None,
    admission_limit: int | None = None,
) -> SchedulingPlan:
    """Expire due queues and promote eligible FIFO heads in persisted rotation.

    Use a single owner-validated evaluation time for expiry and selection.
    For a valid CANCEL/COMPLETE/FENCE/RECOVER, supply the snapshot after its
    own transition (but still in the same uncommitted owner transaction).
    """
    now = validate_clock_ns(now_ns)
    policy = _Pass(snapshot, now, grant_trace_limit, admission_limit)
    policy.promote()
    return policy.plan()


def acquire(
    snapshot: LedgerSnapshot, *, slot_id: str, lane: int, seq: int,
    wait_ms: int, admitted_ns: int, now_ns: int, grant_trace_limit: int | None = None,
    admission_limit: int | None = None,
) -> SchedulingPlan:
    """Plan a new ACTIVE acquisition, servicing all older eligible queues first.

    This is not a wire operation and does not handle lookup authorization,
    idempotency, or registration transitions. The owner has already validated
    the identity and exact next sequence of a non-live lane in this snapshot.
    A positive wait's deadline is checked even if this will be a direct grant.
    Invalid clocks/overflow raise LedgerError without returning any plan.
    """
    admitted = validate_clock_ns(admitted_ns)
    now = validate_clock_ns(now_ns, admitted)
    if type(wait_ms) is not int or not 0 <= wait_ms <= 30_000:
        raise LedgerError("Invalid acquisition wait")
    deadline = _deadline_ns(admitted, wait_ms) if wait_ms else None
    if (type(lane) is not int or not 1 <= lane <= 64
            or type(seq) is not int or not 1 <= seq <= MAX_SEQUENCE):
        raise LedgerError("Invalid acquisition lane or sequence")
    previous = next((row for row in snapshot.lanes if _key(row) == (slot_id, lane)), None)
    if (previous is None or previous.state in ("QUEUED", "GRANTED")
            or seq != previous.seq + 1
            or not any(s.slot_id == slot_id and s.status == "ACTIVE" for s in snapshot.slots)):
        raise LedgerError("New acquisition precondition not met")
    candidate = replace(_transition(previous, "INITIAL"), seq=seq, wait_ms=wait_ms)
    policy = _Pass(snapshot, now, grant_trace_limit, admission_limit)
    policy.promote()
    policy.admit(candidate, now, deadline)
    return policy.plan()
