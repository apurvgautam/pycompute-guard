"""Private, synchronous owner of an exclusively held SQLite ledger.

Construct and use on the one owner thread, inside the caller's validated
store lifetime. No listener, mailbox, process lifecycle, credential loading,
or transport is supplied here. The caller must discard the connection on
unavailability; an owner never retries a failed transaction or becomes ready
again. Startup reconciliation is mandatory even for a freshly bootstrapped
ledger. FENCE retains every grant; RECOVER relies on explicit external
operator containment evidence and never performs process control.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Callable, Mapping
from dataclasses import replace
from threading import current_thread
from time import time_ns
from typing import cast

from ._coordinator_config import CoordinatorConfig
from ._coordinator_dispatch import AuthenticatedRequest
from ._coordinator_files import Principal
from ._coordinator_policy import SchedulingPlan, acquire, schedule, validate_clock_ns
from ._coordinator_protocol import (
    ROUTES, ErrorCode, Listener, Operation, Request, Result, Role, WireError,
    build_request, check_request_scope,
)
from ._coordinator_schema import (
    MAX_SEQUENCE, CommitUncertainError, LaneRow, LedgerError, LedgerSnapshot,
    RecoveryRow, SlotRow, recovery_fingerprint, validate_ledger,
)
from ._coordinator_trace import CoordinatorTrace, TraceOutcome
from ._coordinator_views import (
    AgeContext, Readiness, lane_result, projects_result, registration_result,
    status_result,
)
from ._memory_pressure import PressureCapture
from ._pressure_policy import (
    PressureController, PressureEnvelopeLost, PressureEnvelopeVerified, PressureSample, PressureUnknown,
)

_LIVE = frozenset(("QUEUED", "GRANTED"))


def _utc_wall_ms() -> int:
    # Audit metadata, not a deadline or a source of entitlement.
    return time_ns() // 1_000_000


def _terminal(row: LaneRow, state: str, reason: str,
              *, origin: str | None = None) -> LaneRow:
    return replace(row, state=state, reason=reason, completion_origin=origin,
                   rank=None, deadline_ns=None, uncertain=0)


def _with_lane(snapshot: LedgerSnapshot, lane: LaneRow) -> LedgerSnapshot:
    return replace(snapshot, lanes=tuple(
        lane if (row.slot_id, row.lane) == (lane.slot_id, lane.lane) else row
        for row in snapshot.lanes
    ))


def _with_slot(snapshot: LedgerSnapshot, slot: SlotRow) -> LedgerSnapshot:
    return replace(snapshot, slots=tuple(
        slot if row.slot_id == slot.slot_id else row for row in snapshot.slots
    ))


class CoordinatorOwner:
    """Serialized ledger decisions, with no independent entitlement counter.

    The connection must be idle, configured and exclusively held by the
    caller; it is neither opened nor closed here. The headroom callback
    raises on failure (as CoordinatorStore.check_headroom does). Clock
    samples are checked within this owner epoch; no sample survives reopen.

    The constructor commits startup recovery before exposing READY. A
    subsequent failure leaves this instance UNAVAILABLE, including after a
    commit exception that may actually have committed. The caller must stop
    serving, discard the connection, then follow the full reopen procedure.
    """

    def __init__(self, connection: sqlite3.Connection, config: CoordinatorConfig, *,
                 check_headroom: Callable[[], None], clock_ns: Callable[[], int],
                 trace: CoordinatorTrace | None = None,
                 wall_clock_ms: Callable[[], int] = _utc_wall_ms) -> None:
        self._thread = current_thread()
        self._connection = connection
        self._config = config
        self._check_headroom = check_headroom
        self._clock_ns = clock_ns
        self._wall_clock_ms = wall_clock_ms
        self._last_ns: int | None = None
        pressure = config.pressure
        self._pressure = (PressureController(minimum=pressure.minimum_limit, hard_cap=config.global_limit)
                          if pressure is not None else None)
        self._last_pressure_capture: int | None = None
        self._readiness = Readiness.UNAVAILABLE
        self._busy = True
        self._trace = trace
        if trace is not None:
            trace._bind(weighted_policy=config.weighted_policy)
        self._grant_trace_limit = trace.grant_limit if trace is not None else None
        self._trace_entry_ns = trace.sample_ns() if trace is not None else None
        before = self._snapshot()
        self._transaction(before, lambda snapshot: self._stop_queues(snapshot, "RESTART", uncertain=True),
                          operation="STARTUP")
        self._readiness = Readiness.READY
        self._busy = False

    @property
    def readiness(self) -> Readiness:
        return self._readiness

    def _enter(self) -> None:
        # Thread object identity also prevents accepting a recycled thread ID.
        if (current_thread() is not self._thread or self._busy
                or self._readiness == Readiness.UNAVAILABLE):
            raise WireError(ErrorCode.UNAVAILABLE)
        self._busy = True
        if self._trace is not None:
            self._trace_entry_ns = self._trace.sample_ns()

    def _snapshot(self) -> LedgerSnapshot:
        try:
            if self._connection.in_transaction:
                raise LedgerError("Owner connection is not idle")
            return validate_ledger(self._connection, self._config)
        except BaseException as error:
            self._readiness = Readiness.UNAVAILABLE
            if isinstance(error, Exception):
                raise LedgerError("Owner ledger unavailable") from None
            raise

    def _sample(self) -> int:
        try:
            now = validate_clock_ns(self._clock_ns(), self._last_ns)
        except BaseException as error:
            self._readiness = Readiness.UNAVAILABLE
            if isinstance(error, Exception):
                raise LedgerError("Owner clock unavailable") from None
            raise
        self._last_ns = now
        return now

    def _update(self, sql: str, args: tuple[object, ...]) -> None:
        cursor = self._connection.execute(sql, args)
        try:
            if cursor.rowcount != 1:
                raise LedgerError("Owner update cardinality mismatch")
        finally:
            cursor.close()

    def _write_lane(self, row: LaneRow) -> None:
        self._update(
            """UPDATE lane SET generation=?,seq=?,state=?,wait_ms=?,reason=?,
                completion_origin=?,uncertain=?,rank=?,deadline_ns=?
                WHERE slot_id=? AND lane=?""",
            (row.generation, row.seq, row.state, row.wait_ms, row.reason,
             row.completion_origin, row.uncertain, row.rank, row.deadline_ns,
             row.slot_id, row.lane),
        )

    def _write_slot(self, row: SlotRow) -> None:
        self._update("UPDATE slot SET generation=?,boot_nonce=?,status=? WHERE slot_id=?",
                     (row.generation, row.boot_nonce, row.status, row.slot_id))

    def _write_recovery(self, row: RecoveryRow) -> None:
        self._update(
            """INSERT INTO latest_admin_recovery
                (slot_id,generation,fingerprint,operator_id,evidence_ref,audit_time_ms,outcome,settled_count)
                VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(slot_id) DO UPDATE SET generation=excluded.generation,
                    fingerprint=excluded.fingerprint,operator_id=excluded.operator_id,
                    evidence_ref=excluded.evidence_ref,audit_time_ms=excluded.audit_time_ms,
                    outcome=excluded.outcome,settled_count=excluded.settled_count""",
            (row.slot_id, row.generation, row.fingerprint, row.operator_id,
             row.evidence_ref, row.audit_time_ms, row.outcome, row.settled_count),
        )

    def _apply(self, before: LedgerSnapshot, plan: SchedulingPlan) -> LedgerSnapshot:
        # Plan updates include intermediate FIFO rank rebases; never collapse
        # them into a final unordered map. Check headroom before granting.
        if any(row.state == "GRANTED" for row in plan.lane_updates):
            self._check_headroom()
        for row in plan.lane_updates:
            self._write_lane(row)
        if plan.snapshot.domain.weighted_position != before.domain.weighted_position:
            self._update("UPDATE domain SET weighted_position=? WHERE singleton=1",
                         (plan.snapshot.domain.weighted_position,))
        elif plan.snapshot.domain.project_cursor != before.domain.project_cursor:
            self._update("UPDATE domain SET project_cursor=? WHERE singleton=1",
                         (plan.snapshot.domain.project_cursor,))
        return plan.snapshot

    def _admission_limit(self) -> int:
        if self._pressure is None:
            return self._config.global_limit
        return self._pressure.admission.effective_limit or 0

    def _schedule(self, snapshot: LedgerSnapshot) -> SchedulingPlan:
        return schedule(snapshot, now_ns=self._sample(), grant_trace_limit=self._grant_trace_limit,
                        admission_limit=self._admission_limit())

    def _observe_pressure(self, capture: PressureCapture | None) -> None:
        pressure = self._pressure
        if pressure is None or capture is None:
            return
        if self._last_pressure_capture is not None and capture.observed_ns <= self._last_pressure_capture:
            return
        now = self._sample()
        lost_ns = capture.observed_ns if capture.reading.status == "lost" else capture.last_loss_ns
        if lost_ns is not None:
            pressure.observe(PressureEnvelopeLost(lost_ns), now_ns=now)
        if capture.reading.usage is not None:
            pressure.observe(PressureEnvelopeVerified(capture.observed_ns), now_ns=now)
            pressure.observe(PressureSample(
                capture.scheduled_ns, capture.observed_ns, *capture.reading.usage, started_ns=capture.started_ns,
            ), now_ns=now)
        elif capture.reading.status == "unknown":
            pressure.observe(PressureUnknown(capture.scheduled_ns, capture.observed_ns), now_ns=now)
        self._last_pressure_capture = capture.observed_ns

    def _transaction(self, before: LedgerSnapshot,
                     change: Callable[[LedgerSnapshot], LedgerSnapshot | SchedulingPlan], *,
                     operation: Operation | str,
                     admitted: AuthenticatedRequest | None = None) -> LedgerSnapshot:
        """Prove committed input and proposed output under the writer lock.

        A change callback is exclusively internal and must have already passed
        the operation's preconditions. Any callback/SQLite/validation failure
        freezes the owner, even if rollback is positively established.
        """
        try:
            self._connection.execute("BEGIN IMMEDIATE").close()
            original = validate_ledger(self._connection, self._config)
            if original != before:
                raise LedgerError("Owner committed snapshot changed")
            result = change(original)
            proposed = self._apply(original, result) if isinstance(result, SchedulingPlan) else result
            if validate_ledger(self._connection, self._config) != proposed:
                raise LedgerError("Owner proposed snapshot mismatch")
        except BaseException as error:
            self._readiness = Readiness.UNAVAILABLE
            try:
                if self._connection.in_transaction:
                    self._connection.execute("ROLLBACK").close()
            except BaseException:
                if self._trace is not None:
                    self._trace._record(operation, admitted, self._trace_entry_ns,
                                        TraceOutcome.ROLLBACK_UNCERTAIN)
                raise LedgerError("Owner rollback unavailable; discard connection") from None
            if self._trace is not None:
                self._trace._record(operation, admitted, self._trace_entry_ns,
                                    TraceOutcome.PRECOMMIT_FAILED)
            if isinstance(error, Exception):
                raise LedgerError("Owner transaction unavailable") from None
            raise
        try:
            self._connection.execute("COMMIT").close()
            if self._connection.in_transaction:
                raise LedgerError("Owner transaction still open")
        except BaseException:
            self._readiness = Readiness.UNAVAILABLE
            # Do not rollback/retry/inspect a potentially committed command.
            # Only a new, fully validated store and owner can establish state.
            if self._trace is not None:
                self._trace._record(operation, admitted, self._trace_entry_ns,
                                    TraceOutcome.COMMIT_UNCERTAIN)
            raise CommitUncertainError("Owner commit outcome unknown; discard connection") from None
        if self._trace is not None:
            self._trace._record(operation, admitted, self._trace_entry_ns,
                                TraceOutcome.COMMITTED, before, proposed,
                                grants=result.grants if isinstance(result, SchedulingPlan) else ())
        return proposed

    def _stop_queues(self, snapshot: LedgerSnapshot, reason: str, *,
                     uncertain: bool = False) -> LedgerSnapshot:
        rows = []
        for row in snapshot.lanes:
            updated = row
            if row.state == "QUEUED":
                updated = _terminal(row, "CANCELLED", reason)
            elif uncertain and row.state == "GRANTED":
                updated = replace(row, uncertain=1)
            if updated != row:
                self._write_lane(updated)
            rows.append(updated)
        return replace(snapshot, lanes=tuple(rows))

    def _scope(self, snapshot: LedgerSnapshot, admitted: AuthenticatedRequest) -> tuple[AuthenticatedRequest, SlotRow | None]:
        # Defend against an accidentally constructed internal envelope, not
        # against untrusted code within this process. No credential secret is
        # available here: genuine authentication is the admission adapter's job.
        if (type(admitted) is not AuthenticatedRequest
                or type(admitted.principal) is not Principal
                or type(admitted.request) is not Request):
            raise WireError()
        request, principal = admitted.request, admitted.principal
        if (type(principal.principal_id) is not str
                or (principal.slot_id is not None and type(principal.slot_id) is not str)
                or (principal.project_id is not None and type(principal.project_id) is not str)):
            raise WireError(ErrorCode.DENIED)
        if (type(request.operation) is not Operation or type(admitted.listener) is not Listener
                or ROUTES[request.operation].listener != admitted.listener):
            raise WireError(ErrorCode.UNKNOWN_OPERATION)
        request = build_request(request.operation, request.fields)
        admitted = replace(admitted, request=request)
        if principal == Principal(self._config.admin.id):
            role = Role.ADMIN
            target = request.fields.get("slot_id")
            slot = next((s for s in snapshot.slots if s.slot_id == target), None)
            if target is not None and slot is None:
                raise WireError(ErrorCode.DENIED)
            check_request_scope(request, role=role, domain_id=snapshot.domain.domain_id)
            if request.operation == Operation.RECOVER:
                assert slot is not None  # exact target required by schema
                for item in cast(tuple[Mapping[str, int], ...], request.fields["charged"]):
                    if item["lane"] > slot.lanes:
                        raise WireError()
            return admitted, slot
        slot = next((s for s in snapshot.slots if s.slot_id == principal.slot_id), None)
        if slot is None or principal != Principal(slot.principal_id, slot.project_id, slot.slot_id):
            raise WireError(ErrorCode.DENIED)
        check_request_scope(request, role=Role.SLOT, domain_id=snapshot.domain.domain_id,
                            slot_id=slot.slot_id, lanes=slot.lanes)
        return admitted, slot

    def execute(self, admitted: AuthenticatedRequest) -> Result:
        """Run one ordered command; return only a verified committed result."""
        self._enter()
        try:
            return self._execute(admitted)
        except LedgerError:
            raise WireError(ErrorCode.UNAVAILABLE) from None
        finally:
            self._busy = False

    def _execute(self, admitted: AuthenticatedRequest) -> Result:
        before = self._snapshot()
        admitted, slot = self._scope(before, admitted)
        operation, q = admitted.request.operation, admitted.request.fields
        if operation == Operation.STATUS:
            # Diagnostic ages are optional, not entitlement. Reopen clears all
            # old deadlines; an existing grant has no persisted monotonic age.
            ages = AgeContext(self._sample()) if any(
                row.state == "QUEUED" and (slot is None or row.slot_id == slot.slot_id)
                for row in before.lanes) else None
            return status_result(before, admitted, readiness=self._readiness, ages=ages)
        if operation == Operation.PROJECTS:
            return projects_result(before, admitted)
        assert slot is not None
        if operation in (Operation.FENCE, Operation.RECOVER):
            if self._readiness != Readiness.READY:
                raise WireError(ErrorCode.UNAVAILABLE)
            if slot.status == "NEVER":
                raise WireError(ErrorCode.CONFLICT)
            if q["generation"] != slot.generation:
                raise WireError(ErrorCode.STALE)
            if operation == Operation.FENCE:
                return self._fence(before, admitted, slot)
            return self._recover(before, admitted, slot)
        if operation == Operation.REGISTRATION_STATUS:
            return registration_result(before, admitted)
        if operation == Operation.REGISTER:
            return self._register(before, admitted, slot)
        # All other commands have a current-incarnation binding; never
        # examine the lane or its sequence until this binding is verified.
        if q["generation"] != slot.generation:
            raise WireError(ErrorCode.STALE)
        if q["boot_nonce"] != slot.boot_nonce:
            raise WireError(ErrorCode.CONFLICT)
        if operation == Operation.CLOSE:
            if slot.status == "CLOSED":
                return registration_result(before, admitted)
            if slot.status not in ("ACTIVE", "FENCED") or any(
                row.slot_id == slot.slot_id and row.state in _LIVE for row in before.lanes
            ):
                raise WireError(ErrorCode.CONFLICT)
            updated = replace(slot, status="CLOSED")

            def close(snapshot: LedgerSnapshot) -> LedgerSnapshot:
                self._write_slot(updated)
                return _with_slot(snapshot, updated)

            return registration_result(self._transaction(
                before, close, operation=operation, admitted=admitted), admitted)

        row = next(r for r in before.lanes if r.slot_id == slot.slot_id and r.lane == q["lane"])
        seq = cast(int, q["seq"])
        if seq < row.seq:
            raise WireError(ErrorCode.STALE)
        if seq > row.seq + 1 or (seq > row.seq and row.state in _LIVE):
            raise WireError(ErrorCode.CONFLICT)
        if seq == row.seq:
            return self._current(before, admitted, row)
        # Exact next sequence with a preceding INITIAL/terminal row.
        if operation == Operation.READ:
            return lane_result(before, admitted, unseen_next=True)
        if operation == Operation.ACQUIRE:
            if slot.status != "ACTIVE":
                raise WireError(ErrorCode.CONFLICT)
            admission_limit = self._admission_limit()
            if self._readiness != Readiness.READY or admission_limit == 0:
                raise WireError(ErrorCode.UNAVAILABLE)

            def admit(snapshot: LedgerSnapshot) -> SchedulingPlan:
                admitted_ns = self._sample()
                return acquire(snapshot, slot_id=slot.slot_id, lane=row.lane,
                               seq=seq, wait_ms=cast(int, q["wait_ms"]), admitted_ns=admitted_ns,
                               now_ns=self._sample(), grant_trace_limit=self._grant_trace_limit,
                               admission_limit=admission_limit)

            return lane_result(self._transaction(
                before, admit, operation=operation, admitted=admitted), admitted)
        if operation == Operation.CANCEL and slot.status in ("ACTIVE", "FENCED"):
            return self._lane_transition(before, admitted, _terminal(
                replace(row, seq=seq, wait_ms=None), "CANCELLED", "SEALED_UNSEEN"))
        raise WireError(ErrorCode.CONFLICT)

    def _fence(self, before: LedgerSnapshot, admitted: AuthenticatedRequest,
               slot: SlotRow) -> Result:
        if slot.status == "FENCED":
            return registration_result(before, admitted)
        if slot.status != "ACTIVE":
            raise WireError(ErrorCode.CONFLICT)
        updated = replace(slot, status="FENCED")

        def fence(snapshot: LedgerSnapshot) -> SchedulingPlan:
            self._write_slot(updated)
            rows = []
            for row in snapshot.lanes:
                if row.slot_id == slot.slot_id:
                    if row.state == "QUEUED":
                        row = _terminal(row, "CANCELLED", "FENCED")
                        self._write_lane(row)
                    elif row.state == "GRANTED" and not row.uncertain:
                        row = replace(row, uncertain=1)
                        self._write_lane(row)
                rows.append(row)
            changed = replace(_with_slot(snapshot, updated), lanes=tuple(rows))
            return self._schedule(changed)

        return registration_result(self._transaction(
            before, fence, operation=admitted.request.operation, admitted=admitted), admitted)

    def _recover(self, before: LedgerSnapshot, admitted: AuthenticatedRequest,
                 slot: SlotRow) -> Result:
        q = admitted.request.fields
        charged = tuple((item["lane"], item["seq"]) for item in
                        cast(tuple[Mapping[str, int], ...], q["charged"]))
        evidence_ref = cast(str, q["evidence_ref"])
        operator_id = admitted.principal.principal_id
        fingerprint = recovery_fingerprint(before.domain.domain_id, slot.slot_id,
                                           slot.generation, charged, evidence_ref, operator_id)
        receipt = next((row for row in before.recoveries if row.slot_id == slot.slot_id), None)
        if slot.status == "CLOSED":
            if (receipt is not None and receipt.generation == slot.generation
                    and receipt.operator_id == operator_id and receipt.fingerprint == fingerprint):
                return registration_result(before, admitted)
            raise WireError(ErrorCode.CONFLICT)
        if slot.status != "FENCED":
            raise WireError(ErrorCode.CONFLICT)
        # Ledger validation already proves there are no queued lanes in this
        # fenced slot and that lanes are ordered by slot/lane. The transaction
        # revalidates this entire committed snapshot under the writer lock.
        actual = tuple((row.lane, row.seq) for row in before.lanes
                       if row.slot_id == slot.slot_id and row.state == "GRANTED")
        if charged != actual:
            raise WireError(ErrorCode.CONFLICT)
        updated = replace(slot, status="CLOSED")

        def recover(snapshot: LedgerSnapshot) -> SchedulingPlan:
            # The authenticated operator attests external containment of the
            # entire incarnation, including when the charged set is empty.
            # Neither the evidence reference nor the audit time is itself
            # proof of termination. This owner never discovers or stops work.
            audit_time_ms = self._wall_clock_ms()
            if type(audit_time_ms) is not int or not 0 <= audit_time_ms <= MAX_SEQUENCE:
                raise LedgerError("Invalid recovery audit time")
            marker = RecoveryRow(slot.slot_id, slot.generation, fingerprint, operator_id,
                                 evidence_ref, audit_time_ms, "CLOSED", len(charged))
            rows = []
            for row in snapshot.lanes:
                if row.slot_id == slot.slot_id and row.state == "GRANTED":
                    row = _terminal(row, "SETTLED", "GENERATION_TERMINATED", origin="ADMIN")
                    self._write_lane(row)
                rows.append(row)
            self._write_slot(updated)
            self._write_recovery(marker)
            markers = [row for row in snapshot.recoveries if row.slot_id != slot.slot_id]
            markers.append(marker)
            changed = replace(_with_slot(snapshot, updated), lanes=tuple(rows),
                              recoveries=tuple(sorted(markers, key=lambda row: row.slot_id)))
            return self._schedule(changed)

        return registration_result(self._transaction(
            before, recover, operation=admitted.request.operation, admitted=admitted), admitted)

    def _register(self, before: LedgerSnapshot, admitted: AuthenticatedRequest,
                  slot: SlotRow) -> Result:
        q = admitted.request.fields
        expected, nonce = cast(int, q["expected_generation"]), cast(str, q["boot_nonce"])
        if slot.generation > 0 and expected == slot.generation - 1 and nonce == slot.boot_nonce:
            return registration_result(before, admitted)
        if expected < slot.generation - 1:
            raise WireError(ErrorCode.STALE)
        if (expected != slot.generation or slot.status not in ("NEVER", "CLOSED")
                or nonce == slot.boot_nonce or slot.generation == MAX_SEQUENCE
                or any(row.slot_id == slot.slot_id and row.state in _LIVE for row in before.lanes)):
            raise WireError(ErrorCode.CONFLICT)
        if self._readiness != Readiness.READY:
            raise WireError(ErrorCode.UNAVAILABLE)
        updated = replace(slot, generation=slot.generation + 1, boot_nonce=nonce, status="ACTIVE")

        def register(snapshot: LedgerSnapshot) -> LedgerSnapshot:
            self._write_slot(updated)
            rows = []
            for row in snapshot.lanes:
                if row.slot_id == slot.slot_id:
                    row = LaneRow(row.slot_id, row.lane, row.project_id, updated.generation,
                                  0, "INITIAL", None, None, None, 0, None, None)
                    self._write_lane(row)
                rows.append(row)
            return replace(_with_slot(snapshot, updated), lanes=tuple(rows))

        return registration_result(self._transaction(
            before, register, operation=admitted.request.operation, admitted=admitted), admitted)

    def _current(self, before: LedgerSnapshot, admitted: AuthenticatedRequest, row: LaneRow) -> Result:
        operation, q = admitted.request.operation, admitted.request.fields
        if operation == Operation.ACQUIRE:
            if row.reason != "SEALED_UNSEEN" and row.wait_ms != q["wait_ms"]:
                raise WireError(ErrorCode.CONFLICT)
        elif operation == Operation.CANCEL:
            if row.state == "QUEUED":
                return self._lane_transition(before, admitted, _terminal(row, "CANCELLED", "CLIENT_CANCELLED"))
        elif operation == Operation.COMPLETE:
            reason = cast(str, q["reason"])
            if row.state == "GRANTED":
                return self._lane_transition(before, admitted, _terminal(row, "SETTLED", reason, origin="CLIENT"))
            if row.state != "SETTLED" or row.completion_origin != "CLIENT" or row.reason != reason:
                raise WireError(ErrorCode.CONFLICT)
        return lane_result(before, admitted)

    def _lane_transition(self, before: LedgerSnapshot, admitted: AuthenticatedRequest,
                         row: LaneRow) -> Result:
        def transition(snapshot: LedgerSnapshot) -> LedgerSnapshot | SchedulingPlan:
            self._write_lane(row)
            changed = _with_lane(snapshot, row)
            if self._readiness == Readiness.READY:
                return self._schedule(changed)
            return changed

        return lane_result(self._transaction(
            before, transition, operation=admitted.request.operation, admitted=admitted), admitted)

    def tick(self, pressure_capture: PressureCapture | None = None) -> None:
        """An explicitly ordered timer event, never a transport-side poll."""
        self._enter()
        try:
            if self._readiness != Readiness.READY:
                return
            self._observe_pressure(pressure_capture)
            before = self._snapshot()
            self._transaction(before, self._schedule, operation="TICK")
        except LedgerError:
            raise WireError(ErrorCode.UNAVAILABLE) from None
        finally:
            self._busy = False

    def shutdown(self) -> None:
        """Seal admissions/promotions, cancel queues and retain charged grants."""
        self._enter()
        try:
            if self._readiness == Readiness.DRAINING:
                return
            self._readiness = Readiness.DRAINING
            before = self._snapshot()
            self._transaction(before, lambda snapshot: self._stop_queues(snapshot, "SHUTDOWN"),
                              operation="SHUTDOWN")
        except LedgerError:
            raise WireError(ErrorCode.UNAVAILABLE) from None
        finally:
            self._busy = False
