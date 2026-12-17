"""Private shared owner lane session.

Transport supplies bounded events, never mutates a guard or a lane history.
One attempt, one retry/deadline timer and one claim per lane. All methods
except the injected attempt coroutine run synchronously on the guard loop.
Recovery reuses the same registration driver and verifies every lane before
reopening. No workload or sequence is replayed as part of recovery.
"""
from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, cast

from ._coordinator_protocol import ErrorCode, Operation, ProtocolError, Request, Result
from ._scheduler import Record, _ClaimPhase, _RetirementProof
from ._shared_admission import AdmissionMode, claim_wait_ms
from ._shared_lane import _LaneAttempt, _LaneHistory, _LaneObservation
from ._shared_reconciliation import _GateState, _ReconciliationGate
from ._shared_registration import RegistrationLifecycle
from ._shared_registration_driver import _RegistrationDriver, StatusOutcome
from ._shared_trace import _SharedLaneKey
from ._shared_rpc import _SharedRpc
from .errors import OverloadedError, QueueTimeoutError

if TYPE_CHECKING:
    from .guard import ComputeGuard

_Reply = Result | ErrorCode
_RPC_SECONDS = 2.0
_POLL_MIN_SECONDS = 0.1
_POLL_MAX_SECONDS = 0.25
_RETRY_SECONDS = 0.1
_MAX_RETRY_SECONDS = 1.0


class _FakeRpc(Protocol):
    async def run(self, request: Request, emit: Callable[[_Reply], None]) -> bool:
        """Emit at most one logical reply; return True only after physical join.

        Missing reply is uncertainty. A false result, exception or cancelled
        coroutine is not evidence of physical join. No work may remain after
        a positive return. Transport itself must enforce its resource bounds.
        """
        ...


class _GuardRpc(_FakeRpc, Protocol):
    """Registration and every lane use this same pinned owner adapter."""

    def set_lanes(self, lanes: int) -> None:
        ...


@dataclass(eq=False)
class _Lane:
    history: _LaneHistory
    number: int
    record: Record | None = None
    attempt: _LaneAttempt | None = None
    task: asyncio.Task[bool] | None = None
    timer: asyncio.TimerHandle | None = None
    timer_token: object | None = None
    deadline: float = 0.0
    replied: bool = False
    poisoned: bool = False
    poll_due: float | None = None
    retry: float = _RETRY_SECONDS
    uncertain_reply: bool = False
    epoch: object | None = None
    marker: object | None = None
    compatible_reply: bool = False
    uncertainty_observed: bool = False
    overdue: bool = False
    trace_key: _SharedLaneKey | None = None
    trace_rpc: int | None = None


class _SharedSession:
    def __init__(self, guard: ComputeGuard, registration: RegistrationLifecycle,
                 receipt: Result, rpc: _FakeRpc,
                 driver: _RegistrationDriver | None = None) -> None:
        identity = registration.identity
        if (not registration.registration_active or identity is None
                or receipt.operation != Operation.REGISTER
                or receipt.fields["status"] != "ACTIVE"
                or any(receipt.fields[k] != getattr(identity, k) for k in (
                    "domain_id", "project_id", "slot_id", "generation", "boot_nonce", "lanes"
                ))):
            raise ProtocolError()
        assert guard._loop is not None
        self.guard = guard
        self.loop = guard._loop
        self.rpc = rpc
        self.slot_id = identity.slot_id
        self.generation = identity.generation
        self.lanes = [_Lane(_LaneHistory(receipt, i), i) for i in range(1, identity.lanes + 1)]
        self._driver = driver
        self._limit = min(guard._slots, identity.lanes)
        self.claims: dict[Record, _Lane] = {}
        self._gate = _ReconciliationGate(identity.lanes)
        self._gate.open_after_startup(verified=True)
        self.changed = asyncio.Event()

    @property
    def gate(self) -> bool:
        return self._gate.is_open

    @property
    def capacity(self) -> int:
        return len(self.lanes)

    @property
    def settled(self) -> bool:
        """Irreversible admission stop plus terminal, physically joined lanes."""
        return self._gate.state is _GateState.STOPPED and not self.claims and all(
            lane.record is None and lane.attempt is None and lane.task is None
            and lane.timer is None and not lane.poisoned and not lane.history.failed
            and lane.history.sequence is None
            for lane in self.lanes
        )

    @property
    def free(self) -> bool:
        return self.gate and any(lane.history.available and lane.record is None
                                 for lane in self.lanes)

    def claim(self, record: Record, mode: AdmissionMode, now: float) -> None:
        lane = next(lane for lane in self.lanes
                    if lane.record is None and lane.history.available)
        wait_ms = claim_wait_ms(record, mode, now=now)
        seq = lane.history.allocate(wait_ms)
        if self.guard._shared_trace is not None:
            lane.trace_key = _SharedLaneKey(lane.number, seq, wait_ms)
        lane.record = record
        self.claims[record] = lane
        self.guard._reserve(record, time=now, immediate=mode is not AdmissionMode.WAIT)
        self.guard._event("shared_preclaim", record, mode.name, time=now)
        self.guard._shared_event("claim", record,
                                 "ordinary" if mode is AdmissionMode.WAIT else (
                                     "explicit_nowait" if record.queue_nowait else "forced_nowait"),
                                 time=now)
        if lane.history.exhausted:
            # Never wrap or allow continued acquisitions in an exhausted
            # generation. Seal even the just allocated sequence.
            self.stop()
        self.drive()

    def stop(self, *, abandoned_at: float | None = None) -> None:
        """Irreversible stop; registration remains available for proven CLOSE."""
        if self._gate.state is not _GateState.STOPPED:
            was_open = self.gate
            if was_open and abandoned_at is None and self.guard._telemetry is not None:
                abandoned_at = self.loop.time()
            self._gate.stop()
            if self.guard._telemetry is not None:
                self.guard._metric("state")
            if self._driver is not None:
                self._driver.begin_close()
            for lane in self.lanes:
                if lane.record is None and lane.attempt is None:
                    self._cancel_timer(lane)
            if was_open:
                self.guard._shared_event("admission_stopped")
                self.guard._stop_admission(graceful=True, abandoned_at=abandoned_at)
        self.changed.set()

    def _uncertainty(self, lane: _Lane | None = None) -> None:
        # The deadline callback, reply, and join can all report the same
        # attempt's uncertainty. Rotate exactly once for that attempt.
        if lane is not None:
            if lane.uncertainty_observed:
                return
            lane.uncertainty_observed = True
        if self._driver is None:
            self.stop()
            return
        was_open = self.gate
        abandoned_at = self.loop.time() if was_open and self.guard._telemetry is not None else None
        epoch = self._gate.observe_uncertainty()
        if epoch is None:
            return
        if self.guard._telemetry is not None:
            self.guard._metric("state")
        if was_open:
            self.guard._shared_event("admission_stopped")
            self.guard._stop_admission(graceful=True, abandoned_at=abandoned_at)
        self._driver.request_reconciliation(epoch, self._status)
        self.changed.set()

    def _status(self, epoch: object, outcome: StatusOutcome) -> None:
        if self._gate.state is not _GateState.RECOVERING:
            return
        if outcome is StatusOutcome.PERMANENT:
            assert self._driver is not None
            if not self._driver.registration.failed:
                for lane in self.lanes:
                    lane.history.note_registration_status("FENCED")
            self.stop()
        elif outcome is StatusOutcome.TRANSIENT:
            self._uncertainty()
        else:
            self._gate.confirm_registration(epoch, compatible=True, cleanup_joined=True)
        self.guard._advance()

    def retire(self, record: Record, proof: _RetirementProof) -> None:
        lane = self.claims[record]
        lane.history.record_retirement(proof)
        self._gate.invalidate_lane(lane.number)
        record.drop_payload()
        self.changed.set()

    def drive(self) -> None:
        """Schedule from bounded lane state, never an RPC work queue.

        A reservation includes unconfirmed physical cleanup, even if the
        task ended or the logical result was applied. Settlement has priority
        over all recovery scans (which include idle lanes beyond local S).
        """
        available = self._limit - sum(lane.attempt is not None for lane in self.lanes)
        assert available >= 0
        for lane in self.lanes:
            if available == 0:
                break
            if lane.record is None or lane.poisoned or lane.attempt is not None:
                continue
            proof = lane.history.proof
            if proof is None:
                continue
            if lane.timer is not None:
                if lane.poll_due is None:
                    continue
                # Never bypass uncertainty backoff or an unjoined RPC.
                self._cancel_timer(lane)
                lane.poll_due = None
            row = lane.history.observed
            op = Operation.COMPLETE if row is not None and row.state == "GRANTED" else Operation.CANCEL
            self._issue(lane, op)
            available -= 1

        pending = self._gate.pending_lanes
        for lane in self.lanes:
            if available == 0:
                break
            if lane.poisoned or lane.attempt is not None or lane.timer is not None:
                continue
            record = lane.record
            if self.gate:
                if record is None or record.phase is not _ClaimPhase.PRECLAIM or lane.history.proof is not None:
                    continue
                op = Operation.ACQUIRE if lane.history.observed is None else Operation.READ
            elif lane.number in pending and lane.history.proof is None:
                # READ alone cannot resolve an unresolved disarmed claim.
                # A still-owned, handed-off grant or retained idle high-water
                # can be verified without changing the ledger.
                op = Operation.READ
            else:
                continue
            self._issue(lane, op)
            available -= 1

        if self._gate.state is _GateState.RECOVERING:
            assert self._driver is not None
            if self._gate.try_reopen(self._gate.epoch, pool_usable=(
                self.guard._state == "ready" and self.guard._resources is not None
                and self.guard._resources.budget is not None
                and self._driver.registration.registration_active
                and all(not lane.poisoned and not lane.history.failed and not lane.history.exhausted
                        and lane.history.proof is None and lane.attempt is None and lane.timer is None
                        for lane in self.lanes)
            )):
                if self.guard._telemetry is not None:
                    self.guard._metric("state")
                self.guard._shared_event("admission_reopened")
                self.changed.set()

    def _cancel_timer(self, lane: _Lane) -> None:
        if lane.timer is not None:
            lane.timer.cancel()
        lane.timer = None
        lane.timer_token = None

    def _schedule(self, lane: _Lane, due: float, callback: Callable[[], None]) -> None:
        assert lane.timer is None and lane.timer_token is None
        token = object()
        lane.timer_token = token

        def fire() -> None:
            if lane.timer_token is not token:
                return
            lane.timer = None
            lane.timer_token = None
            # asyncio may dispatch a call_at one clock tick early. Never
            # consume the selected delay early or accumulate missed polls.
            if self.loop.time() < due:
                self._schedule(lane, due, callback)
            else:
                callback()

        lane.timer = self.loop.call_at(due, fire)

    def _issue(self, lane: _Lane, op: Operation) -> None:
        attempt = lane.history.issue(op)
        lane.attempt = attempt
        lane.replied = False
        lane.poll_due = None
        lane.uncertain_reply = False
        lane.compatible_reply = False
        lane.uncertainty_observed = False
        lane.overdue = False
        lane.epoch = self._gate.epoch
        lane.marker = self._gate.lane_marker(lane.number)
        issued_at = self.loop.time()
        lane.deadline = issued_at + _RPC_SECONDS
        self._schedule(lane, lane.deadline, lambda: self._expired(lane, attempt))
        trace = self.guard._shared_trace
        traced_real = trace is not None and isinstance(self.rpc, _SharedRpc)
        lane.trace_rpc = trace._new_rpc() if trace is not None else None
        if trace is not None and lane.record is None:
            lane.trace_key = _SharedLaneKey(
                lane.number, cast(int, attempt.request.fields["seq"]), lane.history.prior.wait_ms,
            )
        self.guard._shared_event("rpc_issue", lane.record, time=issued_at,
                                 lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=op.name)
        # The task is not a caller child and it never accesses the record.
        def emit(reply: _Reply) -> None:
            if trace is not None and not traced_real:
                # Fake typed emission is NOT a validated transport receipt.
                # Sample at callback entry, append only on the owner loop.
                self.loop.call_soon_threadsafe(self._reply, lane, attempt, reply, self.loop.time())
            else:
                self.loop.call_soon_threadsafe(self._reply, lane, attempt, reply)

        if traced_real:
            assert isinstance(self.rpc, _SharedRpc)

            def tap(event: str, reason: str | None, observed_at: float) -> None:
                if lane.attempt is attempt:
                    self.guard._shared_event(event, lane.record, reason, time=observed_at,
                                             lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=op.name)

            lane.task = self.loop.create_task(self.rpc.run_traced(attempt.request, emit, tap))
        else:
            lane.task = self.loop.create_task(self.rpc.run(attempt.request, emit))
        lane.task.add_done_callback(lambda task: self._joined(lane, attempt, task))
        self.guard._event("shared_rpc_send", lane.record, op.name)

    def _expired(self, lane: _Lane, attempt: _LaneAttempt) -> None:
        if lane.attempt is not attempt:
            return
        lane.overdue = True
        self.guard._shared_event("rpc_deadline", lane.record,
                                 "cleanup_overdue" if lane.replied else "logical_expiry",
                                 lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=attempt.request.operation.name)
        if not lane.replied:
            self._apply(lane, attempt, ErrorCode.UNAVAILABLE, source="owner_deadline")
        # Even after a reply, overdue physical cleanup closes the gate.
        self._uncertainty(lane)
        self.guard._advance()

    def _reply(self, lane: _Lane, attempt: _LaneAttempt, reply: _Reply,
               emitted_at: float | None = None) -> None:
        if lane.attempt is not attempt or lane.poisoned:
            return
        if emitted_at is not None:
            self.guard._shared_event("rpc_logical_emit", lane.record,
                                     "fake_typed_result" if isinstance(reply, Result) else "fake_typed_error",
                                     observed_at=emitted_at, lane=lane.trace_key, rpc_attempt=lane.trace_rpc,
                                     operation=attempt.request.operation.name)
        if lane.replied:
            return
        if self.loop.time() >= lane.deadline:
            self._apply(lane, attempt, ErrorCode.UNAVAILABLE, source="owner_deadline")
        else:
            self._apply(lane, attempt, reply, source="logical_reply")

    def _apply(self, lane: _Lane, attempt: _LaneAttempt, reply: _Reply, *, source: str) -> None:
        record = lane.record
        lane.replied = True
        now = self.loop.time()
        # Apply the earlier applicable caller deadline before interpreting
        # any terminal reply or grant. This can permanently disarm the claim.
        if record is not None and not record.result.done() and (error := record.expiry(now)) is not None:
            self.guard._deliver(record, error=error, time=now)
            self.guard._withdraw(record, time=now)
        # First observation of a restart/shutdown disposition invalidates
        # the scan. An already known, still-charged uncertain GRANTED can
        # subsequently attest running work, never authorize a new handoff.
        # Always validate identity/history before using the disposition.
        old = lane.history.observed if record is not None else lane.history.prior
        restart = isinstance(reply, Result) and (
            (reply.fields.get("uncertain") is True and (old is None or not old.uncertain))
            or (reply.fields.get("reason") in ("RESTART", "SHUTDOWN")
                and (old is None or old.reason != reply.fields["reason"]))
        )
        eligible = (not restart and self.gate and self.guard._state == "ready"
                    and record is not None and record.phase is _ClaimPhase.PRECLAIM and not record.result.done())
        try:
            observation = lane.history.apply(attempt, reply, eligible=eligible)
        except ProtocolError:
            self.guard._shared_event("rpc_apply", record, "protocol_error", observed_at=now,
                                     lane=lane.trace_key, rpc_attempt=lane.trace_rpc,
                                     operation=attempt.request.operation.name)
            lane.poisoned = True
            self.stop()
        else:
            self.guard._event("shared_rpc_apply", record, observation.name, time=now)
            if self.guard._shared_trace is not None:
                applied_state = reply.fields.get("state") if isinstance(reply, Result) else None
                self.guard._shared_event("rpc_apply", record, observation.name, observed_at=now,
                                         lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=attempt.request.operation.name,
                                         row_state=applied_state if isinstance(applied_state, str) else None)
                if source != "logical_reply":
                    self.guard._shared_event("rpc_uncertainty", record, source,
                                             lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=attempt.request.operation.name)
            lane.uncertain_reply = observation is _LaneObservation.UNAVAILABLE
            lane.compatible_reply = not lane.uncertain_reply and observation is not _LaneObservation.DISCARDED
            if lane.compatible_reply:
                row = lane.history.observed
                if row is not None and row.state == "QUEUED" and lane.history.proof is None:
                    lane.poll_due = now + random.uniform(_POLL_MIN_SECONDS, _POLL_MAX_SECONDS)
            status = lane.history.registration_status
            if observation is _LaneObservation.TERMINAL_ACK:
                row = lane.history.observed
                assert row is not None
                self.guard._shared_event("terminal_ack", record, row.reason,
                                         lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=attempt.request.operation.name,
                                         row_state=row.state)
            if status != "ACTIVE":
                for item in self.lanes:
                    item.history.note_registration_status(status)
                self.stop()
            if observation is _LaneObservation.UNAVAILABLE or restart:
                self._uncertainty(lane)
            if observation is _LaneObservation.AUTHORIZED:
                assert record is not None
                self.guard._remove_waiting(record, "grant_applied", publish=False)
                authorized = self.guard._authorize_dispatch(record, time=now)
                assert authorized
                if authorized:
                    if self.guard._telemetry is not None:
                        self.guard._metric("grant", record, time=now)
                    self.guard._shared_event("grant_applied", record, observed_at=now, lane=lane.trace_key, rpc_attempt=lane.trace_rpc,
                                             operation=attempt.request.operation.name, row_state="GRANTED")
            elif observation is _LaneObservation.TERMINAL_ACK:
                assert record is not None
                row = lane.history.observed
                assert row is not None
                if record.retirement is None:
                    if row.state == "REJECTED":
                        error = OverloadedError("Compute capacity unavailable")
                    elif row.state == "EXPIRED":
                        error = QueueTimeoutError("Compute queue deadline expired")
                    else:
                        error = self.guard._unavailable()
                    self.guard._deliver(record, error=error, time=now)
                    self.guard._retired(record, _RetirementProof.NOT_SUBMITTED, "remote_terminal", time=now)
        self.guard._advance()

    def _joined(self, lane: _Lane, attempt: _LaneAttempt, task: asyncio.Task[bool]) -> None:
        if lane.attempt is not attempt or lane.task is not task:
            return
        self._cancel_timer(lane)
        lane.task = None
        try:
            joined = task.result() is True
        except BaseException:
            joined = False
        self.guard._shared_event("rpc_join", lane.record, "joined" if joined else "unconfirmed",
                                 lane=lane.trace_key, rpc_attempt=lane.trace_rpc, operation=attempt.request.operation.name)
        if self.loop.time() >= lane.deadline:
            # The join callback can win the race with the deadline timer.
            # A logical reply is not evidence of timely physical cleanup.
            self._expired(lane, attempt)
        if not lane.replied:
            self._apply(lane, attempt, ErrorCode.UNAVAILABLE, source="missing_logical_reply")
        if not joined:
            lane.poisoned = True
            self.stop()
        if joined and lane.poisoned:
            # The history is unusable, but positive physical cleanup still
            # frees the aggregate attempt reservation for other lanes.
            lane.attempt = None
        if joined and not lane.poisoned:
            lane.attempt = None
            if lane.compatible_reply and not lane.overdue:
                # Timely authoritative progress AND positive cleanup reset
                # transient backoff, even if admission remains stopped.
                lane.retry = _RETRY_SECONDS
            if lane.history.finish_attempt(attempt):
                record = lane.record
                assert record is not None and record.retirement is not None
                del self.claims[record]
                lane.record = None
                self.guard._release_active(record, "ledger_ack")
                self.guard._shared_event("claim_release", record, "ledger_ack", lane=lane.trace_key,
                                         rpc_attempt=lane.trace_rpc, operation=attempt.request.operation.name)
                lane.trace_key = None
                lane.trace_rpc = None
                lane.poll_due = None
            elif lane.compatible_reply and not lane.uncertainty_observed and attempt.request.operation is Operation.READ:
                # A scan only attests the exact state history it inspected.
                # Retirement during a READ invalidates its marker before the
                # old result can attest newly retired work.
                row = lane.history.observed
                self._gate.confirm_lane(
                    lane.epoch, lane.number, lane.marker,
                    compatible=lane.history.registration_status == "ACTIVE",
                    cleanup_joined=True,
                    resolved=lane.record is None or (
                        lane.record.phase in (_ClaimPhase.DISPATCHING, _ClaimPhase.SUBMITTED)
                        and lane.history.proof is None and row is not None and row.state == "GRANTED"
                    ),
                )
            if lane.uncertain_reply or (lane.overdue and self._gate.state is _GateState.RECOVERING):
                # Transport uncertainty is not ledger progress. Back off
                # from positive cleanup; retry only this retained identity.
                lane.poll_due = None
                delay = min(_MAX_RETRY_SECONDS, lane.retry * random.uniform(1.0, 1.25))
                lane.retry = min(_MAX_RETRY_SECONDS, lane.retry * 2)
                if lane.record is not None or self._gate.state is _GateState.RECOVERING:
                    self._schedule(lane, self.loop.time() + delay, lambda: self._retry(lane))
            elif lane.poll_due is not None and lane.history.proof is None and self.gate:
                # Independent queued READ cadence, measured from the valid
                # result. A slow cleanup can consume the delay, but there is
                # still exactly one next poll and no attempt before join.
                self._schedule(lane, lane.poll_due, lambda: self._retry(lane))
            else:
                lane.poll_due = None
        lane.epoch = None
        lane.marker = None
        if lane.record is None:
            lane.trace_key = None
            lane.trace_rpc = None
        self.changed.set()
        self.guard._advance()

    def _retry(self, lane: _Lane) -> None:
        lane.poll_due = None
        self.guard._advance()
        self.changed.set()

    async def drain(self) -> None:
        """Keep owned reconciliation alive during backend teardown.

        Reconcile evidence-backed claims and wait for every owned attempt
        coroutine to finish. Unconfirmed physical cleanup poisons its claim;
        unproven backend retirement retains its charged grant. Neither can
        authorize successful shutdown. The guard checks settled before CLOSE.
        """
        self.drive()
        while any(lane.task is not None or lane.timer is not None for lane in self.lanes):
            # Every actionable settlement is either issued or waiting on
            # a reservation/timer owned by this bounded session. If only
            # poisoned reservations remain, settlement is unprovable; return
            # so the guard can report failed close rather than fake progress.
            self.changed.clear()
            await self.changed.wait()
        for lane in self.lanes:
            self._cancel_timer(lane)
