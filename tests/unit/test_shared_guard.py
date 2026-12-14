"""Private fake-RPC/guard integration; no production transport or registration close."""
from __future__ import annotations

import asyncio
import threading
from dataclasses import dataclass, field
from typing import Callable

import pytest

from pycompute_guard import (
    ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError,
    ResponseTimeoutError, RunOptions, UnavailableError,
)
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, Request, Result, build_result
from pycompute_guard._scheduler import _ClaimPhase, _RetirementProof
from pycompute_guard._shared_registration import RegistrationLifecycle
from pycompute_guard._shared_trace import _SharedClientTrace
from pycompute_guard.errors import ShutdownError
from test_engine import Fake, identity, until

DOMAIN = "a" * 32
NONCE = "b" * 32


def registration(lanes: int) -> tuple[RegistrationLifecycle, Result]:
    state = RegistrationLifecycle(
        domain_id=DOMAIN, project_id="project", slot_id="slot", boot_nonce=NONCE,
    )
    fields = dict(domain_id=DOMAIN, project_id="project", slot_id="slot", lanes=lanes)
    request = state.next_request()
    assert request is not None
    state.apply(request, build_result(request.operation, fields | dict(
        status="NEVER", generation=0, boot_nonce=None)))
    state.joined(request, cleanup_joined=True)
    request = state.next_request()
    assert request is not None
    receipt = build_result(request.operation, fields | dict(
        status="ACTIVE", generation=1, boot_nonce=NONCE))
    state.apply(request, receipt)
    state.joined(request, cleanup_joined=True)
    return state, receipt


@dataclass
class Attempt:
    request: Request
    emit: Callable[[Result | ErrorCode], None]
    join: asyncio.Future[bool]
    wait_ms: int

    def reply(self, state: str, *, reason: str | None = None,
              status: str = "ACTIVE", joined: bool | None = True) -> None:
        req = self.request
        fields = {k: req.fields[k] for k in ("domain_id", "generation", "boot_nonce", "lane", "seq")}
        self.emit(build_result(req.operation, fields | dict(
            slot_id="slot", registration_status=status, state=state,
            wait_ms=None if reason == "SEALED_UNSEEN" else self.wait_ms,
            reason=reason, uncertain=status == "FENCED" and state == "GRANTED",
            origin="CLIENT" if state == "SETTLED" else None,
        )))
        if joined is not None:
            self.join.set_result(joined)


@dataclass
class RPC:
    attempts: list[Attempt] = field(default_factory=list)
    wait: dict[tuple[int, int], int] = field(default_factory=dict)

    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        key = (int(request.fields["lane"]), int(request.fields["seq"]))
        if request.operation == Operation.ACQUIRE:
            self.wait[key] = int(request.fields["wait_ms"])
        joined = asyncio.get_running_loop().create_future()
        self.attempts.append(Attempt(request, emit, joined, self.wait.get(key, 0)))
        return await joined


async def setup(slots: int, queue: int, lanes: int = 2) -> tuple[ComputeGuard, Fake, RPC]:
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    executor = Fake(slots, queue)
    guard._executor = executor
    await guard.start()
    state, receipt = registration(lanes)
    rpc = RPC()
    guard._attach_shared_for_test(state, receipt, rpc)
    return guard, executor, rpc


async def attempt(rpc: RPC, n: int, operation: Operation) -> Attempt:
    await until(lambda: len(rpc.attempts) > n)
    item = rpc.attempts[n]
    assert item.request.operation == operation
    return item


async def close(guard: ComputeGuard) -> None:
    # Registration CLOSE is deliberately unresolved in this slice.
    with pytest.raises(ShutdownError):
        await guard.close()
    assert guard.state == "failed"


@pytest.mark.asyncio
async def test_claim_wait_overlap_full_q_forces_nowait_and_terminal_join() -> None:
    guard, backend, rpc = await setup(2, 1)
    a = asyncio.create_task(guard.run(identity, 1))
    ra = await attempt(rpc, 0, Operation.ACQUIRE)
    assert ra.wait_ms == 30000
    assert len(guard._active) == len(guard._waiting) == 1
    b = asyncio.create_task(guard.run(identity, 2))
    rb = await attempt(rpc, 1, Operation.ACQUIRE)
    assert rb.wait_ms == 0
    assert len(guard._active) == 2 and len(guard._waiting) == 1
    with pytest.raises(OverloadedError):
        await guard.run(identity, 3)
    rb.reply("REJECTED", reason="CAPACITY", joined=None)
    with pytest.raises(OverloadedError):
        await b
    assert len(guard._active) == 2
    rb.join.set_result(True)
    await until(lambda: len(guard._active) == 1)
    ra.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    assert not guard._waiting
    backend.finish(0)
    assert await a == 1
    settle = await attempt(rpc, 2, Operation.COMPLETE)
    assert settle.request.fields["reason"] == "RETIRED"
    settle.reply("SETTLED", reason="RETIRED", joined=None)
    await until(lambda: guard._shared.lanes[0].replied)
    assert len(guard._active) == 1
    settle.join.set_result(True)
    await until(lambda: not guard._active)
    await close(guard)


@pytest.mark.asyncio
async def test_fifo_no_reuse_until_terminal_ack_and_physical_join() -> None:
    guard, backend, rpc = await setup(2, 2, lanes=1)
    a = asyncio.create_task(guard.run(identity, 1))
    ra = await attempt(rpc, 0, Operation.ACQUIRE)
    b = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._waiting) == 2)
    with pytest.raises(OverloadedError):
        await guard.run_with(RunOptions(queue_timeout=0), identity, 3)
    ra.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    with pytest.raises(QueueTimeoutError):
        await guard.run_with(RunOptions(queue_timeout=0), identity, 3)
    c = asyncio.create_task(guard.run(identity, 3))
    await until(lambda: len(guard._waiting) == 2)
    backend.finish(0)
    assert await a == 1
    complete = await attempt(rpc, 1, Operation.COMPLETE)
    complete.reply("SETTLED", reason="RETIRED", joined=None)
    await until(lambda: guard._shared.lanes[0].replied)
    assert len(rpc.attempts) == 2
    assert len(guard._active) == 1
    complete.join.set_result(True)
    rb = await attempt(rpc, 2, Operation.ACQUIRE)
    assert rb.request.fields["seq"] == 2
    ra.reply("GRANTED", joined=None)  # stale old callback cannot affect sequence 2
    rb.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 2)
    assert backend.submissions[1][0] == (2,)
    backend.finish(1)
    assert await b == 2
    (await attempt(rpc, 3, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    rc = await attempt(rpc, 4, Operation.ACQUIRE)
    assert rc.request.fields["seq"] == 3
    rc.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 3)
    backend.finish(2)
    assert await c == 3
    (await attempt(rpc, 5, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("queue", [0, 1])
@pytest.mark.parametrize("explicit_zero", [False, True])
async def test_exact_owner_apply_deadline_and_no_wait_exception(queue: int, explicit_zero: bool) -> None:
    guard, backend, rpc = await setup(1, queue, 1)
    job = asyncio.create_task(guard.run_with(RunOptions(queue_timeout=0 if explicit_zero else 10),
                                             identity, 1))
    req = await attempt(rpc, 0, Operation.ACQUIRE)
    record = next(iter(guard._active))
    assert req.wait_ms == (0 if queue == 0 or explicit_zero else 10000)
    if explicit_zero:
        assert record.armed_queue_deadline is None
        req.reply("GRANTED")
        await until(lambda: len(backend.submissions) == 1)
        backend.finish(0)
        assert await job == 1
        reason = "RETIRED"
    else:
        # Direct owner application at the *exact* local deadline, without
        # relying on wall-clock sleep or timer ordering.
        lane = guard._shared.lanes[0]
        tag = lane.attempt
        assert tag is not None
        original = guard._loop.time
        guard._loop.time = lambda: record.queue_deadline
        lane.deadline = record.queue_deadline + 10  # independent RPC remains valid
        try:
            fields = {k: req.request.fields[k] for k in ("domain_id", "generation", "boot_nonce", "lane", "seq")}
            guard._shared._reply(lane, tag, build_result(req.request.operation, fields | dict(
                slot_id="slot", registration_status="ACTIVE", state="GRANTED",
                wait_ms=req.wait_ms, reason=None, uncertain=False, origin=None,
            )))
        finally:
            guard._loop.time = original
        req.join.set_result(True)
        with pytest.raises(QueueTimeoutError):
            await job
        assert not backend.submissions
        assert record.retirement is _RetirementProof.NOT_SUBMITTED
        reason = "NOT_SUBMITTED"
    complete = await attempt(rpc, 1, Operation.COMPLETE)
    assert complete.request.fields["reason"] == reason
    complete.reply("SETTLED", reason=reason)
    await until(lambda: not guard._active)
    await close(guard)


@pytest.mark.asyncio
async def test_cancel_preclaim_late_grant_no_submit_until_settled() -> None:
    guard, backend, rpc = await setup(1, 1, 1)
    job = asyncio.create_task(guard.run(identity, 1))
    req = await attempt(rpc, 0, Operation.ACQUIRE)
    record = next(iter(guard._active))
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    assert not guard._waiting and record.args == ()
    req.reply("GRANTED")
    cp = await attempt(rpc, 1, Operation.COMPLETE)
    assert not backend.submissions
    assert cp.request.fields["reason"] == "NOT_SUBMITTED"
    cp.reply("SETTLED", reason="NOT_SUBMITTED")
    await until(lambda: not guard._active)
    await close(guard)


@pytest.mark.asyncio
async def test_unavailable_closes_gate_no_fallback_and_joins_before_cancel() -> None:
    guard, backend, rpc = await setup(2, 2, 2)
    job = asyncio.create_task(guard.run(identity, 1))
    req = await attempt(rpc, 0, Operation.ACQUIRE)
    req.emit(ErrorCode.UNAVAILABLE)
    with pytest.raises(UnavailableError):
        await job
    assert len(guard._active) == 1 and not guard._waiting
    with pytest.raises(UnavailableError):
        await guard.run(identity, 2)
    assert len(rpc.attempts) == 1
    req.join.set_result(True)
    cancel = await attempt(rpc, 1, Operation.CANCEL)
    cancel.reply("CANCELLED", reason="SEALED_UNSEEN")
    await until(lambda: not guard._active)
    assert not backend.submissions
    await close(guard)


@pytest.mark.asyncio
async def test_unconfirmed_join_never_reclaims_even_terminal_ack() -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    job = asyncio.create_task(guard.run(identity, 1))
    req = await attempt(rpc, 0, Operation.ACQUIRE)
    req.reply("REJECTED", reason="CAPACITY", joined=False)
    with pytest.raises(OverloadedError):
        await job
    await until(lambda: not guard._shared.gate)
    assert len(guard._active) == 1
    assert guard._shared.lanes[0].history.sequence == 1
    with pytest.raises(UnavailableError):
        await guard.run(identity, 2)
    await close(guard)
    assert len(guard._active) == 1 and not backend.submissions


@pytest.mark.asyncio
@pytest.mark.parametrize("queue", [0, 1])
async def test_queue_disarmed_at_application_not_control_take(queue: int) -> None:
    guard, backend, rpc = await setup(1, queue, 1)
    entered = threading.Event()
    unlock = threading.Event()

    def block() -> None:
        entered.set()
        assert unlock.wait(5)

    guard._lane.submit(block)
    try:
        await until(entered.is_set)
        job = asyncio.create_task(guard.run_with(RunOptions(queue_timeout=10, response_timeout=60),
                                                 identity, 1))
        req = await attempt(rpc, 0, Operation.ACQUIRE)
        record = next(iter(guard._active))
        assert record.queue_armed
        req.reply("GRANTED")
        await until(lambda: guard._command is record)
        assert not record.queue_armed and not guard._waiting
        original = guard._loop.time
        guard._loop.time = lambda: record.queue_deadline + 1
        try:
            guard._advance()
            assert guard._command is record
            assert not record.result.done()
        finally:
            guard._loop.time = original
    finally:
        unlock.set()
    await until(lambda: len(backend.submissions) == 1)
    backend.finish(0)
    assert await job == 1
    (await attempt(rpc, 1, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    await close(guard)


@pytest.mark.asyncio
async def test_cancel_pending_control_command_uses_lock_proof() -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    entered = threading.Event()
    unlock = threading.Event()

    def block() -> None:
        entered.set()
        assert unlock.wait(5)

    guard._lane.submit(block)
    try:
        await until(entered.is_set)
        job = asyncio.create_task(guard.run(identity, 1))
        req = await attempt(rpc, 0, Operation.ACQUIRE)
        req.reply("GRANTED")
        await until(lambda: guard._command is not None)
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        assert guard._command is None and guard._dispatching is not None
        cp = await attempt(rpc, 1, Operation.COMPLETE)
        assert cp.request.fields["reason"] == "NOT_SUBMITTED"
        cp.reply("SETTLED", reason="NOT_SUBMITTED")
        await until(lambda: not guard._active)
    finally:
        unlock.set()
    await until(lambda: guard._dispatching is None)
    assert not backend.submissions
    await close(guard)


@pytest.mark.asyncio
async def test_cancel_after_handoff_then_retire_and_retry_identical_complete() -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    job = asyncio.create_task(guard.run(identity, 1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    job.cancel()
    with pytest.raises(asyncio.CancelledError):
        await job
    assert len(guard._active) == 1 and len(rpc.attempts) == 1
    backend.finish(0)
    cp = await attempt(rpc, 1, Operation.COMPLETE)
    assert cp.request.fields["reason"] == "RETIRED"
    cp.join.set_result(True)  # no logical reply; commit may have succeeded
    retry = await attempt(rpc, 2, Operation.COMPLETE)
    assert retry.request == cp.request
    assert not guard._shared.gate and len(guard._active) == 1
    retry.reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    await close(guard)


@pytest.mark.asyncio
async def test_ambiguous_backend_future_only_settles_after_generation_join() -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    backend.retire.clear()
    job = asyncio.create_task(guard.run(identity, 1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    backend.submissions[0][1].cancel()
    with pytest.raises(UnavailableError):
        await job
    await until(lambda: backend.shutdown_count == 1)
    try:
        assert guard.state == "failed"
        assert len(rpc.attempts) == 1 and len(guard._active) == 1
        record = next(iter(guard._active))
        assert record.phase is _ClaimPhase.UNCERTAIN and record.retirement is None
    finally:
        backend.retire.set()
    cp = await attempt(rpc, 1, Operation.COMPLETE)
    assert cp.request.fields["reason"] == "GENERATION_TERMINATED"
    cp.reply("SETTLED", reason="GENERATION_TERMINATED")
    await close(guard)
    assert not guard._active


@pytest.mark.asyncio
async def test_cross_lane_fence_disarms_all_preclaims() -> None:
    guard, backend, rpc = await setup(2, 2, 2)
    a = asyncio.create_task(guard.run(identity, 1))
    ra = await attempt(rpc, 0, Operation.ACQUIRE)
    b = asyncio.create_task(guard.run(identity, 2))
    rb = await attempt(rpc, 1, Operation.ACQUIRE)
    ra.reply("GRANTED", status="FENCED")
    for job in (a, b):
        with pytest.raises(UnavailableError):
            await job
    rb.reply("GRANTED")  # old ACTIVE observation cannot reopen/dispatch
    await until(lambda: len(rpc.attempts) == 4)
    for cp in rpc.attempts[2:]:
        assert cp.request.operation == Operation.COMPLETE
        assert cp.request.fields["reason"] == "NOT_SUBMITTED"
        cp.reply("SETTLED", reason="NOT_SUBMITTED", status="FENCED")
    await until(lambda: not guard._active)
    assert not backend.submissions
    await close(guard)


@pytest.mark.asyncio
async def test_unproven_backend_shutdown_never_completes_grant() -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    backend.shutdown = lambda: False
    job = asyncio.create_task(guard.run(identity, 1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    backend.submissions[0][1].cancel()
    with pytest.raises(UnavailableError):
        await job
    await close(guard)
    record = next(iter(guard._active))
    assert record.phase is _ClaimPhase.UNCERTAIN
    assert record.retirement is None and len(rpc.attempts) == 1


@pytest.mark.asyncio
async def test_queue_poll_and_restart_disarms_other_claims() -> None:
    guard, backend, rpc = await setup(2, 2, 2)
    a = asyncio.create_task(guard.run(identity, 1))
    ra = await attempt(rpc, 0, Operation.ACQUIRE)
    ra.reply("QUEUED")
    poll = await attempt(rpc, 1, Operation.READ)
    assert poll.request.fields["seq"] == ra.request.fields["seq"]
    assert guard._waiting.keys() == guard._active.keys()
    b = asyncio.create_task(guard.run(identity, 2))
    rb = await attempt(rpc, 2, Operation.ACQUIRE)
    poll.reply("CANCELLED", reason="RESTART")
    for job in (a, b):
        with pytest.raises(UnavailableError):
            await job
    assert not guard._shared.gate
    rb.reply("GRANTED")
    cp = await attempt(rpc, 3, Operation.COMPLETE)
    cp.reply("SETTLED", reason="NOT_SUBMITTED")
    await until(lambda: not guard._active)
    assert not backend.submissions
    await close(guard)


@pytest.mark.asyncio
async def test_zero_response_and_explicit_no_pair_no_rpc() -> None:
    guard, backend, rpc = await setup(1, 1, 1)
    with pytest.raises(ResponseTimeoutError):
        await guard.run_with(RunOptions(response_timeout=0), identity, 0)
    assert not rpc.attempts and not guard._active
    job = asyncio.create_task(guard.run_with(RunOptions(queue_timeout=0), identity, 1))
    req = await attempt(rpc, 0, Operation.ACQUIRE)
    with pytest.raises(QueueTimeoutError):
        await guard.run_with(RunOptions(queue_timeout=0, response_timeout=0), identity, 2)
    assert not guard._waiting
    req.reply("REJECTED", reason="CAPACITY")
    with pytest.raises(OverloadedError):
        await job
    await until(lambda: not guard._active)
    assert len(rpc.attempts) == 1 and not backend.submissions
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("shutdown_proven", [True, False])
async def test_ambiguous_submit_ack_drops_payload_without_retirement(shutdown_proven: bool) -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    backend.retire.clear()
    if not shutdown_proven:
        def unproven_shutdown() -> bool:
            assert backend.retire.wait(5)
            return False

        backend.shutdown = unproven_shutdown

    def ambiguous_submit(*args: object) -> None:
        raise RuntimeError("Ambiguous backend acceptance")

    backend.submit = ambiguous_submit
    job = asyncio.create_task(guard.run(identity, value=1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    with pytest.raises(UnavailableError):
        await job
    record = next(iter(guard._active))
    try:
        assert guard._dispatching is None and guard._command is None
        assert record.phase is _ClaimPhase.UNCERTAIN and record.retirement is None
        assert record.result_detached
        assert len(rpc.attempts) == len(guard._active) == 1
        # Only the local command has concluded. Drop caller references but
        # keep the claim charged until definitive generation retirement.
        assert record.fn is not identity and record.args == () and record.kwargs == {}
    finally:
        backend.retire.set()
        if shutdown_proven:
            cp = await attempt(rpc, 1, Operation.COMPLETE)
            assert cp.request.fields["reason"] == "GENERATION_TERMINATED"
            cp.reply("SETTLED", reason="GENERATION_TERMINATED")
        await close(guard)
    if shutdown_proven:
        assert not guard._active
    else:
        assert record in guard._active and record.retirement is None
        assert record.phase is _ClaimPhase.UNCERTAIN and len(rpc.attempts) == 1
        assert record.fn is not identity and record.args == () and record.kwargs == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed", [False, True])
async def test_unproven_shutdown_applies_owner_response_deadline(elapsed: bool) -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    job = asyncio.create_task(guard.run_with(RunOptions(response_timeout=10), identity, 1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    record = next(iter(guard._active))
    await until(lambda: record.phase is _ClaimPhase.SUBMITTED)
    assert record.response_deadline is not None
    original_time = guard._loop.time
    original_executor = guard._loop.run_in_executor

    def unproven_shutdown(executor, fn, *args):
        if fn == backend.shutdown:
            # Consume the unproven shutdown observation before the timer,
            # at a deterministic owner clock snapshot.
            f = guard._loop.create_future()
            f.set_result(False)
            guard._loop.time = lambda: record.response_deadline - (0 if elapsed else 1)
            return f
        return original_executor(executor, fn, *args)

    guard._loop.run_in_executor = unproven_shutdown
    try:
        await close(guard)
        with pytest.raises(ResponseTimeoutError if elapsed else UnavailableError):
            await job
    finally:
        guard._loop.time = original_time
        guard._loop.run_in_executor = original_executor
    assert record in guard._active and record.retirement is None
    assert record.phase is _ClaimPhase.UNCERTAIN and len(rpc.attempts) == 1


@pytest.mark.asyncio
async def test_late_accepted_ack_drops_payload_only_after_control_returns() -> None:
    guard, backend, rpc = await setup(2, 0, 2)
    backend.retire.clear()
    first = asyncio.create_task(guard.run(identity, 1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1 and guard._dispatching is None)

    entered = threading.Event()
    unlock = threading.Event()
    submit = backend.submit

    def blocked_submit(fn, args, kwargs):
        entered.set()
        assert unlock.wait(5)
        return submit(fn, args, kwargs)

    backend.submit = blocked_submit
    second = asyncio.create_task(guard.run(identity, 2))
    (await attempt(rpc, 1, Operation.ACQUIRE)).reply("GRANTED")
    try:
        await until(entered.is_set)
        record = next(item for item in guard._active if item.args == (2,))
        backend.submissions[0][1].cancel()
        for job in (first, second):
            with pytest.raises(UnavailableError):
                await job
        assert record.phase is _ClaimPhase.UNCERTAIN and record.retirement is None
        # Failure while the control lane owns the command cannot discard
        # its payload. Late acceptance concludes control but proves no
        # generation retirement.
        assert guard._dispatching is record and guard._command is None
        assert record.fn is identity and record.args == (2,)
        unlock.set()
        await until(lambda: guard._dispatching is None)
        assert record.fn is not identity and record.args == () and record.kwargs == {}
        assert record.phase is _ClaimPhase.UNCERTAIN and record.retirement is None
        assert len(guard._active) == len(rpc.attempts) == 2
    finally:
        unlock.set()
        backend.retire.set()
        for n in (2, 3):
            cp = await attempt(rpc, n, Operation.COMPLETE)
            assert cp.request.fields["reason"] == "GENERATION_TERMINATED"
            cp.reply("SETTLED", reason="GENERATION_TERMINATED")
        await close(guard)
    assert not guard._active


@pytest.mark.asyncio
@pytest.mark.parametrize("queue", [0, 1], ids=["zero-Q", "full-Q"])
@pytest.mark.parametrize(
    "queue_timeout,response_timeout,emit_at,apply_at,error",
    [
        pytest.param(.125, 1, .0625, .0625, None, id="positive-early"),
        pytest.param(.125, 1, .125, .125, QueueTimeoutError, id="positive-exact"),
        pytest.param(.125, 1, .25, .25, QueueTimeoutError, id="positive-late"),
        pytest.param(.125, 1, .0625, .125, QueueTimeoutError, id="typed-emit-early-apply-exact"),
        pytest.param(.125, 1, .0625, .25, QueueTimeoutError, id="typed-emit-early-apply-late"),
        pytest.param(0, 1, .25, .25, None, id="explicit-zero-early"),
        pytest.param(0, 1, .25, 1, ResponseTimeoutError, id="explicit-zero-response-exact"),
        pytest.param(0, 1, .25, 1.125, ResponseTimeoutError, id="explicit-zero-response-late"),
        pytest.param(.125, .125, .0625, .125, QueueTimeoutError, id="queue-response-tie"),
        pytest.param(None, 1, .25, .25, None, id="unlimited-queue"),
    ],
)
async def test_capacity_nowait_owner_application_boundaries(
    monkeypatch, queue, queue_timeout, response_timeout, emit_at, apply_at, error,
) -> None:
    guard, backend, rpc = await setup(queue + 1, queue, queue + 1)
    guard._shared_trace = trace = _SharedClientTrace(1000)
    if queue:
        # Existing waiter has already taken a claim, but still charges Q.
        # This is real full-Q pressure, not just the degenerate Q=0 case.
        older = asyncio.create_task(guard.run(identity, 0))
        older_req = await attempt(rpc, 0, Operation.ACQUIRE)
        older_record = next(iter(guard._active))
        assert older_record.phase is _ClaimPhase.PRECLAIM
        assert list(guard._waiting) == [older_record]

    entered = threading.Event()
    unlock = threading.Event()

    def block() -> None:
        entered.set()
        assert unlock.wait(5)

    guard._lane.submit(block)
    try:
        await until(entered.is_set)
        original = guard._loop.time
        start = original()
        # Freeze admitted time until the owner boundary is exercised.
        # No observed test outcome depends on a real .125-second timeout.
        monkeypatch.setattr(guard._loop, "time", lambda: start)
        job = asyncio.create_task(guard.run_with(
            RunOptions(queue_timeout=queue_timeout, response_timeout=response_timeout), identity, 1,
        ))
        for _ in range(100):
            if len(rpc.attempts) > queue:
                break
            await asyncio.sleep(0)
        assert len(rpc.attempts) == queue + 1
        req = rpc.attempts[queue]
        assert req.request.operation is Operation.ACQUIRE
        record = next(r for r in guard._active if r.args == (1,))
        lane = guard._shared.claims[record]
        assert req.wait_ms == 0
        assert len(guard._active) == queue + 1 and len(guard._waiting) == queue
        assert record not in guard._waiting
        assert record.phase is _ClaimPhase.PRECLAIM
        assert record.response_deadline is not None
        assert record.response_deadline == start + response_timeout
        if queue_timeout not in (None, 0):
            assert record.armed_queue_deadline == start + queue_timeout
        else:
            assert record.armed_queue_deadline is None
        assert start + apply_at < lane.deadline

        # Queue the genuine fake RPC callback before returning to the owner.
        # Sample its typed emission and the later owner apply independently;
        # a fake typed emission is not a validated HTTP transport receipt.
        monkeypatch.setattr(guard._loop, "time", lambda: start + emit_at)
        req.reply("GRANTED", joined=None)
        assert not lane.replied
        monkeypatch.setattr(guard._loop, "time", lambda: start + apply_at)
        # The queued _reply is ready before any due timer callback.
        # This yields an event-loop turn, not a wall-clock delay.
        await asyncio.sleep(0)
        assert lane.replied
        assert len(guard._waiting) == queue
        assert record in guard._active and not backend.submissions
        events = [e for e in trace.drain() if e.lane == lane.number]
        emitted, = [e for e in events if e.event == "rpc_logical_emit"]
        applied, = [e for e in events if e.event == "rpc_apply"]
        assert emitted.reason == "fake_typed_result"
        assert emitted.observed_at == start + emit_at
        assert applied.time == start + apply_at
        assert applied.row_state == "GRANTED"
        assert trace.dropped == 0
        if error is None:
            assert applied.reason == "AUTHORIZED"
            assert any(e.event == "grant_applied" for e in events)
            assert guard._command is record and record.retirement is None
            assert not record.queue_armed and record.armed_queue_deadline is None
            # Keep the lane blocked until after q; the owner still leaves
            # the command available, then the real control take can occur.
            monkeypatch.setattr(guard._loop, "time", lambda: start + .25)
            guard._advance()
            assert guard._command is record and not record.result.done()
        else:
            assert applied.reason == "RECONCILE"
            assert not any(e.event == "grant_applied" for e in events)
            assert record.retirement is _RetirementProof.NOT_SUBMITTED
            assert record.result_detached and guard._command is None
            assert not record.queue_armed
        # Resume a ticking monotonic clock from the last synthetic instant,
        # only now allowing real control-thread and physical-join progress.
        offset = guard._loop.time() - original()
        monkeypatch.setattr(guard._loop, "time", lambda: original() + offset)
        if error is not None:
            with pytest.raises(error):
                await job
            assert len(rpc.attempts) == queue + 1  # physical ACQUIRE join is still pending
        req.join.set_result(True)
    finally:
        unlock.set()

    if error is None:
        await until(lambda: len(backend.submissions) == 1 and guard._dispatching is None)
        assert backend.submissions[0][0] == (1,)
        handoff, = [e for e in trace.drain() if e.event == "handoff"]
        assert handoff.lane_taken_at >= start + .25
        if record.queue_deadline is not None:
            assert handoff.lane_taken_at > record.queue_deadline
        backend.finish(0)
        assert await job == 1
    else:
        assert not backend.submissions
    reason = "RETIRED" if error is None else "NOT_SUBMITTED"
    cp = await attempt(rpc, queue + 1, Operation.COMPLETE)
    assert cp.request.fields["reason"] == reason
    cp.reply("SETTLED", reason=reason, joined=None)
    await until(lambda: lane.replied)
    assert record in guard._active and len(guard._waiting) == queue
    cp.join.set_result(True)
    await until(lambda: record not in guard._active)
    if queue:
        assert list(guard._active) == list(guard._waiting) == [older_record]
        older_req.reply("GRANTED")
        n = len(backend.submissions)
        await until(lambda: len(backend.submissions) == n + 1)
        assert backend.submissions[n][0] == (0,)
        backend.finish(n)
        assert await older == 0
        (await attempt(rpc, queue + 2, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    assert not guard._waiting
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed", [0, 1], ids=["exact", "late"])
async def test_response_expiry_before_control_take_preserves_not_submitted_proof(monkeypatch, elapsed) -> None:
    guard, backend, rpc = await setup(1, 1, 1)
    entered = threading.Event()
    unlock = threading.Event()

    def block() -> None:
        entered.set()
        assert unlock.wait(5)

    guard._lane.submit(block)
    try:
        await until(entered.is_set)
        job = asyncio.create_task(guard.run_with(
            RunOptions(queue_timeout=10, response_timeout=20), identity, 1,
        ))
        req = await attempt(rpc, 0, Operation.ACQUIRE)
        record = next(iter(guard._active))
        req.reply("GRANTED")
        await until(lambda: guard._command is record and guard._shared.lanes[0].attempt is None)
        assert not record.queue_armed and not guard._waiting
        assert record.response_deadline is not None
        original = guard._loop.time
        monkeypatch.setattr(guard._loop, "time", lambda: record.response_deadline + elapsed)
        # The command has been published but cannot be taken until
        # the barrier opens. The owner can withdraw with lock proof.
        guard._advance()
        assert guard._command is None and guard._dispatching is record
        assert record.retirement is _RetirementProof.NOT_SUBMITTED
        offset = guard._loop.time() - original()
        monkeypatch.setattr(guard._loop, "time", lambda: original() + offset)
        with pytest.raises(ResponseTimeoutError):
            await job
        cp = await attempt(rpc, 1, Operation.COMPLETE)
        assert cp.request.fields["reason"] == "NOT_SUBMITTED"
        assert record in guard._active and not backend.submissions
        cp.reply("SETTLED", reason="NOT_SUBMITTED", joined=None)
        await until(lambda: guard._shared.lanes[0].replied)
        assert record in guard._active
        cp.join.set_result(True)
        await until(lambda: record not in guard._active)
    finally:
        unlock.set()
    await until(lambda: guard._dispatching is None)
    assert not backend.submissions
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("expire", [False, True], ids=["cancel", "response-expiry"])
async def test_abandonment_after_control_take_before_submit_ack_retains_claim_and_payload(monkeypatch, expire) -> None:
    guard, backend, rpc = await setup(1, 0, 1)
    entered = threading.Event()
    unlock = threading.Event()
    submit = backend.submit

    def blocked_submit(fn, args, kwargs):
        entered.set()
        assert unlock.wait(5)
        return submit(fn, args, kwargs)

    backend.submit = blocked_submit
    job = asyncio.create_task(guard.run_with(RunOptions(response_timeout=10), identity, 1))
    (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    record = next(iter(guard._active))
    try:
        await until(lambda: entered.is_set() and guard._shared.lanes[0].attempt is None)
        assert guard._dispatching is record and guard._command is None
        assert record.phase is _ClaimPhase.DISPATCHING and record.retirement is None
        if expire:
            assert record.response_deadline is not None
            original = guard._loop.time
            monkeypatch.setattr(guard._loop, "time", lambda: record.response_deadline)
            guard._advance()
            offset = guard._loop.time() - original()
            monkeypatch.setattr(guard._loop, "time", lambda: original() + offset)
            with pytest.raises(ResponseTimeoutError):
                await job
        else:
            job.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
        assert record.result_detached
        assert record.fn is identity and record.args == (1,)
        assert record.phase is _ClaimPhase.DISPATCHING and record.retirement is None
        assert record in guard._active and len(rpc.attempts) == 1
        assert not backend.submissions
        with pytest.raises(OverloadedError):
            await guard.run(identity, 2)
        assert len(rpc.attempts) == 1
    finally:
        unlock.set()
    await until(lambda: guard._dispatching is None)
    assert len(backend.submissions) == 1 and backend.submissions[0][0] == (1,)
    assert record.fn is not identity and record.args == () and record.kwargs == {}
    assert record.phase is _ClaimPhase.SUBMITTED and record.retirement is None
    assert record in guard._active and len(rpc.attempts) == 1
    assert not backend.submissions[0][1].cancelled()
    backend.finish(0)
    cp = await attempt(rpc, 1, Operation.COMPLETE)
    assert cp.request.fields["reason"] == "RETIRED"
    cp.reply("SETTLED", reason="RETIRED", joined=None)
    await until(lambda: guard._shared.lanes[0].replied)
    assert record in guard._active and record.retirement is _RetirementProof.RETIRED
    cp.join.set_result(True)
    await until(lambda: not guard._active)
    assert len(backend.submissions) == 1 and len(rpc.attempts) == 2
    await close(guard)
