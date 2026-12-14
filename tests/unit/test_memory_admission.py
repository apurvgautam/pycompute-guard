"""Deterministic byte-ledger checks at local and shared lifecycle boundaries."""
from __future__ import annotations

import asyncio
import pickle

import pytest

from pycompute_guard import (
    ComputeGuard, ConfigurationError, GuardConfig, OverloadedError,
    QueueTimeoutError, ResponseTimeoutError, RunOptions, ShutdownError,
    UnavailableError, WorkerError,
)
from pycompute_guard._coordinator_protocol import ErrorCode, Operation
from pycompute_guard._executor import Outcome
from test_engine import Fake, identity, until
from test_shared_guard import RPC, attempt, close, registration


class ObservedGuard(ComputeGuard):
    """Check the counter against live claim records at every owner event."""

    def __init__(self, config):
        super().__init__(config)
        self.byte_events = []

    def _observe_bytes(self, event, record):
        assert self._active_estimated_bytes == sum(item.estimated_bytes or 0 for item in self._active)
        if self.config.memory_budget_bytes is not None:
            assert 0 <= self._active_estimated_bytes <= self.config.memory_budget_bytes
        self.byte_events.append((event, record.estimated_bytes if record else None,
                                 self._active_estimated_bytes))

    def _event(self, event, record=None, reason=None, **kwargs):
        self._observe_bytes(event, record)
        super()._event(event, record, reason, **kwargs)

    def _shared_event(self, event, record=None, reason=None, **kwargs):
        self._observe_bytes(event, record)
        super()._shared_event(event, record, reason, **kwargs)


async def started(*, budget=10, default=None, backend=None, rpc=None):
    guard = ObservedGuard(GuardConfig(
        queue_timeout=None, memory_budget_bytes=budget, default_estimated_bytes=default,
    ))
    if backend is None:
        backend = Fake(3, 2)
    guard._executor = backend
    await guard.start()
    if rpc is not None:
        state, receipt = registration(3)
        guard._attach_shared_for_test(state, receipt, rpc)
    return guard, backend


def assert_bytes(guard, expected):
    assert guard._active_estimated_bytes == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("budget, estimate", [(None, 1), (10, None), (10, 11)])
async def test_invalid_effective_estimates_stop_before_admission(shared, budget, estimate):
    rpc = RPC() if shared else None
    guard, backend = await started(budget=budget, rpc=rpc)
    with pytest.raises(ConfigurationError):
        await guard.run_with(RunOptions(estimated_bytes=estimate), identity, 1)
    assert not guard._ever_admitted
    assert not guard._waiting and not guard._active and not backend.submissions
    assert_bytes(guard, 0)
    if rpc:
        assert not rpc.attempts
        await close(guard)
    else:
        await guard.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("shared", [False, True])
async def test_byte_limited_no_wait_and_fifo_with_head_expiry(shared, monkeypatch):
    rpc = RPC() if shared else None
    guard, backend = await started(default=6, rpc=rpc)
    first = asyncio.create_task(guard.run(identity, 1))
    if rpc:
        (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    assert_bytes(guard, 6)

    # The FIFO head does not fit in the four bytes remaining, even with
    # spare worker slots and shared lanes. A no-wait arrival that fits may
    # not bypass it.
    head = asyncio.create_task(guard.run_with(RunOptions(queue_timeout=300), identity, 2))
    await until(lambda: len(guard._waiting) == 1)
    no_wait = RunOptions(estimated_bytes=4, queue_timeout=0, response_timeout=0)
    with pytest.raises(QueueTimeoutError):
        await guard.run_with(no_wait, identity, 3)
    smaller = asyncio.create_task(guard.run_with(RunOptions(estimated_bytes=4), identity, 4))
    await until(lambda: len(guard._waiting) == 2)
    with pytest.raises(OverloadedError):
        await guard.run_with(no_wait, identity, 5)
    assert_bytes(guard, 6)
    assert len(backend.submissions) == 1
    if rpc:
        assert len(rpc.attempts) == 1

    head_record = next(iter(guard._waiting))
    with monkeypatch.context() as clock:
        clock.setattr(guard._loop, "time", lambda: head_record.queue_deadline)
        guard._advance()
    with pytest.raises(QueueTimeoutError):
        await head
    assert_bytes(guard, 10)
    if rpc:
        (await attempt(rpc, 1, Operation.ACQUIRE)).reply("GRANTED")
    await until(lambda: len(backend.submissions) == 2)
    assert backend.submissions[1][0] == (4,)
    assert ("queue_removed", 6, 6) in guard.byte_events

    backend.finish(1)
    assert await smaller == 4
    if rpc:
        assert_bytes(guard, 10)
        (await attempt(rpc, 2, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
        await until(lambda: guard._active_estimated_bytes == 6)
    assert_bytes(guard, 6)
    backend.finish(0)
    assert await first == 1
    if rpc:
        (await attempt(rpc, 3, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
        await until(lambda: not guard._active)
        await close(guard)
    else:
        await guard.close()
    assert_bytes(guard, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("queue, rejection", [(0, OverloadedError), (1, QueueTimeoutError)])
async def test_shared_no_wait_requires_byte_capacity_even_with_free_lane(queue, rejection):
    rpc = RPC()
    guard, backend = await started(default=10, backend=Fake(3, queue), rpc=rpc)
    first = asyncio.create_task(guard.run(identity, 1))
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    acquire.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    assert acquire.wait_ms == (30000 if queue else 0)
    assert_bytes(guard, 10)
    with pytest.raises(rejection):
        await guard.run_with(RunOptions(queue_timeout=0, response_timeout=0), identity, 2)
    assert len(rpc.attempts) == 1
    backend.finish(0)
    assert await first == 1
    (await attempt(rpc, 1, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    await close(guard)
    assert_bytes(guard, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("shared", [False, True])
async def test_response_timeout_retains_bytes_until_worker_failure_settles(shared, monkeypatch):
    rpc = RPC() if shared else None
    guard, backend = await started(default=10, backend=Fake(3, 1), rpc=rpc)
    task = asyncio.create_task(guard.run_with(RunOptions(response_timeout=300), identity, 1))
    if rpc:
        req = await attempt(rpc, 0, Operation.ACQUIRE)
        req.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1 and guard._dispatching is None)
    record = next(iter(guard._active))
    with monkeypatch.context() as clock:
        clock.setattr(guard._loop, "time", lambda: record.response_deadline)
        guard._advance()
    with pytest.raises(ResponseTimeoutError):
        await task
    assert_bytes(guard, 10)
    queued = asyncio.create_task(guard.run_with(RunOptions(estimated_bytes=1), identity, 2))
    await until(lambda: len(guard._waiting) == 1)
    with pytest.raises(OverloadedError):
        await guard.run_with(RunOptions(estimated_bytes=1), identity, 3)
    backend.submissions[0][1].set_result(Outcome("worker", pickle.dumps(ValueError("worker fixture"))))
    if rpc:
        settle = await attempt(rpc, 1, Operation.COMPLETE)
        assert settle.request.fields["reason"] == "RETIRED"
        assert_bytes(guard, 10)
        settle.reply("SETTLED", reason="RETIRED", joined=None)
        await until(lambda: any(event[0] == "terminal_ack" for event in guard.byte_events))
        assert_bytes(guard, 10)
        assert len(rpc.attempts) == 2 and len(guard._waiting) == 1
        settle.join.set_result(True)
        (await attempt(rpc, 2, Operation.ACQUIRE)).reply("GRANTED")
        assert ("claim_release", 10, 0) in guard.byte_events
    await until(lambda: len(backend.submissions) == 2)
    assert_bytes(guard, 1)
    backend.finish(1)
    assert await queued == 2
    if rpc:
        (await attempt(rpc, 3, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
        await until(lambda: not guard._active)
        await close(guard)
    else:
        await guard.close()
    assert_bytes(guard, 0)


@pytest.mark.asyncio
async def test_worker_exception_releases_standalone_bytes():
    guard, backend = await started(default=10)
    task = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(backend.submissions) == 1)
    backend.submissions[0][1].set_result(Outcome("worker", pickle.dumps(ValueError("worker fixture"))))
    with pytest.raises(WorkerError):
        await task
    assert_bytes(guard, 0)
    await guard.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("proven", [True, False])
@pytest.mark.parametrize("shared", [False, True])
async def test_ambiguous_submit_needs_generation_retirement(shared, proven):
    class Ambiguous(Fake):
        def submit(self, fn, args, kwargs):
            super().submit(fn, args, kwargs)
            raise RuntimeError("submission acceptance is unknown")

        def shutdown(self):
            super().shutdown()
            return proven

    rpc = RPC() if shared else None
    backend = Ambiguous()
    backend.retire.clear()
    guard, _ = await started(default=8, backend=backend, rpc=rpc)
    task = asyncio.create_task(guard.run(identity, 1))
    try:
        if rpc:
            (await attempt(rpc, 0, Operation.ACQUIRE)).reply("GRANTED")
        with pytest.raises(UnavailableError):
            await task
        await until(lambda: backend.shutdown_count == 1)
        assert_bytes(guard, 8)
    finally:
        backend.retire.set()
    if rpc:
        if proven:
            settle = await attempt(rpc, 1, Operation.COMPLETE)
            assert settle.request.fields["reason"] == "GENERATION_TERMINATED"
            assert_bytes(guard, 8)
            settle.reply("SETTLED", reason="GENERATION_TERMINATED")
        await close(guard)
    elif proven:
        await guard.close()
    else:
        with pytest.raises(ShutdownError):
            await guard.close()
    assert_bytes(guard, 0 if proven else 8)


@pytest.mark.asyncio
@pytest.mark.parametrize("joined", [True, False])
async def test_shared_cancellation_lost_ack_and_cleanup_evidence(joined):
    rpc = RPC()
    guard, backend = await started(default=9, rpc=rpc)
    task = asyncio.create_task(guard.run(identity, 1))
    req = await attempt(rpc, 0, Operation.ACQUIRE)
    assert set(req.request.fields) == {"domain_id", "generation", "boot_nonce", "lane", "seq", "wait_ms"}
    assert_bytes(guard, 9)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert ("local_proof", 9, 9) in guard.byte_events
    assert_bytes(guard, 9)

    req.reply("GRANTED")
    complete = await attempt(rpc, 1, Operation.COMPLETE)
    assert complete.request.fields["reason"] == "NOT_SUBMITTED"
    assert not backend.submissions
    complete.emit(ErrorCode.UNAVAILABLE)
    complete.join.set_result(True)
    retry = await attempt(rpc, 2, Operation.COMPLETE)
    assert retry.request == complete.request
    assert_bytes(guard, 9)
    retry.reply("SETTLED", reason="NOT_SUBMITTED", joined=None)
    await until(lambda: any(event[0] == "terminal_ack" for event in guard.byte_events))
    assert ("terminal_ack", 9, 9) in guard.byte_events
    assert_bytes(guard, 9)
    retry.join.set_result(joined)
    await close(guard)
    assert_bytes(guard, 0 if joined else 9)
