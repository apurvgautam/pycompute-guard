"""Owner cadence, tested with a loop clock and actual joined fake RPCs."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from pycompute_guard import QueueTimeoutError, ResponseTimeoutError, RunOptions, UnavailableError
from pycompute_guard._coordinator_protocol import ErrorCode, Operation
from pycompute_guard._shared_session import _Lane
from test_engine import identity
from test_shared_guard import attempt, close, setup


@dataclass
class Clock:
    now: float

    def time(self) -> float:
        return self.now

    def fire(self, lane: _Lane, when: float):
        """Simulate exact or premature dispatch, returning a stale callback."""
        handle = lane.timer
        assert handle is not None
        callback, args = handle._callback, handle._args
        handle.cancel()
        self.now = when
        callback(*args)
        return lambda: callback(*args)


async def spin_until(predicate) -> None:
    # The monotonic clock is intentionally frozen; no positive sleep or
    # clock-based timeout here. RPCs and owner callbacks run on this loop.
    for _ in range(100):
        if predicate():
            return
        await asyncio.sleep(0)
    assert predicate()


def due(lane: _Lane) -> float:
    assert lane.timer is not None
    return lane.timer.when()


@pytest.mark.asyncio
async def test_independent_queued_poll_due_and_positive_join(monkeypatch) -> None:
    guard, backend, rpc = await setup(2, 2, 2)
    a = asyncio.create_task(guard.run(identity, 1))
    first = await attempt(rpc, 0, Operation.ACQUIRE)
    b = asyncio.create_task(guard.run(identity, 2))
    second = await attempt(rpc, 1, Operation.ACQUIRE)
    session = guard._shared
    lane_a, lane_b = session.lanes
    picks = iter((0.1, 0.25, 0.2))

    def sample(lo, hi):
        assert (lo, hi) == (0.1, 0.25)
        return next(picks)

    monkeypatch.setattr("pycompute_guard._shared_session.random.uniform", sample)
    clock = Clock(guard._loop.time())
    monkeypatch.setattr(guard._loop, "time", clock.time)
    initial = clock.now
    first.reply("QUEUED")
    second.reply("QUEUED", joined=None)
    await spin_until(lambda: lane_a.attempt is None and lane_b.replied)
    assert due(lane_a) == initial + 0.1
    assert lane_b.poll_due == initial + 0.25
    assert lane_b.task is not None and lane_b.attempt is not None

    # Early dispatch re-arms the *same* due time, never sends an RPC.
    stale = clock.fire(lane_a, initial + 0.099)
    assert due(lane_a) == initial + 0.1
    current = lane_a.timer
    stale()
    assert lane_a.timer is current and len(rpc.attempts) == 2
    clock.fire(lane_a, initial + 0.1)
    await spin_until(lambda: len(rpc.attempts) == 3)
    poll = rpc.attempts[2]
    assert poll.request.operation is Operation.READ
    assert poll.request.fields == {k: v for k, v in first.request.fields.items() if k != "wait_ms"}
    assert lane_b.task is not None and lane_b.attempt is not None
    poll.reply("QUEUED")
    await spin_until(lambda: lane_a.attempt is None)
    assert due(lane_a) == initial + 0.1 + 0.2

    # The other lane's poll has been due for a while, but is still owned
    # by its first physical attempt. At join, only one poll may issue.
    clock.now = initial + 0.28
    await asyncio.sleep(0)
    assert len(rpc.attempts) == 3
    second.join.set_result(True)
    await spin_until(lambda: len(rpc.attempts) == 4)
    assert rpc.attempts[3].request.operation is Operation.READ
    assert rpc.attempts[3].request.fields["lane"] == 2
    assert len(session.claims) == 2
    assert not backend.submissions

    # Queued proof skips only the queued poll timer, not an in-flight READ.
    clock.now = initial + 0.29
    a.cancel()
    b.cancel()
    for job in (a, b):
        with pytest.raises(asyncio.CancelledError):
            await job
    await spin_until(lambda: len(rpc.attempts) == 5)
    cancel_a = rpc.attempts[4]
    assert cancel_a.request.operation is Operation.CANCEL
    assert cancel_a.request.fields["lane"] == 1
    assert lane_b.task is not None and len(rpc.attempts) == 5
    cancel_a.reply("CANCELLED", reason="CLIENT_CANCELLED")
    rpc.attempts[3].reply("QUEUED")
    await spin_until(lambda: len(rpc.attempts) == 6)
    cancel_b = rpc.attempts[5]
    assert cancel_b.request.operation is Operation.CANCEL
    assert cancel_b.request.fields["lane"] == 2
    cancel_b.reply("CANCELLED", reason="CLIENT_CANCELLED")
    await spin_until(lambda: not guard._active)
    assert all(lane.timer is None for lane in session.lanes)
    monkeypatch.undo()
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("jitter", [1.0, 1.25])
async def test_uncertainty_exponential_and_reset_after_authoritative_recovery(monkeypatch, jitter) -> None:
    guard, backend, rpc = await setup(1, 1, 1)
    job = asyncio.create_task(guard.run(identity, 1))
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    session = guard._shared
    lane = session.lanes[0]

    def sample(lo, hi):
        assert (lo, hi) == (1.0, 1.25)
        return jitter

    monkeypatch.setattr("pycompute_guard._shared_session.random.uniform", sample)
    clock = Clock(guard._loop.time())
    monkeypatch.setattr(guard._loop, "time", clock.time)
    acquire.emit(ErrorCode.UNAVAILABLE)
    with pytest.raises(UnavailableError):
        await job
    assert not session.gate and len(session.claims) == 1
    clock.now += 0.5
    session.drive()
    assert len(rpc.attempts) == 1  # no retry before physical cleanup
    acquire.join.set_result(True)
    await spin_until(lambda: lane.attempt is None)
    cancel = None
    for n, nominal in enumerate((0.1, 0.2, 0.4, 0.8, 1.0), 1):
        delay = min(1.0, nominal * jitter)
        expected = clock.now + delay
        assert due(lane) == expected
        clock.fire(lane, expected - 0.001)
        session.drive()
        assert due(lane) == expected and len(rpc.attempts) == n
        clock.fire(lane, expected)
        await spin_until(lambda: len(rpc.attempts) == n + 1)
        retry = rpc.attempts[n]
        assert retry.request.operation is Operation.CANCEL
        assert retry.request.fields["seq"] == acquire.request.fields["seq"]
        if cancel is None:
            cancel = retry.request
        else:
            assert retry.request == cancel
        if n == 5:
            # The lost ACQUIRE did grant. An authoritative matching CANCEL
            # response resets failure streak; COMPLETE is a new proof-backed
            # operation, not a retry of that CANCEL.
            retry.reply("GRANTED")
        elif n % 2:
            retry.emit(ErrorCode.RATE_LIMITED)
            retry.join.set_result(True)
        else:
            retry.join.set_result(True)  # missing reply
        if n != 5:
            await spin_until(lambda: lane.attempt is None)
    await spin_until(lambda: len(rpc.attempts) == 7)
    complete = rpc.attempts[6]
    assert complete.request.operation is Operation.COMPLETE
    assert complete.request.fields["seq"] == acquire.request.fields["seq"]
    assert complete.request.fields["reason"] == "NOT_SUBMITTED"
    complete.join.set_result(True)
    await spin_until(lambda: lane.attempt is None)
    assert due(lane) == clock.now + 0.1 * jitter
    clock.fire(lane, due(lane))
    await spin_until(lambda: len(rpc.attempts) == 8)
    assert rpc.attempts[7].request == complete.request
    assert not backend.submissions
    rpc.attempts[7].reply("SETTLED", reason="NOT_SUBMITTED")
    await spin_until(lambda: not guard._active)
    with pytest.raises(UnavailableError):
        await guard.run(identity, 2)
    assert not session.gate and len(rpc.attempts) == 8
    monkeypatch.undo()
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [False, True])
async def test_local_deadline_disarms_before_next_poll_and_settles_promptly(monkeypatch, response) -> None:
    guard, backend, rpc = await setup(1, 1, 1)
    monkeypatch.setattr("pycompute_guard._shared_session.random.uniform", lambda lo, hi: hi)
    clock = Clock(guard._loop.time())
    monkeypatch.setattr(guard._loop, "time", clock.time)
    options = RunOptions(response_timeout=0.08) if response else RunOptions(queue_timeout=0.08)
    job = asyncio.create_task(guard.run_with(options, identity, 1))
    await spin_until(lambda: len(rpc.attempts) == 1)
    acquire = rpc.attempts[0]
    acquire.reply("QUEUED")
    lane = guard._shared.lanes[0]
    await spin_until(lambda: lane.attempt is None)
    assert lane.poll_due is not None
    poll = due(lane)
    local = guard._timer.when()
    assert local < poll
    clock.now = local  # let the actual independent owner deadline callback run
    await spin_until(job.done)
    with pytest.raises(ResponseTimeoutError if response else QueueTimeoutError):
        await job
    await spin_until(lambda: len(rpc.attempts) == 2)
    cancel = rpc.attempts[1]
    assert cancel.request.operation is Operation.CANCEL
    assert clock.now < poll
    assert not backend.submissions
    cancel.reply("CANCELLED", reason="CLIENT_CANCELLED")
    await spin_until(lambda: not guard._active)
    assert len(rpc.attempts) == 2 and lane.timer is None
    monkeypatch.undo()
    await close(guard)


@pytest.mark.asyncio
@pytest.mark.parametrize("expire_before_join", [False, True])
async def test_rpc_deadline_disarms_and_retains_attempt_even_with_valid_queue_reply(
    monkeypatch, expire_before_join,
) -> None:
    guard, backend, rpc = await setup(1, 1, 1)
    job = asyncio.create_task(guard.run(identity, 1))
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    session = guard._shared
    lane = session.lanes[0]
    deadline = lane.deadline
    clock = Clock(guard._loop.time())
    monkeypatch.setattr(guard._loop, "time", clock.time)
    monkeypatch.setattr("pycompute_guard._shared_session.random.uniform", lambda lo, hi: hi)
    # A deadline callback dispatched prematurely cannot stop healthy
    # admission or re-arm a different absolute deadline.
    clock.fire(lane, deadline - 0.01)
    assert due(lane) == deadline and session.gate
    acquire.reply("QUEUED", joined=None)
    await spin_until(lambda: lane.replied)
    assert lane.poll_due == clock.now + 0.25
    assert session.gate and lane.attempt is not None
    if expire_before_join:
        clock.fire(lane, deadline)
        with pytest.raises(UnavailableError):
            await job
        assert lane.attempt is not None and lane.task is not None
        assert len(rpc.attempts) == 1
        acquire.join.set_result(True)
    else:
        # The physical join callback itself must notice the deadline even
        # if the timer callback hasn't run yet.
        lane.timer.cancel()
        clock.now = deadline
        acquire.join.set_result(True)
        with pytest.raises(UnavailableError):
            await job
    await spin_until(lambda: len(rpc.attempts) == 2)
    cancel = rpc.attempts[1]
    assert cancel.request.operation is Operation.CANCEL
    assert cancel.request.fields["seq"] == acquire.request.fields["seq"]
    assert not session.gate and not backend.submissions
    cancel.reply("CANCELLED", reason="CLIENT_CANCELLED")
    await spin_until(lambda: not guard._active)
    monkeypatch.undo()
    await close(guard)
