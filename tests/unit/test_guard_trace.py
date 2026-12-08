"""Replay the private trace independently of the scheduler's dictionaries."""
import asyncio
import multiprocessing
import os
import threading
import time
from concurrent.futures import Future
from pathlib import Path

import pytest

from pycompute_guard import (
    ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError, ResponseTimeoutError,
    RunOptions, SerializationError, ShutdownError, SubmissionError, UnavailableError,
)
from pycompute_guard._trace import _GuardTrace, _trace_request_id
from test_engine import Fake, identity, until


async def request(guard, request_id, value, *, options=None, fn=identity):
    token = _trace_request_id.set(request_id)
    try:
        if options is not None:
            return await guard.run_with(options, fn, value)
        return await guard.run(fn, value)
    finally:
        _trace_request_id.reset(token)


def instrument(fake=None, *, capacity=1000, config=None):
    guard = ComputeGuard(config or GuardConfig(queue_timeout=None))
    trace = _GuardTrace(capacity)
    guard._trace = trace
    if fake is not None:
        guard._executor = fake
    return guard, trace


def by_request(events, request_id):
    return [event for event in events if event.request_id == request_id]


def reasons(events, request_id, event):
    return [e.reason for e in by_request(events, request_id) if e.event == event]


def replay(events, *, slots, queue):
    """Independent replay: no guard internals, no future.running inference."""
    waiting, active, pending = set(), set(), set()
    admitted, delivered, uncertain, dispatched, handed, accepted, observed = (
        set() for _ in range(7)
    )
    generation_proven = False
    last_time = float("-inf")
    for sequence, event in enumerate(events, 1):
        assert event.sequence == sequence
        assert last_time <= event.time
        last_time = event.time
        key = event.attempt
        if event.event == "admit_queued":
            assert key not in admitted
            admitted.add(key)
            waiting.add(key)
        elif event.event == "admit_reserved":
            assert key not in admitted
            admitted.add(key)
            active.add(key)
            pending.add(key)
        elif event.event == "reserve":
            waiting.remove(key)
            active.add(key)
            pending.add(key)
            if event.queue_deadline is not None:
                assert event.time < event.queue_deadline
        elif event.event == "dispatch":
            pending.remove(key)
            dispatched.add(key)
        elif event.event == "handoff":
            assert key in dispatched and key not in handed
            assert event.lane_taken_at <= event.time
            handed.add(key)
        elif event.event == "submit_ack":
            if event.reason == "withdrawn":
                assert key not in handed
                assert event.lane_taken_at is None
                assert event.backend_at is None
            else:
                assert key in handed
                assert event.lane_taken_at <= event.backend_at <= event.time
            if event.reason == "accepted":
                assert key not in accepted
                accepted.add(key)
        elif event.event == "backend_observed":
            assert key in accepted and key not in observed
            assert event.backend_at <= event.time
            observed.add(key)
        elif event.event == "deliver":
            assert key in admitted and key not in delivered
            delivered.add(key)
        elif event.event == "queue_removed":
            waiting.remove(key)
        elif event.event == "uncertain":
            assert event.state == "failed"
            assert key in active and key not in uncertain
            uncertain.add(key)
        elif event.event == "shutdown_proven":
            generation_proven = True
        elif event.event == "retire":
            active.remove(key)  # duplicate release raises
            pending.discard(key)
            if key in uncertain or event.reason == "generation_retirement":
                assert generation_proven and event.reason == "generation_retirement"
            if event.reason == "backend_completion":
                assert key in observed
            if event.reason in ("pending_withdrawal", "command_withdrawal", "submit_rejected"):
                assert key not in accepted
        elif event.event == "reject":
            assert key not in admitted
        assert not (waiting & active)
        assert pending <= active
        assert (event.waiting, event.active, event.pending) == (
            len(waiting), len(active), len(pending)
        )
        assert len(waiting) <= queue and len(active) <= slots
    return waiting, active, pending


@pytest.mark.asyncio
async def test_trace_fifo_cancellation_and_independent_retained_backend():
    fake = Fake(slots=1, queue=2)
    guard, trace = instrument(fake)
    async with guard:
        a = asyncio.create_task(request(guard, 1, "private payload"))
        await until(lambda: len(fake.submissions) == 1 and not guard._busy)
        b = asyncio.create_task(request(guard, 2, 2))
        c = asyncio.create_task(request(guard, 3, 3))
        await until(lambda: len(guard._waiting) == 2)
        with pytest.raises(OverloadedError):
            await request(guard, 4, 4)
        a.cancel()
        a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await a
        b.cancel()
        with pytest.raises(asyncio.CancelledError):
            await b
        # The fake's actual backend ledger still owns the abandoned payload.
        assert len(fake.submissions) == 1 and not fake.submissions[0][1].done()
        d = asyncio.create_task(request(guard, 5, 5))
        await until(lambda: len(guard._waiting) == 2)
        fake.finish(0)
        await until(lambda: len(fake.submissions) == 2)
        assert fake.submissions[1][0] == (3,)
        fake.finish(1)
        await until(lambda: len(fake.submissions) == 3)
        assert fake.submissions[2][0] == (5,)
        fake.finish(2)
        assert await asyncio.gather(c, d) == [3, 5]
    events = trace.drain()
    assert trace.dropped == 0
    assert replay(events, slots=1, queue=2) == (set(), set(), set())
    assert reasons(events, 1, "deliver") == ["cancelled"]
    assert reasons(events, 1, "retire") == ["backend_completion"]
    assert reasons(events, 2, "queue_removed") == ["abandon"]
    assert reasons(events, 2, "retire") == []
    assert reasons(events, 4, "reject") == ["overloaded"]
    assert "private payload" not in repr(events)
    for request_id in (3, 5):
        history = by_request(events, request_id)
        admitted = next(e for e in history if e.event == "admit_queued")
        reserved = next(e for e in history if e.event == "reserve")
        # Clock resolution can coalesce different transitions. The trace's
        # sequence, not a strictly positive elapsed duration, proves order.
        assert admitted.sequence < reserved.sequence
        assert admitted.time <= reserved.time


class RegisteredFake(Fake):
    """Expose callback registration without reading stdlib private fields."""

    def __init__(self):
        super().__init__(slots=1, queue=1)
        self.registered = threading.Event()

    def submit(self, fn, args, kwargs):
        registered = self.registered

        class RegistrationFuture(Future):
            def add_done_callback(self, callback):
                super().add_done_callback(callback)
                registered.set()

        future = RegistrationFuture()
        self.submissions.append((args, future))
        return future


@pytest.mark.asyncio
async def test_trace_distinct_queue_transitions_can_share_clock_tick(monkeypatch):
    fake = RegisteredFake()
    guard, trace = instrument(fake)
    loop = asyncio.get_running_loop()
    async with guard:
        first = asyncio.create_task(request(guard, 90, 90))
        await until(fake.registered.is_set)

        # Simulate two distinct owner decisions inside one coarse clock
        # tick. Only freeze while performing the controlled transitions;
        # the watchdog falls back to real time on an unexpected stall.
        original = loop.time
        tick = original()
        with monkeypatch.context() as patch:
            patch.setattr(loop, "time", lambda: tick if original() < tick + 5 else original())
            async with asyncio.timeout(5):
                second = asyncio.create_task(request(guard, 91, 91))
                await asyncio.sleep(0)
                assert len(guard._waiting) == 1
                fake.finish(0)
                assert await first == 90  # owner outcome has already promoted second
                assert not guard._waiting

        await until(lambda: len(fake.submissions) == 2)
        fake.finish(1)
        assert await second == 91

    events = trace.drain()
    assert replay(events, slots=1, queue=1) == (set(), set(), set())
    history = by_request(events, 91)
    admitted = next(e for e in history if e.event == "admit_queued")
    reserved = next(e for e in history if e.event == "reserve")
    assert admitted.sequence < reserved.sequence
    assert admitted.time == reserved.time


@pytest.mark.asyncio
async def test_trace_pending_and_command_withdrawals(monkeypatch):
    from pycompute_guard._scheduler import _ClaimPhase, _RetirementProof

    fake = Fake(slots=2, queue=0)
    guard, trace = instrument(fake)
    entered, release = threading.Event(), threading.Event()
    original = guard._submit

    def pause_before_take(record):
        entered.set()
        assert release.wait(5)
        original(record)

    monkeypatch.setattr(guard, "_submit", pause_before_take)
    async with guard:
        a = asyncio.create_task(request(guard, 10, 10))
        try:
            await until(entered.is_set)
            b = asyncio.create_task(request(guard, 11, 11))
            await until(lambda: len(guard._pending) == 1)
            command, pending = guard._active
            b.cancel()
            with pytest.raises(asyncio.CancelledError):
                await b
            assert pending.phase is _ClaimPhase.RELEASED
            assert pending.retirement is _RetirementProof.NOT_SUBMITTED
            a.cancel()
            with pytest.raises(asyncio.CancelledError):
                await a
            assert command.phase is _ClaimPhase.RELEASED
            assert command.retirement is _RetirementProof.NOT_SUBMITTED
            assert guard._dispatching is command  # withdrawn ack still outstanding
        finally:
            release.set()
            await asyncio.gather(a, return_exceptions=True)
        await until(lambda: not guard._busy)
        assert fake.submissions == []
    events = trace.drain()
    assert replay(events, slots=2, queue=0) == (set(), set(), set())
    assert reasons(events, 10, "retire") == ["command_withdrawal"]
    assert reasons(events, 10, "submit_ack") == ["withdrawn"]
    assert not reasons(events, 10, "handoff")
    assert reasons(events, 11, "retire") == ["pending_withdrawal"]


@pytest.mark.asyncio
async def test_trace_inflight_handoff_observable_before_ack_and_close():
    class Blocked(Fake):
        def __init__(self):
            super().__init__(1, 1)
            self.entered, self.release = threading.Event(), threading.Event()
            self.retire.clear()

        def submit(self, fn, args, kwargs):
            self.entered.set()
            assert self.release.wait(5)
            return super().submit(fn, args, kwargs)

    fake = Blocked()
    guard, trace = instrument(fake)
    await guard.start()
    a = asyncio.create_task(request(guard, 20, 20))
    collected = []
    try:
        await until(fake.entered.is_set)
        # Drain on the owner while the control lane remains blocked.
        await until(lambda: not guard._command)
        await asyncio.sleep(0)
        collected.extend(trace.drain())
        assert [e.event for e in by_request(collected, 20)] == [
            "admit_reserved", "dispatch", "handoff"
        ]
        a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await a
        b = asyncio.create_task(request(guard, 21, 21))
        await until(lambda: len(guard._waiting) == 1)
        close = asyncio.create_task(guard.close())
        with pytest.raises(UnavailableError):
            await b
        assert guard.state == "closing" and len(guard._active) == 1
        fake.release.set()
        await until(lambda: len(fake.submissions) == 1 and not guard._busy)
        fake.finish(0)
        await until(lambda: not guard._active)
    finally:
        fake.release.set()
        fake.retire.set()
        await guard.close()
        await asyncio.gather(a, return_exceptions=True)
    await close
    collected.extend(trace.drain())
    assert replay(collected, slots=1, queue=1) == (set(), set(), set())
    assert reasons(collected, 20, "retire") == ["backend_completion"]
    assert reasons(collected, 21, "queue_removed") == ["admission_stopped"]


@pytest.mark.asyncio
async def test_trace_deterministic_expiry_and_pre_admission_rejection(monkeypatch):
    fake = Fake(slots=1, queue=2)
    guard, trace = instrument(fake)
    loop = asyncio.get_running_loop()
    original = loop.time
    offset = 0
    monkeypatch.setattr(loop, "time", lambda: original() + offset)
    async with guard:
        a = asyncio.create_task(request(guard, 30, 30, options=RunOptions(response_timeout=10)))
        await until(lambda: len(fake.submissions) == 1)
        b = asyncio.create_task(request(guard, 31, 31, options=RunOptions(queue_timeout=5)))
        await until(lambda: len(guard._waiting) == 1)
        with pytest.raises(QueueTimeoutError):
            await request(guard, 32, 32, options=RunOptions(queue_timeout=0))
        offset = 20
        guard._advance()
        with pytest.raises(QueueTimeoutError):
            await b
        with pytest.raises(ResponseTimeoutError):
            await a
        assert len(fake.submissions) == 1 and len(guard._active) == 1
        fake.finish(0)
        await until(lambda: not guard._active)
        with pytest.raises(ResponseTimeoutError):
            await request(guard, 33, 33, options=RunOptions(response_timeout=0))
    events = trace.drain()
    assert replay(events, slots=1, queue=2) == (set(), set(), set())
    assert reasons(events, 30, "deliver") == ["response_timeout"]
    assert reasons(events, 30, "retire") == ["backend_completion"]
    assert reasons(events, 31, "queue_removed") == ["expiry"]
    assert reasons(events, 31, "deliver") == ["queue_timeout"]
    assert reasons(events, 32, "reject") == ["queue_timeout"]
    assert reasons(events, 33, "reject") == ["response_timeout"]


@pytest.mark.asyncio
@pytest.mark.parametrize("error,reason", [
    (SerializationError("hidden", stage="argument"), "serialization_failed"),
    (SubmissionError("hidden"), "submission_failed"),
])
async def test_trace_proven_submission_failure(error, reason, monkeypatch):
    from pycompute_guard._scheduler import _ClaimPhase, _RetirementProof

    class Reject(Fake):
        def submit(self, fn, args, kwargs):
            raise error

    guard, trace = instrument(Reject())
    release_active = guard._release_active
    releases = []

    def release(record, reason):
        assert record.phase is _ClaimPhase.RETIRED
        releases.append(record.retirement)
        release_active(record, reason)

    monkeypatch.setattr(guard, "_release_active", release)
    async with guard:
        with pytest.raises(type(error)):
            await request(guard, 40, 40)
        assert guard.state == "ready"
        assert releases == [_RetirementProof.NOT_SUBMITTED]
    events = trace.drain()
    assert replay(events, slots=1, queue=1) == (set(), set(), set())
    assert reasons(events, 40, "submit_ack") == [reason]
    assert reasons(events, 40, "retire") == ["submit_rejected"]
    assert reasons(events, 40, "backend_observed") == []
    assert "hidden" not in repr(events)


@pytest.mark.asyncio
@pytest.mark.parametrize("proven", [True, False])
async def test_trace_uncertain_after_backend_failure_never_retires_on_late_result(proven):
    from pycompute_guard._scheduler import _ClaimPhase, _RetirementProof

    class Retirement(Fake):
        def shutdown(self):
            super().shutdown()
            return proven

    fake = Retirement(slots=2, queue=1)
    fake.retire.clear()
    guard, trace = instrument(fake)
    await guard.start()
    a = asyncio.create_task(request(guard, 50, 50))
    b = asyncio.create_task(request(guard, 51, 51))
    await until(lambda: len(fake.submissions) == 2 and not guard._busy)
    records = tuple(guard._active)
    queued = asyncio.create_task(request(guard, 52, 52))
    await until(lambda: len(guard._waiting) == 1)
    try:
        fake.submissions[0][1].cancel()  # unsolicited backend cancellation
        for task in (a, b, queued):
            with pytest.raises(UnavailableError):
                await task
        fake.finish(1)  # late successful notification during FAILED
        await asyncio.sleep(0)
        await until(lambda: fake.shutdown_count == 1)
        assert len(guard._active) == 2
        assert all(r.phase is _ClaimPhase.UNCERTAIN and r.retirement is None for r in records)
    finally:
        fake.retire.set()
    if proven:
        await guard.close()
        assert all(r.phase is _ClaimPhase.RELEASED
                   and r.retirement is _RetirementProof.GENERATION_TERMINATED for r in records)
    else:
        with pytest.raises(ShutdownError):
            await guard.close()
        assert all(r.phase is _ClaimPhase.UNCERTAIN and r.retirement is None for r in records)
    events = trace.drain()
    waiting, active, pending = replay(events, slots=2, queue=1)
    assert not waiting and not pending and len(active) == (0 if proven else 2)
    for request_id in (50, 51):
        assert reasons(events, request_id, "uncertain") == [None]
        assert reasons(events, request_id, "retire") == (
            ["generation_retirement"] if proven else []
        )
    assert reasons(events, 51, "backend_observed") == ["success"]
    assert any(e.event == ("shutdown_proven" if proven else "shutdown_unproven") for e in events)


@pytest.mark.asyncio
async def test_trace_ambiguous_submission_keeps_reservation():
    class Ambiguous(Fake):
        def submit(self, fn, args, kwargs):
            super().submit(fn, args, kwargs)
            raise RuntimeError("hidden")

        def shutdown(self):
            return False

    fake = Ambiguous()
    guard, trace = instrument(fake)
    await guard.start()
    with pytest.raises(UnavailableError):
        await request(guard, 60, 60)
    with pytest.raises(ShutdownError):
        await guard.close()
    events = trace.drain()
    assert len(fake.submissions) == 1
    _, active, _ = replay(events, slots=1, queue=1)
    assert len(active) == 1
    assert reasons(events, 60, "submit_ack") == ["unavailable"]
    assert reasons(events, 60, "uncertain") == [None]
    assert reasons(events, 60, "retire") == []


@pytest.mark.asyncio
async def test_trace_bounded_drain_redaction_and_disabled(monkeypatch):
    fake = Fake()
    guard, trace = instrument(fake, capacity=2)
    async with guard:
        startup = trace.drain()
        assert len(startup) == 2
        task = asyncio.create_task(request(guard, "secret correlation", "secret payload"))
        await until(lambda: len(fake.submissions) == 1)
        fake.finish(0)
        assert await task == "secret payload"
        batch = trace.drain()
        assert len(batch) == 2 and trace.dropped > 0
        assert all(e.request_id is None for e in batch)
        assert "secret" not in repr(batch)
        drops = trace.dropped
    tail = trace.drain()
    assert len(tail) <= 2 and tail[0].sequence > batch[-1].sequence + 1
    assert trace.dropped >= drops
    assert trace.drain() == []

    def forbidden(_):
        raise AssertionError("disabled trace should not capture request IDs")

    monkeypatch.setattr(_GuardTrace, "_new_attempt", forbidden)
    fake = Fake()
    guard = ComputeGuard()
    guard._executor = fake
    async with guard:
        task = asyncio.create_task(request(guard, 7, 7))
        await until(lambda: len(fake.submissions) == 1)
        assert all(r.trace_key is None for r in guard._active)
        fake.finish(0)
        assert await task == 7
    assert guard._trace is None


def real_block(marker):
    """Worker-side marker independently witnesses real invocation."""
    path = Path(marker)
    path.write_text(str(os.getpid()))
    release = path.with_suffix(".release")
    deadline = time.monotonic() + 10
    while not release.exists() and time.monotonic() < deadline:
        time.sleep(.01)
    return os.getpid()


@pytest.mark.asyncio
async def test_trace_real_spawn_running_abandonment(tmp_path):
    before = {p.pid for p in multiprocessing.active_children()}
    guard, trace = instrument(config=GuardConfig(max_workers=1, max_queue=0))
    marker = tmp_path / "worker"
    async with asyncio.timeout(15):
        async with guard:
            a = asyncio.create_task(request(guard, 70, str(marker), fn=real_block))
            try:
                await until(lambda: marker.exists() and marker.read_text())
                assert int(marker.read_text()) != os.getpid()
                a.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await a
                with pytest.raises(OverloadedError):
                    await request(guard, 71, 71)
                assert len(guard._active) == 1
            finally:
                marker.with_suffix(".release").touch()
                await asyncio.gather(a, return_exceptions=True)
            await until(lambda: not guard._active)
            assert await request(guard, 72, 72) == 72
    events = trace.drain()
    assert replay(events, slots=1, queue=0) == (set(), set(), set())
    assert reasons(events, 70, "deliver") == ["cancelled"]
    assert reasons(events, 70, "retire") == ["backend_completion"]
    assert reasons(events, 71, "reject") == ["overloaded"]
    assert reasons(events, 72, "deliver") == ["success"]
    assert {p.pid for p in multiprocessing.active_children()} <= before


@pytest.mark.asyncio
async def test_trace_control_lane_dispatch_failure_before_take(monkeypatch):
    fake = Fake()
    guard, trace = instrument(fake)
    await guard.start()
    original = guard._lane.submit
    failed = False

    def fail_once(fn, *args, **kwargs):
        nonlocal failed
        if not failed:
            failed = True
            raise RuntimeError("private lane error")
        return original(fn, *args, **kwargs)

    monkeypatch.setattr(guard._lane, "submit", fail_once)
    with pytest.raises(SubmissionError):
        await request(guard, 80, 80)
    await guard.close()
    events = trace.drain()
    assert replay(events, slots=1, queue=1) == (set(), set(), set())
    assert reasons(events, 80, "dispatch_failed") == ["withdrawn"]
    assert reasons(events, 80, "retire") == ["command_withdrawal"]
    assert not reasons(events, 80, "submit_ack")
    assert not reasons(events, 80, "uncertain")
    assert not fake.submissions


@pytest.mark.asyncio
async def test_trace_cancellation_in_delivery_to_caller_gap():
    fake = RegisteredFake()
    guard, trace = instrument(fake)
    async with guard:
        task = asyncio.create_task(request(guard, 81, 81))
        # Submit acknowledgement may already have reached the owner while
        # the lane is still registering its callback. Wait for the callback
        # registration barrier so completion schedules outcome first.
        await until(fake.registered.is_set)
        # Future completion schedules the owner outcome before cancellation.
        # Cancellation is applied before the shield can resume the caller.
        fake.finish(0)
        asyncio.get_running_loop().call_soon(task.cancel)
        with pytest.raises(asyncio.CancelledError):
            await task
    events = trace.drain()
    assert replay(events, slots=1, queue=1) == (set(), set(), set())
    assert reasons(events, 81, "deliver") == ["success"]
    assert reasons(events, 81, "abandon") == ["already_delivered"]
    assert reasons(events, 81, "retire") == ["backend_completion"]


@pytest.mark.asyncio
async def test_trace_backend_future_already_done_at_callback_registration():
    class Completed(Fake):
        def submit(self, fn, args, kwargs):
            future = super().submit(fn, args, kwargs)
            self.finish(0)
            assert future.done()
            return future

    guard, trace = instrument(Completed())
    async with guard:
        assert await request(guard, 82, 82) == 82
    events = trace.drain()
    assert replay(events, slots=1, queue=1) == (set(), set(), set())
    assert [e.event for e in by_request(events, 82)] == [
        "admit_reserved", "dispatch", "handoff", "submit_ack",
        "backend_observed", "retire", "deliver"
    ]


@pytest.mark.asyncio
async def test_trace_lane_deadline_recheck_prevents_submission(monkeypatch):
    fake = Fake()
    guard, trace = instrument(fake)
    owner = threading.get_ident()
    loop = asyncio.get_running_loop()
    original = loop.time
    lane_reads = 0
    offset = 0

    def clock():
        nonlocal lane_reads, offset
        if threading.get_ident() != owner:
            lane_reads += 1
            # First read is the actual lock-protected handoff timestamp.
            # Move the clock past the deadline before the lane's next
            # clock read. No timing-only sleep or worker scheduling race.
            if lane_reads == 2:
                offset = 20
        return original() + offset

    async with guard:
        monkeypatch.setattr(loop, "time", clock)
        with pytest.raises(ResponseTimeoutError):
            await request(guard, 83, 83, options=RunOptions(response_timeout=10))
        await until(lambda: not guard._active)
        assert not fake.submissions
    events = trace.drain()
    assert replay(events, slots=1, queue=1) == (set(), set(), set())
    assert reasons(events, 83, "submit_ack") == ["response_timeout"]
    assert reasons(events, 83, "retire") == ["submit_rejected"]
    assert reasons(events, 83, "deliver") == ["response_timeout"]
