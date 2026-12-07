"""Fixed-seed, bounded benign ownership sequences, with independent expectations."""
import asyncio
import random
from collections import Counter, deque

import pytest

from pycompute_guard import (
    ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError,
    ResponseTimeoutError, RunOptions,
)
from pycompute_guard._trace import _GuardTrace
from test_engine import RetainedBackend, _e13_cleanup, _e13_result, identity, until
from test_guard_trace import replay


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", range(10))
async def test_seeded_ownership_model(seed):
    """Run 1,000 generated transactions against distinct caller/work ledgers.

    Each action completes its owner transaction and backend acknowledgement
    before checking identities; the separate barrier tests cover interleavings
    inside those transactions. A deadline is made elapsed in the owner loop,
    not by waiting on a wall-clock sleep. Pytest includes the seed in node IDs.
    """
    rng = random.Random(seed)
    slots, queue = 2, seed % 4
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    backend = RetainedBackend(slots, queue)
    guard._executor = backend
    trace = _GuardTrace(30000)
    guard._trace = trace
    active = []  # accepted work, including abandoned callers
    waiting = deque()  # FIFO eligible callers
    live = set()  # caller still expects an outcome, independent of ownership
    tasks = {}
    submitted = []  # exact expected submission order, never duplicated
    counts = Counter()
    start = asyncio.create_task(guard.start())
    step = -1

    def backend_entries():
        with backend.lock:
            return [(work_id, args[0]) for work_id, (_, args, _) in backend.work.items()]

    def records(mapping):
        return [record.args[0] for record in mapping]

    def model_promote():
        if waiting and len(active) < slots:
            value = waiting.popleft()
            active.append(value)
            submitted.append(value)

    async def check():
        expected_work = [(i, value) for i, value in enumerate(submitted) if value in active]
        await until(lambda: not guard._busy and records(guard._active) == active
                    and backend_entries() == expected_work)
        assert records(guard._waiting) == list(waiting)
        assert len(active) <= slots and len(waiting) <= queue
        assert len(active) + len(waiting) <= slots + queue
        assert not guard._pending and guard._command is None
        assert backend.snapshot() == (
            tuple(i for i, _ in expected_work), sum(len(v) for _, v in expected_work),
            len(submitted), 0,
        )
        assert all(not tasks[value].done() for value in live)
        assert all(tasks[value].done() for value in tasks.keys() - live)
        if not live:
            assert guard._timer is None and guard._timer_token is None

    async def retire(value):
        backend.retire_one(submitted.index(value))
        active.remove(value)
        if value in live:
            assert await _e13_result(tasks[value]) == value
            live.remove(value)
        model_promote()

    async def cancel(value):
        task = tasks[value]
        task.cancel()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await _e13_result(task)
        live.remove(value)
        if value in waiting:
            waiting.remove(value)

    async def expire(value, *, queued_deadline):
        mapping = guard._waiting if value in waiting else guard._active
        record = next(r for r in mapping if r.args[0] == value)
        now = asyncio.get_running_loop().time()
        if queued_deadline:
            record.queue_deadline = now
            error = QueueTimeoutError
        else:
            record.response_deadline = now
            error = ResponseTimeoutError
        guard._advance()
        with pytest.raises(error):
            await _e13_result(tasks[value])
        live.remove(value)
        if value in waiting:
            waiting.remove(value)

    try:
        await _e13_result(start)
        for step in range(1000):
            # Select from model state, never from what the guard admitted.
            active_live = [v for v in active if v in live]
            abandoned = [v for v in active if v not in live]
            actions = ["admit"] * 4
            if active:
                actions += ["retire"] * 3
            if active_live:
                actions += ["cancel_active", "response_active"]
            if waiting:
                actions += ["cancel_waiting", "queue_expiry", "response_waiting"]
            if abandoned:
                actions += ["duplicate_abandon"]
            action = rng.choice(actions)
            counts[action] += 1
            if action == "admit":
                value = step.to_bytes(8, "big")
                task = asyncio.create_task(guard.run_with(
                    RunOptions(queue_timeout=3600, response_timeout=3600), identity, value,
                ))
                tasks[value] = task
                if len(active) < slots:
                    active.append(value)
                    submitted.append(value)
                    live.add(value)
                elif len(waiting) < queue:
                    waiting.append(value)
                    live.add(value)
                    await until(lambda: records(guard._waiting) == list(waiting))
                else:
                    with pytest.raises(OverloadedError):
                        await _e13_result(task)
                    counts["overload"] += 1
            elif action == "retire":
                await retire(rng.choice(active))
            elif action == "cancel_active":
                await cancel(rng.choice(active_live))
            elif action == "cancel_waiting":
                await cancel(rng.choice(list(waiting)))
            elif action == "response_active":
                await expire(rng.choice(active_live), queued_deadline=False)
            elif action in ("queue_expiry", "response_waiting"):
                await expire(rng.choice(list(waiting)), queued_deadline=action == "queue_expiry")
            elif action == "duplicate_abandon":
                value = rng.choice(abandoned)
                record = next(r for r in guard._active if r.args[0] == value)
                guard._abandon(record)
            else:
                raise AssertionError(action)
            await check()
        assert sum(counts.values()) - counts["overload"] == 1000
        for action in ("admit", "retire", "cancel_active", "response_active",
                       "duplicate_abandon", "overload"):
            assert counts[action] > 0, action
        if queue:
            for action in ("cancel_waiting", "queue_expiry", "response_waiting"):
                assert counts[action] > 0, action
        while active:
            await retire(active[0])
            await check()
        assert not live and not waiting
    except Exception as exc:
        exc.add_note(f"seed={seed}, generated transaction={step}, counts={dict(counts)}")
        raise
    finally:
        await _e13_cleanup(guard, backend, [start, *tasks.values()])
    assert backend.joined and backend.shutdown_count == 1
    assert backend.snapshot() == ((), 0, len(submitted), 0)
    assert guard.state == "closed"
    assert not guard._active and not guard._waiting and guard._timer is None
    assert trace.dropped == 0
    assert replay(trace.drain(), slots=slots, queue=queue) == (set(), set(), set())


def unserializable_exception():
    # Lambda state on a standard exception cannot be pickled. This is an
    # exception-serialization error, not an argument or result failure.
    error = ValueError("private test exception")
    error.callback = lambda: None
    raise error


@pytest.mark.asyncio
async def test_real_spawn_exception_serialization_and_closure_rejection():
    import multiprocessing
    import os

    from pycompute_guard import InvalidCallableError, SerializationError

    before = {p.pid for p in multiprocessing.active_children()}
    guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=0))
    async with asyncio.timeout(15):
        async with guard:
            worker = await guard.run(os.getpid)
            assert worker != os.getpid()
            with pytest.raises(SerializationError) as failure:
                await guard.run(unserializable_exception)
            assert failure.value.stage == "exception"
            assert not guard._active
            assert guard.state == "ready"

            value = 42

            def closure():
                return value

            with pytest.raises(InvalidCallableError):
                await guard.run(closure)
            assert not guard._active
            assert await guard.run(os.getpid) == worker
    assert guard.state == "closed"
    assert not guard._active and not guard._waiting and guard._timer is None
    assert {p.pid for p in multiprocessing.active_children()} <= before


@pytest.mark.asyncio
async def test_foreign_event_loop_cannot_run_or_close_guard():
    from pycompute_guard import LifecycleError

    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    backend = RetainedBackend(1, 1)
    guard._executor = backend

    async def foreign():
        with pytest.raises(LifecycleError):
            await guard.run(identity, b"foreign")
        with pytest.raises(LifecycleError):
            await guard.close()

    start = asyncio.create_task(guard.start())
    try:
        await _e13_result(start)
        task = asyncio.create_task(guard.run(identity, b"owner"))
        await until(lambda: backend.snapshot()[2] == 1 and not guard._busy)
        foreign_task = asyncio.create_task(asyncio.to_thread(asyncio.run, foreign()))
        await _e13_result(foreign_task)
        assert guard.state == "ready"
        assert not task.done()
        assert len(guard._active) == 1 and not guard._waiting
        assert backend.snapshot() == ((0,), len(b"owner"), 1, 0)
        backend.retire_one(0)
        assert await _e13_result(task) == b"owner"
    finally:
        await _e13_cleanup(guard, backend, [start, *([task] if 'task' in locals() else [])])
    assert backend.joined and backend.shutdown_count == 1
    assert not guard._active and guard.state == "closed"
