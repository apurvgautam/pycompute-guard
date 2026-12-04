import asyncio
import threading
from concurrent.futures import Future
from dataclasses import replace

import pytest

from pycompute_guard import (
    ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError,
    ResponseTimeoutError, RunOptions, UnavailableError, WorkerError,
    inspect_resources,
)
from pycompute_guard._executor import Outcome
import pickle


def identity(value):
    return value


class Fake:
    def __init__(self, slots=1, queue=1):
        self.slots = slots
        self.queue = queue
        self.report = None
        self.submissions = []
        self.retire = threading.Event()
        self.retire.set()
        self.shutdown_count = 0

    def start(self, config):
        self.report = inspect_resources(GuardConfig(max_workers=1, max_queue=0))
        self.report = replace(self.report,
            budget=replace(self.report.budget, max_workers=self.slots, max_queue=self.queue))
        return self.report

    def submit(self, fn, args, kwargs):
        future = Future()
        self.submissions.append((args, future))
        return future

    def shutdown(self):
        self.shutdown_count += 1
        assert self.retire.wait(5)
        return True

    def finish(self, n):
        self.submissions[n][1].set_result(Outcome("success", pickle.dumps(self.submissions[n][0][0])))


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.001)


@pytest.mark.asyncio
async def test_fifo_saturation_and_abandonment():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake(2, 3)
    guard._executor = fake
    await guard.start()
    tasks = [asyncio.create_task(guard.run(identity, i)) for i in range(5)]
    await until(lambda: len(fake.submissions) == 2 and len(guard._waiting) == 3)
    for i in range(100):
        with pytest.raises(OverloadedError):
            await guard.run(identity, i)
    tasks[0].cancel()
    tasks[0].cancel()
    with pytest.raises(asyncio.CancelledError):
        await tasks[0]
    assert len(guard._active) == 2
    assert not fake.submissions[0][1].cancelled()
    tasks[3].cancel()
    with pytest.raises(asyncio.CancelledError):
        await tasks[3]
    fake.finish(0)
    await until(lambda: len(fake.submissions) == 3)
    assert fake.submissions[2][0] == (2,)
    fake.finish(1)
    await until(lambda: len(fake.submissions) == 4)
    assert fake.submissions[3][0] == (4,)
    fake.finish(2)
    fake.finish(3)
    assert await asyncio.gather(tasks[1], tasks[2], tasks[4]) == [1, 2, 4]
    await guard.close()
    assert guard.state == "closed"
    assert fake.shutdown_count == 1


@pytest.mark.asyncio
async def test_deadlines_close_and_failure_retirement():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake()
    fake.retire.clear()
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run_with(RunOptions(response_timeout=.05), identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    with pytest.raises(QueueTimeoutError):
        await guard.run_with(RunOptions(queue_timeout=0, response_timeout=0), identity, 2)
    with pytest.raises(ResponseTimeoutError):
        await first
    assert len(guard._active) == 1
    waiting = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._waiting) == 1)
    fake.submissions[0][1].cancel()
    with pytest.raises(UnavailableError):
        await waiting
    assert guard.state == "failed"
    assert len(guard._active) == 1
    close = asyncio.create_task(guard.close())
    await until(lambda: fake.shutdown_count == 1)
    close.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close
    assert guard.state == "failed"
    fake.retire.set()
    await guard.close()
    assert guard.state == "closed"
    assert not guard._active


@pytest.mark.asyncio
async def test_queue_expiry_and_zero_waiting():
    guard = ComputeGuard()
    fake = Fake(1, 0)
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    with pytest.raises(OverloadedError):
        await guard.run_with(RunOptions(response_timeout=0), identity, 2)
    fake.finish(0)
    assert await first == 1
    await guard.close()


@pytest.mark.asyncio
async def test_inflight_submission_and_pending_withdrawal():
    class Blocked(Fake):
        def __init__(self):
            super().__init__(2, 0)
            self.entered = threading.Event()
            self.release = threading.Event()

        def submit(self, fn, args, kwargs):
            self.entered.set()
            assert self.release.wait(5)
            return super().submit(fn, args, kwargs)

    guard = ComputeGuard()
    fake = Blocked()
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(fake.entered.is_set)
    second = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._pending) == 1)
    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    assert len(guard._active) == 1
    third = asyncio.create_task(guard.run(identity, 3))
    await until(lambda: len(guard._pending) == 1)
    for i in range(100):
        with pytest.raises(OverloadedError):
            await guard.run(identity, i)
    fake.release.set()
    await until(lambda: len(fake.submissions) == 2)
    assert [entry[0] for entry in fake.submissions] == [(1,), (3,)]
    fake.finish(0)
    fake.finish(1)
    assert await third == 3
    await guard.close()


@pytest.mark.asyncio
async def test_graceful_close_aborts_queue_but_drains_active():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake()
    fake.retire.clear()
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    second = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._waiting) == 1)
    close = asyncio.create_task(guard.close())
    await until(lambda: fake.shutdown_count == 1)
    with pytest.raises(UnavailableError):
        await second
    assert guard.state == "closing"
    assert not first.done()
    close2 = asyncio.create_task(guard.close())
    fake.finish(0)
    assert await first == 1
    fake.retire.set()
    await asyncio.gather(close, close2)
    assert fake.shutdown_count == 1


@pytest.mark.asyncio
async def test_close_while_starting_and_cancelled_close_waiter():
    class StartupBlocked(Fake):
        def __init__(self):
            super().__init__()
            self.entered = threading.Event()
            self.release = threading.Event()

        def start(self, config):
            self.entered.set()
            assert self.release.wait(5)
            return super().start(config)

    guard = ComputeGuard()
    fake = StartupBlocked()
    guard._executor = fake
    start = asyncio.create_task(guard.start())
    await until(fake.entered.is_set)
    close = asyncio.create_task(guard.close())
    await until(lambda: guard.state == "closing")
    close.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close
    with pytest.raises(UnavailableError):
        await guard.run(identity, 1)
    fake.release.set()
    with pytest.raises(UnavailableError):
        await start
    await guard.close()
    assert guard.state == "closed"
    assert fake.shutdown_count == 1


@pytest.mark.asyncio
async def test_ambiguous_submission_failed_retains_slot_on_unproven_join():
    from pycompute_guard import ShutdownError

    class Ambiguous(Fake):
        def submit(self, fn, args, kwargs):
            super().submit(fn, args, kwargs)
            raise RuntimeError("submission acceptance is unknown")

        def shutdown(self):
            return False

    guard = ComputeGuard()
    fake = Ambiguous()
    guard._executor = fake
    await guard.start()
    with pytest.raises(UnavailableError):
        await guard.run(identity, 1)
    with pytest.raises(ShutdownError):
        await guard.close()
    assert guard.state == "failed"
    assert len(guard._active) == 1
    with pytest.raises(UnavailableError):
        await guard.run(identity, 2)


@pytest.mark.asyncio
async def test_failed_context_entry_cancellation_waits_for_retirement():
    class FailingStartup(Fake):
        def start(self, config):
            super().start(config)
            raise RuntimeError("private startup failure")

    guard = ComputeGuard()
    fake = FailingStartup()
    fake.retire.clear()
    guard._executor = fake
    entering = asyncio.create_task(guard.__aenter__())
    try:
        await until(lambda: fake.shutdown_count == 1)
        entering.cancel()
        await asyncio.sleep(0)
        entering.cancel()
        await asyncio.sleep(0)
        assert not entering.done()
        assert guard.state == "failed"
    finally:
        fake.retire.set()
    with pytest.raises(asyncio.CancelledError):
        await entering
    assert guard.state == "closed"
    assert fake.shutdown_count == 1


@pytest.mark.asyncio
async def test_lane_constructor_failure_sanitized_and_close_safe(monkeypatch):
    import pycompute_guard.guard as module
    from pycompute_guard import LifecycleError

    def fail(**kwargs):
        raise OSError("private constructor details")

    monkeypatch.setattr(module, "ThreadPoolExecutor", fail)
    guard = ComputeGuard()
    with pytest.raises(UnavailableError) as exc:
        await guard.__aenter__()
    assert "private" not in str(exc.value)
    assert guard.state == "closed"
    await guard.close()
    with pytest.raises(LifecycleError):
        await guard.start()


def test_launcher_startup_mismatch_invalidates_budget(monkeypatch):
    import pycompute_guard._executor as module
    from pycompute_guard import ConfigurationError

    before = module.Context(frozenset({0}), "initial", ("mount", "cgroup"), "fair_verified")
    after = replace(before, membership="different")
    contexts = iter((before, after))
    monkeypatch.setattr(module, "context", lambda: next(contexts))
    executor = module.Executor()
    with pytest.raises(ConfigurationError) as exc:
        executor.start(GuardConfig(max_workers=1))
    report = exc.value.report
    assert report.context == "startup"
    assert report.launcher_verification == "mismatch"
    assert report.worker_verification == "not_checked"
    assert report.budget is None
    assert executor.pool is None


@pytest.mark.asyncio
async def test_runtime_worker_mismatch_preserves_slots_and_invalidates_report():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake(2, 1)
    fake.retire.clear()
    guard._executor = fake
    await guard.start()
    first, second = (asyncio.create_task(guard.run(identity, value)) for value in (1, 2))
    await until(lambda: len(fake.submissions) == 2)
    queued = asyncio.create_task(guard.run(identity, 3))
    await until(lambda: len(guard._waiting) == 1)
    try:
        fake.submissions[0][1].set_result(Outcome("mismatch"))
        for task in (first, second, queued):
            with pytest.raises(UnavailableError) as exc:
                await task
            assert exc.value.report.budget is None
            assert exc.value.report.worker_verification == "mismatch"
        assert guard.state == "failed"
        assert len(guard._active) == 2
        fake.submissions[1][1].set_result(Outcome("success", pickle.dumps(2), pid=12345, verified=True))
        await asyncio.sleep(0)
        assert guard.resources.budget is None
        assert guard.resources.worker_verification == "mismatch"
        assert len(guard._active) == 2
        with pytest.raises(UnavailableError):
            await guard.run(identity, 4)
    finally:
        fake.retire.set()
        await guard.close()
    assert not guard._active


@pytest.mark.asyncio
async def test_runtime_launcher_mismatch_invalidates_report():
    from pycompute_guard._executor import LauncherMismatch

    class ChangedLauncher(Fake):
        def submit(self, fn, args, kwargs):
            raise LauncherMismatch(replace(self.report, context="startup",
                                           launcher_verification="mismatch", budget=None))

    guard = ComputeGuard()
    fake = ChangedLauncher()
    fake.retire.clear()
    guard._executor = fake
    await guard.start()
    try:
        with pytest.raises(UnavailableError) as exc:
            await guard.run(identity, 1)
        assert exc.value.report.budget is None
        assert exc.value.report.launcher_verification == "mismatch"
        assert len(guard._active) == 1
    finally:
        fake.retire.set()
        await guard.close()


@pytest.mark.asyncio
async def test_positive_queue_deadline_releases_only_waiting_entry():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake(1, 1)
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    with pytest.raises(QueueTimeoutError):
        await guard.run_with(RunOptions(queue_timeout=.01), identity, 2)
    assert len(guard._active) == 1
    assert not guard._waiting
    next_task = asyncio.create_task(guard.run(identity, 3))
    await until(lambda: len(guard._waiting) == 1)
    fake.finish(0)
    await until(lambda: len(fake.submissions) == 2)
    fake.finish(1)
    assert await asyncio.gather(first, next_task) == [1, 3]
    await guard.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("queue_offset,response_offset,error", [
    (0, 0, QueueTimeoutError),
    (0, -1, ResponseTimeoutError),
    (-1, 0, QueueTimeoutError),
    (1, 0, ResponseTimeoutError),
])
async def test_graceful_close_delivers_elapsed_deadline_before_unavailable(queue_offset, response_offset, error):
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake()
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    waiter = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._waiting) == 1)
    record = next(iter(guard._waiting))
    now = asyncio.get_running_loop().time()
    # No timer is scheduled for these injected deadlines. Close must check
    # elapsed deadlines itself rather than rely on a preceding timer callback.
    record.queue_deadline = now + queue_offset
    record.response_deadline = now + response_offset
    fake.finish(0)
    await guard.close()
    with pytest.raises(error):
        await waiter
    assert await first == 1


@pytest.mark.asyncio
async def test_exact_deadline_at_promotion_prevents_submission():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake(1, 2)
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    expired = asyncio.create_task(guard.run(identity, 2))
    successor = asyncio.create_task(guard.run(identity, 3))
    await until(lambda: len(guard._waiting) == 2)
    record = next(iter(guard._waiting))
    record.queue_deadline = asyncio.get_running_loop().time()
    fake.finish(0)
    with pytest.raises(QueueTimeoutError):
        await expired
    await until(lambda: len(fake.submissions) == 2)
    assert fake.submissions[1][0] == (3,)
    fake.finish(1)
    assert await asyncio.gather(first, successor) == [1, 3]
    await guard.close()


@pytest.mark.asyncio
async def test_immediate_backend_completion_and_slot_reuse():
    class Immediate(Fake):
        def submit(self, fn, args, kwargs):
            future = super().submit(fn, args, kwargs)
            future.set_result(Outcome("success", pickle.dumps(args[0])))
            return future

    guard = ComputeGuard()
    fake = Immediate(1, 0)
    guard._executor = fake
    await guard.start()
    for value in range(100):
        assert await guard.run(identity, value) == value
        assert not guard._active
        assert not guard._pending
    await guard.close()
    assert len(fake.submissions) == 100


@pytest.mark.asyncio
async def test_promotion_before_queue_deadline_disarms_queue_timeout():
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake(1, 1)
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    second = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._waiting) == 1)
    record = next(iter(guard._waiting))
    record.queue_deadline = asyncio.get_running_loop().time() + 100
    fake.finish(0)
    await until(lambda: len(fake.submissions) == 2)
    record.queue_deadline = asyncio.get_running_loop().time()
    guard._advance()
    assert not second.done()
    fake.finish(1)
    assert await asyncio.gather(first, second) == [1, 2]
    await guard.close()


@pytest.mark.asyncio
async def test_close_pending_dispatch_checks_response_deadline():
    class Blocked(Fake):
        def __init__(self):
            super().__init__(2, 0)
            self.entered = threading.Event()
            self.release = threading.Event()

        def submit(self, fn, args, kwargs):
            self.entered.set()
            assert self.release.wait(5)
            return super().submit(fn, args, kwargs)

    guard = ComputeGuard()
    fake = Blocked()
    fake.retire.clear()
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(fake.entered.is_set)
    second = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: len(guard._pending) == 1)
    record = next(iter(guard._pending))
    record.response_deadline = asyncio.get_running_loop().time()
    closing = asyncio.create_task(guard.close())
    try:
        with pytest.raises(ResponseTimeoutError):
            await second
        assert len(guard._active) == 1
        assert not guard._pending
        fake.release.set()
        await until(lambda: len(fake.submissions) == 1)
        fake.finish(0)
        assert await first == 1
    finally:
        fake.release.set()
        fake.retire.set()
        await closing
    assert len(fake.submissions) == 1
    assert guard.state == "closed"


@pytest.mark.asyncio
async def test_failed_startup_without_cancellation_joins_before_return():
    class Failed(Fake):
        def start(self, config):
            super().start(config)
            raise OSError("private startup information")

    guard = ComputeGuard()
    fake = Failed()
    fake.retire.clear()
    guard._executor = fake
    entering = asyncio.create_task(guard.__aenter__())
    try:
        await until(lambda: fake.shutdown_count == 1)
        assert not entering.done()
        assert guard.state == "failed"
    finally:
        fake.retire.set()
    with pytest.raises(UnavailableError) as exc:
        await entering
    assert "private" not in str(exc.value)
    assert guard.state == "closed"


@pytest.mark.asyncio
@pytest.mark.parametrize("worker_first", [True, False])
async def test_concurrent_launcher_and_worker_mismatches_merge_owner_evidence(worker_first):
    from pycompute_guard import ResourceWarning
    from pycompute_guard._executor import LauncherMismatch

    class RacingMismatch(Fake):
        def __init__(self):
            super().__init__(2, 0)
            self.entered = threading.Event()
            self.release = threading.Event()

        def submit(self, fn, args, kwargs):
            if not self.submissions:
                return super().submit(fn, args, kwargs)
            stale = replace(
                self.report, budget=None, launcher_verification="mismatch",
                worker_context=replace(self.report.worker_context,
                                       launcher_reasons=("launcher_context_mismatch",)),
            )
            self.entered.set()
            assert self.release.wait(5)
            raise LauncherMismatch(stale)

    guard = ComputeGuard()
    fake = RacingMismatch()
    fake.retire.clear()
    guard._executor = fake
    await guard.start()
    # An independently newer owner snapshot must not be replaced by the
    # lane's stale report even if its mismatch acknowledgement arrives last.
    updated_warning = ResourceWarning(code="newer_observation", message="Newer owner evidence.")
    updated_observation = replace(guard.resources.observations[0], id="newer_owner_observation")
    guard._resources = replace(
        guard.resources,
        warnings=guard.resources.warnings + (updated_warning,),
        observations=guard.resources.observations + (updated_observation,),
        worker_context=replace(guard.resources.worker_context,
                               initial_checked=2, replacement_checked=1),
    )
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    second = asyncio.create_task(guard.run(identity, 2))
    await until(fake.entered.is_set)
    try:
        if worker_first:
            fake.submissions[0][1].set_result(Outcome("mismatch"))
            await until(lambda: guard.resources.worker_verification == "mismatch")
            assert guard.resources.launcher_verification != "mismatch"
            assert len(guard._active) == 2
            fake.release.set()
        else:
            fake.release.set()
            await until(lambda: guard.resources.launcher_verification == "mismatch")
            assert guard.resources.worker_verification != "mismatch"
            assert len(guard._active) == 2
            fake.submissions[0][1].set_result(Outcome("mismatch"))
        await until(lambda: guard.resources.launcher_verification == "mismatch"
                    and guard.resources.worker_verification == "mismatch")
        report = guard.resources
        assert report.budget is None
        assert report.worker_context.launcher_reasons == ("launcher_context_mismatch",)
        assert report.worker_context.worker_reasons == ("worker_context_mismatch",)
        assert report.worker_context.initial_checked == 2
        assert report.worker_context.replacement_checked == 1
        assert updated_warning in report.warnings
        assert updated_observation in report.observations
        assert guard.state == "failed"
        assert len(guard._active) == 2
        for task in (first, second):
            with pytest.raises(UnavailableError):
                await task
        with pytest.raises(UnavailableError) as exc:
            await guard.run(identity, 3)
        assert exc.value.report == report
    finally:
        fake.release.set()
        fake.retire.set()
        await guard.close()
        await asyncio.gather(first, second, return_exceptions=True)
    assert guard.resources == report
    assert not guard._active


@pytest.mark.asyncio
@pytest.mark.parametrize("queued", [True, False], ids=["queue", "response"])
async def test_early_timer_fire_rearms_exact_deadline(monkeypatch, queued):
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    fake = Fake(1, 1)
    guard._executor = fake
    await guard.start()
    first = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1 and not guard._busy)
    second = None
    if queued:
        second = asyncio.create_task(guard.run(identity, 2))
        await until(lambda: len(guard._waiting) == 1)
        record = next(iter(guard._waiting))
    else:
        record = next(iter(guard._active))

    loop = asyncio.get_running_loop()
    clock = loop.time()
    deadline = clock + 10
    if queued:
        record.queue_deadline = deadline
    else:
        record.response_deadline = deadline

    scheduled = []

    class Timer:
        def __init__(self, when, callback, args):
            self.target = when
            self.callback = callback
            self.args = args
            self.cancelled = False

        def when(self):
            return self.target

        def cancel(self):
            self.cancelled = True

        def fire(self):
            self.callback(*self.args)

    def call_at(when, callback, *args):
        timer = Timer(when, callback, args)
        scheduled.append(timer)
        return timer

    # Intercept only synchronous scheduler transactions; no real event loop
    # iteration or sleep depends on the artificial clock/scheduled handles.
    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: clock)
        patch.setattr(loop, "call_at", call_at)
        guard._advance()
        original = guard._timer
        assert original.when() == deadline
        assert len(scheduled) == 1

        clock = deadline - .001
        original.fire()
        replacement = guard._timer
        assert replacement is not original
        assert replacement.when() == deadline
        assert len(scheduled) == 2
        assert not record.result.done()

        # An obsolete notification must not clear a newer live timer.
        original.fire()
        assert guard._timer is replacement
        assert len(scheduled) == 2

        # Cancellation explicitly invalidates the token as well, even if a
        # canceled callback has already been moved to the loop's ready queue.
        guard._cancel_timer()
        assert replacement.cancelled
        guard._advance()
        latest = guard._timer
        assert latest is not replacement
        assert latest.when() == deadline
        replacement.fire()
        assert guard._timer is latest
        assert len(scheduled) == 3

        clock = deadline
        latest.fire()
        assert record.result.done()
        assert guard._timer is None
        assert guard._timer_token is None
        assert len(scheduled) == 3
        assert len(guard._active) == 1
        if queued:
            assert not guard._waiting

    if queued:
        with pytest.raises(QueueTimeoutError):
            await second
        fake.finish(0)
        assert await first == 1
    else:
        with pytest.raises(ResponseTimeoutError):
            await first
        assert len(guard._active) == 1
        fake.finish(0)
        await until(lambda: not guard._active)
    await guard.close()


class RetainedBackend(Fake):
    """Independent backend work/payload ledger, not a view of guard slots.

    Ordinary cancellation deliberately leaves entries in this ledger until the
    backend explicitly retires a work item or confirms generation shutdown.
    """

    def __init__(self, slots=2, queue=3):
        super().__init__(slots, queue)
        self.retire.clear()
        self.lock = threading.Lock()
        self.work = {}
        self.submitted = 0
        self.cancel_attempts = 0
        self.peak_work = 0
        self.peak_payload = 0
        self.joined = False

    def submit(self, fn, args, kwargs):
        backend = self

        class TrackedFuture(Future):
            def cancel(self):
                with backend.lock:
                    backend.cancel_attempts += 1
                return super().cancel()

        future = TrackedFuture()
        with self.lock:
            work_id = self.submitted
            self.submitted += 1
            self.work[work_id] = (future, args, kwargs)
            self.peak_work = max(self.peak_work, len(self.work))
            self.peak_payload = max(
                self.peak_payload, sum(len(item[1][0]) for item in self.work.values()),
            )
        return future

    def snapshot(self):
        with self.lock:
            return (tuple(self.work),
                    sum(len(item[1][0]) for item in self.work.values()),
                    self.submitted, self.cancel_attempts)

    def retire_one(self, work_id):
        with self.lock:
            future, args, kwargs = self.work.pop(work_id)
        result = pickle.dumps(args[0])
        del args, kwargs
        future.set_result(Outcome("success", result))

    def unsolicited_cancel(self, work_id):
        with self.lock:
            future = self.work[work_id][0]
        # Simulate an infrastructure cancellation, not cancellation initiated
        # by the guard. The backend still owns the retained work and payload.
        assert Future.cancel(future)

    def shutdown(self):
        self.shutdown_count += 1
        assert self.retire.wait(10)
        with self.lock:
            self.work.clear()
            self.joined = True
        return True


async def _e13_result(task):
    """Bound a result observation without waiting for cancellation to finish."""
    done, _ = await asyncio.wait((task,), timeout=5)
    assert task in done, "E13 caller outcome was not delivered within 5 seconds"
    return task.result()


async def _e13_cleanup(guard, backend, tasks):
    # Release the fake shutdown barrier before any potentially blocking
    # cleanup, including cancellation of a failed startup/close caller.
    backend.retire.set()
    for task in tasks:
        if not task.done():
            task.cancel()

    close = asyncio.create_task(guard.close())
    tasks = [*tasks, close]
    done, pending = await asyncio.wait(tasks, timeout=5)
    timed_out = bool(pending)
    if pending:
        for task in pending:
            task.cancel()
        completed, pending = await asyncio.wait(pending, timeout=5)
        done.update(completed)

    # Retrieve every completed outcome, even if the test failed earlier.
    for task in done:
        if not task.cancelled():
            task.exception()
    assert not pending, "E13 cleanup tasks did not join within 10 seconds"
    assert not timed_out, "E13 cleanup exceeded its 5-second deadline"
    close.result()


@pytest.mark.asyncio
async def test_repeated_abandonment_bursts_bound_independent_backend_ledger():
    slots, queue, payload_size = 2, 3, 4096
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    backend = RetainedBackend(slots, queue)
    guard._executor = backend
    all_tasks = [asyncio.create_task(guard.start())]

    def check_bounds(expected_ids, expected_waiting, expected_submitted):
        ids, payload_bytes, submitted, cancels = backend.snapshot()
        assert ids == expected_ids
        assert payload_bytes == len(ids) * payload_size
        assert submitted == expected_submitted
        assert cancels == 0
        assert len(guard._active) == len(ids) <= slots
        assert len(guard._waiting) == expected_waiting <= queue
        assert len(guard._active) + len(guard._waiting) <= slots + queue
        assert not guard._pending
        assert guard._command is None
        assert not guard._busy

    def expire(record):
        # Apply an exact elapsed response deadline in the owner transaction,
        # without wall-clock delay or reliance on timer delivery order.
        assert record.response_deadline is not None
        record.response_deadline = asyncio.get_running_loop().time()

    async def rejected():
        task = asyncio.create_task(guard.run(identity, bytes(payload_size)))
        all_tasks.append(task)
        with pytest.raises(OverloadedError):
            await _e13_result(task)

    try:
        await _e13_result(all_tasks[0])
        for cycle in range(4):
            # Every cycle fills both slots, then abandons both accepted calls.
            base = cycle * slots
            active = [
                asyncio.create_task(guard.run(identity, bytes(payload_size))),
                asyncio.create_task(guard.run_with(
                    RunOptions(response_timeout=60), identity, bytes(payload_size))),
            ]
            all_tasks.extend(active)
            await until(lambda: backend.snapshot()[2] == base + slots and not guard._busy)
            ids = tuple(range(base, base + slots))
            check_bounds(ids, 0, base + slots)
            active[0].cancel()
            active[0].cancel()
            with pytest.raises(asyncio.CancelledError):
                await _e13_result(active[0])
            response_record = tuple(guard._active)[1]
            expire(response_record)
            guard._advance()
            with pytest.raises(ResponseTimeoutError):
                await _e13_result(active[1])
            check_bounds(ids, 0, base + slots)

            # While the independent backend retains both abandoned payloads,
            # repeatedly fill and empty the entire public waiting queue.
            for wave in range(12):
                waiting = [
                    asyncio.create_task(guard.run_with(
                        RunOptions(response_timeout=60), identity,
                        bytes([wave]) * payload_size))
                    for _ in range(queue)
                ]
                all_tasks.extend(waiting)
                await until(lambda: len(guard._waiting) == queue)
                check_bounds(ids, queue, base + slots)
                for _ in range(5):
                    await rejected()
                    check_bounds(ids, queue, base + slots)

                records = tuple(guard._waiting)
                waiting[0].cancel()
                waiting[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await _e13_result(waiting[0])
                check_bounds(ids, queue - 1, base + slots)
                for record in records[1:]:
                    expire(record)
                guard._advance()
                for task in waiting[1:]:
                    with pytest.raises(ResponseTimeoutError):
                        await _e13_result(task)
                check_bounds(ids, 0, base + slots)
                assert guard._timer is None

            # Only explicit backend retirement can restore either slot.
            backend.retire_one(ids[0])
            await until(lambda: len(guard._active) == 1)
            check_bounds(ids[1:], 0, base + slots)
            backend.retire_one(ids[1])
            await until(lambda: not guard._active)
            check_bounds((), 0, base + slots)
            assert guard._timer is None

        assert backend.peak_work == slots
        assert backend.peak_payload == slots * payload_size
        assert backend.snapshot()[2] == 4 * slots
    finally:
        await _e13_cleanup(guard, backend, all_tasks)
    assert backend.joined
    assert backend.shutdown_count == 1
    assert backend.snapshot() == ((), 0, 4 * slots, 0)


@pytest.mark.asyncio
async def test_unsolicited_backend_cancellation_retains_payload_until_confirmed_join():
    slots, queue, payload_size = 2, 1, 4096
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    backend = RetainedBackend(slots, queue)
    guard._executor = backend
    all_tasks = [asyncio.create_task(guard.start())]
    try:
        await _e13_result(all_tasks[0])
        tasks = [
            asyncio.create_task(guard.run(identity, bytes(payload_size)))
            for _ in range(slots + queue)
        ]
        all_tasks.extend(tasks)
        await until(lambda: backend.snapshot()[2] == slots
                    and not guard._busy and len(guard._waiting) == queue)
        assert backend.snapshot() == ((0, 1), slots * payload_size, slots, 0)
        backend.unsolicited_cancel(0)
        for task in tasks:
            with pytest.raises(UnavailableError):
                await _e13_result(task)
        await until(lambda: backend.shutdown_count == 1)
        assert guard.state == "failed"
        assert len(guard._active) == slots
        assert not guard._waiting
        assert backend.snapshot() == ((0, 1), slots * payload_size, slots, 0)
        assert not backend.joined
        for _ in range(20):
            task = asyncio.create_task(guard.run(identity, bytes(payload_size)))
            all_tasks.append(task)
            with pytest.raises(UnavailableError):
                await _e13_result(task)
        assert backend.snapshot() == ((0, 1), slots * payload_size, slots, 0)

        # Even ordinary retirement of a peer cannot restore capacity once
        # the whole generation is uncertain.
        backend.retire_one(1)
        await asyncio.sleep(0)
        assert len(guard._active) == slots
        assert backend.snapshot() == ((0,), payload_size, slots, 0)
        assert not backend.joined

        close_waiter = asyncio.create_task(guard.close())
        all_tasks.append(close_waiter)
        await asyncio.sleep(0)
        close_waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await _e13_result(close_waiter)
        assert guard.state == "failed"
        assert len(guard._active) == slots
        assert backend.snapshot() == ((0,), payload_size, slots, 0)
    finally:
        await _e13_cleanup(guard, backend, all_tasks)
    assert backend.joined
    assert backend.shutdown_count == 1
    assert backend.snapshot() == ((), 0, slots, 0)
    assert guard.state == "closed"
    assert not guard._active
