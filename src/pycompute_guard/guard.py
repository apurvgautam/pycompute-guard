"""Asyncio-owned bounded CPU work admission and lifecycle."""
from __future__ import annotations

import asyncio
import inspect
import os
import pickle
import sys
from collections import OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
from threading import Lock
from types import TracebackType
from typing import Any, Callable, Literal, ParamSpec, TypeVar, cast

from ._executor import Executor, LauncherMismatch, Outcome
from ._scheduler import Record
from .config import GuardConfig, RunOptions, deadline
from .errors import (
    ConfigurationError, InvalidCallableError, LifecycleError, OverloadedError,
    ResponseTimeoutError, SerializationError, ShutdownError, SubmissionError, UnavailableError, WorkerError,
)
from .resources import ResourceReport

P = ParamSpec("P")
R = TypeVar("R")
GuardState = Literal["new", "starting", "ready", "closing", "closed", "failed"]


class ComputeGuard:
    def __init__(self, config: GuardConfig | None = None) -> None:
        if config is not None and not isinstance(config, GuardConfig):
            raise ConfigurationError("Expected GuardConfig")
        self._config = config or GuardConfig()
        self._state: GuardState = "new"
        self._resources: ResourceReport | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid: int | None = None
        self._executor = Executor()
        self._lane: ThreadPoolExecutor | None = None
        self._busy = False
        self._handoff_lock = Lock()
        self._command: Record | None = None
        self._waiting: OrderedDict[Record, None] = OrderedDict()
        self._active: OrderedDict[Record, None] = OrderedDict()
        self._pending: OrderedDict[Record, None] = OrderedDict()
        self._timer: asyncio.TimerHandle | None = None
        self._timer_token: object | None = None
        self._startup: asyncio.Task[None] | None = None
        self._teardown: asyncio.Task[None] | None = None
        self._workers: set[int] = set()
        self._slots = 0
        self._queue_capacity = 0

    def _owner(self) -> None:
        if self._loop is not None:
            try:
                valid = self._pid == os.getpid() and asyncio.get_running_loop() is self._loop
            except RuntimeError:
                valid = False
            if not valid:
                raise LifecycleError("Guard belongs to a different process or event loop")

    @property
    def config(self) -> GuardConfig:
        self._owner()
        return self._config

    @property
    def state(self) -> GuardState:
        self._owner()
        return self._state

    @property
    def resources(self) -> ResourceReport | None:
        self._owner()
        return self._resources

    def _unavailable(self) -> UnavailableError:
        return UnavailableError("Compute capacity unavailable", report=self._resources)

    @staticmethod
    def _drain(task: asyncio.Future[Any]) -> None:
        if not task.cancelled():
            task.exception()

    async def start(self) -> None:
        self._owner()
        if self._state != "new":
            raise LifecycleError("Guard cannot be started again")
        self._loop = asyncio.get_running_loop()
        self._pid = os.getpid()
        self._state = "starting"
        try:
            self._lane = ThreadPoolExecutor(max_workers=1, thread_name_prefix="compute-control")
        except Exception:
            # No lane was obtained and no process creation was attempted.
            self._state = "closed"
            raise self._unavailable() from None
        self._startup = self._loop.create_task(self._start())
        self._startup.add_done_callback(self._drain)
        try:
            await asyncio.shield(self._startup)
        except asyncio.CancelledError:
            await self._close_resilient()
            raise
        except Exception:
            # Failed __aenter__ must unwind even when its caller is cancelled
            # while the shared retirement task is still blocked.
            await self._close_resilient()
            raise
        if self.state != "ready":
            await self._close_resilient()
            raise self._unavailable()

    async def _start(self) -> None:
        assert self._loop is not None and self._lane is not None
        try:
            self._resources = await self._loop.run_in_executor(
                self._lane, self._executor.start, self._config)
            self._workers.update(getattr(self._executor, "initial_pids", ()))
            assert self._resources.budget is not None
            self._slots = self._resources.budget.max_workers
            self._queue_capacity = self._resources.budget.max_queue
        except BaseException as exc:
            if isinstance(exc, ConfigurationError):
                self._resources = exc.report
            elif self._executor.report is not None:
                self._resources = self._executor.report
            self._fail()
            if isinstance(exc, ConfigurationError):
                raise
            raise self._unavailable() from None
        if self._state == "starting":
            self._state = "ready"

    async def run(self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        return await self.run_with(RunOptions(), fn, *args, **kwargs)

    async def run_with(self, options: RunOptions, fn: Callable[P, R], /,
                       *args: P.args, **kwargs: P.kwargs) -> R:
        self._owner()
        if not isinstance(options, RunOptions):
            raise ConfigurationError("Expected RunOptions")
        if (not (inspect.isfunction(fn) or inspect.isbuiltin(fn)) or inspect.iscoroutinefunction(fn)
                or inspect.isgeneratorfunction(fn) or inspect.isasyncgenfunction(fn)
                or fn.__name__ == "<lambda>" or fn.__qualname__ != fn.__name__
                or not fn.__module__):
            raise InvalidCallableError("Expected an importable synchronous module-level function")
        module = sys.modules.get(fn.__module__)
        main_file = getattr(module, "__file__", None)
        if (module is None or vars(module).get(fn.__name__) is not fn
                or (fn.__module__ == "__main__" and
                    (not isinstance(main_file, str) or main_file.startswith("<")))):
            raise InvalidCallableError("Expected an importable synchronous module-level function")
        loop = asyncio.get_running_loop()
        now = loop.time()
        q = deadline(now, self._config.queue_timeout if options.queue_timeout == "default" else options.queue_timeout)
        r = deadline(now, self._config.response_timeout if options.response_timeout == "default" else options.response_timeout)
        if self._state != "ready":
            raise self._unavailable()
        self._advance()
        if self.state != "ready":
            raise self._unavailable()
        immediate = len(self._active) < self._slots and not self._waiting
        if not immediate and len(self._waiting) >= self._queue_capacity:
            raise OverloadedError("Compute capacity unavailable")
        now = loop.time()
        q = deadline(now, self._config.queue_timeout if options.queue_timeout == "default" else options.queue_timeout)
        r = deadline(now, self._config.response_timeout if options.response_timeout == "default" else options.response_timeout)
        record = Record(fn, args, kwargs, loop.create_future(), q, r)
        expired = record.expiry(now, queued=not immediate)
        if expired is not None:
            raise expired
        if immediate:
            self._reserve(record)
        else:
            self._waiting[record] = None
        self._advance()
        try:
            value, error = await asyncio.shield(record.result)
        except asyncio.CancelledError:
            self._abandon(record)
            raise
        if error is not None:
            raise error
        return cast(R, value)

    def _reserve(self, record: Record) -> None:
        self._active[record] = None
        self._pending[record] = None

    def _abandon(self, record: Record, error: Exception | None = None) -> None:
        record.deliver(error=error)
        self._waiting.pop(record, None)
        self._withdraw(record)
        self._advance()

    def _withdraw(self, record: Record) -> None:
        if record in self._pending:
            del self._pending[record]
            self._active.pop(record, None)
        else:
            with self._handoff_lock:
                if self._command is record:
                    self._command = None
                    self._active.pop(record, None)

    def _advance(self) -> None:
        if self._state not in ("ready", "closing"):
            return
        assert self._loop is not None
        now = self._loop.time()
        for record in tuple(self._waiting):
            error = record.expiry(now, queued=True)
            if error is not None:
                del self._waiting[record]
                record.deliver(error=error)
        for record in tuple(self._active):
            if not record.result.done():
                error = record.expiry(now, queued=False)
                if error is not None:
                    record.deliver(error=error)
                    self._withdraw(record)
        while self._state == "ready" and self._waiting and len(self._active) < self._slots:
            record, _ = self._waiting.popitem(last=False)
            error = record.expiry(self._loop.time(), queued=True)
            if error is not None:
                record.deliver(error=error)
            else:
                self._reserve(record)
        if self._state == "ready" and self._pending and not self._busy:
            record, _ = self._pending.popitem(last=False)
            with self._handoff_lock:
                self._command = record
            self._busy = True
            assert self._lane is not None
            try:
                self._lane.submit(self._submit, record)
            except BaseException:
                self._busy = False
                with self._handoff_lock:
                    withdrawn = self._command is record
                    if withdrawn:
                        self._command = None
                if withdrawn:
                    self._active.pop(record, None)
                    record.deliver(error=SubmissionError("Compute submission failed"))
                self._fail()
                return
        assert len(self._active) <= self._slots
        assert len(self._waiting) <= self._queue_capacity
        assert self._pending.keys() <= self._active.keys()
        assert not (self._active.keys() & self._waiting.keys())
        times = [t for record in self._waiting for t in (record.queue_deadline, record.response_deadline) if t is not None]
        times += [record.response_deadline for record in self._active
                  if not record.result.done() and record.response_deadline is not None]
        target = min(min(times), now + 3600) if times else None
        if self._timer is not None and (target is None or self._timer.when() > target or self._timer.when() <= now):
            self._cancel_timer()
        if target is not None and self._timer is None:
            token = object()
            self._timer = self._loop.call_at(target, self._timer_fired, token)
            self._timer_token = token

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
        self._timer = None
        self._timer_token = None

    def _timer_fired(self, token: object) -> None:
        if token is not self._timer_token:
            return
        # asyncio may invoke a call_at callback before its nominal deadline
        # (within the loop clock resolution). Retire this one-shot handle
        # even then, so _advance can rearm the unchanged finite deadline.
        self._timer = None
        self._timer_token = None
        self._advance()

    def _submit(self, record: Record) -> None:
        assert self._loop is not None
        with self._handoff_lock:
            taken = self._command is record
            if taken:
                self._command = None
        if not taken:
            self._loop.call_soon_threadsafe(self._ack, record, None)
            return
        # A delayed event-loop timer cannot allow an already-expired
        # command to reach the process executor.
        if record.response_deadline is not None and self._loop.time() >= record.response_deadline:
            self._loop.call_soon_threadsafe(self._ack, record, ResponseTimeoutError("Compute response deadline expired"))
            return
        try:
            backend = self._executor.submit(record.fn, record.args, record.kwargs)
        except (SerializationError, SubmissionError, LauncherMismatch) as exc:
            self._loop.call_soon_threadsafe(self._ack, record, exc)
        except BaseException:
            self._loop.call_soon_threadsafe(self._ack, record, UnavailableError("Compute capacity unavailable"))
        else:
            self._loop.call_soon_threadsafe(self._ack, record, None)
            backend.add_done_callback(lambda future: self._backend_done(record, future))

    def _ack(self, record: Record, error: Exception | None) -> None:
        self._busy = False
        if error is not None:
            if isinstance(error, LauncherMismatch):
                # The lane's report is an earlier snapshot. Only the
                # launcher mismatch is authoritative here; worker evidence
                # and other observations may already have advanced on the loop.
                report = self._resources or error.report
                self._resources = replace(
                    report, budget=None, launcher_verification="mismatch",
                    worker_context=replace(
                        report.worker_context,
                        launcher_reasons=error.report.worker_context.launcher_reasons,
                    ),
                )
                self._fail()
                return
            if isinstance(error, UnavailableError):
                self._fail()
                return
            self._complete(record, None, error)
        self._advance()

    def _backend_done(self, record: Record, future: Future[Outcome]) -> None:
        assert self._loop is not None
        outcome: Outcome | None = None
        value: Any = None
        error: Exception | None = None
        try:
            outcome = future.result()
            if outcome.kind == "success":
                try:
                    value = pickle.loads(outcome.payload)
                except BaseException:
                    error = SerializationError("Cannot deserialize result", stage="result")
            elif outcome.kind == "worker":
                original = None
                if outcome.payload:
                    try:
                        original = pickle.loads(outcome.payload)
                    except BaseException:
                        error = SerializationError("Cannot deserialize exception", stage="exception")
                if error is None:
                    error = WorkerError("Compute callable failed", original_exception=original if isinstance(original, Exception) else None)
            elif outcome.kind in ("argument", "result", "exception"):
                error = SerializationError("Compute serialization failed", stage=cast(Literal["argument", "result", "exception"], outcome.kind))
            else:
                error = UnavailableError("Compute capacity unavailable")
        except BaseException:
            error = UnavailableError("Compute capacity unavailable")
        self._loop.call_soon_threadsafe(self._outcome, record, outcome, value, error)

    def _outcome(self, record: Record, outcome: Outcome | None, value: Any, error: Exception | None) -> None:
        if record not in self._active:
            return
        if outcome is not None and self._resources is not None:
            report = self._resources
            wc = report.worker_context
            if outcome.kind == "mismatch":
                self._resources = replace(report, budget=None, worker_verification="mismatch",
                                          worker_context=replace(wc, worker_reasons=("worker_context_mismatch",)))
            elif (self._state != "failed" and report.budget is not None
                  and outcome.pid and outcome.pid not in self._workers):
                self._workers.add(outcome.pid)
                self._resources = replace(report, worker_verification="verified" if outcome.verified else "partial",
                    worker_context=replace(wc, initial_checked=min(len(self._workers), self._slots),
                    replacement_checked=max(0, len(self._workers)-self._slots),
                    worker_reasons=() if outcome.verified else ("worker_context_incomplete",)))
        if isinstance(error, UnavailableError):
            self._fail()
            return
        if self._state == "failed":
            return
        self._complete(record, value, error)

    def _complete(self, record: Record, value: Any, error: Exception | None) -> None:
        if record not in self._active or self._state == "failed":
            return
        assert self._loop is not None
        self._active.pop(record)
        record.deliver(value, record.expiry(self._loop.time(), queued=False) or error)
        self._advance()

    def _stop_admission(self, *, graceful: bool = False) -> None:
        assert self._loop is not None
        now = self._loop.time()

        def error(record: Record, *, queued: bool) -> Exception:
            return (record.expiry(now, queued=queued) if graceful else None) or self._unavailable()

        self._cancel_timer()
        for record in self._waiting:
            record.deliver(error=error(record, queued=True))
        self._waiting.clear()
        for record in self._pending:
            record.deliver(error=error(record, queued=False))
            self._active.pop(record, None)
        self._pending.clear()
        with self._handoff_lock:
            command = self._command
            if command is not None:
                self._command = None
                self._active.pop(command, None)
                command.deliver(error=error(command, queued=False))

    def _fail(self) -> None:
        self._state = "failed"
        self._stop_admission()
        for record in self._active:
            record.deliver(error=self._unavailable())
        self._ensure_teardown()

    def _ensure_teardown(self) -> None:
        if self._teardown is None:
            assert self._loop is not None
            self._teardown = self._loop.create_task(self._retire())
            self._teardown.add_done_callback(self._drain)

    async def close(self) -> None:
        self._owner()
        if self._state == "new":
            self._state = "closed"
            return
        if self._state == "closed":
            return
        if self._state != "failed":
            self._state = "closing"
        self._stop_admission(graceful=self._state == "closing")
        self._ensure_teardown()
        if self._state == "closing" and self._slots:
            self._advance()
        assert self._teardown is not None
        await asyncio.shield(self._teardown)

    async def _retire(self) -> None:
        assert self._loop is not None and self._lane is not None
        if self._startup is not None:
            try:
                await asyncio.shield(self._startup)
            except Exception:
                pass
        try:
            proven = await self._loop.run_in_executor(self._lane, self._executor.shutdown)
            if not proven:
                raise ShutdownError("Compute worker retirement could not be confirmed")
        except BaseException:
            self._state = "failed"
            for record in self._active:
                record.deliver(error=self._unavailable())
            raise ShutdownError("Compute worker retirement could not be confirmed") from None
        finally:
            await asyncio.to_thread(self._lane.shutdown, wait=True)
        self._active.clear()
        self._cancel_timer()
        self._state = "closed"

    async def _close_resilient(self) -> None:
        cancelled = False
        while True:
            try:
                await self.close()
                break
            except asyncio.CancelledError:
                cancelled = True
        if cancelled:
            raise asyncio.CancelledError

    async def __aenter__(self) -> ComputeGuard:
        await self.start()
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None,
                        exc: BaseException | None, tb: TracebackType | None) -> None:
        await self._close_resilient()
