"""Serial control lane and spawn-only execution of trusted local functions."""
from __future__ import annotations

import multiprocessing
import os
import pickle
import sys
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Callable

from .config import GuardConfig
from .errors import ConfigurationError, SerializationError
from .resources import ResourceReport, inspect_resources


@dataclass(frozen=True)
class Context:
    affinity: frozenset[int] | None
    membership: str | None
    namespaces: tuple[str | None, ...]
    scheduling: str


def context() -> Context:
    if sys.platform != "linux":
        return Context(None, None, (), "not_checked")
    from ._linux_resources import _scheduling, _scheduling_evidence
    task = Path("/proc/thread-self")

    def read(path: Path) -> str | None:
        try:
            return path.read_text()
        except OSError:
            return None

    def link(path: Path) -> str | None:
        try:
            return os.readlink(path)
        except OSError:
            return None

    try:
        affinity = frozenset(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        affinity = None
    return Context(affinity, read(task / "cgroup"),
                   tuple(link(task / "ns" / n) for n in ("mnt", "cgroup")),
                   _scheduling(_scheduling_evidence(task)))


@dataclass(frozen=True)
class Outcome:
    kind: str
    payload: bytes = b""
    pid: int = 0
    verified: bool = False


def verify(expected: Context, report: ResourceReport) -> bool | None:
    actual = context()
    if actual != expected:
        return None
    if sys.platform == "linux" or sys.platform.startswith("win"):
        try:
            observed = inspect_resources()
        except ConfigurationError:
            return None
        if (observed.cpu.allowed_count, observed.cpu.quota_ceiling,
            observed.memory.limit_bytes) != (report.cpu.allowed_count,
                                             report.cpu.quota_ceiling,
                                             report.memory.limit_bytes):
            return None
    return (sys.platform == "linux" and actual.affinity is not None
            and actual.membership is not None and all(actual.namespaces)
            and actual.scheduling == "fair_verified")


_probe_barrier: Any = None


def _initialize(gate: Any, barrier: Any) -> None:
    global _probe_barrier
    _probe_barrier = barrier
    # Hold workers until all initial process sentinels exist; the CPython
    # manager may otherwise consume its submit wakeup before a lazy spawn
    # adds the new sentinel, missing an immediate crash while a peer runs.
    gate.wait()


def _probe(expected: Context, report: ResourceReport) -> Outcome:
    verified = verify(expected, report)
    # Exactly one probe per initial worker: no worker can consume a second
    # probe before every other initial worker has reached this point.
    _probe_barrier.wait(timeout=30)
    return Outcome("mismatch") if verified is None else Outcome("probe", pid=os.getpid(), verified=verified)


def execute(expected: Context, report: ResourceReport, data: bytes) -> Outcome:
    # Every invocation verifies before unpickling or calling application work.
    verified = verify(expected, report)
    if verified is None:
        return Outcome("mismatch")
    def outcome(kind: str, payload: bytes = b"") -> Outcome:
        return Outcome(kind, payload, os.getpid(), verified)
    try:
        fn, args, kwargs = pickle.loads(data)
    except BaseException:
        return outcome("argument")
    try:
        result = fn(*args, **kwargs)
    except BaseException as exc:
        if not isinstance(exc, Exception):
            return outcome("worker")
        try:
            return outcome("worker", pickle.dumps(exc))
        except BaseException:
            return outcome("exception")
    try:
        return outcome("success", pickle.dumps(result))
    except BaseException:
        return outcome("result")


class LauncherMismatch(Exception):
    def __init__(self, report: ResourceReport) -> None:
        super().__init__("Launcher context changed")
        self.report = report


def _launcher_report(report: ResourceReport, *, complete: bool, mismatch: bool = False) -> ResourceReport:
    def launcher_id(value: str) -> str:
        return value.replace(":caller_thread:", ":launcher_thread:")

    return replace(report, context="startup",
                   launcher_verification="mismatch" if mismatch else "verified" if complete else "partial",
                   worker_context=replace(report.worker_context,
                       launcher_reasons=("launcher_context_mismatch",) if mismatch else
                           () if complete else ("launcher_context_incomplete",)),
                   worker_verification="not_checked" if mismatch or report.budget is None else "pending",
                   budget=None if mismatch else report.budget,
                   cpu=replace(report.cpu,
                       placement_scope="launcher_thread" if report.cpu.placement_scope == "caller_thread" else report.cpu.placement_scope,
                       bandwidth_scope="launcher_thread" if report.cpu.bandwidth_scope == "caller_thread" else report.cpu.bandwidth_scope,
                       limiting_factors=tuple(launcher_id(i) for i in report.cpu.limiting_factors)),
                   memory=replace(report.memory, limiting_factors=tuple(launcher_id(i) for i in report.memory.limiting_factors)),
                   observations=tuple(replace(o, scope="launcher_thread", id=launcher_id(o.id))
                                      if o.scope == "caller_thread" else o for o in report.observations))


class Executor:
    def __init__(self) -> None:
        self.pool: ProcessPoolExecutor | None = None
        self.report: ResourceReport | None = None
        self.expected: Context | None = None
        self.ambiguous_submit = False
        self.initial_pids: set[int] = set()

    def start(self, config: GuardConfig) -> ResourceReport:
        before = context()
        complete_context = (sys.platform == "linux" and before.affinity is not None
                            and before.membership is not None and all(before.namespaces))
        try:
            report = inspect_resources(config)
        except ConfigurationError as exc:
            if exc.report is not None:
                self.report = _launcher_report(exc.report, complete=complete_context,
                                               mismatch=before != context())
                raise ConfigurationError(str(exc), report=self.report) from None
            raise
        if before != context():
            self.report = _launcher_report(report, complete=complete_context, mismatch=True)
            raise ConfigurationError("Launcher context changed", report=self.report)
        assert report.budget is not None
        self.expected = before
        self.report = _launcher_report(report, complete=complete_context)
        if sys.platform == "linux" and not complete_context and report.budget.max_workers > 1:
            self.report = replace(self.report, budget=None)
            raise ConfigurationError("Launcher context cannot establish the requested capacity", report=self.report)
        spawn = multiprocessing.get_context("spawn")
        gate = spawn.Event()
        barrier = spawn.Barrier(report.budget.max_workers)
        self.pool = ProcessPoolExecutor(max_workers=report.budget.max_workers,
                                        mp_context=spawn, initializer=_initialize, initargs=(gate, barrier))
        probes: list[Future[Outcome]] = []
        try:
            for _ in range(report.budget.max_workers):
                probes.append(self.pool.submit(_probe, before, self.report))
        except BaseException:
            self.ambiguous_submit = True
            raise
        finally:
            gate.set()
        # All probes are internal startup work; admission is still closed.
        # Their public futures are drained before accepting application work.
        outcomes = [probe.result() for probe in probes]
        if any(outcome.kind != "probe" for outcome in outcomes):
            self.report = replace(self.report, budget=None, worker_verification="mismatch",
                worker_context=replace(self.report.worker_context,
                                       worker_reasons=("worker_context_mismatch",)))
            raise ConfigurationError("Worker context differs from launcher", report=self.report)
        self.initial_pids = {outcome.pid for outcome in outcomes}
        if len(self.initial_pids) != report.budget.max_workers:
            raise RuntimeError("Initial worker probe did not cover every worker")
        verified = all(outcome.verified for outcome in outcomes)
        self.report = replace(self.report, worker_verification="verified" if verified else "partial",
            worker_context=replace(self.report.worker_context, initial_checked=len(self.initial_pids),
                                   worker_reasons=() if verified else ("worker_context_incomplete",)))
        return self.report

    def submit(self, fn: Callable[..., Any], args: tuple[Any, ...],
               kwargs: dict[str, Any]) -> Future[Outcome]:
        assert self.pool is not None and self.expected is not None and self.report is not None
        try:
            data = pickle.dumps((fn, args, kwargs))
        except BaseException:
            raise SerializationError("Cannot serialize arguments", stage="argument") from None
        if context() != self.expected:
            self.report = replace(self.report, budget=None, launcher_verification="mismatch",
                                  worker_context=replace(self.report.worker_context,
                                                         launcher_reasons=("launcher_context_mismatch",)))
            raise LauncherMismatch(self.report)
        try:
            return self.pool.submit(execute, self.expected, self.report, data)
        except BaseException:
            # Process startup can register a work item before raising. Public
            # shutdown alone is not proof after an ambiguous partial startup.
            self.ambiguous_submit = True
            raise

    def shutdown(self) -> bool:
        if self.pool is not None:
            self.pool.shutdown(wait=True, cancel_futures=False)
        return not self.ambiguous_submit
