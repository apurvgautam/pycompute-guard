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
from typing import TYPE_CHECKING, Any, Callable, Literal, ParamSpec, TypeVar, cast

from ._coordinator_config import SharedConfig, hostname_part
from ._executor import Executor, LauncherMismatch, Outcome
from ._prometheus_guard import GuardCollector
from ._scheduler import Record, _ClaimPhase, _RetirementProof
from ._trace import _GuardTrace, _TraceKey
from ._shared_trace import _SharedClientTrace, _SharedLaneKey
from .config import GuardConfig, RunOptions, deadline
from .errors import (
    ConfigurationError, InvalidCallableError, LifecycleError, OverloadedError,
    QueueTimeoutError, ResponseTimeoutError, SerializationError, ShutdownError, SubmissionError, UnavailableError, WorkerError,
)
from .resources import ResourceReport

if TYPE_CHECKING:
    from ._coordinator_dns_profile import _DnsProfile
    from ._coordinator_protocol import Result
    from ._guard_telemetry import _Event, _GuardAttachment, _Path
    from ._shared_registration import RegistrationLifecycle
    from ._shared_registration_driver import _RegistrationDriver
    from ._shared_session import _FakeRpc, _GuardRpc, _SharedSession

P = ParamSpec("P")
R = TypeVar("R")
GuardState = Literal["new", "starting", "ready", "closing", "closed", "failed"]


class _MissingSharedDependency(ImportError):
    """The optional shared extra was explicitly requested but is absent."""


def _provision_shared_rpc(config: SharedConfig, *, dns_profile: _DnsProfile | None = None) -> _GuardRpc:
    """Provision the explicitly requested Linux shared path at startup."""
    if sys.platform != "linux":
        raise ConfigurationError("Shared coordinator mode requires Linux")
    # Distinguish an absent optional extra from an unrelated import failure.
    # Neither the package import nor standalone startup loads HTTPX.
    try:
        import httpx
    except ModuleNotFoundError as exc:
        if exc.name != "httpx":
            raise
        raise _MissingSharedDependency("Install pycompute-guard[shared] for coordinator HTTPS") from None

    from ._coordinator_client import CoordinatorClient
    from ._coordinator_files import ProtectedFilePolicy, _effective_uid
    from ._shared_rpc import _SharedRpc

    uid = _effective_uid()
    # Trust is declared, not inferred from owners of the supplied paths.
    # Both files must be owned by the receiving service; root and that
    # service UID are the only acceptable parent directory owners.
    policy = ProtectedFilePolicy(uid, tuple(sorted({0, uid})))
    return _SharedRpc(CoordinatorClient.from_shared_config(config, policy, dns_profile=dns_profile))


class ComputeGuard:
    def __init__(self, config: GuardConfig | None = None, *,
                 shared: SharedConfig | None = None,
                 telemetry: GuardCollector | None = None) -> None:
        if config is not None and not isinstance(config, GuardConfig):
            raise ConfigurationError("Expected GuardConfig")
        self._config = config or GuardConfig()
        self._state: GuardState = "new"
        self._resources: ResourceReport | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._pid: int | None = None
        self._executor = Executor()
        self._lane: ThreadPoolExecutor | None = None
        self._dispatching: Record | None = None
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
        self._active_estimated_bytes = 0
        self._queue_capacity = 0
        self._trace: _GuardTrace | None = None
        self._shared_trace: _SharedClientTrace | None = None
        self._shared: _SharedSession | None = None
        self._shared_config: SharedConfig | None = None
        self._shared_rpc_factory: Callable[[SharedConfig], _GuardRpc] | None = None
        self._dns_profile_lock: int | None = None
        self._registration_driver: _RegistrationDriver | None = None
        self._registration_close_requested = False
        self._ever_admitted = False
        self._telemetry: _GuardAttachment | None = None
        self._telemetry_uncertain = 0
        if shared is not None:
            self._configure_shared(shared)
        if telemetry is not None:
            if type(telemetry) is not GuardCollector:
                raise ConfigurationError("Expected a GuardCollector")
            self._telemetry = telemetry._attach("shared" if shared is not None else "standalone")

    def _metric(
        self, event: _Event, record: Record | None = None, *,
        path: _Path | None = None, time: float | None = None,
    ) -> None:
        telemetry = self._telemetry
        if telemetry is not None:
            try:
                telemetry.update(self, event, record, path, time)
            except Exception:
                telemetry.invalidate()

    def _metrics_closed(self) -> None:
        telemetry = self._telemetry
        if telemetry is not None:
            try:
                telemetry.close()
            except Exception:
                telemetry.invalidate()

    def _configure_shared(self, config: SharedConfig, *,
                          rpc_factory: Callable[[SharedConfig], _GuardRpc] | None = None) -> None:
        """One-shot pre-start wiring for explicit shared configuration.

        The factory injection is a private test seam. It supplies one adapter
        shared by registration and all lane attempts; it does not own admission.
        """
        self._owner()
        if self._state != "new" or self._shared_config is not None:
            raise LifecycleError("Shared configuration requires a new guard")
        if type(config) is not SharedConfig:
            raise ConfigurationError("Expected SharedConfig")
        self._shared_config = config
        self._shared_rpc_factory = rpc_factory

    def _attach_shared_for_test(self, registration: RegistrationLifecycle,
                                receipt: Result, rpc: _FakeRpc) -> None:
        """Private integration harness, not the public startup path."""
        from ._shared_session import _SharedSession

        self._owner()
        if (self._state != "ready" or self._shared is not None or self._ever_admitted
                or self._shared_config is not None):
            raise LifecycleError("Shared test attachment requires a fresh ready guard")
        self._shared = _SharedSession(self, registration, receipt, rpc)
        self._shared_event("session_attached")

    def _event(self, event: str, record: Record | None = None, reason: str | None = None,
               *, key: _TraceKey | None = None, lane_taken_at: float | None = None,
               backend_at: float | None = None, time: float | None = None) -> None:
        if self._trace is not None:
            assert self._loop is not None
            self._trace._append(
                self._loop.time() if time is None else time,
                record.trace_key if record is not None else key,
                event, reason, self._state, len(self._waiting), len(self._active),
                len(self._pending), record.queue_deadline if record is not None else None,
                record.response_deadline if record is not None else None, lane_taken_at, backend_at,
            )

        # Do not route new shared events into the original standalone schema.
        # The shared stream reuses the backend observations and attempt key,
        # rather than making the old parser interpret shared ownership.
        if self._shared_trace is not None and event in (
            "state", "reject", "queue_removed", "dispatch", "handoff", "dispatch_failed",
            "submit_ack", "backend_observed", "deliver", "abandon", "uncertain",
            "shutdown_proven", "shutdown_unproven",
        ):
            # A legacy event's time may be an earlier decision/deadline
            # sample (e.g. terminal delivery following history application).
            # Preserve it separately; shared owner append times stay ordered.
            self._shared_event(event, record, reason, key=key, observed_at=time,
                               lane_taken_at=lane_taken_at, backend_at=backend_at)

    def _shared_event(self, event: str, record: Record | None = None,
                      reason: str | None = None, *, key: _TraceKey | None = None,
                      time: float | None = None, observed_at: float | None = None,
                      lane: _SharedLaneKey | None = None, rpc_attempt: int | None = None,
                      operation: str | None = None, row_state: str | None = None,
                      lane_taken_at: float | None = None, backend_at: float | None = None) -> None:
        trace = self._shared_trace
        if trace is None or self._loop is None:
            return
        shared = self._shared
        if shared is None and self._shared_config is None:
            return
        if shared is not None and record is not None and lane is None:
            item = shared.claims.get(record)
            lane = item.trace_key if item is not None else None
        try:
            trace._append(
                self._loop.time() if time is None else time,
                record.trace_key if record is not None else key, event, reason, self._state,
                len(self._waiting), len(self._active), len(self._pending),
                shared.slot_id if shared is not None else (
                    self._shared_config.slot_id if self._shared_config is not None else None),
                shared.generation if shared is not None else None, lane, rpc_attempt, operation,
                record.queue_deadline if record is not None else None,
                record.response_deadline if record is not None else None, observed_at,
                lane_taken_at, backend_at, row_state,
            )
        except Exception:
            # Instrumentation faults invalidate evidence, not ownership.
            trace._drop()

    def _error_reason(self, error: Exception | None) -> str:
        # Fixed categories only, never inspect exception text, user values
        # or attributes of worker-origin exceptions.
        if error is None:
            return "success"
        if self._shared is not None and isinstance(error, OverloadedError):
            return "overloaded"
        if isinstance(error, QueueTimeoutError):
            return "queue_timeout"
        if isinstance(error, ResponseTimeoutError):
            return "response_timeout"
        if isinstance(error, SerializationError):
            return "serialization_failed"
        if isinstance(error, SubmissionError):
            return "submission_failed"
        if isinstance(error, WorkerError):
            return "worker_error"
        if isinstance(error, LauncherMismatch):
            return "launcher_mismatch"
        if isinstance(error, UnavailableError):
            return "unavailable"
        return "other_error"

    def _deliver(self, record: Record, value: Any = None, error: Exception | None = None,
                 *, cancelled: bool = False, time: float | None = None,
                 abandoned_at: float | None = None) -> None:
        if (self._telemetry is not None and record._metrics_timing is not None
                and (error is not None or cancelled) and record not in self._waiting):
            self._metric("abandon", record, time=time if abandoned_at is None else abandoned_at)
        trace_delivery = (self._trace is not None or self._shared_trace is not None) and not record.result.done()
        record.deliver(value, error)
        if self._shared is not None and not record.result_detached:
            # The requesting coroutine holds its own future reference.
            # Do not retain caller payload/result in a reconciliation claim.
            record.detach_result()
        if trace_delivery:
            self._event("deliver", record, "cancelled" if cancelled else self._error_reason(error), time=time)

    def _remove_waiting(self, record: Record, reason: str, *,
                        time: float | None = None, publish: bool = True) -> None:
        if record in self._waiting:
            del self._waiting[record]
            if publish and self._telemetry is not None:
                self._metric("abandon", record, time=time)
            self._event("queue_removed", record, reason)

    @property
    def _busy(self) -> bool:
        return self._dispatching is not None

    def _record_retirement(self, record: Record, proof: _RetirementProof) -> bool:
        """Fix local evidence once, independently of releasing the claim."""
        if record not in self._active or record.retirement is not None:
            return False
        if proof is _RetirementProof.RETIRED:
            assert record.phase is _ClaimPhase.SUBMITTED
        elif proof is _RetirementProof.NOT_SUBMITTED:
            # UNCERTAIN can receive a definitive rejection from its already
            # taken command: only that ack (not uncertainty) proves no-submit.
            assert record.phase in (_ClaimPhase.PRECLAIM, _ClaimPhase.AUTHORIZED,
                                    _ClaimPhase.DISPATCHING, _ClaimPhase.UNCERTAIN)
        if self._telemetry is not None and record.phase is _ClaimPhase.UNCERTAIN:
            self._telemetry_uncertain -= 1
        record.retirement = proof
        record.queue_armed = False
        record.phase = _ClaimPhase.RETIRED
        return True

    def _release_active(self, record: Record, reason: str) -> None:
        if record in self._active:
            assert record.phase is _ClaimPhase.RETIRED and record.retirement is not None
            del self._active[record]
            self._active_estimated_bytes -= record.estimated_bytes or 0
            assert self._active_estimated_bytes >= 0
            record.phase = _ClaimPhase.RELEASED
            if self._telemetry is not None:
                self._metric("retire")
            self._event("retire", record, reason)

    def _retired(self, record: Record, proof: _RetirementProof, reason: str, *,
                 time: float | None = None) -> None:
        if self._record_retirement(record, proof):
            if self._shared is None:
                self._release_active(record, reason)
            else:
                self._remove_waiting(record, "disarmed", publish=False)
                self._shared_event("local_proof", record, proof.name)
                self._shared.retire(record, proof)
                if self._telemetry is not None:
                    self._metric("abandon", record, time=time)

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
    def shared(self) -> SharedConfig | None:
        self._owner()
        return self._shared_config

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
        self._event("state")
        try:
            self._lane = ThreadPoolExecutor(max_workers=1, thread_name_prefix="compute-control")
        except Exception:
            # No lane was obtained and no process creation was attempted.
            self._state = "closed"
            self._metrics_closed()
            self._event("state")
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
            rpc: _GuardRpc | None = None
            if self._shared_config is not None:
                if self._state != "starting":
                    return
                from secrets import token_hex

                from ._shared_registration import RegistrationLifecycle
                from ._shared_registration_driver import _RegistrationDriver

                config = self._shared_config
                if self._shared_rpc_factory is not None:
                    rpc = self._shared_rpc_factory(config)
                elif hostname_part(config.acquire_url) is not None:
                    if self._config.max_workers != 1:
                        raise ConfigurationError("Hostname Guard requires exactly one configured worker")
                    from ._coordinator_dns_profile import claim_dns_profile

                    profile, self._dns_profile_lock = claim_dns_profile(config)
                    rpc = _provision_shared_rpc(config, dns_profile=profile)
                else:
                    rpc = _provision_shared_rpc(config)
                registration = RegistrationLifecycle(
                    domain_id=config.domain_id, project_id=config.project_id,
                    slot_id=config.slot_id, boot_nonce=token_hex(16),
                )
                self._registration_driver = _RegistrationDriver(registration, rpc)
            self._resources = await self._loop.run_in_executor(
                self._lane, self._executor.start, self._config)
            self._workers.update(getattr(self._executor, "initial_pids", ()))
            assert self._resources.budget is not None
            self._slots = self._resources.budget.max_workers
            self._queue_capacity = self._resources.budget.max_queue
            if self._registration_driver is not None and self._state == "starting":
                from ._shared_session import _SharedSession

                assert rpc is not None
                driver = self._registration_driver
                try:
                    receipt = await driver.start()
                except UnavailableError:
                    if self._registration_close_requested:
                        return
                    raise
                if self._state == "starting":
                    # The driver has already matched an authenticated fresh
                    # enrollment and positively joined the lifecycle attempt.
                    # REGISTER atomically resets all lanes in this generation.
                    # Never attach or pin on a merely received/late reply.
                    identity = driver.registration.identity
                    assert identity is not None
                    if self._dns_profile_lock is not None and (self._slots != 1 or identity.lanes != 1):
                        raise ConfigurationError("Hostname Guard requires one worker and one authenticated lane")
                    rpc.set_lanes(identity.lanes)
                    self._shared = _SharedSession(self, driver.registration, receipt, rpc, driver)
                    self._shared_event("session_attached")
        except BaseException as exc:
            if isinstance(exc, ConfigurationError):
                self._resources = exc.report
            elif self._executor.report is not None:
                self._resources = self._executor.report
            self._fail()
            if isinstance(exc, (ConfigurationError, _MissingSharedDependency)):
                raise
            raise self._unavailable() from None
        if self._state == "starting":
            self._state = "ready"
            if self._telemetry is not None:
                self._metric("state")
            self._event("state")

    async def run(self, fn: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
        return await self.run_with(RunOptions(), fn, *args, **kwargs)

    async def run_with(self, options: RunOptions, fn: Callable[P, R], /,
                       *args: P.args, **kwargs: P.kwargs) -> R:
        self._owner()
        telemetry = self._telemetry
        recorded = False
        if telemetry is not None and self._loop is not None:
            try:
                recorded = telemetry.enter()
            except Exception:
                telemetry.invalidate()
        call_error: BaseException | None = None
        try:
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
            estimated_bytes = self._resolve_estimated_bytes(options.estimated_bytes)
            loop = asyncio.get_running_loop()
            now = loop.time()
            queue_timeout = self._config.queue_timeout if options.queue_timeout == "default" else options.queue_timeout
            response_timeout = self._config.response_timeout if options.response_timeout == "default" else options.response_timeout
            deadline(now, queue_timeout)
            deadline(now, response_timeout)
            key = self._trace._new_attempt() if self._trace is not None and self._loop is not None else None
            if (key is None and self._shared_trace is not None and self._loop is not None
                    and (self._shared is not None or self._shared_config is not None)):
                key = self._shared_trace._new_attempt()
            if self._state != "ready":
                if key is not None:
                    self._event("reject", reason="unavailable", key=key)
                raise self._unavailable()
            self._advance()
            if self.state != "ready" or (self._shared is not None and not self._shared.gate):
                self._event("reject", reason="unavailable", key=key)
                raise self._unavailable()
            if self._shared is not None:
                from ._shared_admission import AdmissionMode, admission_mode, check_admission

                try:
                    mode = admission_mode(
                        waiting=len(self._waiting), queue_capacity=self._queue_capacity,
                        active=len(self._active), slots=self._slots, lanes=self._shared.capacity,
                        older_unclaimed=any(item.phase is _ClaimPhase.UNCLAIMED for item in self._waiting),
                        queue_nowait=queue_timeout == 0,
                        memory_available=self._fits_memory(estimated_bytes),
                    )
                except (OverloadedError, QueueTimeoutError) as rejection:
                    self._event("reject", reason=self._error_reason(rejection), key=key)
                    raise
                now = loop.time()
                result: asyncio.Future[tuple[Any, Exception | None]] = loop.create_future()
                record = Record(fn, args, kwargs, result, deadline(now, queue_timeout),
                                deadline(now, response_timeout), key, queue_nowait=queue_timeout == 0,
                                estimated_bytes=estimated_bytes)
                try:
                    check_admission(record, mode, now=now)
                except (QueueTimeoutError, ResponseTimeoutError) as rejection:
                    self._shared_event("reject", record, self._error_reason(rejection), time=now)
                    raise
                self._ever_admitted = True
                if mode is AdmissionMode.WAIT:
                    self._waiting[record] = None
                    if self._telemetry is not None:
                        self._metric("admit", record, path="ordinary", time=now)
                    self._event("admit_queued", record, time=now)
                    self._shared_event("admit", record, "ordinary", time=now)
                else:
                    self._shared_event("admit", record, "explicit_nowait" if record.queue_nowait
                                       else "forced_nowait", time=now)
                    self._shared.claim(record, mode, now)
                self._advance()
                try:
                    value, error = await asyncio.shield(result)
                except asyncio.CancelledError:
                    self._abandon(record)
                    self._shared_event("caller_resumed", record, "cancelled")
                    raise
                if self._shared_trace is not None:
                    self._shared_event("caller_resumed", record, self._error_reason(error))
                if error is not None:
                    raise error
                return cast(R, value)
            immediate = (len(self._active) < self._slots and not self._waiting
                         and self._fits_memory(estimated_bytes))
            if not immediate and len(self._waiting) >= self._queue_capacity:
                self._event("reject", reason="overloaded", key=key)
                raise OverloadedError("Compute capacity unavailable")
            now = loop.time()
            q = deadline(now, queue_timeout)
            r = deadline(now, response_timeout)
            record = Record(fn, args, kwargs, loop.create_future(), q, r, key,
                            queue_nowait=queue_timeout == 0, estimated_bytes=estimated_bytes)
            expired = record.expiry(now, immediate=immediate)
            if expired is not None:
                if self._trace is not None:
                    self._event("reject", record, self._error_reason(expired), time=now)
                raise expired
            self._ever_admitted = True
            if immediate:
                self._claim(record, immediate=True, time=now)
            else:
                self._waiting[record] = None
                if self._telemetry is not None:
                    self._metric("admit", record, path="queued", time=now)
                self._event("admit_queued", record, time=now)
            self._advance()
            try:
                value, error = await asyncio.shield(record.result)
            except asyncio.CancelledError:
                self._abandon(record)
                raise
            if error is not None:
                raise error
            return cast(R, value)
        except BaseException as exc:
            call_error = exc
            raise
        finally:
            if recorded and telemetry is not None:
                try:
                    telemetry.finish(call_error)
                except Exception:
                    telemetry.invalidate()

    def _resolve_estimated_bytes(self, estimate: int | None) -> int | None:
        budget = self._config.memory_budget_bytes
        if budget is None:
            if estimate is not None:
                raise ConfigurationError("estimated_bytes requires memory_budget_bytes")
            return None
        if estimate is None:
            estimate = self._config.default_estimated_bytes
        if estimate is None:
            raise ConfigurationError("A memory budget requires a task estimate or default_estimated_bytes")
        if type(estimate) is not int or not 1 <= estimate <= budget:
            raise ConfigurationError("estimated_bytes must be within memory_budget_bytes")
        return estimate

    def _fits_memory(self, estimate: int | None) -> bool:
        budget = self._config.memory_budget_bytes
        if budget is None:
            return estimate is None
        return estimate is not None and estimate <= budget - self._active_estimated_bytes

    def _reserve(self, record: Record, *, time: float | None = None,
                 immediate: bool = False) -> None:
        """Occupy a local slot and charge its estimated bytes before dispatch."""
        assert record.phase is _ClaimPhase.UNCLAIMED and not record.result.done()
        assert len(self._active) < self._slots and self._state == "ready"
        assert self._fits_memory(record.estimated_bytes)
        self._active[record] = None
        self._active_estimated_bytes += record.estimated_bytes or 0
        record.phase = _ClaimPhase.PRECLAIM
        if self._telemetry is not None:
            path: _Path | None = None
            if immediate:
                path = "immediate" if self._shared is None else "zero_wait"
            self._metric("reserve", record, path=path, time=time)

    def _authorize_dispatch(self, record: Record, *, time: float, immediate: bool = False) -> bool:
        """Apply dispatch authorization once using a current owner clock snapshot.

        The snapshot is from this synchronous owner transaction, never the
        time of an off-owner response or other notification.
        """
        if (self._state != "ready" or record not in self._active
                or record.phase is not _ClaimPhase.PRECLAIM
                or record.result.done()):
            return False
        error = record.expiry(time)
        if error is not None:
            self._deliver(record, error=error)
            self._withdraw(record)
            return False
        record.queue_armed = False
        record.phase = _ClaimPhase.AUTHORIZED
        self._pending[record] = None
        # In standalone the claim and authorization are one owner transaction.
        # Keep the original trace boundary and pending occupancy at that point.
        self._event("admit_reserved" if immediate else "reserve", record, time=time)
        return True

    def _claim(self, record: Record, *, time: float, immediate: bool = False) -> None:
        self._reserve(record, time=time, immediate=immediate)
        self._authorize_dispatch(record, time=time, immediate=immediate)

    def _abandon(self, record: Record, error: Exception | None = None) -> None:
        now = None
        if self._telemetry is not None and record._metrics_timing is not None:
            assert self._loop is not None
            now = self._loop.time()
        self._event("abandon", record, "already_delivered" if record.result.done() else "cancelled")
        self._deliver(record, error=error, cancelled=error is None, abandoned_at=now)
        self._remove_waiting(record, "abandon", time=now)
        self._withdraw(record, time=now)
        self._advance()

    def _withdraw(self, record: Record, *, time: float | None = None) -> None:
        if record not in self._active or record.retirement is not None:
            return
        if record.phase is _ClaimPhase.PRECLAIM:
            # Not command eligible; no control lane could have taken this claim.
            self._retired(record, _RetirementProof.NOT_SUBMITTED, "pending_withdrawal", time=time)
        elif record in self._pending:
            del self._pending[record]
            self._retired(record, _RetirementProof.NOT_SUBMITTED, "pending_withdrawal", time=time)
        else:
            with self._handoff_lock:
                withdrawn = self._command is record
                if withdrawn:
                    self._command = None
            if withdrawn:
                self._retired(record, _RetirementProof.NOT_SUBMITTED, "command_withdrawal", time=time)

    def _advance(self) -> None:
        if self._state not in ("ready", "closing"):
            if self._shared is not None:
                self._shared.drive()
            return
        assert self._loop is not None
        now = self._loop.time()
        for record in tuple(self._waiting):
            error = record.expiry(now)
            if error is not None:
                self._remove_waiting(record, "expiry", time=now)
                self._deliver(record, error=error)
                self._withdraw(record)
        for record in tuple(self._active):
            if not record.result.done():
                error = record.expiry(now)
                if error is not None:
                    self._deliver(record, error=error, abandoned_at=now)
                    self._withdraw(record, time=now)
        while (self._state == "ready" and self._shared is None
               and self._waiting and len(self._active) < self._slots):
            record = next(iter(self._waiting))
            reserve_at = self._loop.time()
            error = record.expiry(reserve_at)
            if error is not None:
                self._remove_waiting(record, "expiry", time=reserve_at)
                self._deliver(record, error=error)
            elif self._fits_memory(record.estimated_bytes):
                del self._waiting[record]
                self._claim(record, time=reserve_at)
            else:
                break
        if self._shared is not None:
            from ._shared_admission import AdmissionMode

            while (self._state == "ready" and self._shared.free
                   and len(self._active) < self._slots):
                older = next((item for item in self._waiting
                              if item.phase is _ClaimPhase.UNCLAIMED), None)
                if older is None:
                    break
                reserve_at = self._loop.time()
                error = older.expiry(reserve_at)
                if error is not None:
                    self._remove_waiting(older, "expiry", time=reserve_at)
                    self._deliver(older, error=error)
                elif self._fits_memory(older.estimated_bytes):
                    self._shared.claim(older, AdmissionMode.WAIT, reserve_at)
                else:
                    break
            self._shared.drive()
        if (self._state == "ready" and self._pending and not self._busy
                and (self._shared is None or self._shared.gate)):
            record, _ = self._pending.popitem(last=False)
            with self._handoff_lock:
                self._command = record
            record.phase = _ClaimPhase.DISPATCHING
            self._dispatching = record
            self._event("dispatch", record)
            assert self._lane is not None
            try:
                self._lane.submit(self._submit, record)
            except BaseException:
                with self._handoff_lock:
                    withdrawn = self._command is record
                    if withdrawn:
                        self._command = None
                # If take won, keep the identity for a possible authoritative
                # late ack (e.g. launcher mismatch), even though admissions fail.
                if withdrawn:
                    self._dispatching = None
                self._event("dispatch_failed", record, "withdrawn" if withdrawn else "uncertain")
                if withdrawn:
                    self._retired(record, _RetirementProof.NOT_SUBMITTED, "command_withdrawal")
                    self._deliver(record, error=SubmissionError("Compute submission failed"))
                self._fail()
                return
        assert len(self._active) <= self._slots
        assert len(self._waiting) <= self._queue_capacity
        assert self._pending.keys() <= self._active.keys()
        if self._shared is None:
            assert not (self._active.keys() & self._waiting.keys())
        else:
            assert len(self._active) <= self._shared.capacity
            assert self._active.keys() == self._shared.claims.keys()
            assert all(record.phase is _ClaimPhase.PRECLAIM
                       for record in self._active.keys() & self._waiting.keys())
        times = [t for record in self._waiting for t in (record.armed_queue_deadline, record.response_deadline)
                 if t is not None]
        times += [t for record in self._active if not record.result.done()
                  for t in (record.armed_queue_deadline, record.response_deadline) if t is not None]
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
        tracing = record.trace_key is not None
        taken_at = None
        with self._handoff_lock:
            taken = self._command is record
            if taken:
                self._command = None
                if tracing:
                    taken_at = self._loop.time()
        if not taken:
            self._loop.call_soon_threadsafe(self._ack, record, None, "withdrawn")
            return
        if taken_at is not None:
            self._loop.call_soon_threadsafe(self._handoff_observed, record.trace_key, taken_at)
        # A delayed event-loop timer cannot allow an already-expired
        # command to reach the process executor.
        if record.response_deadline is not None and self._loop.time() >= record.response_deadline:
            self._loop.call_soon_threadsafe(
                self._ack, record, ResponseTimeoutError("Compute response deadline expired"),
                "response_timeout", taken_at, self._loop.time() if tracing else None,
            )
            return
        try:
            backend = self._executor.submit(record.fn, record.args, record.kwargs)
        except (SerializationError, SubmissionError, LauncherMismatch) as exc:
            self._loop.call_soon_threadsafe(
                self._ack, record, exc, None, taken_at, self._loop.time() if tracing else None,
            )
        except BaseException:
            self._loop.call_soon_threadsafe(
                self._ack, record, UnavailableError("Compute capacity unavailable"),
                "unavailable", taken_at, self._loop.time() if tracing else None,
            )
        else:
            self._loop.call_soon_threadsafe(
                self._ack, record, None, "accepted", taken_at, self._loop.time() if tracing else None,
            )
            backend.add_done_callback(lambda future: self._backend_done(record, future))

    def _handoff_observed(self, key: _TraceKey | None, taken_at: float) -> None:
        self._event("handoff", key=key, lane_taken_at=taken_at)

    def _ack(self, record: Record, error: Exception | None, reason: str | None = None,
             taken_at: float | None = None, backend_at: float | None = None) -> None:
        # A withdrawn command still owns the lane until its ack. A duplicate
        # or stale notification cannot clear a newer dispatch reservation.
        if self._dispatching is not record:
            return
        self._dispatching = None
        if self._shared is not None:
            # The exact command has concluded: no control path can read its
            # payload again. Discard references even if acceptance is
            # uncertain, without changing the charged claim or its proof.
            record.drop_payload()
        if self._trace is not None or self._shared_trace is not None:
            self._event("submit_ack", record, reason or self._error_reason(error),
                        lane_taken_at=taken_at, backend_at=backend_at)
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
                # Launcher validation failed before pool.submit. Preserve
                # standalone's generation-wide freeze/retirement behavior;
                # the local no-submit evidence itself is already definitive.
                if self._shared is None:
                    if (self._record_retirement(record, _RetirementProof.NOT_SUBMITTED)
                            and self._telemetry is not None):
                        self._metric("state")
                else:
                    self._retired(record, _RetirementProof.NOT_SUBMITTED, "submit_rejected")
                self._fail()
                return
            if isinstance(error, UnavailableError):
                self._fail()
                return
            self._complete(record, None, error, proof=_RetirementProof.NOT_SUBMITTED,
                           retirement="submit_rejected")
        elif reason == "accepted" and record.phase is _ClaimPhase.DISPATCHING:
            record.phase = _ClaimPhase.SUBMITTED
        self._advance()

    def _backend_done(self, record: Record, future: Future[Outcome]) -> None:
        assert self._loop is not None
        observed_at = self._loop.time() if record.trace_key is not None else None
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
        self._loop.call_soon_threadsafe(self._outcome, record, outcome, value, error, observed_at)

    def _outcome(self, record: Record, outcome: Outcome | None, value: Any, error: Exception | None,
                 observed_at: float | None = None) -> None:
        if self._trace is not None or self._shared_trace is not None:
            self._event("backend_observed", record, self._error_reason(error), backend_at=observed_at)
        if record not in self._active or record.retirement is not None:
            return
        # A real accepted submission ack is posted before registration of the
        # future callback, even when the backend future is already completed.
        if record.phase not in (_ClaimPhase.SUBMITTED, _ClaimPhase.UNCERTAIN):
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
        self._complete(record, value, error, proof=_RetirementProof.RETIRED)

    def _complete(self, record: Record, value: Any, error: Exception | None,
                  *, proof: _RetirementProof, retirement: str = "backend_completion") -> None:
        if record not in self._active or record.retirement is not None:
            return
        if self._state == "failed":
            # Definitive adapter rejection is still no-submit evidence.
            # A peer's late backend result cannot prove generation retirement.
            if proof is _RetirementProof.NOT_SUBMITTED:
                if self._shared is None:
                    if self._record_retirement(record, proof) and self._telemetry is not None:
                        self._metric("state")
                else:
                    self._retired(record, proof, retirement)
                    self._shared.drive()
            return
        assert self._loop is not None
        self._retired(record, proof, retirement)
        delivery_at = self._loop.time()
        self._deliver(record, value, record.expiry(delivery_at) or error, time=delivery_at)
        self._advance()

    def _stop_admission(self, *, graceful: bool = False,
                        abandoned_at: float | None = None) -> None:
        assert self._loop is not None
        now = self._loop.time()
        # Graceful error selection uses the clock at disarm. Metrics can
        # observe an earlier state or gate transition that ended eligibility.
        if abandoned_at is None:
            abandoned_at = now

        def error(record: Record) -> Exception:
            return (record.expiry(now) if graceful else None) or self._unavailable()

        self._cancel_timer()
        for record in tuple(self._waiting):
            self._deliver(record, error=error(record))
            self._remove_waiting(record, "admission_stopped", time=abandoned_at)
        for record in tuple(self._active):
            if record.phase is _ClaimPhase.PRECLAIM or record in self._pending:
                self._deliver(record, error=error(record), abandoned_at=abandoned_at)
                self._withdraw(record, time=abandoned_at)
        with self._handoff_lock:
            command = self._command
            if command is not None:
                self._command = None
        if command is not None:
            self._retired(command, _RetirementProof.NOT_SUBMITTED, "command_withdrawal",
                          time=abandoned_at)
            self._deliver(command, error=error(command), abandoned_at=abandoned_at)

    def _mark_uncertain(self) -> None:
        # All records left after confirmed pre-handoff withdrawals may
        # still be owned by the failing backend generation.
        for record in self._active:
            if record.retirement is None and record.phase is not _ClaimPhase.UNCERTAIN:
                if self._telemetry is not None:
                    self._telemetry_uncertain += 1
                record.phase = _ClaimPhase.UNCERTAIN
            # The original standalone trace labels every claim conservatively
            # held until generation retirement, including launcher rejection.
            self._event("uncertain", record)
        if self._telemetry is not None:
            self._metric("state")

    def _fail(self) -> None:
        newly_failed = self._state != "failed"
        abandoned_at = None
        if newly_failed and self._telemetry is not None:
            assert self._loop is not None
            abandoned_at = self._loop.time()
        self._state = "failed"
        if newly_failed:
            if self._telemetry is not None:
                self._metric("state")
            self._event("state")
        if self._shared is not None:
            self._shared.stop(abandoned_at=abandoned_at)
        self._stop_admission(abandoned_at=abandoned_at)
        if newly_failed:
            self._mark_uncertain()
        assert self._loop is not None
        for record in self._active:
            error = record.expiry(self._loop.time()) if self._shared is not None else None
            self._deliver(record, error=error or self._unavailable())
        if self._shared is not None:
            self._shared.drive()
        self._ensure_teardown()

    def _ensure_teardown(self) -> None:
        # Stop registration readiness before awaiting startup. In particular,
        # startup may be waiting for a driver that will not return ACTIVE.
        if self._registration_driver is not None:
            if (self._state == "closing"
                    and not self._registration_driver.registration.closing):
                self._registration_close_requested = True
            self._registration_driver.begin_close()
        if self._teardown is None:
            assert self._loop is not None
            self._teardown = self._loop.create_task(self._retire())
            self._teardown.add_done_callback(self._drain)

    async def close(self) -> None:
        self._owner()
        if self._state == "new":
            self._state = "closed"
            self._metrics_closed()
            return
        if self._state == "closed":
            return
        abandoned_at = None
        if self._state not in ("failed", "closing"):
            if self._telemetry is not None:
                assert self._loop is not None
                abandoned_at = self._loop.time()
            self._state = "closing"
            if self._telemetry is not None:
                self._metric("state")
            self._event("state")
        if self._shared is not None:
            self._shared.stop(abandoned_at=abandoned_at)
        self._stop_admission(graceful=self._state == "closing", abandoned_at=abandoned_at)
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
        shutdown_failed = False
        loop = self._loop

        def mark_shutdown_unproven() -> None:
            newly_failed = self._state != "failed"
            self._state = "failed"
            if newly_failed:
                self._event("state")
                self._mark_uncertain()
            self._event("shutdown_unproven")
            for record in self._active:
                error = record.expiry(loop.time()) if self._shared is not None else None
                self._deliver(record, error=error or self._unavailable())

        try:
            proven = await self._loop.run_in_executor(self._lane, self._executor.shutdown)
            if not proven:
                raise ShutdownError("Compute worker retirement could not be confirmed")
        except BaseException:
            mark_shutdown_unproven()
            if self._shared is None and self._registration_driver is None:
                raise ShutdownError("Compute worker retirement could not be confirmed") from None
            shutdown_failed = True
        finally:
            try:
                await asyncio.to_thread(self._lane.shutdown, wait=True)
            except BaseException:
                if self._registration_driver is None:
                    raise
                if not shutdown_failed:
                    mark_shutdown_unproven()
                shutdown_failed = True
        if shutdown_failed:
            # Continue evidence-backed reconciliation independently of the
            # failed backend. Uncertain submissions stay charged, with no
            # fabricated completion or registration close.
            if self._shared is not None:
                await self._shared.drain()
            if self._registration_driver is not None:
                await self._registration_driver.close(submissions_stopped=False, lanes_settled=False)
            raise ShutdownError("Compute worker retirement could not be confirmed") from None
        self._event("shutdown_proven")
        for record in tuple(self._active):
            if self._shared is None:
                self._record_retirement(record, _RetirementProof.GENERATION_TERMINATED)
                self._release_active(record, "generation_retirement")
            else:
                self._retired(record, _RetirementProof.GENERATION_TERMINATED,
                              "generation_retirement")
                if not record.result.done():
                    self._deliver(record, error=record.expiry(self._loop.time()) or self._unavailable())
        self._dispatching = None
        self._cancel_timer()
        if self._shared is not None:
            await self._shared.drain()
        if self._registration_driver is not None:
            from ._shared_registration import RegistrationClosure

            # No attached session means no lane could have issued a request.
            # Otherwise every issued sequence must be terminal and its attempt
            # positively joined. The executor/control thread have joined, and
            # admissions are permanently stopped before any CLOSE is sent.
            closure = await self._registration_driver.close(
                submissions_stopped=True,
                lanes_settled=self._shared is None or self._shared.settled,
            )
            registration_closed = closure in (RegistrationClosure.CLOSED,
                                               RegistrationClosure.NEVER_ENROLLED)
        else:
            # The fake-only attachment has no owned registration driver and
            # therefore cannot prove registration closure.
            registration_closed = self._shared is None
        if not registration_closed:
            self._state = "failed"
            self._event("state")
            raise ShutdownError("Shared registration closure could not be confirmed")
        if self._dns_profile_lock is not None:
            # Retain ownership on any unproven shutdown above. Only the
            # established retirement and CLOSE path releases the manifest.
            fd, self._dns_profile_lock = self._dns_profile_lock, None
            os.close(fd)
        self._state = "closed"
        self._metrics_closed()
        self._event("state")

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
