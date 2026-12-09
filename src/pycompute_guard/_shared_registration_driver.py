"""Bounded owner-loop driver for one private shared registration lifecycle.

The attempt coroutine owns transport cleanup. An owner deadline is logical
uncertainty, never a positive physical join or cancellation authority. The
guard owns the startup/teardown awaiters and independently proves the local
submission stop and lane settlement; this driver never opens an admission gate.
"""
from __future__ import annotations

import asyncio
import random
from collections.abc import Callable
from enum import StrEnum
from typing import Protocol

from ._coordinator_protocol import ErrorCode, Operation, Request, Result, build_result
from ._shared_registration import RegistrationClosure, RegistrationLifecycle
from .errors import UnavailableError

_RPC_SECONDS = 2.0
_RETRY_SECONDS = 0.1
_MAX_RETRY_SECONDS = 1.0


class StatusOutcome(StrEnum):
    ACTIVE = "ACTIVE"
    TRANSIENT = "TRANSIENT"
    PERMANENT = "PERMANENT"


_StatusNotification = tuple[object, Callable[[object, StatusOutcome], None]]


class _RegistrationRpc(Protocol):
    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        """One logical response event at most; True only with positive physical join.

        The adapter implements cancellation/close/join under its own absolute
        attempt deadline; this owner never cancels the coroutine to infer join.
        """
        ...


class _RegistrationDriver:
    def __init__(self, registration: RegistrationLifecycle, rpc: _RegistrationRpc) -> None:
        self.registration = registration
        self._rpc = rpc
        self._loop = asyncio.get_running_loop()
        self._changed = asyncio.Event()
        self._attempt: Request | None = None
        self._task: asyncio.Task[bool] | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._timer_token: object | None = None
        self._deadline = 0.0
        self._applied = False
        self._reply: Result | ErrorCode | None = None
        self._receipt: Result | None = None
        self._retry = _RETRY_SECONDS
        self._started = False
        self._proved_close = False
        self._ready_once = False
        self._runtime_pending: _StatusNotification | None = None
        self._runtime_attempt: _StatusNotification | None = None
        self._runtime_uncertain = False
        self._runtime_permanent = False

    async def start(self) -> Result:
        """Obtain this incarnation's registration evidence, not admission authority.

        An unavailable status check fails startup. A lost REGISTER with joined
        transport may reconcile via exact predecessor or own-identity status.
        The guard's owned teardown must call begin_close() even on cancellation
        or startup failure, and close() with its irreversible local proof.
        """
        assert not self._started
        self._started = True
        self._drive()
        while not self.registration.closing:
            if self.registration.registration_active:
                assert self._receipt is not None
                self._ready_once = True
                return self._receipt
            self._changed.clear()
            await self._changed.wait()
        raise UnavailableError("Shared registration unavailable")

    def request_reconciliation(
        self, epoch: object, notify: Callable[[object, StatusOutcome], None],
    ) -> None:
        """Request current-incarnation STATUS on the existing lifecycle lane.

        Called only by the owner after successful startup. An epoch change
        invalidates a previous ACTIVE observation even if its attempt still
        owns cleanup. The latest epoch wins; it does not allocate a queue,
        displace an attempt, or bypass uncertainty backoff. Notifications run
        synchronously on the owner, which may rotate the epoch immediately.
        ACTIVE requires a timely compatible reply *and* positive physical
        join for exactly that epoch. Uncertainty and permanent incompatibility
        instead invalidate the latest evidence, irrespective of attempt epoch.
        """
        assert self._ready_once
        if self.registration.closing:
            return
        pending = self._runtime_pending
        if pending is not None and pending[0] is epoch:
            return
        self._runtime_pending = (epoch, notify)
        self.registration.require_status()
        self._drive()

    def _notify_status(self, outcome: StatusOutcome) -> None:
        pending = self._runtime_pending
        if pending is not None:
            epoch, notify = pending
            notify(epoch, outcome)

    def _runtime_failure(self) -> None:
        if not self._runtime_permanent:
            self._runtime_permanent = True
            self._notify_status(StatusOutcome.PERMANENT)
            self._runtime_pending = None

    def _runtime_uncertainty(self) -> None:
        if (not self._runtime_uncertain and self._runtime_pending is not None
                and not self.registration.closing):
            self._runtime_uncertain = True
            self.registration.require_status()
            self._notify_status(StatusOutcome.TRANSIENT)

    def begin_close(self) -> None:
        """Stop startup readiness immediately, without joining any owned I/O."""
        already_closing = self.registration.closing
        self._runtime_pending = None
        self.registration.begin_close()
        self._receipt = None
        if not already_closing and self._attempt is None:
            self._cancel_timer()
        self._changed.set()

    async def close(self, *, submissions_stopped: bool, lanes_settled: bool) -> RegistrationClosure:
        """Retire on positive guard proof, or report unresolved after owned join.

        A lost REGISTER must be resolved even during shutdown, and a lost CLOSE
        retried against the identical incarnation. Transient failure can wait
        indefinitely. An unconfirmed physical join (or permanent incompatible
        response) prevents clean closure; do not launch replacement attempts.
        """
        self.begin_close()
        if submissions_stopped is True and lanes_settled is True:
            self._proved_close = True
            self.registration.attest_close(submissions_stopped=True, lanes_settled=True)
        self._drive()
        while self._task is not None or self._timer is not None:
            self._changed.clear()
            await self._changed.wait()
        return self.registration.closure

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
        self._timer = None
        self._timer_token = None

    def _schedule(self, due: float, callback: Callable[[], None]) -> None:
        assert self._timer is None
        token = object()
        self._timer_token = token

        def fire() -> None:
            if token is not self._timer_token:
                return
            self._timer = None
            self._timer_token = None
            # call_at can fire a clock tick early. Never extend/round down
            # the logical deadline or the selected backoff.
            if self._loop.time() < due:
                self._schedule(due, callback)
            else:
                callback()

        self._timer = self._loop.call_at(due, fire)

    def _drive(self) -> None:
        if (self._attempt is not None or self._timer is not None
                or (self.registration.closing and not self._proved_close)):
            return
        request = self.registration.next_request()
        if request is None:
            return
        self._attempt = request
        self._runtime_attempt = self._runtime_pending if not self.registration.closing else None
        self._runtime_uncertain = False
        self._runtime_permanent = False
        if self._runtime_attempt is not None:
            assert request.operation == Operation.REGISTRATION_STATUS
        self._applied = False
        self._reply = None
        self._deadline = self._loop.time() + _RPC_SECONDS
        self._schedule(self._deadline, lambda: self._expired(request))

        def emit(reply: Result | ErrorCode) -> None:
            self._loop.call_soon_threadsafe(self._observe, request, reply)

        self._task = self._loop.create_task(self._rpc.run(request, emit))
        self._task.add_done_callback(lambda task: self._joined(request, task))

    def _apply(self, request: Request, reply: Result | ErrorCode | None) -> None:
        self._applied = True
        self._reply = reply
        self.registration.apply(request, reply)
        if self._runtime_attempt is not None:
            if self.registration.closing:
                # This includes an authoritative same-incarnation FENCE,
                # which permits evidence-backed CLOSE but not more STATUS.
                self._runtime_failure()
            elif not isinstance(reply, Result):
                self._runtime_uncertainty()
        elif (not self.registration.closing
                and not isinstance(reply, Result)
                and (request.operation == Operation.REGISTRATION_STATUS or reply == ErrorCode.RATE_LIMITED)):
            # Startup cannot wait endlessly for an inaccessible coordinator.
            # There may already be an ambiguous REGISTER, so retain history.
            self.begin_close()
        self._changed.set()

    def _observe(self, request: Request, reply: Result | ErrorCode) -> None:
        if request is not self._attempt or self._applied:
            return
        if self._loop.time() >= self._deadline:
            self._expired(request)
        else:
            self._apply(request, reply)

    def _expired(self, request: Request) -> None:
        if request is not self._attempt:
            return
        if not self._applied:
            self._apply(request, None)
        # An overdue physical cleanup cannot establish startup readiness,
        # even if the logical reply was timely. Preserve the attempt and
        # continue waiting; a confirmed join can then reconcile/close it.
        if self._runtime_attempt is not None:
            # A timely ACTIVE reply cannot survive an overdue physical
            # cleanup, but ordinary uncertainty does not end the lifecycle.
            self._runtime_uncertainty()
        elif not self.registration.closing:
            self.begin_close()

    def _joined(self, request: Request, task: asyncio.Task[bool]) -> None:
        if request is not self._attempt or task is not self._task:
            return
        self._cancel_timer()
        try:
            joined = task.result() is True
        except BaseException:
            joined = False
        if self._loop.time() >= self._deadline:
            self._expired(request)
        if not self._applied:
            self._apply(request, None)
        self.registration.joined(request, cleanup_joined=joined)
        self._task = None
        if not joined:
            # Retain the poisoned reservation; not even a valid reply is
            # sufficient to assume physical cleanup completed.
            if self._runtime_attempt is not None:
                self._runtime_failure()
                self._runtime_attempt = None
            self._changed.set()
            return
        self._attempt = None
        reply = self._reply
        self._reply = None
        runtime_attempt = self._runtime_attempt
        self._runtime_attempt = None
        if runtime_attempt is not None:
            if self.registration.closing:
                # An explicit close disarms runtime retries immediately.
                # An authoritative fence may also allow exact CLOSE once the
                # owner independently supplies the irreversible local proof.
                self._drive()
            elif self._runtime_uncertain:
                self._backoff()
            else:
                self._retry = _RETRY_SECONDS
                if (self.registration.registration_active
                        and runtime_attempt is self._runtime_pending):
                    self._notify_status(StatusOutcome.ACTIVE)
                else:
                    # A newer epoch invalidated the old STATUS, before or
                    # after logical receipt. Only a new joined STATUS counts.
                    self._drive()
        elif self.registration.registration_active:
            # The lifecycle checked trusted enrollment, pinned predecessor,
            # exact nonce/CAS, generation, lanes and ACTIVE plus joined.
            # A recovered own-identity STATUS is equivalent evidence for the
            # fresh lanes, because no application submission has occurred.
            assert isinstance(reply, Result)
            self._receipt = build_result(Operation.REGISTER, reply.fields)
            self._retry = _RETRY_SECONDS
        elif isinstance(reply, Result):
            self._retry = _RETRY_SECONDS
            self._drive()
        elif (not self.registration.failed
              and self.registration.closure == RegistrationClosure.UNRESOLVED
              and (not self.registration.closing or self._proved_close)):
            # Bound uncertainty retries and jitter their spacing. A valid
            # authoritative result resets the backoff; no missed retry backlog.
            self._backoff()
        self._changed.set()

    def _backoff(self) -> None:
        delay = min(_MAX_RETRY_SECONDS, self._retry * random.uniform(1.0, 1.25))
        self._retry = min(_MAX_RETRY_SECONDS, self._retry * 2)
        self._schedule(self._loop.time() + delay, self._retry_due)

    def _retry_due(self) -> None:
        self._drive()
        self._changed.set()
