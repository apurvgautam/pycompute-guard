"""Private real-path lifecycle wiring with controllable transport/join evidence."""
from __future__ import annotations

import asyncio
import threading
from collections.abc import Callable
from dataclasses import dataclass

import pytest

from pycompute_guard import ComputeGuard, ConfigurationError, GuardConfig, RunOptions, UnavailableError
from pycompute_guard._coordinator_config import SharedConfig
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, Request, Result, build_result
from pycompute_guard._shared_registration import RegistrationClosure
from pycompute_guard.errors import LifecycleError, ShutdownError
from test_engine import Fake, identity, until

DOMAIN = "a" * 32


def settings() -> SharedConfig:
    return SharedConfig(
        acquire_url="https://127.0.0.1:8743", observe_url="https://127.0.0.1:8744",
        settlement_url="https://127.0.0.1:8745", domain_id=DOMAIN, slot_id="slot",
        project_id="project", ca_file="/private/guard/ca", credential_file="/private/guard/slot",
    )


@dataclass
class Attempt:
    request: Request
    emit: Callable[[Result | ErrorCode], None]
    join: asyncio.Future[bool]

    def registration(self, status: str, generation: int, nonce: str | None,
                     *, joined: bool | None = True, **changes: object) -> None:
        self.emit(build_result(self.request.operation, dict(
            domain_id=DOMAIN, project_id="project", slot_id="slot", lanes=2,
            status=status, generation=generation, boot_nonce=nonce,
        ) | changes))
        if joined is not None:
            self.join.set_result(joined)

    def lane(self, state: str, wait_ms: int, *, reason: str | None = None,
             joined: bool | None = True) -> None:
        fields = {key: self.request.fields[key] for key in (
            "domain_id", "generation", "boot_nonce", "seq", "lane",
        )}
        self.emit(build_result(self.request.operation, fields | dict(
            slot_id="slot", registration_status="ACTIVE", state=state, wait_ms=wait_ms,
            reason=reason, uncertain=False, origin="CLIENT" if state == "SETTLED" else None,
        )))
        if joined is not None:
            self.join.set_result(joined)


class Rpc:
    def __init__(self) -> None:
        self.attempts: list[Attempt] = []
        self.pending: asyncio.Queue[Attempt] = asyncio.Queue()
        self.pins: list[int] = []
        self.inflight: set[int | None] = set()
        self.factory_calls: list[SharedConfig] = []

    def factory(self, config: SharedConfig) -> Rpc:
        self.factory_calls.append(config)
        return self

    def set_lanes(self, lanes: int) -> None:
        assert not self.inflight and not self.pins
        self.pins.append(lanes)

    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        lane = request.fields.get("lane")
        assert lane is None or type(lane) is int and self.pins == [2]
        assert lane not in self.inflight
        self.inflight.add(lane)
        attempt = Attempt(request, emit, asyncio.get_running_loop().create_future())
        self.attempts.append(attempt)
        self.pending.put_nowait(attempt)
        try:
            return await attempt.join
        finally:
            self.inflight.remove(lane)

    async def take(self, operation: Operation) -> Attempt:
        attempt = await asyncio.wait_for(self.pending.get(), 5)
        assert attempt.request.operation == operation
        return attempt


def setup(backend: Fake | None = None) -> tuple[ComputeGuard, Fake, Rpc]:
    guard = ComputeGuard(GuardConfig(max_workers=1, queue_timeout=None))
    if backend is None:
        backend = Fake()
    guard._executor = backend
    rpc = Rpc()
    guard._configure_shared(settings(), rpc_factory=rpc.factory)
    return guard, backend, rpc


async def spin() -> None:
    for _ in range(8):
        await asyncio.sleep(0)


async def register(rpc: Rpc) -> Attempt:
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.registration("NEVER", 0, None)
    attempt = await rpc.take(Operation.REGISTER)
    assert attempt.request.fields["expected_generation"] == 0
    return attempt


def nonce_of(attempt: Attempt) -> str:
    value = attempt.request.fields["boot_nonce"]
    assert isinstance(value, str) and len(value) == 32
    return value


async def enroll(guard: ComputeGuard, rpc: Rpc) -> str:
    starting = asyncio.create_task(guard.start())
    attempt = await register(rpc)
    nonce = nonce_of(attempt)
    attempt.registration("ACTIVE", 1, nonce)
    await asyncio.wait_for(starting, 5)
    assert guard.state == "ready" and rpc.pins == [2]
    assert guard._shared is not None and guard._shared.rpc is rpc
    return nonce


async def close_receipt(guard: ComputeGuard, rpc: Rpc, nonce: str) -> Attempt:
    close = await rpc.take(Operation.CLOSE)
    assert close.request.fields == {
        "domain_id": DOMAIN, "generation": 1, "boot_nonce": nonce,
    }
    assert guard.state != "ready"
    return close


@pytest.mark.asyncio
async def test_probes_registration_and_join_before_readiness_and_one_shot_close() -> None:
    class Blocked(Fake):
        entered, release = threading.Event(), threading.Event()

        def start(self, config):
            self.entered.set()
            assert self.release.wait(5)
            return super().start(config)

    guard, backend, rpc = setup(Blocked())
    with pytest.raises(LifecycleError):
        guard._configure_shared(settings(), rpc_factory=rpc.factory)
    starting = asyncio.create_task(guard.start())
    await until(backend.entered.is_set)
    try:
        assert len(rpc.factory_calls) == 1 and not rpc.attempts
        assert guard.state == "starting"
        with pytest.raises(UnavailableError):
            await guard.run(identity, 1)
    finally:
        backend.release.set()
    attempt = await register(rpc)
    nonce = nonce_of(attempt)
    attempt.registration("ACTIVE", 1, nonce, joined=None)
    await spin()
    assert guard.state == "starting" and not rpc.pins
    attempt.join.set_result(True)
    await asyncio.wait_for(starting, 5)
    assert guard.state == "ready" and rpc.pins == [2]
    closing = asyncio.create_task(guard.close())
    receipt = await close_receipt(guard, rpc, nonce)
    assert backend.shutdown_count == 1
    receipt.registration("CLOSED", 1, nonce, joined=None)
    await spin()
    assert not closing.done()
    another = asyncio.create_task(guard.close())
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    receipt.join.set_result(True)
    await asyncio.wait_for(another, 5)
    assert guard.state == "closed" and backend.shutdown_count == 1
    assert not rpc.inflight
    with pytest.raises(LifecycleError):
        await guard.start()
    await guard.close()


@pytest.mark.asyncio
async def test_close_during_probes_does_not_register() -> None:
    class Blocked(Fake):
        entered, release = threading.Event(), threading.Event()

        def start(self, config):
            self.entered.set()
            assert self.release.wait(5)
            return super().start(config)

    guard, backend, rpc = setup(Blocked())
    starting = asyncio.create_task(guard.start())
    await until(backend.entered.is_set)
    closing = asyncio.create_task(guard.close())
    try:
        await until(lambda: guard.state == "closing")
        assert not rpc.attempts
    finally:
        backend.release.set()
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(starting, 5)
    await asyncio.wait_for(closing, 5)
    assert guard.state == "closed" and not rpc.attempts and not rpc.pins
    assert guard._registration_driver.registration.closure == RegistrationClosure.NEVER_ENROLLED


@pytest.mark.asyncio
async def test_close_while_status_inflight_stops_start_without_cyclic_wait() -> None:
    guard, backend, rpc = setup()
    starting = asyncio.create_task(guard.start())
    attempt = await rpc.take(Operation.REGISTRATION_STATUS)
    closing = asyncio.create_task(guard.close())
    await until(lambda: backend.shutdown_count == 1)
    # Local shutdown can proceed, but the outstanding physical reservation
    # prevents even the never-enrolled proof from authorizing clean close.
    assert not closing.done() and not starting.done()
    attempt.registration("NEVER", 0, None)
    await asyncio.wait_for(closing, 5)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(starting, 5)
    assert guard.state == "closed" and len(rpc.attempts) == 1 and not rpc.pins


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_start", [False, True])
async def test_registration_interruption_does_not_log_shield_exception(cancel_start: bool) -> None:
    loop = asyncio.get_running_loop()
    previous_handler = loop.get_exception_handler()
    contexts: list[dict] = []
    loop.set_exception_handler(lambda loop, context: contexts.append(context))
    try:
        guard, backend, rpc = setup()
        starting = asyncio.create_task(guard.start())
        attempt = await register(rpc)
        nonce = nonce_of(attempt)
        closing = None
        if cancel_start:
            starting.cancel()
        else:
            closing = asyncio.create_task(guard.close())
        await until(lambda: backend.shutdown_count == 1)
        attempt.registration("ACTIVE", 1, nonce)
        receipt = await close_receipt(guard, rpc, nonce)
        receipt.registration("CLOSED", 1, nonce)
        with pytest.raises(asyncio.CancelledError if cancel_start else UnavailableError):
            await asyncio.wait_for(starting, 5)
        if closing is not None:
            await asyncio.wait_for(closing, 5)
        await spin()
        assert guard.state == "closed" and not rpc.pins and not rpc.inflight
        assert guard._registration_driver.registration.closure == RegistrationClosure.CLOSED
        assert not contexts
    finally:
        loop.set_exception_handler(previous_handler)


@pytest.mark.asyncio
async def test_prior_registration_failure_is_not_masked_by_close() -> None:
    guard, backend, rpc = setup()
    starting = asyncio.create_task(guard.start())
    attempt = await rpc.take(Operation.REGISTRATION_STATUS)
    driver = guard._registration_driver
    assert driver is not None
    # A driver failure can stop registration before the guard's close runs.
    driver.begin_close()
    closing = asyncio.create_task(guard.close())
    await until(lambda: backend.shutdown_count == 1)
    attempt.registration("NEVER", 0, None)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(starting, 5)
    await asyncio.wait_for(closing, 5)
    assert guard._startup is not None
    assert isinstance(guard._startup.exception(), UnavailableError)


@pytest.mark.asyncio
@pytest.mark.parametrize("ambiguous", [False, True])
async def test_cancel_start_during_register_reconciles_exact_nonce_and_closes(ambiguous: bool) -> None:
    guard, backend, rpc = setup()
    starting = asyncio.create_task(guard.start())
    attempt = await register(rpc)
    nonce = nonce_of(attempt)
    starting.cancel()
    await until(lambda: backend.shutdown_count == 1)
    assert not starting.done() and guard.state != "ready"
    if ambiguous:
        attempt.emit(ErrorCode.UNAVAILABLE)
        attempt.join.set_result(True)
        status = await rpc.take(Operation.REGISTRATION_STATUS)
        status.registration("NEVER", 0, None)
        retry = await rpc.take(Operation.REGISTER)
        assert retry.request.fields == attempt.request.fields
        retry.registration("ACTIVE", 1, nonce)
    else:
        attempt.registration("ACTIVE", 1, nonce)
    close = await close_receipt(guard, rpc, nonce)
    close.emit(ErrorCode.UNAVAILABLE)
    close.join.set_result(True)
    retry = await close_receipt(guard, rpc, nonce)
    retry.registration("CLOSED", 1, nonce)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(starting, 5)
    assert guard.state == "closed" and not rpc.pins and guard._shared is None
    assert len(rpc.factory_calls) == 1 and backend.shutdown_count == 1


@pytest.mark.asyncio
async def test_settlement_during_backend_drain_and_close_only_after_join() -> None:
    guard, backend, rpc = setup()
    nonce = await enroll(guard, rpc)
    work = asyncio.create_task(guard.run(identity, 42))
    acquire = await rpc.take(Operation.ACQUIRE)
    wait_ms = int(acquire.request.fields["wait_ms"])
    acquire.lane("GRANTED", wait_ms)
    await until(lambda: len(backend.submissions) == 1)
    backend.retire.clear()
    closing = asyncio.create_task(guard.close())
    try:
        await until(lambda: backend.shutdown_count == 1)
        backend.finish(0)
        assert await work == 42
        complete = await rpc.take(Operation.COMPLETE)
        assert complete.request.fields["reason"] == "RETIRED"
        complete.lane("SETTLED", wait_ms, reason="RETIRED", joined=None)
        await spin()
        assert guard._active and rpc.pending.empty()
    finally:
        backend.retire.set()
    await spin()
    assert not closing.done()
    complete.join.set_result(True)
    receipt = await close_receipt(guard, rpc, nonce)
    assert not guard._active and guard._shared.settled
    receipt.registration("CLOSED", 1, nonce)
    await asyncio.wait_for(closing, 5)
    assert guard.state == "closed"


@pytest.mark.asyncio
async def test_unconfirmed_lane_join_refuses_close_even_after_terminal_ack() -> None:
    guard, backend, rpc = setup()
    await enroll(guard, rpc)
    work = asyncio.create_task(guard.run_with(RunOptions(queue_timeout=0), identity, 42))
    acquire = await rpc.take(Operation.ACQUIRE)
    acquire.lane("REJECTED", int(acquire.request.fields["wait_ms"]), reason="CAPACITY", joined=False)
    from pycompute_guard import OverloadedError
    with pytest.raises(OverloadedError):
        await work
    with pytest.raises(ShutdownError):
        await asyncio.wait_for(guard.close(), 5)
    assert guard.state == "failed" and backend.shutdown_count == 1
    assert guard._active and not guard._shared.settled
    assert rpc.pending.empty()
    with pytest.raises(ShutdownError):
        await guard.close()


@pytest.mark.asyncio
async def test_unproven_backend_refuses_registration_close() -> None:
    class Unproven(Fake):
        def shutdown(self):
            super().shutdown()
            return False

    guard, backend, rpc = setup(Unproven())
    await enroll(guard, rpc)
    with pytest.raises(ShutdownError):
        await asyncio.wait_for(guard.close(), 5)
    assert guard.state == "failed" and backend.shutdown_count == 1
    assert guard._registration_driver.registration.closure == RegistrationClosure.UNRESOLVED
    assert rpc.pending.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["STATUS", "REGISTER", "CLOSE"])
async def test_unconfirmed_registration_join_fails_guard(phase: str) -> None:
    guard, backend, rpc = setup()
    if phase == "CLOSE":
        nonce = await enroll(guard, rpc)
        task = asyncio.create_task(guard.close())
        close = await close_receipt(guard, rpc, nonce)
        close.registration("CLOSED", 1, nonce, joined=False)
    else:
        task = asyncio.create_task(guard.start())
        if phase == "STATUS":
            status = await rpc.take(Operation.REGISTRATION_STATUS)
            status.registration("NEVER", 0, None, joined=False)
        else:
            attempt = await register(rpc)
            attempt.registration("ACTIVE", 1, nonce_of(attempt), joined=False)
    with pytest.raises(ShutdownError):
        await asyncio.wait_for(task, 5)
    assert guard.state == "failed" and backend.shutdown_count == 1
    assert rpc.pending.empty()


@pytest.mark.asyncio
async def test_local_probe_failure_never_registers() -> None:
    class Broken(Fake):
        def start(self, config):
            raise RuntimeError("private local failure")

    guard, backend, rpc = setup(Broken())
    with pytest.raises(UnavailableError, match="Compute capacity unavailable"):
        await guard.start()
    assert guard.state == "closed" and backend.shutdown_count == 1
    assert not rpc.attempts and not rpc.pins


@pytest.mark.asyncio
async def test_invalid_close_identity_leaves_guard_failed() -> None:
    guard, backend, rpc = setup()
    nonce = await enroll(guard, rpc)
    closing = asyncio.create_task(guard.close())
    close = await close_receipt(guard, rpc, nonce)
    close.registration("CLOSED", 2, nonce)
    with pytest.raises(ShutdownError):
        await asyncio.wait_for(closing, 5)
    assert guard.state == "failed" and backend.shutdown_count == 1
    assert rpc.pending.empty()


@pytest.mark.asyncio
async def test_real_spawn_pool_with_private_scripted_registration() -> None:
    guard = ComputeGuard(GuardConfig(max_workers=1, queue_timeout=None))
    rpc = Rpc()
    guard._configure_shared(settings(), rpc_factory=rpc.factory)
    nonce = await enroll(guard, rpc)
    assert guard.resources is not None
    assert guard.resources.worker_context.initial_checked == 1
    work = asyncio.create_task(guard.run(identity, 42))
    acquire = await rpc.take(Operation.ACQUIRE)
    wait_ms = int(acquire.request.fields["wait_ms"])
    acquire.lane("GRANTED", wait_ms)
    assert await asyncio.wait_for(work, 10) == 42
    complete = await rpc.take(Operation.COMPLETE)
    assert complete.request.fields["reason"] == "RETIRED"
    complete.lane("SETTLED", wait_ms, reason="RETIRED")
    closing = asyncio.create_task(guard.close())
    close = await close_receipt(guard, rpc, nonce)
    close.registration("CLOSED", 1, nonce)
    await asyncio.wait_for(closing, 5)
    assert guard.state == "closed" and not guard._active


@pytest.mark.asyncio
async def test_production_factory_refuses_non_linux(monkeypatch) -> None:
    import pycompute_guard.guard as module
    monkeypatch.setattr(module.sys, "platform", "darwin")
    guard = ComputeGuard()
    backend = Fake()
    guard._executor = backend
    guard._configure_shared(settings())
    with pytest.raises(ConfigurationError, match="requires Linux"):
        await guard.start()
    assert guard.state == "closed" and backend.report is None


@pytest.mark.asyncio
@pytest.mark.parametrize("denial_phase", ["status", "register"])
async def test_denial_or_unavailable_before_enrollment(denial_phase: str) -> None:
    guard, backend, rpc = setup()
    starting = asyncio.create_task(guard.start())
    if denial_phase == "status":
        attempt = await rpc.take(Operation.REGISTRATION_STATUS)
        attempt.emit(ErrorCode.UNAVAILABLE)
    else:
        attempt = await register(rpc)
        attempt.emit(ErrorCode.CONFLICT)
    attempt.join.set_result(True)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(starting, 5)
    assert guard.state == "closed" and backend.shutdown_count == 1
    assert guard._registration_driver.registration.closure == RegistrationClosure.NEVER_ENROLLED
    assert rpc.pending.empty() and not rpc.pins


@pytest.mark.asyncio
async def test_unproven_control_join_prevents_close(monkeypatch) -> None:
    guard, backend, rpc = setup()
    await enroll(guard, rpc)
    original_shutdown = guard._lane.shutdown

    def unproven_join(*args, **kwargs):
        original_shutdown(*args, **kwargs)
        raise RuntimeError("unconfirmed control join")

    monkeypatch.setattr(guard._lane, "shutdown", unproven_join)
    with pytest.raises(ShutdownError):
        await asyncio.wait_for(guard.close(), 5)
    assert guard.state == "failed" and backend.shutdown_count == 1
    assert rpc.pending.empty()
