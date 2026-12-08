"""Controlled logical replies, cleanup joins and owner deadlines for lifecycle RPCs."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass

import pytest

from pycompute_guard import UnavailableError
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, Request, Result, build_result
from pycompute_guard._shared_registration import RegistrationClosure, RegistrationLifecycle
from pycompute_guard._shared_registration_driver import _RegistrationDriver

DOMAIN = "a" * 32
NONCE = "b" * 32
OLD_NONCE = "c" * 32


@dataclass
class Attempt:
    request: Request
    emit: Callable[[Result | ErrorCode], None]
    join: asyncio.Future[bool]

    def reply(self, status: str = "ACTIVE", generation: int = 8,
              nonce: str | None = NONCE, **overrides: object) -> None:
        self.emit(build_result(self.request.operation, {
            "domain_id": DOMAIN, "project_id": "project", "slot_id": "slot",
            "lanes": 3, "status": status, "generation": generation, "boot_nonce": nonce,
        } | overrides))


class Rpc:
    def __init__(self) -> None:
        self.attempts: list[Attempt] = []
        self.inflight = 0
        self.pending: asyncio.Queue[Attempt] = asyncio.Queue()

    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        assert self.inflight == 0
        self.inflight += 1
        attempt = Attempt(request, emit, asyncio.get_running_loop().create_future())
        self.attempts.append(attempt)
        self.pending.put_nowait(attempt)
        try:
            return await attempt.join
        finally:
            self.inflight -= 1

    async def take(self, operation: Operation) -> Attempt:
        attempt = await asyncio.wait_for(self.pending.get(), 1)
        assert attempt.request.operation is operation
        return attempt


@pytest.fixture
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    # Still runs through the one-shot retry callback, without wall clock sleeps.
    import pycompute_guard._shared_registration_driver as driver

    monkeypatch.setattr(driver, "_RETRY_SECONDS", 0)
    monkeypatch.setattr(driver, "_MAX_RETRY_SECONDS", 0)


def setup() -> tuple[_RegistrationDriver, Rpc]:
    registration = RegistrationLifecycle(
        domain_id=DOMAIN, project_id="project", slot_id="slot", boot_nonce=NONCE,
    )
    rpc = Rpc()
    return _RegistrationDriver(registration, rpc), rpc


async def spin() -> None:
    for _ in range(8):
        await asyncio.sleep(0)


async def predecessor(rpc: Rpc) -> Attempt:
    first = await rpc.take(Operation.REGISTRATION_STATUS)
    first.reply("CLOSED", 7, OLD_NONCE)
    await spin()
    assert rpc.inflight == 1 and rpc.pending.empty()
    first.join.set_result(True)
    attempt = await rpc.take(Operation.REGISTER)
    assert attempt.request.fields == {
        "domain_id": DOMAIN, "expected_generation": 7, "boot_nonce": NONCE,
    }
    return attempt


async def enrolled(driver: _RegistrationDriver, rpc: Rpc) -> Result:
    startup = asyncio.create_task(driver.start())
    reg = await predecessor(rpc)
    reg.reply()
    await spin()
    assert not startup.done()
    assert not driver.registration.registration_active
    reg.join.set_result(True)
    return await asyncio.wait_for(startup, 1)


def closing(driver: _RegistrationDriver, *, stopped: bool = True,
            settled: bool = True) -> asyncio.Task[RegistrationClosure]:
    return asyncio.create_task(driver.close(submissions_stopped=stopped, lanes_settled=settled))


async def complete_close(rpc: Rpc, teardown: asyncio.Task[RegistrationClosure]) -> None:
    attempt = await rpc.take(Operation.CLOSE)
    assert attempt.request.fields == {
        "domain_id": DOMAIN, "generation": 8, "boot_nonce": NONCE,
    }
    attempt.reply("CLOSED")
    await spin()
    assert not teardown.done()
    attempt.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.CLOSED


@pytest.mark.asyncio
async def test_joined_registration_and_close_need_both_receipt_and_join() -> None:
    driver, rpc = setup()
    receipt = await enrolled(driver, rpc)
    assert receipt.operation is Operation.REGISTER
    assert receipt.fields["generation"] == 8
    assert receipt.fields["lanes"] == 3
    assert driver.registration.registration_active
    driver.begin_close()
    assert not driver.registration.registration_active
    await complete_close(rpc, closing(driver))
    assert rpc.inflight == 0
    assert driver._task is None and driver._timer is None and driver._attempt is None


@pytest.mark.asyncio
async def test_lost_register_exact_status_recovery_then_close(no_backoff: None) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    reg = await predecessor(rpc)
    reg.join.set_result(True)  # omitted logical reply
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply()
    await spin()
    assert not startup.done()
    status.join.set_result(True)
    receipt = await asyncio.wait_for(startup, 1)
    assert receipt.operation is Operation.REGISTER
    assert receipt.fields["boot_nonce"] == NONCE
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
async def test_ambiguous_register_during_shutdown_retries_exact_cas(no_backoff: None) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    original = await predecessor(rpc)
    driver.begin_close()
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    teardown = closing(driver)
    await spin()
    assert not teardown.done() and rpc.pending.empty()
    original.join.set_result(True)
    for _ in range(100):
        status = await rpc.take(Operation.REGISTRATION_STATUS)
        status.reply("CLOSED", 7, OLD_NONCE)
        status.join.set_result(True)
        retry = await rpc.take(Operation.REGISTER)
        assert retry.request is not original.request
        assert retry.request.fields == original.request.fields
        original.reply()  # stale result cannot supply the current REGISTER receipt
        await spin()
        assert driver.registration.identity is None
        assert not teardown.done()
        retry.emit(ErrorCode.UNAVAILABLE)
        retry.join.set_result(True)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply()
    status.join.set_result(True)
    await complete_close(rpc, teardown)


@pytest.mark.asyncio
async def test_unavailable_initial_status_never_registers() -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.emit(ErrorCode.UNAVAILABLE)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    teardown = closing(driver)
    await spin()
    assert not teardown.done() and rpc.pending.empty()
    status.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.NEVER_ENROLLED
    assert len(rpc.attempts) == 1


@pytest.mark.asyncio
async def test_status_unavailable_after_register_can_only_reconcile_for_cleanup(no_backoff: None) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    register = await predecessor(rpc)
    register.emit(ErrorCode.UNAVAILABLE)
    register.join.set_result(True)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.emit(ErrorCode.UNAVAILABLE)
    status.join.set_result(True)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    teardown = closing(driver)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply()
    status.join.set_result(True)
    await complete_close(rpc, teardown)
    assert not driver.registration.registration_active


@pytest.mark.asyncio
async def test_close_before_register_does_not_wait_for_startup_to_join() -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    driver.begin_close()
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    teardown = closing(driver)
    status.reply("CLOSED", 7, OLD_NONCE)
    status.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.NEVER_ENROLLED
    assert len(rpc.attempts) == 1


@pytest.mark.asyncio
async def test_exact_close_retry_and_late_reply_cannot_substitute_for_join(no_backoff: None) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    teardown = closing(driver)
    close = await rpc.take(Operation.CLOSE)
    close.join.set_result(True)
    retry = await rpc.take(Operation.CLOSE)
    assert retry.request is not close.request and retry.request.fields == close.request.fields
    close.reply("CLOSED")
    await spin()
    assert driver.registration.closure == RegistrationClosure.UNRESOLVED
    retry.reply("CLOSED")
    await spin()
    assert not teardown.done()
    retry.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.CLOSED


@pytest.mark.asyncio
@pytest.mark.parametrize("stopped,settled", [(False, True), (True, False), (False, False)])
async def test_close_refuses_to_send_without_both_local_proofs(stopped: bool, settled: bool) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    assert await closing(driver, stopped=stopped, settled=settled) == RegistrationClosure.UNRESOLVED
    assert rpc.pending.empty() and len(rpc.attempts) == 2
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["status", "register", "close"])
async def test_unconfirmed_join_is_permanent_even_with_matching_response(when: str) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply("CLOSED", 7, OLD_NONCE)
    status.join.set_result(when != "status")
    if when != "status":
        reg = await rpc.take(Operation.REGISTER)
        reg.reply()
        reg.join.set_result(when != "register")
    if when == "close":
        await asyncio.wait_for(startup, 1)
        teardown = closing(driver)
        close = await rpc.take(Operation.CLOSE)
        close.reply("CLOSED")
        close.join.set_result(False)
    else:
        with pytest.raises(UnavailableError):
            await asyncio.wait_for(startup, 1)
        teardown = closing(driver)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.UNRESOLVED
    assert driver.registration.failed and driver._attempt is not None
    assert driver._task is None and driver._timer is None
    assert rpc.pending.empty()


@pytest.mark.asyncio
async def test_startup_late_receipt_never_succeeds_and_join_is_not_deadline(no_backoff: None) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    reg = await predecessor(rpc)
    # Drive the exact owner comparison at/after the absolute deadline without
    # relying on scheduler jitter or a real two-second sleep.
    driver._deadline = asyncio.get_running_loop().time()
    reg.reply()
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    teardown = closing(driver)
    await spin()
    assert driver.registration.identity is None
    assert rpc.pending.empty() and rpc.inflight == 1 and not teardown.done()
    reg.join.set_result(True)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply()
    status.join.set_result(True)
    await complete_close(rpc, teardown)


@pytest.mark.asyncio
async def test_timely_registration_receipt_with_late_cleanup_fails_startup() -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    reg = await predecessor(rpc)
    reg.reply()
    await spin()
    assert driver.registration.identity is not None and not startup.done()
    driver._deadline = asyncio.get_running_loop().time()
    reg.join.set_result(True)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
async def test_mismatched_registration_status_never_adopts() -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply()
    status.join.set_result(True)
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    assert await closing(driver) == RegistrationClosure.NEVER_ENROLLED
    assert len(rpc.attempts) == 1


@pytest.mark.asyncio
async def test_mismatched_close_remains_unresolved() -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    teardown = closing(driver)
    close = await rpc.take(Operation.CLOSE)
    close.reply("CLOSED", generation=9)
    close.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.UNRESOLVED
    assert driver.registration.failed


@pytest.mark.asyncio
async def test_owner_deadline_fires_without_response_and_never_releases_attempt(
    no_backoff: None, monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    loop = asyncio.get_running_loop()
    original_time = loop.time
    monkeypatch.setattr(loop, "time", lambda: original_time() + 3)
    # Advancing the clock beyond the deadline makes the actual one-shot
    # deadline callback runnable without a wall-clock sleep or a reply event.
    await spin()
    with pytest.raises(UnavailableError):
        await asyncio.wait_for(startup, 1)
    teardown = closing(driver)
    await spin()
    assert not teardown.done() and rpc.inflight == 1 and rpc.pending.empty()
    status.reply("CLOSED", 7, OLD_NONCE)  # ignored after deadline
    status.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.NEVER_ENROLLED
    assert driver._timer is None and driver._task is None


@pytest.mark.asyncio
async def test_cancelled_start_awaiter_leaves_register_owned(no_backoff: None) -> None:
    driver, rpc = setup()
    startup = asyncio.create_task(driver.start())
    register = await predecessor(rpc)
    startup.cancel()
    with pytest.raises(asyncio.CancelledError):
        await startup
    # Startup caller cancellation has not cancelled the RPC or joined it.
    assert rpc.inflight == 1 and not register.join.done()
    teardown = closing(driver)
    await spin()
    assert not teardown.done() and rpc.pending.empty()
    register.reply()
    register.join.set_result(True)
    await complete_close(rpc, teardown)


@pytest.mark.asyncio
async def test_late_close_receipt_is_not_ack_even_if_cleanup_joins(no_backoff: None) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    teardown = closing(driver)
    close = await rpc.take(Operation.CLOSE)
    driver._deadline = asyncio.get_running_loop().time()
    close.reply("CLOSED")
    close.join.set_result(True)
    retry = await rpc.take(Operation.CLOSE)
    assert retry.request.fields == close.request.fields
    assert driver.registration.closure == RegistrationClosure.UNRESOLVED
    retry.reply("CLOSED")
    retry.join.set_result(True)
    assert await asyncio.wait_for(teardown, 1) == RegistrationClosure.CLOSED
