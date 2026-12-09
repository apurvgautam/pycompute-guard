"""Runtime STATUS shares the bounded startup/close reservation and is epoch-scoped."""
from __future__ import annotations

import asyncio

import pytest

import pycompute_guard._shared_registration_driver as registration_driver
from pycompute_guard._coordinator_protocol import ErrorCode, Operation
from pycompute_guard._shared_registration import RegistrationClosure
from pycompute_guard._shared_registration_driver import StatusOutcome
from test_shared_registration_driver import (
    DOMAIN,
    OLD_NONCE,
    closing,
    complete_close,
    enrolled,
    setup,
    spin,
)


@pytest.fixture
def no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(registration_driver, "_RETRY_SECONDS", 0)
    monkeypatch.setattr(registration_driver, "_MAX_RETRY_SECONDS", 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("reply_first", [False, True])
async def test_only_newest_epoch_can_receive_joined_active(reply_first: bool) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    observed: list[tuple[object, StatusOutcome]] = []

    def notify(epoch: object, outcome: StatusOutcome) -> None:
        observed.append((epoch, outcome))

    original, latest = object(), object()
    driver.request_reconciliation(original, notify)
    first = await rpc.take(Operation.REGISTRATION_STATUS)
    assert first.request.fields == {"domain_id": DOMAIN}
    if reply_first:
        first.reply()
        await spin()
    for _ in range(100):
        driver.request_reconciliation(object(), notify)
    driver.request_reconciliation(latest, notify)
    assert observed == [] and not driver.registration.registration_active
    assert rpc.pending.empty() and rpc.inflight == 1
    if not reply_first:
        first.reply()
    first.join.set_result(True)
    current = await rpc.take(Operation.REGISTRATION_STATUS)
    first.reply()  # duplicate from previous request
    await spin()
    assert observed == [] and not driver.registration.registration_active
    current.reply()
    await spin()
    assert observed == [] and not driver.registration.registration_active
    current.join.set_result(True)
    await spin()
    assert observed == [(latest, StatusOutcome.ACTIVE)]
    assert driver.registration.registration_active
    driver.request_reconciliation(latest, notify)
    await spin()
    assert rpc.pending.empty() and len(rpc.attempts) == 4
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["unavailable", "rate_limited", "timeout", "late_join", "no_reply"])
async def test_transient_notification_rotates_epoch_without_releasing_reservation(
    no_backoff: None, how: str,
) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    original, rotated = object(), object()
    observed: list[tuple[object, StatusOutcome]] = []

    def notify(epoch: object, outcome: StatusOutcome) -> None:
        observed.append((epoch, outcome))
        if outcome == StatusOutcome.TRANSIENT:
            driver.request_reconciliation(rotated, notify)

    driver.request_reconciliation(original, notify)
    first = await rpc.take(Operation.REGISTRATION_STATUS)
    if how == "unavailable":
        first.emit(ErrorCode.UNAVAILABLE)
    elif how == "rate_limited":
        first.emit(ErrorCode.RATE_LIMITED)
    elif how in ("timeout", "late_join"):
        if how == "late_join":
            first.reply()
            await spin()
            assert observed == []
        driver._deadline = asyncio.get_running_loop().time()
        driver._expired(first.request)
    else:
        first.join.set_result(True)
    await spin()
    assert observed == [(original, StatusOutcome.TRANSIENT)]
    assert not driver.registration.registration_active
    assert not driver.registration.closing
    if how != "no_reply":
        assert rpc.pending.empty() and rpc.inflight == 1
        first.reply()  # late or duplicate logical response cannot restore authority
        first.join.set_result(True)
    retry = await rpc.take(Operation.REGISTRATION_STATUS)
    assert retry.request is not first.request
    retry.reply()
    retry.join.set_result(True)
    await spin()
    assert observed == [(original, StatusOutcome.TRANSIENT), (rotated, StatusOutcome.ACTIVE)]
    assert driver.registration.registration_active
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
async def test_runtime_retry_spacing_is_bounded_and_epoch_requests_do_not_bypass_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    monkeypatch.setattr(registration_driver.random, "uniform", lambda a, b: 1.0)
    loop = asyncio.get_running_loop()
    actual_time = loop.time
    offset = 0.0
    monkeypatch.setattr(loop, "time", lambda: actual_time() + offset)
    observed: list[tuple[object, StatusOutcome]] = []

    def notify(epoch: object, outcome: StatusOutcome) -> None:
        observed.append((epoch, outcome))

    driver.request_reconciliation(object(), notify)
    for expected in (0.1, 0.2, 0.4, 0.8, 1.0, 1.0):
        status = await rpc.take(Operation.REGISTRATION_STATUS)
        status.emit(ErrorCode.UNAVAILABLE)
        status.join.set_result(True)
        before = loop.time()
        await spin()
        timer = driver._timer
        assert timer is not None and driver._attempt is None
        assert before + expected <= timer.when() <= before + expected + .05
        assert driver._retry == min(1.0, expected * 2)
        for _ in range(100):
            driver.request_reconciliation(object(), notify)
        assert driver._timer is timer and rpc.pending.empty()
        offset += expected + .05
    last = await rpc.take(Operation.REGISTRATION_STATUS)
    last.reply()
    last.join.set_result(True)
    await spin()
    assert observed[-1][1] == StatusOutcome.ACTIVE and driver._retry == .1
    assert driver._task is None and driver._timer is None
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["FENCED", "CLOSED", "generation", "nonce", "lanes",
                                 "project", "domain", "slot", "error", "cleanup"])
async def test_incompatible_status_is_permanent_and_never_adopted(fault: str) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    identity = driver.registration.identity
    observed: list[tuple[object, StatusOutcome]] = []

    def notify(epoch: object, outcome: StatusOutcome) -> None:
        observed.append((epoch, outcome))

    original, latest = object(), object()
    driver.request_reconciliation(original, notify)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    driver.request_reconciliation(latest, notify)
    if fault in ("FENCED", "CLOSED"):
        status.reply(fault)
    elif fault == "generation":
        status.reply(generation=9)
    elif fault == "nonce":
        status.reply(nonce=OLD_NONCE)
    elif fault == "lanes":
        status.reply(lanes=4)
    elif fault == "project":
        status.reply(project_id="other")
    elif fault == "domain":
        status.reply(domain_id="d" * 32)
    elif fault == "slot":
        status.reply(slot_id="other")
    elif fault == "error":
        status.emit(ErrorCode.CONFLICT)
    else:
        status.reply()
    await spin()
    if fault != "cleanup":
        # A permanent logical incompatibility need not wait for physical join.
        assert observed == [(latest, StatusOutcome.PERMANENT)]
    status.join.set_result(fault != "cleanup")
    await spin()
    assert observed == [(latest, StatusOutcome.PERMANENT)]
    assert driver.registration.closing and not driver.registration.registration_active
    assert driver.registration.identity is identity
    driver.request_reconciliation(object(), notify)
    await spin()
    assert len(rpc.attempts) == 3 and rpc.pending.empty()
    if fault == "FENCED":
        await complete_close(rpc, closing(driver))
    else:
        assert await closing(driver) == RegistrationClosure.UNRESOLVED


@pytest.mark.asyncio
@pytest.mark.parametrize("reply_first", [False, True])
async def test_runtime_status_joins_before_close_and_cannot_reopen(reply_first: bool) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    observed: list[tuple[object, StatusOutcome]] = []

    def notify(epoch: object, outcome: StatusOutcome) -> None:
        observed.append((epoch, outcome))

    driver.request_reconciliation(object(), notify)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    if reply_first:
        status.reply()
        await spin()
    driver.begin_close()
    teardown = closing(driver)
    driver.request_reconciliation(object(), notify)
    await spin()
    assert not teardown.done() and rpc.pending.empty()
    if not reply_first:
        status.emit(ErrorCode.UNAVAILABLE)
    status.join.set_result(True)
    await complete_close(rpc, teardown)
    assert observed == [] and len(rpc.attempts) == 4
    assert driver._task is None and driver._timer is None


@pytest.mark.asyncio
async def test_close_cancels_status_backoff_and_only_sends_exact_close() -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    driver.request_reconciliation(object(), lambda epoch, outcome: None)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.emit(ErrorCode.UNAVAILABLE)
    status.join.set_result(True)
    await spin()
    assert driver._timer is not None and driver._attempt is None
    driver.begin_close()
    assert driver._timer is None
    await complete_close(rpc, closing(driver))
    assert len(rpc.attempts) == 4


@pytest.mark.asyncio
async def test_runtime_deadline_reports_current_epoch_before_join(
    no_backoff: None, monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    observed: list[tuple[object, StatusOutcome]] = []
    latest, rotated = object(), object()

    def notify(epoch: object, outcome: StatusOutcome) -> None:
        observed.append((epoch, outcome))
        if outcome == StatusOutcome.TRANSIENT:
            driver.request_reconciliation(rotated, notify)

    driver.request_reconciliation(object(), notify)
    first = await rpc.take(Operation.REGISTRATION_STATUS)
    driver.request_reconciliation(latest, notify)
    loop = asyncio.get_running_loop()
    actual_time = loop.time
    monkeypatch.setattr(loop, "time", lambda: actual_time() + 3)
    await spin()
    assert observed == [(latest, StatusOutcome.TRANSIENT)]
    assert rpc.inflight == 1 and rpc.pending.empty() and driver._timer is None
    assert driver._task is not None and driver._attempt is first.request
    first.reply()
    first.join.set_result(True)
    retry = await rpc.take(Operation.REGISTRATION_STATUS)
    retry.reply()
    retry.join.set_result(True)
    await spin()
    assert observed[-1] == (rotated, StatusOutcome.ACTIVE)
    await complete_close(rpc, closing(driver))


@pytest.mark.asyncio
async def test_runtime_close_does_not_infer_join_from_deadline_or_valid_reply() -> None:
    driver, rpc = setup()
    await enrolled(driver, rpc)
    driver.request_reconciliation(object(), lambda epoch, outcome: None)
    status = await rpc.take(Operation.REGISTRATION_STATUS)
    status.reply()
    await spin()
    driver._deadline = asyncio.get_running_loop().time()
    driver._expired(status.request)
    teardown = closing(driver)
    await spin()
    assert not teardown.done() and rpc.pending.empty() and rpc.inflight == 1
    status.join.set_result(False)
    assert await teardown == RegistrationClosure.UNRESOLVED
    assert rpc.pending.empty() and len(rpc.attempts) == 3
    assert driver.registration.failed
