"""Guard metrics witnesses using the existing synthetic owner boundaries."""
from __future__ import annotations

import asyncio
import subprocess
import sys
import threading

import pytest

prometheus = pytest.importorskip("prometheus_client")
from prometheus_client.exposition import generate_latest
from prometheus_client.openmetrics.exposition import generate_latest as openmetrics_latest
from prometheus_client.openmetrics.parser import text_string_to_metric_families as parse_openmetrics
from prometheus_client.parser import text_string_to_metric_families as parse_text

from pycompute_guard import (
    ComputeGuard, ConfigurationError, GuardConfig, OverloadedError, ResponseTimeoutError,
    RunOptions, UnavailableError,
)
from pycompute_guard import _prometheus_registry
from pycompute_guard._coordinator_protocol import ErrorCode, Operation
from pycompute_guard._executor import Outcome
from pycompute_guard._prometheus_guard import GuardCollector
from pycompute_guard.errors import ShutdownError, WorkerError
from test_engine import Fake, identity, until
from test_shared_guard_lifecycle import Rpc, close_receipt, enroll, settings, spin
from test_shared_poll_cadence import Clock, spin_until


@pytest.fixture
def registry(monkeypatch):
    monkeypatch.setattr(_prometheus_registry, "_registry", None)
    monkeypatch.setattr(_prometheus_registry, "_registered", set())
    return prometheus.CollectorRegistry(auto_describe=True)


class Samples:
    def __init__(self, registry):
        self.values = {
            (sample.name, frozenset(sample.labels.items())): sample.value
            for family in registry.collect() for sample in family.samples
        }

    def __call__(self, name, **labels):
        return self.values["pycompute_guard_" + name, frozenset(labels.items())]


def test_standalone_resolves_telemetry_annotation_without_importing_prometheus():
    script = """
import asyncio
import sys
from typing import get_type_hints

class BlockPrometheus:
    def find_spec(self, name, *args):
        if name == "prometheus_client" or name.startswith("prometheus_client."):
            raise AssertionError(f"Unexpected import of {name}")

sys.meta_path.insert(0, BlockPrometheus())
from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard._prometheus_guard import GuardCollector

assert get_type_hints(ComputeGuard.__init__)["telemetry"] == GuardCollector | None

async def run():
    async with ComputeGuard(GuardConfig(max_workers=1)) as guard:
        assert await guard.run(abs, -3) == 3

asyncio.run(run())
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr


@pytest.mark.asyncio
async def test_standalone_owner_counts_histograms_and_formats(registry, monkeypatch):
    guard = ComputeGuard(GuardConfig(queue_timeout=None), telemetry=GuardCollector(registry))
    fake = guard._executor = Fake(1, 2)
    initial = Samples(registry)
    assert len(initial.values) == 50
    assert initial("metrics_valid") == 1
    assert initial("wait_seconds_bucket", phase="standalone_queue", le="+Inf") == 0
    with pytest.raises(UnavailableError):
        await guard.run(identity, 0)
    assert Samples(registry)("calls_total", mode="standalone", outcome="unavailable") == 0
    await guard.start()

    before_entry = asyncio.create_task(guard.run(identity, 0))
    before_entry.cancel()
    with pytest.raises(asyncio.CancelledError):
        await before_entry
    held = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(fake.submissions) == 1)
    loop = asyncio.get_running_loop()
    clock = Clock(loop.time())
    with monkeypatch.context() as clock_patch:
        clock_patch.setattr(loop, "time", clock.time)
        queued = asyncio.create_task(guard.run(identity, 2))
        abandoned = asyncio.create_task(guard.run(identity, 3))
        await spin_until(lambda: len(guard._waiting) == 2)
        with pytest.raises(OverloadedError):
            await guard.run(identity, 4)
        with pytest.raises(ConfigurationError):
            await guard.run_with(object(), identity, 5)
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        occupied = await asyncio.to_thread(Samples, registry)

        clock.now += 0.5
        fake.finish(0)
        assert await held == 1
    assert occupied("calls_total", mode="standalone", outcome="cancelled") == 1
    assert occupied("calls_total", mode="standalone", outcome="overloaded") == 1
    assert occupied("calls_total", mode="standalone", outcome="invalid_configuration") == 1
    assert occupied("local_reservations", mode="standalone", state="charged") == 1
    assert occupied("local_waiting", mode="standalone") == 1
    assert occupied("admitted_total", mode="standalone", path="immediate") == 1
    assert occupied("admitted_total", mode="standalone", path="queued") == 2
    assert occupied("wait_seconds_count", phase="standalone_admission_abandoned") == 1
    assert occupied("wait_seconds_bucket", phase="standalone_queue", le="0.0") == 1

    await until(lambda: len(fake.submissions) == 2)
    fake.submissions[1][1].set_result(Outcome("worker", b""))
    with pytest.raises(WorkerError):
        await queued
    await guard.close()
    total = Samples(registry)
    assert total("calls_total", mode="standalone", outcome="success") == 1
    assert total("calls_total", mode="standalone", outcome="worker_error") == 1
    assert total("local_reservations", mode="standalone", state="charged") == 0
    assert total("local_reservation_events_total", mode="standalone", event="reserved") == 2
    assert total("local_reservation_events_total", mode="standalone", event="retired") == 2
    assert total("wait_seconds_count", phase="standalone_queue") == 2
    assert total("wait_seconds_sum", phase="standalone_queue") == pytest.approx(0.5)
    for encode, parse in ((generate_latest, parse_text), (openmetrics_latest, parse_openmetrics)):
        decoded = {
            (sample.name, frozenset(sample.labels.items())): sample.value
            for family in parse(encode(registry).decode()) for sample in family.samples
        }
        assert decoded == total.values


@pytest.mark.asyncio
async def test_closed_entry_serializes_with_replacement(registry, monkeypatch):
    collector = GuardCollector(registry)
    original = ComputeGuard(telemetry=collector)
    start_entered = threading.Event()
    start_release = threading.Event()

    class BlockedStartup(Fake):
        def start(self, config):
            start_entered.set()
            assert start_release.wait(5)
            return super().start(config)

    executor = original._executor = BlockedStartup()
    decision = threading.Event()
    proceed = threading.Event()
    after_replacement = threading.Event()
    old_resolve = original._resolve_estimated_bytes

    def pause_entry(estimate):
        decision.set()
        assert proceed.wait(5)
        return old_resolve(estimate)

    async def old_owner():
        executor.retire.clear()
        starter = asyncio.create_task(original.start())
        await until(start_entered.is_set)
        assert original.state == "starting"
        with pytest.raises(UnavailableError):
            await original.run(identity, 1)
        start_release.set()
        await starter
        closing = asyncio.create_task(original.close())
        await until(lambda: original.state == "closing")
        with pytest.raises(UnavailableError):
            await original.run(identity, 2)
        executor.retire.set()
        await closing
        monkeypatch.setattr(original, "_resolve_estimated_bytes", pause_entry)
        with pytest.raises(UnavailableError):
            await original.run(identity, 3)
        await until(after_replacement.is_set)
        with pytest.raises(UnavailableError):
            await original.run(identity, 4)

    owner = asyncio.create_task(asyncio.to_thread(asyncio.run, old_owner()))
    try:
        await until(decision.is_set)
        with pytest.raises(ConfigurationError):
            ComputeGuard(telemetry=collector)
        assert Samples(registry)("calls_total", mode="standalone", outcome="unavailable") == 2
        proceed.set()
        await until(lambda: Samples(registry)(
            "calls_total", mode="standalone", outcome="unavailable") == 3)
        replacement = ComputeGuard(telemetry=collector)
        with pytest.raises(ConfigurationError):
            ComputeGuard(telemetry=collector)
        after_replacement.set()
        await owner
        assert Samples(registry)("calls_total", mode="standalone", outcome="unavailable") == 3
        await replacement.close()
        with pytest.raises(ConfigurationError):
            ComputeGuard(shared=settings(), telemetry=collector)
    finally:
        start_release.set()
        executor.retire.set()
        proceed.set()
        after_replacement.set()
        await owner


@pytest.mark.asyncio
async def test_shared_admission_timings_and_release_require_join(registry, monkeypatch):
    collector = GuardCollector(registry)
    rpc = Rpc()
    monkeypatch.setattr("pycompute_guard.guard._provision_shared_rpc", rpc.factory)
    guard = ComputeGuard(GuardConfig(queue_timeout=None), shared=settings(), telemetry=collector)
    backend = guard._executor = Fake(2, 1)
    assert Samples(registry)("shared_admission_open") == 0
    nonce = await enroll(guard, rpc)
    assert Samples(registry)("shared_admission_open") == 1

    ordinary = asyncio.create_task(guard.run(identity, 1))
    ordinary_acq = await rpc.take(Operation.ACQUIRE)
    ordinary_wait = ordinary_acq.request.fields["wait_ms"]
    forced = asyncio.create_task(guard.run(identity, 2))
    forced_acq = await rpc.take(Operation.ACQUIRE)
    claimed = Samples(registry)
    assert claimed("local_waiting", mode="shared") == 1
    assert claimed("local_reservations", mode="shared", state="charged") == 2
    assert claimed("admitted_total", mode="shared", path="ordinary") == 1
    assert claimed("admitted_total", mode="shared", path="zero_wait") == 1
    assert claimed("shared_grants_applied_total") == 0

    forced_acq.lane("GRANTED", 0)
    await until(lambda: len(backend.submissions) == 1)
    forced_acq.lane("GRANTED", 0, joined=None)
    backend.finish(0)
    assert await forced == 2
    forced_release = await rpc.take(Operation.COMPLETE)
    forced_release.lane("SETTLED", 0, reason="RETIRED", joined=None)
    await spin()
    settling = Samples(registry)
    assert settling("local_reservations", mode="shared", state="charged") == 2
    assert settling("local_reservation_events_total", mode="shared", event="retired") == 0
    forced_release.join.set_result(True)
    await until(lambda: len(guard._active) == 1)

    explicit = asyncio.create_task(guard.run_with(
        RunOptions(queue_timeout=0, response_timeout=.03), identity, 3))
    explicit_acq = await rpc.take(Operation.ACQUIRE)
    with pytest.raises(ResponseTimeoutError):
        await explicit
    explicit_acq.lane("GRANTED", 0)
    explicit_settle = await rpc.take(Operation.COMPLETE)
    explicit_settle.lane("SETTLED", 0, reason="NOT_SUBMITTED")

    ordinary_acq.lane("GRANTED", ordinary_wait)
    await until(lambda: len(backend.submissions) == 2)
    backend.finish(1)
    assert await ordinary == 1
    ordinary_release = await rpc.take(Operation.COMPLETE)
    ordinary_release.lane("SETTLED", ordinary_wait, reason="RETIRED")
    await until(lambda: not guard._active)
    done = Samples(registry)
    assert len(done.values) == 112
    assert done("shared_grants_applied_total") == 2
    assert done("local_reservation_events_total", mode="shared", event="reserved") == 3
    assert done("local_reservation_events_total", mode="shared", event="retired") == 3
    assert done("calls_total", mode="shared", outcome="response_timeout") == 1
    assert done("wait_seconds_count", phase="shared_permit_wait") == 2
    assert done("wait_seconds_count", phase="shared_local_wait") == 1
    assert done("wait_seconds_count", phase="shared_admission_wait") == 1
    assert done("wait_seconds_count", phase="shared_zero_wait_handshake") == 1
    assert done("wait_seconds_bucket", phase="shared_zero_wait_policy_queue", le="0.0") == 1
    assert done("wait_seconds_count", phase="shared_admission_abandoned") == 1
    assert done("wait_seconds_sum", phase="shared_admission_abandoned") >= .025
    assert (
        done("wait_seconds_sum", phase="shared_admission_wait")
        + done("wait_seconds_sum", phase="shared_zero_wait_handshake")
    ) == pytest.approx(
        done("wait_seconds_sum", phase="shared_local_wait") + done("wait_seconds_sum", phase="shared_permit_wait")
    )

    closing = asyncio.create_task(guard.close())
    close = await close_receipt(guard, rpc, nonce)
    assert Samples(registry)("shared_admission_open") == 0
    close.registration("CLOSED", 1, nonce)
    await closing


@pytest.mark.asyncio
@pytest.mark.parametrize("reply_expiry", [True, False], ids=["ordinary-reply", "zero-wait-timer"])
async def test_shared_expiry_observes_the_owner_decision_clock(registry, monkeypatch, reply_expiry):
    rpc = Rpc()
    monkeypatch.setattr("pycompute_guard.guard._provision_shared_rpc", rpc.factory)
    guard = ComputeGuard(GuardConfig(queue_timeout=None), shared=settings(),
                         telemetry=GuardCollector(registry))
    guard._executor = Fake()
    nonce = await enroll(guard, rpc)
    options = RunOptions() if reply_expiry else RunOptions(queue_timeout=0)
    run = asyncio.create_task(guard.run_with(options, identity, 1))
    acquire = await rpc.take(Operation.ACQUIRE)
    wait = int(acquire.request.fields["wait_ms"])
    record = next(iter(guard._active))
    admitted_at = record._metrics_timing.admitted_at
    loop = asyncio.get_running_loop()
    decided_at = now = loop.time()
    record.response_deadline = decided_at
    expiry = record.expiry

    def delay_after_expiry(at, **kwargs):
        nonlocal now
        error = expiry(at, **kwargs)
        if isinstance(error, ResponseTimeoutError):
            now = decided_at + .125
        return error

    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: now)
        patch.setattr(record, "expiry", delay_after_expiry)
        if reply_expiry:
            acquire.lane("GRANTED", wait)
        else:
            guard._advance()
        with pytest.raises(ResponseTimeoutError):
            await run

    if not reply_expiry:
        acquire.lane("GRANTED", wait)
    (await rpc.take(Operation.COMPLETE)).lane("SETTLED", wait, reason="NOT_SUBMITTED")
    await until(lambda: not guard._active)
    closing = asyncio.create_task(guard.close())
    (await close_receipt(guard, rpc, nonce)).registration("CLOSED", 1, nonce)
    await closing
    samples = Samples(registry)
    assert samples("shared_grants_applied_total") == 0
    assert samples("wait_seconds_count", phase="shared_admission_abandoned") == 1
    assert samples("wait_seconds_sum", phase="shared_admission_abandoned") == decided_at - admitted_at


@pytest.mark.asyncio
async def test_queued_cancellation_observes_the_clock_before_tracing(registry, monkeypatch):
    guard = ComputeGuard(GuardConfig(queue_timeout=None), telemetry=GuardCollector(registry))
    fake = guard._executor = Fake()
    await guard.start()
    held = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: fake.submissions)
    queued = asyncio.create_task(guard.run(identity, 2))
    await until(lambda: guard._waiting)
    admitted_at = next(iter(guard._waiting))._metrics_timing.admitted_at
    loop = asyncio.get_running_loop()
    decided_at = now = loop.time()
    event = guard._event

    def delay_tracing(name, *args, **kwargs):
        nonlocal now
        if name == "abandon":
            now = decided_at + .125
        return event(name, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: now)
        patch.setattr(guard, "_event", delay_tracing)
        queued.cancel()
        with pytest.raises(asyncio.CancelledError):
            await queued

    fake.finish(0)
    assert await held == 1
    await guard.close()
    samples = Samples(registry)
    assert samples("wait_seconds_count", phase="standalone_admission_abandoned") == 1
    assert samples("wait_seconds_sum", phase="standalone_admission_abandoned") == decided_at - admitted_at


@pytest.mark.asyncio
async def test_shared_closure_observes_one_clock_for_all_abandonments(registry, monkeypatch):
    rpc = Rpc()
    monkeypatch.setattr("pycompute_guard.guard._provision_shared_rpc", rpc.factory)
    guard = ComputeGuard(GuardConfig(queue_timeout=None), shared=settings(),
                         telemetry=GuardCollector(registry))
    guard._executor = Fake(2, 1)
    nonce = await enroll(guard, rpc)
    ordinary = asyncio.create_task(guard.run(identity, 1))
    ordinary_acquire = await rpc.take(Operation.ACQUIRE)
    zero_wait = asyncio.create_task(guard.run(identity, 2))
    zero_wait_acquire = await rpc.take(Operation.ACQUIRE)
    admitted_at = [record._metrics_timing.admitted_at for record in guard._active]
    loop = asyncio.get_running_loop()
    decided_at = now = loop.time()
    remove_waiting = guard._remove_waiting

    def delay_after_removal(record, reason, **kwargs):
        nonlocal now
        remove_waiting(record, reason, **kwargs)
        if reason == "admission_stopped":
            now = decided_at + .125

    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: now)
        patch.setattr(guard, "_remove_waiting", delay_after_removal)
        closing = asyncio.create_task(guard.close())
        for run in ordinary, zero_wait:
            with pytest.raises(UnavailableError):
                await run

    waits = {}
    for acquire in ordinary_acquire, zero_wait_acquire:
        wait = int(acquire.request.fields["wait_ms"])
        waits[acquire.request.fields["lane"]] = wait
        acquire.lane("GRANTED", wait)
    for _ in waits:
        settle = await rpc.take(Operation.COMPLETE)
        settle.lane("SETTLED", waits[settle.request.fields["lane"]], reason="NOT_SUBMITTED")
    (await close_receipt(guard, rpc, nonce)).registration("CLOSED", 1, nonce)
    await closing
    samples = Samples(registry)
    assert samples("wait_seconds_count", phase="shared_admission_abandoned") == 2
    assert samples("wait_seconds_sum", phase="shared_admission_abandoned") == sum(
        decided_at - start for start in admitted_at)


@pytest.mark.asyncio
@pytest.mark.parametrize("boundary", [
    "standalone_close", "standalone_failure", "shared_close", "shared_failure",
    "shared_gate_stop", "shared_gate_uncertainty",
])
async def test_stop_times_abandonment_before_publication(registry, monkeypatch, boundary):
    shared = boundary.startswith("shared")
    rpc = Rpc()
    monkeypatch.setattr("pycompute_guard.guard._provision_shared_rpc", rpc.factory)
    guard = ComputeGuard(GuardConfig(queue_timeout=None), shared=settings() if shared else None,
                         telemetry=GuardCollector(registry))
    fake = guard._executor = Fake()
    if shared:
        nonce = await enroll(guard, rpc)
        call = asyncio.create_task(guard.run(identity, 1))
        acquire = await rpc.take(Operation.ACQUIRE)
    else:
        await guard.start()
        held = asyncio.create_task(guard.run(identity, 1))
        await until(lambda: fake.submissions)
        call = asyncio.create_task(guard.run(identity, 2))
        await until(lambda: guard._waiting)

    record = next(iter(guard._waiting))
    admitted_at = record._metrics_timing.admitted_at
    loop = asyncio.get_running_loop()
    decided_at = now = loop.time()
    # The deadline passes during publication, before graceful disarm selects
    # the caller's error. The metric must still use the earlier transition.
    record.response_deadline = decided_at + .0625
    metric = guard._metric

    def delay_publication(event, *args, **kwargs):
        nonlocal now
        if event == "state" and (
            guard._state in ("failed", "closing") or (shared and not guard._shared.gate)
        ):
            now = decided_at + .125
        return metric(event, *args, **kwargs)

    closing = None
    with monkeypatch.context() as patch:
        patch.setattr(loop, "time", lambda: now)
        patch.setattr(guard, "_metric", delay_publication)
        if boundary.endswith("failure"):
            guard._fail()
        elif boundary == "shared_gate_stop":
            guard._shared.stop()
        elif boundary == "shared_gate_uncertainty":
            guard._shared._uncertainty()
        else:
            closing = asyncio.create_task(guard.close())
        error = UnavailableError if boundary == "standalone_failure" else ResponseTimeoutError
        with pytest.raises(error):
            await call

    if shared:
        wait = int(acquire.request.fields["wait_ms"])
        acquire.lane("GRANTED", wait)
        if closing is None:
            closing = asyncio.create_task(guard.close())
        while True:
            attempt = await asyncio.wait_for(rpc.pending.get(), 5)
            operation = attempt.request.operation
            if operation is Operation.CLOSE:
                attempt.registration("CLOSED", 1, nonce)
                break
            if operation is Operation.COMPLETE:
                attempt.lane("SETTLED", wait, reason="NOT_SUBMITTED")
            elif operation is Operation.READ:
                attempt.emit(ErrorCode.UNAVAILABLE)
                attempt.join.set_result(True)
            else:
                assert operation is Operation.REGISTRATION_STATUS
                attempt.registration("ACTIVE", 1, nonce)
        assert not fake.submissions
        await closing
    elif boundary == "standalone_failure":
        with pytest.raises(UnavailableError):
            await held
        await guard.close()
    else:
        fake.finish(0)
        assert await held == 1
        await closing

    phase = ("shared" if shared else "standalone") + "_admission_abandoned"
    samples = Samples(registry)
    assert samples("wait_seconds_count", phase=phase) == 1
    assert samples("wait_seconds_sum", phase=phase) == decided_at - admitted_at


@pytest.mark.asyncio
async def test_unproven_teardown_and_fail_open_metrics(registry, monkeypatch):
    class Unproven(Fake):
        def shutdown(self):
            return False

    collector = GuardCollector(registry)
    guard = ComputeGuard(telemetry=collector)
    backend = guard._executor = Unproven()
    await guard.start()
    run = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(backend.submissions) == 1)
    with pytest.raises(ShutdownError):
        await guard.close()
    with pytest.raises(UnavailableError):
        await run
    frozen = Samples(registry)
    assert frozen("local_reservations", mode="standalone", state="charged") == 1
    assert frozen("local_reservations", mode="standalone", state="backend_uncertain") == 1
    assert frozen("local_reservation_events_total", mode="standalone", event="retired") == 0
    with pytest.raises(ConfigurationError):
        ComputeGuard(telemetry=collector)

    def fail(*args):
        raise RuntimeError("private fault")
    monkeypatch.setattr(guard._telemetry, "_updated", fail)
    guard._metric("state")
    assert Samples(registry).values == {("pycompute_guard_metrics_valid", frozenset()): 0}
    assert guard.state == "failed" and len(guard._active) == 1


@pytest.mark.asyncio
async def test_shared_individual_retirement_during_unproven_closure(registry, monkeypatch):
    class Unproven(Fake):
        def shutdown(self):
            return False

    collector = GuardCollector(registry)
    rpc = Rpc()
    monkeypatch.setattr("pycompute_guard.guard._provision_shared_rpc", rpc.factory)
    guard = ComputeGuard(shared=settings(), telemetry=collector)
    backend = guard._executor = Unproven(2, 2)
    await enroll(guard, rpc)
    unknown = asyncio.create_task(guard.run(identity, 1))
    first = await rpc.take(Operation.ACQUIRE)
    first.lane("GRANTED", int(first.request.fields["wait_ms"]))
    await until(lambda: len(backend.submissions) == 1)

    known = asyncio.create_task(guard.run(identity, 2))
    second = await rpc.take(Operation.ACQUIRE)
    second_wait = int(second.request.fields["wait_ms"])
    second.lane("GRANTED", second_wait)
    await until(lambda: len(backend.submissions) == 2)
    backend.finish(1)
    assert await known == 2
    settle = await rpc.take(Operation.COMPLETE)
    settle.lane("SETTLED", second_wait, reason="RETIRED", joined=None)

    closing = asyncio.create_task(guard.close())
    await until(lambda: guard.state == "failed")
    with pytest.raises(UnavailableError):
        await unknown
    before_join = Samples(registry)
    assert before_join("local_reservations", mode="shared", state="charged") == 2
    assert before_join("local_reservations", mode="shared", state="backend_uncertain") == 1
    assert before_join("local_reservation_events_total", mode="shared", event="retired") == 0
    settle.join.set_result(True)
    with pytest.raises(ShutdownError):
        await asyncio.wait_for(closing, 5)
    after_join = Samples(registry)
    assert after_join("local_reservations", mode="shared", state="charged") == 1
    assert after_join("local_reservations", mode="shared", state="backend_uncertain") == 1
    assert after_join("local_reservation_events_total", mode="shared", event="retired") == 1
    with pytest.raises(ConfigurationError):
        ComputeGuard(shared=settings(), telemetry=collector)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault_at", ["update", "render"])
async def test_telemetry_fault_does_not_change_call_or_retirement(registry, monkeypatch, fault_at):
    collector = GuardCollector(registry)
    guard = ComputeGuard(telemetry=collector)
    backend = guard._executor = Fake()
    await guard.start()

    def fail(*args, **kwargs):
        raise RuntimeError("private fault")

    if fault_at == "update":
        monkeypatch.setattr(guard._telemetry, "_updated", fail)
    else:
        with monkeypatch.context() as render_fault:
            render_fault.setattr("pycompute_guard._prometheus_guard._families", fail)
            assert Samples(registry)("metrics_valid") == 0

    call = asyncio.create_task(guard.run(identity, 1))
    await until(lambda: len(backend.submissions) == 1)
    assert len(guard._active) == 1
    backend.finish(0)
    assert await call == 1
    assert not guard._active
    await guard.close()
    replacement = ComputeGuard(telemetry=collector)
    assert Samples(registry).values == {("pycompute_guard_metrics_valid", frozenset()): 0}
    await replacement.close()
