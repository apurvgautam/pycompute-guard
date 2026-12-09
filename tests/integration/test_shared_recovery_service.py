"""Outage/reconciliation across actual local Linux worker and service processes.

Only fixture-owned processes, protected synthetic credentials and ephemeral
loopback TLS. No external recovery/containment or storage certification. The
RPC seam is used solely to observe real outcomes and pause selected attempts,
never to manufacture replies, worker outcomes or ledger acknowledgements.
"""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import shutil
import sys
from pathlib import Path

import pytest
import test_coordinator_service as service_fixture
import test_shared_guard_service as shared_fixture

from pycompute_guard import OverloadedError, RunOptions, UnavailableError
from pycompute_guard._coordinator_protocol import Operation, Result
from pycompute_guard._coordinator_store import bootstrap_store, open_store
from pycompute_guard._shared_reconciliation import _ReconciliationGate
from pycompute_guard._shared_rpc import _SharedRpc

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux protected files and sockets"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
]


class _Service:
    def __init__(self, fixture):
        self.fixture = fixture
        self.process = None

    def start(self):
        assert self.process is None or not self.process.is_alive()
        self.process, self.stop, _, self.receiver, _ = self.fixture._start()

    def crash(self):
        # Only the exact Process object created by this fixture, not a PID
        # inferred from the coordinator or any outside execution.
        assert self.process.is_alive()
        self.process.kill()
        self.process.join(5)
        assert not self.process.is_alive() and self.process.exitcode != 0

    async def finish(self):
        self.stop.set()
        await asyncio.to_thread(self.fixture._report, self.process, self.receiver, "stopped")


@pytest.fixture
def recovery_service():
    fixture_type = service_fixture.LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        bootstrap_store(fixture.config, fixture.policy)
        service = _Service(fixture)
        service.start()
        yield service
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()


def _counted_work(marker: str, value: int) -> tuple[int, int]:
    # Each actual spawn invocation leaves an append-only marker. Repeating
    # a callable must not silently overwrite the first invocation's PID.
    with Path(marker + ".calls").open("a", encoding="ascii") as calls:
        calls.write(f"{os.getpid()}\n")
    return shared_fixture._blocking_work(marker, value)


def _assert_calls(ran, skipped):
    for marker in ran:
        assert marker.with_suffix(".calls").read_text(encoding="ascii").splitlines() == [
            marker.read_text(encoding="ascii")
        ]
    for marker in skipped:
        assert not marker.exists() and not marker.with_suffix(".calls").exists()


def _snapshot(fixture):
    # Only while no coordinator owns the store. This validated snapshot is
    # neither a client-side observation nor an additional restart operation.
    with open_store(fixture.config, fixture.policy) as store:
        return {(r.slot_id, r.generation, r.lane): (r.seq, r.state, r.reason,
                                                   r.completion_origin, r.uncertain)
                for r in store.snapshot.lanes if r.seq}


async def _closed(fixture, a, b):
    await asyncio.gather(a.close(), b.close())
    assert a.state == b.state == "closed"
    for name in ("slot-a", "slot-b"):
        result = await shared_fixture._observe(fixture, name, Operation.REGISTRATION_STATUS)
        assert (result["status"], result["generation"]) == ("CLOSED", 1)
    counts = await shared_fixture._status(fixture)
    assert (counts["active"], counts["queued"], counts["uncertain"]) == (0, 0, 0)


@pytest.mark.asyncio
async def test_real_restart_disarms_preclaim_and_reconciles_all_lanes(recovery_service, monkeypatch):
    service = recovery_service
    fixture = service.fixture
    before = {p.pid for p in multiprocessing.active_children()}
    a, b = (shared_fixture._guard(fixture, name) for name in ("slot-a", "slot-b"))
    markers = [fixture.directory / name for name in (
        "running", "preclaim", "outage", "scan", "still-charged", "fresh",
    )]
    running, preclaim, outage, scan, still_charged, fresh = markers
    tasks = []
    held, release = asyncio.Event(), asyncio.Event()
    reopened = []
    observations = []
    original = _SharedRpc.run
    original_reopen = _ReconciliationGate.try_reopen

    async def observe(rpc, request, emit):
        # Capture the actual attempt's epoch, not the gate's potentially
        # newer current epoch. The driver and lane own separate reservations.
        epoch = None
        if b._shared is not None and rpc is b._shared.rpc:
            if request.operation == Operation.REGISTRATION_STATUS:
                attempt = b._registration_driver._runtime_attempt
                epoch = attempt[0] if attempt is not None else None
            elif request.operation == Operation.READ:
                epoch = b._shared.lanes[request.fields["lane"] - 1].epoch
        replies = []

        def observed(reply):
            replies.append(reply)
            emit(reply)

        joined = await original(rpc, request, observed)
        if b._shared is not None and rpc is b._shared.rpc:
            observations.append((epoch, request, tuple(replies), joined))
            # Pause after real validation/physical transport cleanup but
            # before the owner's join notification. Neither that reply nor
            # the preceding seven lane checks suffice to reopen admissions.
            if (epoch is not None and request.operation == Operation.READ
                    and request.fields["lane"] == 8 and joined
                    and len(replies) == 1 and isinstance(replies[0], Result)
                    and not held.is_set()):
                held.set()
                await asyncio.wait_for(release.wait(), timeout=1.5)
        return joined

    def observe_reopen(gate, epoch, **kwargs):
        result = original_reopen(gate, epoch, **kwargs)
        if result and b._shared is not None and gate is b._shared._gate:
            reopened.append(epoch)
        return result

    try:
        async with asyncio.timeout(30):
            await asyncio.gather(a.start(), b.start())
            b_identity = await shared_fixture._observe(fixture, "slot-b", Operation.REGISTRATION_STATUS)
            a_identity = await shared_fixture._observe(fixture, "slot-a", Operation.REGISTRATION_STATUS)
            monkeypatch.setattr(_SharedRpc, "run", observe)
            monkeypatch.setattr(_ReconciliationGate, "try_reopen", observe_reopen)

            first = asyncio.create_task(a.run(_counted_work, str(running), 10))
            tasks.append(first)
            await shared_fixture._until(running.exists)
            pid_a = int(running.read_text(encoding="ascii"))
            assert pid_a in a._executor.initial_pids and pid_a != os.getpid()
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 1
            pending = asyncio.create_task(b.run(_counted_work, str(preclaim), 20))
            tasks.append(pending)
            assert (await shared_fixture._row(fixture, "slot-b", "QUEUED"))["seq"] == 1
            await shared_fixture._until(lambda: b._shared.lanes[0].history.observed is not None
                                        and b._shared.lanes[0].history.observed.state == "QUEUED")
            counts = await shared_fixture._status(fixture)
            assert (counts["active"], counts["queued"], counts["uncertain"]) == (1, 1, 0)

            service.crash()
            # No retirement proof is supplied. Guard B's genuine queued
            # observation now fails against stopped listeners.
            with pytest.raises(UnavailableError):
                await pending
            assert not preclaim.exists() and not first.done()
            assert not b._shared.gate
            shared_fixture._local(a, active=1, waiting=0)
            shared_fixture._local(b, active=1, waiting=0)
            with pytest.raises(UnavailableError):
                await b.run(_counted_work, str(outage), 30)
            assert not outage.exists()
            assert _snapshot(fixture) == {
                ("slot-a", 1, 1): (1, "GRANTED", None, None, 0),
                ("slot-b", 1, 1): (1, "QUEUED", None, None, 0),
            }

            # Restart the same durable domain without resetting enrollment or
            # reproducing any registration / ACQUIRE on behalf of the guard.
            service.start()
            assert await shared_fixture._observe(fixture, "slot-a", Operation.REGISTRATION_STATUS) == a_identity
            assert await shared_fixture._observe(fixture, "slot-b", Operation.REGISTRATION_STATUS) == b_identity
            a_row = await shared_fixture._row(fixture, "slot-a", "GRANTED")
            b_row = await shared_fixture._row(fixture, "slot-b", "CANCELLED")
            assert (a_row["seq"], a_row["uncertain"]) == (1, True)
            assert (b_row["seq"], b_row["reason"]) == (1, "RESTART")
            counts = await shared_fixture._status(fixture)
            assert (counts["active"], counts["queued"], counts["uncertain"]) == (1, 0, 1)
            await asyncio.wait_for(held.wait(), timeout=8)
            try:
                assert not b._shared.gate and not reopened
                assert 8 in b._shared._gate.pending_lanes
                with pytest.raises(UnavailableError):
                    await b.run(_counted_work, str(scan), 40)
            finally:
                release.set()
            await shared_fixture._until(lambda: b._shared.gate, timeout=8)
            shared_fixture._local(b, active=0, waiting=0)
            assert len(reopened) == 1
            current = reopened[0]
            evidence = [(request, replies[0]) for epoch, request, replies, joined in observations
                        if epoch is current and joined and len(replies) == 1 and isinstance(replies[0], Result)]
            registrations = [reply.fields for request, reply in evidence
                             if request.operation == Operation.REGISTRATION_STATUS]
            assert registrations and all(fields == b_identity for fields in registrations)
            reads = {request.fields["lane"]: reply.fields for request, reply in evidence
                     if request.operation == Operation.READ}
            assert set(reads) == set(range(1, 9))
            assert (reads[1]["state"], reads[1]["seq"], reads[1]["reason"]) == ("CANCELLED", 1, "RESTART")
            assert all(reads[i]["state"] == "UNSEEN_NEXT" and reads[i]["prior"]["state"] == "INITIAL"
                       for i in range(2, 9))
            assert all(fields["generation"] == b_identity["generation"]
                       and fields["boot_nonce"] == b_identity["boot_nonce"] for fields in reads.values())
            # Reconciliation never issues another application ACQUIRE or
            # advances this disarmed sequence. The running grant still
            # prevents real admission, even though the client gate is open.
            assert [request.fields["seq"] for _, request, _, _ in observations
                    if request.operation == Operation.ACQUIRE] == [1]
            assert not first.done()
            with pytest.raises(OverloadedError):
                await b.run_with(RunOptions(queue_timeout=0), _counted_work, str(still_charged), 50)
            assert (await shared_fixture._row(fixture, "slot-b", "REJECTED"))["seq"] == 2

            running.with_suffix(".release").touch()
            assert await first == (pid_a, 10)
            assert (await shared_fixture._row(fixture, "slot-a", "SETTLED"))["origin"] == "CLIENT"
            await shared_fixture._until(lambda: not a._active and not b._active)
            next_job = asyncio.create_task(b.run(_counted_work, str(fresh), 60))
            tasks.append(next_job)
            await shared_fixture._until(fresh.exists)
            pid_b = int(fresh.read_text(encoding="ascii"))
            assert pid_b in b._executor.initial_pids and pid_b not in (pid_a, os.getpid())
            assert (await shared_fixture._row(fixture, "slot-b", "GRANTED"))["seq"] == 3
            fresh.with_suffix(".release").touch()
            assert await next_job == (pid_b, 60)
            assert (await shared_fixture._row(fixture, "slot-b", "SETTLED"))["origin"] == "CLIENT"
            assert not any(marker.exists() for marker in (preclaim, outage, scan, still_charged))
            await _closed(fixture, a, b)
    finally:
        release.set()
        for marker in markers:
            marker.with_suffix(".release").touch()
        # On assertion failure during outage, restore connectivity to allow
        # the real guards' evidence-based cleanup to finish.
        if not service.process.is_alive():
            service.start()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        async with asyncio.timeout(10):
            await asyncio.gather(a.close(), b.close())
    await service.finish()
    assert {p.pid for p in multiprocessing.active_children()} <= before
    _assert_calls((running, fresh), (preclaim, outage, scan, still_charged))
    assert _snapshot(fixture) == {
        ("slot-a", 1, 1): (1, "SETTLED", "RETIRED", "CLIENT", 0),
        ("slot-b", 1, 1): (3, "SETTLED", "RETIRED", "CLIENT", 0),
    }




@pytest.mark.asyncio
async def test_real_completion_during_outage_retains_charge_until_ack(recovery_service, monkeypatch):
    service = recovery_service
    fixture = service.fixture
    before = {p.pid for p in multiprocessing.active_children()}
    a, b = (shared_fixture._guard(fixture, name) for name in ("slot-a", "slot-b"))
    markers = [fixture.directory / name for name in ("completed", "unavailable", "rejected", "next")]
    completed, unavailable, rejected, next_marker = markers
    tasks = []
    restarted, held, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original = _SharedRpc.run

    async def hold_complete(rpc, request, emit):
        if (rpc is a._shared.rpc and request.operation == Operation.COMPLETE
                and restarted.is_set() and not held.is_set()):
            assert (request.fields["lane"], request.fields["seq"], request.fields["reason"]) == (1, 1, "RETIRED")
            held.set()
            await asyncio.wait_for(release.wait(), timeout=1.5)
        return await original(rpc, request, emit)

    try:
        async with asyncio.timeout(30):
            await asyncio.gather(a.start(), b.start())
            monkeypatch.setattr(_SharedRpc, "run", hold_complete)
            running = asyncio.create_task(a.run(_counted_work, str(completed), 100))
            tasks.append(running)
            await shared_fixture._until(completed.exists)
            pid = int(completed.read_text(encoding="ascii"))
            assert pid in a._executor.initial_pids
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 1
            service.crash()

            # A genuine backend result returns while settlement transport is
            # unavailable. No teardown, fabricated proof, or lease-time
            # assumption is needed to inspect the retained local and ledger
            # obligations after worker completion.
            completed.with_suffix(".release").touch()
            assert await running == (pid, 100)
            await shared_fixture._until(lambda: not a._shared.gate)
            shared_fixture._local(a, active=1, waiting=0)
            with pytest.raises(UnavailableError):
                await a.run(_counted_work, str(unavailable), 200)
            assert _snapshot(fixture) == {
                ("slot-a", 1, 1): (1, "GRANTED", None, None, 0),
            }

            # The owner stores the restart-uncertain grant before it serves
            # requests. Hold the real evidence-backed retry before transport,
            # so another client's authenticated capacity decision must still
            # account for the retired, not-yet-settled work.
            service.start()
            restarted.set()
            await asyncio.wait_for(held.wait(), timeout=5)
            try:
                counts = await shared_fixture._status(fixture)
                assert (counts["active"], counts["queued"], counts["uncertain"]) == (1, 0, 1)
                row = await shared_fixture._row(fixture, "slot-a", "GRANTED")
                assert (row["seq"], row["uncertain"]) == (1, True)
                with pytest.raises(OverloadedError):
                    await b.run_with(RunOptions(queue_timeout=0), _counted_work, str(rejected), 300)
                assert (await shared_fixture._row(fixture, "slot-b", "REJECTED"))["seq"] == 1
                shared_fixture._local(a, active=1, waiting=0)
                assert not a._shared.gate and not rejected.exists()
            finally:
                release.set()
            row = await shared_fixture._row(fixture, "slot-a", "SETTLED")
            assert (row["seq"], row["reason"], row["origin"], row["uncertain"]) == (1, "RETIRED", "CLIENT", False)
            await shared_fixture._until(lambda: a._shared.gate and not a._active and not b._active, timeout=8)

            # Same owning guard and worker can admit a fresh sequence only
            # after positive settlement and recovery. No replay of the old
            # function or sequence is needed to reestablish readiness.
            second = asyncio.create_task(a.run(_counted_work, str(next_marker), 400))
            tasks.append(second)
            await shared_fixture._until(next_marker.exists)
            assert int(next_marker.read_text(encoding="ascii")) == pid
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 2
            next_marker.with_suffix(".release").touch()
            assert await second == (pid, 400)
            assert not unavailable.exists() and not rejected.exists()
            await _closed(fixture, a, b)
    finally:
        release.set()
        for marker in markers:
            marker.with_suffix(".release").touch()
        if not service.process.is_alive():
            service.start()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        async with asyncio.timeout(10):
            await asyncio.gather(a.close(), b.close())
    await service.finish()
    assert {p.pid for p in multiprocessing.active_children()} <= before
    _assert_calls((completed, next_marker), (unavailable, rejected))
    assert _snapshot(fixture) == {
        ("slot-a", 1, 1): (2, "SETTLED", "RETIRED", "CLIENT", 0),
        ("slot-b", 1, 1): (1, "REJECTED", "CAPACITY", None, 0),
    }
