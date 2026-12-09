"""Real shared application-parent loss with a demonstrably surviving worker.

All processes, barrier files, credentials and loopback connections belong to
this fixture. No signal is sent to an orphan by PID; its workload cooperates
with bounded fixture teardown. A worker exit is not operator containment proof
for a whole application generation, so this test deliberately never RECOVERs.
"""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import select
import shutil
import sys
import time
from pathlib import Path
from secrets import token_hex

import pytest
import test_shared_guard_service as shared_fixture
from test_shared_guard_service import service

from pycompute_guard import (
    ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError, RunOptions,
    SharedConfig, UnavailableError,
)
from pycompute_guard._coordinator_client import AttemptKind
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, build_request
from pycompute_guard._coordinator_store import open_store

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux protected files and sockets"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
    pytest.mark.skipif(not hasattr(os, "pidfd_open"), reason="requires Linux worker lifetime handle"),
]


def _publish(path: Path, value: str) -> None:
    temp = path.with_suffix(".tmp")
    temp.write_text(value, encoding="ascii")
    temp.replace(path)


def _surviving_work(directory: str, parent_pid: int) -> None:
    """Controlled workload: survive actual reparenting, answer a later probe."""
    root = Path(directory)
    pid = os.getpid()
    if os.getppid() != parent_pid:
        raise RuntimeError("worker did not start in the test application")
    _publish(root / "entered", f"{pid} {parent_pid}")
    deadline = time.monotonic() + 35
    orphaned = False
    while time.monotonic() < deadline and not (root / "release").exists():
        current_parent = os.getppid()
        if current_parent != parent_pid:
            if not orphaned:
                orphaned = True
                _publish(root / "survived", f"{pid} {current_parent}")
            if (root / "probe").exists() and not (root / "ack").exists():
                nonce = (root / "probe").read_text(encoding="ascii")
                _publish(root / "ack", f"{pid} {current_parent} {nonce}")
        time.sleep(.01)

    if os.getppid() != parent_pid:
        # Only this fixture's workload exits itself. Returning into a pool
        # whose owner has died could leave an idle orphan indefinitely.
        os._exit(0)
    if not (root / "release").exists():
        raise RuntimeError("application-parent fixture watchdog expired")


def _application(config: SharedConfig, directory: str) -> None:
    async def run():
        root = Path(directory)
        guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=1), shared=config)
        try:
            await guard.start()
            job = asyncio.create_task(guard.run(_surviving_work, directory, os.getpid()))
            async with asyncio.timeout(30):
                while not job.done():
                    if (root / "crash").exists():
                        # Dedicated application only: bypass normal finally,
                        # executor shutdown and shared COMPLETE/CLOSE.
                        os._exit(73)
                    await asyncio.sleep(.01)
                await job
        finally:
            await guard.close()

    asyncio.run(run())


async def _refuse_fresh_register(fixture, nonce):
    request = build_request(Operation.REGISTER, {
        "domain_id": fixture.config.domain_id,
        "expected_generation": 1,
        "boot_nonce": nonce,
    })
    attempt = fixture.clients["slot-a"].attempt(request, lanes=8)
    outcome = await attempt.run()
    assert attempt.cleanup_joined
    assert outcome.kind == AttemptKind.REPLY
    assert outcome.reply == ErrorCode.CONFLICT


@pytest.mark.asyncio
async def test_parent_death_retains_grant_while_reparented_worker_survives(service):
    fixture, service_process, stop, receiver = service
    root = fixture.directory / "parent-failure"
    root.mkdir(mode=0o700)
    parent_config = SharedConfig(
        **fixture.urls,
        domain_id=fixture.config.domain_id, project_id="project-a",
        slot_id="slot-a", ca_file=str(fixture.ca), credential_file=str(fixture.directory / "slot-a"),
    )
    before = {p.pid for p in multiprocessing.active_children()}
    parent = multiprocessing.get_context("spawn").Process(
        target=_application, args=(parent_config, str(root)),
    )
    b = shared_fixture._guard(fixture, "slot-b")
    replacement = None
    competing = fixture.directory / "competing"
    tasks = []
    worker_handle = None
    worker_exit = select.poll()
    parent.start()
    try:
        async with asyncio.timeout(25):
            await shared_fixture._until((root / "entered").exists)
            worker_pid, original_parent = map(int, (root / "entered").read_text().split())
            assert original_parent == parent.pid
            assert worker_pid not in (os.getpid(), parent.pid, service_process.pid)
            # Retain a kernel lifetime handle while the worker belongs to
            # the still-live application. Readability signifies THIS process
            # exited, regardless of PID reuse. Never signal via this handle.
            worker_handle = os.pidfd_open(worker_pid)
            worker_exit.register(worker_handle, select.POLLIN)
            assert parent.is_alive()
            assert not worker_exit.poll(0)

            registration = await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTRATION_STATUS)
            assert (registration["status"], registration["generation"]) == ("ACTIVE", 1)
            grant = await shared_fixture._row(fixture, "slot-a", "GRANTED")
            assert (grant["seq"], grant["uncertain"]) == (1, 0)
            await b.start()
            pending = asyncio.create_task(b.run(
                shared_fixture._blocking_work, str(competing), 1))
            tasks.append(pending)
            assert (await shared_fixture._row(fixture, "slot-b", "QUEUED"))["seq"] == 1

            (root / "crash").touch()
            await asyncio.to_thread(parent.join, 5)
            assert not parent.is_alive() and parent.exitcode == 73
            await shared_fixture._until((root / "survived").exists)
            survived_pid, adopted_parent = map(int, (root / "survived").read_text().split())
            assert survived_pid == worker_pid and adopted_parent != original_parent
            assert not worker_exit.poll(0)

            # Independent, authenticated observer: the service cannot infer
            # proof of execution retirement from loss of the application.
            status = await shared_fixture._status(fixture)
            assert (status["global_limit"], status["active"], status["queued"],
                    status["uncertain"]) == (1, 1, 1, 0)
            assert await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTRATION_STATUS) == registration
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 1
            assert not competing.exists() and not pending.done()

            # A wholly fresh guard must not adopt the dead owner's boot.
            replacement = shared_fixture._guard(fixture, "slot-a")
            with pytest.raises(UnavailableError):
                await replacement.start()
            assert replacement.state == "closed"
            fresh_nonce = token_hex(16)
            assert fresh_nonce != registration["boot_nonce"]
            await _refuse_fresh_register(fixture, fresh_nonce)

            # Cancel the actual competing queue, then try no-wait admission.
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert (await shared_fixture._row(fixture, "slot-b", "CANCELLED"))["seq"] == 1
            await shared_fixture._until(lambda: not b._active)
            with pytest.raises(OverloadedError):
                await b.run_with(RunOptions(queue_timeout=0),
                                 shared_fixture._blocking_work, str(competing), 2)
            rejected = await shared_fixture._row(fixture, "slot-b", "REJECTED")
            assert (rejected["seq"], rejected["reason"]) == (2, "CAPACITY")
            await shared_fixture._until(lambda: not b._active)
            assert not competing.exists()

            # Even explicit fence is not containment or retirement evidence.
            fenced = await shared_fixture._observe(
                fixture, "admin", Operation.FENCE, slot_id="slot-a", generation=1)
            assert (fenced["status"], fenced["generation"]) == ("FENCED", 1)
            fenced_registration = await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTRATION_STATUS)
            assert fenced_registration == {**registration, "status": "FENCED"}
            await _refuse_fresh_register(fixture, fresh_nonce)
            job = asyncio.create_task(b.run_with(
                RunOptions(queue_timeout=2),
                shared_fixture._blocking_work, str(competing), 3))
            tasks.append(job)
            assert (await shared_fixture._row(fixture, "slot-b", "QUEUED"))["seq"] == 3
            with pytest.raises(QueueTimeoutError):
                await job
            await shared_fixture._until(lambda: not b._active)
            status = await shared_fixture._status(fixture)
            assert (status["active"], status["queued"], status["uncertain"]) == (1, 0, 1)
            row = await shared_fixture._row(fixture, "slot-a", "GRANTED")
            assert (row["seq"], row["uncertain"]) == (1, 1)
            assert not competing.exists()

            # The orphan was alive after all these observations, including
            # the competing queue's real timeout, not just at some old marker.
            challenge = token_hex(16)
            _publish(root / "probe", challenge)
            await shared_fixture._until((root / "ack").exists)
            assert (root / "ack").read_text().split() == [
                str(worker_pid), str(adopted_parent), challenge,
            ]
            assert not worker_exit.poll(0)
            (root / "release").touch()
            assert await asyncio.to_thread(worker_exit.poll, 5000), "fixture worker did not exit"
            assert (await shared_fixture._status(fixture))["active"] == 1
            await b.close()
            assert b.state == "closed"
    finally:
        (root / "release").touch()
        competing.with_suffix(".release").touch()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            async with asyncio.timeout(10):
                if replacement is not None:
                    await replacement.close()
                await b.close()
        finally:
            await asyncio.to_thread(parent.join, 5)
            if parent.is_alive():
                # Only the test-owned multiprocessing child handle.
                parent.kill()
                await asyncio.to_thread(parent.join, 5)
            assert not parent.is_alive()
            parent.close()
            if worker_handle is not None:
                try:
                    assert await asyncio.to_thread(worker_exit.poll, 5000)
                finally:
                    os.close(worker_handle)
    assert {p.pid for p in multiprocessing.active_children()} <= before

    stop.set()
    await asyncio.to_thread(fixture._report, service_process, receiver, "stopped")
    # Do not RECOVER: the controlled workload exit alone is not a complete
    # application generation containment attestation. Re-read the actual
    # store after service shutdown and confirm the stranded charge remains.
    with open_store(fixture.config, fixture.policy) as store:
        assert {(r.slot_id, r.generation, r.status) for r in store.snapshot.slots} == {
            ("slot-a", 1, "FENCED"), ("slot-b", 1, "CLOSED"),
        }
        (charged,) = [r for r in store.snapshot.lanes if r.state == "GRANTED"]
        assert (charged.slot_id, charged.generation, charged.lane, charged.seq,
                charged.uncertain, charged.completion_origin) == ("slot-a", 1, 1, 1, 1, None)
        (competing_row,) = [r for r in store.snapshot.lanes if r.slot_id == "slot-b" and r.seq]
        assert (competing_row.generation, competing_row.lane, competing_row.seq) == (1, 1, 3)
        # Client withdrawal and owner deadline can race, but either valid
        # terminal state excludes a new grant and a fictitious completion.
        assert (competing_row.state, competing_row.reason) in (
            ("CANCELLED", "CLIENT_CANCELLED"), ("EXPIRED", "QUEUE_DEADLINE"),
        )
        assert competing_row.completion_origin is None and not competing_row.uncertain
        assert not store.snapshot.recoveries
        assert not any(r.state == "QUEUED" for r in store.snapshot.lanes)
