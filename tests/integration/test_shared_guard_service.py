"""Exercise the unreleased public shared client opt-in on Linux.

Two enrolled guards use their real spawned worker pools and a separate local
SQLite/TLS coordinator process. The observer clients are separate from the
guard clients. Only the first COMPLETE is deliberately paused before transport
to expose the result/settlement interval; no replies or retirement proofs are
fabricated. This fixture does not certify a deployment.
"""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import shutil
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest
import test_coordinator_service as service_fixture

from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, RunOptions, SharedConfig
from pycompute_guard._coordinator_client import AttemptKind
from pycompute_guard._coordinator_protocol import Operation, Result, build_request
from pycompute_guard._coordinator_store import bootstrap_store, open_store
from pycompute_guard._shared_rpc import _SharedRpc

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux protected files and sockets"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
]


@pytest.fixture
def service():
    # Reuse only setup/cleanup, not inherited or imported unittest test cases.
    fixture_type = service_fixture.LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        bootstrap_store(fixture.config, fixture.policy)
        process, stop, _, receiver, _ = fixture._start()
        yield fixture, process, stop, receiver
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()


def _blocking_work(marker: str, value: int) -> tuple[int, int]:
    """Executed only by an actual spawn worker; all fixture waits are finite."""
    path = Path(marker)
    pid = os.getpid()
    temporary = path.with_suffix(".tmp")
    temporary.write_text(str(pid), encoding="ascii")
    temporary.replace(path)
    deadline = time.monotonic() + 15
    while not path.with_suffix(".release").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("worker fixture release timed out")
        time.sleep(.01)
    return pid, value


async def _until(predicate, *, timeout=5):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.02)


async def _observe(fixture, name, operation, **fields):
    # Each observer is a separately provisioned authenticated client. No
    # claim/history or RPC state belonging to either guard is consulted here.
    request = build_request(operation, {"domain_id": fixture.config.domain_id, **fields})
    attempt = fixture.clients[name].attempt(request, lanes=None if name == "admin" else 8)
    outcome = await attempt.run()
    assert attempt.cleanup_joined
    assert outcome.kind == AttemptKind.REPLY
    assert isinstance(outcome.reply, Result)
    return outcome.reply.fields


async def _status(fixture, name="admin"):
    return await _observe(fixture, name, Operation.STATUS, slot_id=None, after_lane=0, limit=8)


async def _row(fixture, name, state):
    """Wait for lane 1 to reach the wanted committed state."""
    async with asyncio.timeout(5):
        while True:
            status = await _status(fixture, name)
            row = next(item for item in status["items"] if item["lane"] == 1)
            if row["state"] == state:
                return row
            await asyncio.sleep(.02)


def _local(guard, *, active, waiting):
    # In shared mode A includes retirement pending settlement, and W includes
    # an ordinary remote preclaim until the owner authorizes it.
    assert guard._slots == 1
    assert guard._queue_capacity == 1
    assert len(guard._active) == active
    assert len(guard._waiting) == waiting
    assert guard._active_estimated_bytes == active * (guard.config.default_estimated_bytes or 0)


def _guard(fixture, name, *, memory=False):
    budget, default = ({"slot-a": (10, 7), "slot-b": (20, 11)}[name] if memory else (None, None))
    return ComputeGuard(
        GuardConfig(max_workers=1, max_queue=1, queue_timeout=None,
                    memory_budget_bytes=budget, default_estimated_bytes=default),
        shared=SharedConfig(
            **fixture.urls,
            domain_id=fixture.config.domain_id, project_id=f"project-{name[-1]}",
            slot_id=name, ca_file=str(fixture.ca), credential_file=str(fixture.directory / name),
        ),
    )


@pytest.mark.asyncio
async def test_real_guards_compete_cancel_settle_and_close(service):
    await exercise_real_guards(service, memory=False)


async def exercise_real_guards(service, *, memory):
    fixture, service_process, stop, receiver = service
    before = {p.pid for p in multiprocessing.active_children()}
    a, b = (_guard(fixture, name, memory=memory) for name in ("slot-a", "slot-b"))
    a_marker, cancelled_marker, nowait_marker, b_marker = (
        fixture.directory / name for name in ("worker-a", "cancelled", "nowait", "worker-b")
    )
    markers = (a_marker, cancelled_marker, nowait_marker, b_marker)
    held, release = asyncio.Event(), asyncio.Event()
    tasks = []
    try:
        async with asyncio.timeout(25):
            await a.start()
            await b.start()
            a_reg = await _observe(fixture, "slot-a", Operation.REGISTRATION_STATUS)
            b_reg = await _observe(fixture, "slot-b", Operation.REGISTRATION_STATUS)
            assert (a_reg["status"], b_reg["status"]) == ("ACTIVE", "ACTIVE")
            assert (a_reg["generation"], b_reg["generation"]) == (1, 1)
            assert a_reg["boot_nonce"] != b_reg["boot_nonce"]

            # Pause A's first COMPLETE at the adapter entrance (not the
            # backend or ledger). The subsequent real request still uses the
            # production client's validation, TLS, and cleanup. No RPC clock
            # is altered, so the fixture must release this short pause promptly.
            original = _SharedRpc.run

            async def hold_complete(rpc, request, emit):
                if (request.operation == Operation.COMPLETE
                        and request.fields["boot_nonce"] == a_reg["boot_nonce"]
                        and not held.is_set()):
                    held.set()
                    await asyncio.wait_for(release.wait(), timeout=1.5)
                return await original(rpc, request, emit)

            with patch.object(_SharedRpc, "run", hold_complete):
                task_a = asyncio.create_task(a.run(_blocking_work, str(a_marker), 10))
                tasks.append(task_a)
                await _until(a_marker.exists)
                assert int(a_marker.read_text(encoding="ascii")) != os.getpid()
                assert (await _row(fixture, "slot-a", "GRANTED"))["seq"] == 1
                _local(a, active=1, waiting=0)

                cancelled = asyncio.create_task(b.run(_blocking_work, str(cancelled_marker), 20))
                tasks.append(cancelled)
                assert (await _row(fixture, "slot-b", "QUEUED"))["seq"] == 1
                _local(b, active=1, waiting=1)
                counts = await _status(fixture)
                assert (counts["global_limit"], counts["active"], counts["queued"]) == (1, 1, 1)
                assert not cancelled_marker.exists()
                cancelled.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await cancelled
                cancelled_row = await _row(fixture, "slot-b", "CANCELLED")
                assert (cancelled_row["seq"], cancelled_row["reason"]) == (1, "CLIENT_CANCELLED")
                await _until(lambda: not b._active)
                _local(b, active=0, waiting=0)

                # Explicit nowait must never submit or spend W while another
                # project owns the sole global grant, but is actually sent to
                # the coordinator (a sequenced remote capacity rejection).
                nowait = RunOptions(queue_timeout=0, estimated_bytes=b.config.memory_budget_bytes)
                with pytest.raises(OverloadedError):
                    await b.run_with(nowait, _blocking_work, str(nowait_marker), 30)
                rejected = await _row(fixture, "slot-b", "REJECTED")
                assert (rejected["seq"], rejected["wait_ms"], rejected["reason"]) == (2, 0, "CAPACITY")
                assert not nowait_marker.exists()
                await _until(lambda: not b._active)
                _local(b, active=0, waiting=0)

                task_b = asyncio.create_task(b.run(_blocking_work, str(b_marker), 40))
                tasks.append(task_b)
                assert (await _row(fixture, "slot-b", "QUEUED"))["seq"] == 3
                _local(b, active=1, waiting=1)
                assert not b_marker.exists()

                a_marker.with_suffix(".release").touch()
                pid_a, value_a = await task_a
                assert value_a == 10
                assert pid_a == int(a_marker.read_text(encoding="ascii"))
                await asyncio.wait_for(held.wait(), timeout=5)
                try:
                    # The real worker result is already returned, but the
                    # guard still charges A, and the independent service still
                    # charges its grant. B cannot consume the not-yet-settled
                    # capacity even though work has ended in A's process pool.
                    _local(a, active=1, waiting=0)
                    _local(b, active=1, waiting=1)
                    counts = await _status(fixture)
                    assert (counts["active"], counts["queued"], counts["uncertain"]) == (1, 1, 0)
                    assert not b_marker.exists()
                finally:
                    release.set()

                await _until(b_marker.exists)
                assert (await _row(fixture, "slot-a", "SETTLED"))["origin"] == "CLIENT"
                await _until(lambda: not a._active)
                _local(a, active=0, waiting=0)
                _local(b, active=1, waiting=0)
                assert (await _row(fixture, "slot-b", "GRANTED"))["seq"] == 3
                pid_b = int(b_marker.read_text(encoding="ascii"))
                assert pid_b not in (os.getpid(), pid_a)

                b_marker.with_suffix(".release").touch()
                assert await task_b == (pid_b, 40)
                assert (await _row(fixture, "slot-b", "SETTLED"))["origin"] == "CLIENT"
                await _until(lambda: not b._active)
                _local(b, active=0, waiting=0)
                assert not cancelled_marker.exists()
                assert not nowait_marker.exists()

            # Close the guards while the real service is still available.
            await asyncio.gather(a.close(), b.close())
            assert a.state == b.state == "closed"
            for name in ("slot-a", "slot-b"):
                registration = await _observe(fixture, name, Operation.REGISTRATION_STATUS)
                assert (registration["status"], registration["generation"]) == ("CLOSED", 1)
            counts = await _status(fixture)
            assert (counts["active"], counts["queued"], counts["uncertain"]) == (0, 0, 0)
    finally:
        release.set()
        for marker in markers:
            marker.with_suffix(".release").touch()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # Never leave live spawned workers merely because an assertion failed.
        # The service fixture is kept live during both guards' teardown.
        async with asyncio.timeout(10):
            await asyncio.gather(a.close(), b.close())
    assert {p.pid for p in multiprocessing.active_children()} <= before

    # Stop the independent service and inspect its actual validated SQLite
    # snapshot; the guard's local state is not evidence of persistent closure.
    stop.set()
    await asyncio.to_thread(fixture._report, service_process, receiver, "stopped")
    with open_store(fixture.config, fixture.policy) as store:
        assert {(row.slot_id, row.status, row.generation) for row in store.snapshot.slots} == {
            ("slot-a", "CLOSED", 1), ("slot-b", "CLOSED", 1),
        }
        assert {(row.slot_id, row.seq, row.state, row.completion_origin)
                for row in store.snapshot.lanes if row.seq} == {
            ("slot-a", 1, "SETTLED", "CLIENT"), ("slot-b", 3, "SETTLED", "CLIENT"),
        }
        assert all(row.state in ("INITIAL", "SETTLED") and not row.uncertain
                   for row in store.snapshot.lanes)
