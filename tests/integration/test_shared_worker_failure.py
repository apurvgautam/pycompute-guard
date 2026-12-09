"""Actual shared pool failure with retirement proof and retained charges.

Only synthetic callable processes and a fixture-owned independent local Linux
SQLite/TLS coordinator are involved. The fault is a worker's own exit; nothing
outside the fixture is signaled. The shutdown seam delays real pool shutdown
and, in one variant, deliberately withholds its positive proof after joining.
No synthetic permit, backend outcome, or coordinator response is supplied.
"""
from __future__ import annotations

import asyncio
import json
import multiprocessing
import os
import shutil
import sys
import threading
import time
from dataclasses import asdict, replace
from pathlib import Path

import pytest
import test_coordinator_service as service_fixture
import test_shared_guard_service as shared_fixture

from pycompute_guard import (
    ComputeGuard, GuardConfig, OverloadedError, RunOptions, SharedConfig,
    ShutdownError, UnavailableError, inspect_resources,
)
from pycompute_guard._coordinator_protocol import Operation
from pycompute_guard._coordinator_store import bootstrap_store, open_store

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux protected files and sockets"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
]


@pytest.fixture
def worker_failure_service():
    report = inspect_resources()
    if report.cpu.effective_ceiling is None or report.cpu.effective_ceiling < 2:
        pytest.skip("two actual workers require independently observed capacity")
    fixture_type = service_fixture.LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        # One failed generation can own two grants, leaving exactly one
        # global grant for an independent two-worker project.
        fixture.config = replace(
            fixture.config, global_limit=3,
            projects=tuple(replace(project, cap=2) for project in fixture.config.projects),
        )
        fixture.config_file.write_text(json.dumps(asdict(fixture.config)), encoding="ascii")
        bootstrap_store(fixture.config, fixture.policy)
        process, stop, _, receiver, _ = fixture._start()
        yield fixture, process, stop, receiver
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()


def _guard(fixture, name):
    return ComputeGuard(
        GuardConfig(max_workers=2, max_queue=0, queue_timeout=None),
        shared=SharedConfig(
            **fixture.urls, domain_id=fixture.config.domain_id,
            project_id=f"project-{name[-1]}", slot_id=name,
            ca_file=str(fixture.ca), credential_file=str(fixture.directory / name),
        ),
    )


def _owned_work(marker: str, *, fail: bool = False) -> int:
    # Only an actual spawned worker running the fixture callable can reach
    # this exit path. Atomic markers independently establish entry and PID.
    path = Path(marker)
    pid = os.getpid()
    temporary = path.with_suffix(".tmp")
    temporary.write_text(str(pid), encoding="ascii")
    temporary.replace(path)
    until = time.monotonic() + 45
    while not path.with_suffix(".release").exists():
        if time.monotonic() >= until:
            raise RuntimeError("synthetic worker release watchdog expired")
        time.sleep(.01)
    if fail:
        os._exit(13)
    return pid


async def _counts(fixture, *, active, queued=0):
    status = await shared_fixture._status(fixture)
    assert (status["global_limit"], status["active"], status["queued"]) == (3, active, queued)


async def _issued(fixture, name):
    return {row["lane"]: row for row in (await shared_fixture._status(fixture, name))["items"]
            if row["seq"]}


def _grant_keys(rows):
    return {(lane, row["seq"]) for lane, row in rows.items() if row["state"] == "GRANTED"}


@pytest.mark.asyncio
@pytest.mark.parametrize("prove_shutdown", [True, False], ids=["proven", "unproven"])
async def test_real_pool_failure_preserves_global_charges(worker_failure_service, monkeypatch, prove_shutdown):
    fixture, service_process, stop, receiver = worker_failure_service
    before = {p.pid for p in multiprocessing.active_children()}
    a, b = (_guard(fixture, name) for name in ("slot-a", "slot-b"))
    peer, crash, new_a, first_b, rejected_b, second_b = markers = [
        fixture.directory / name for name in ("peer", "crash", "new-a", "first-b", "rejected-b", "second-b")
    ]
    entered, allow_shutdown, joined = threading.Event(), threading.Event(), threading.Event()
    tasks = []
    original_shutdown = a._executor.shutdown

    def controlled_shutdown():
        # Pause on the control thread before the real shutdown call. Even
        # if CPython has already begun terminating the peers, no caller has
        # yet obtained whole-generation retirement evidence.
        entered.set()
        if not allow_shutdown.wait(45):
            raise RuntimeError("synthetic shutdown watchdog expired")
        result = original_shutdown()
        joined.set()
        # Never strengthen the actual result. Model the separately supported
        # failure to establish proof even when fixture cleanup can join.
        return result and prove_shutdown

    monkeypatch.setattr(a._executor, "shutdown", controlled_shutdown)

    def submit(guard, marker, **kwargs):
        task = asyncio.create_task(guard.run(_owned_work, str(marker), **kwargs))
        tasks.append(task)
        return task

    async def finish_a():
        if prove_shutdown:
            await a.close()
        else:
            with pytest.raises(ShutdownError):
                await a.close()

    try:
        async with asyncio.timeout(35):
            await a.start()
            await b.start()
            assert a._slots == b._slots == 2
            assert a.state == b.state == "ready"

            peer_task = submit(a, peer)
            await shared_fixture._until(peer.exists)
            crash_task = submit(a, crash, fail=True)
            await shared_fixture._until(crash.exists)
            a_pids = {int(marker.read_text(encoding="ascii")) for marker in (peer, crash)}
            assert len(a_pids) == 2
            assert a_pids == a._executor.initial_pids
            assert not a_pids.intersection(before | {os.getpid()})
            a_processes = {p.pid: p for p in multiprocessing.active_children() if p.pid in a_pids}
            assert a_pids == set(a_processes)
            crash_process = a_processes[int(crash.read_text(encoding="ascii"))]

            charged = _grant_keys(await _issued(fixture, "slot-a"))
            assert len(charged) == 2
            await _counts(fixture, active=2)
            crash.with_suffix(".release").touch()
            # An actual process exits, taking the peer's pool with it.
            for task in (crash_task, peer_task):
                with pytest.raises(UnavailableError):
                    await task
            await shared_fixture._until(entered.is_set)
            assert not joined.is_set()
            assert a.state == "failed"
            assert len(a._active) == 2

            # A failed pool cannot submit another request or reuse either
            # charge. A separately enrolled healthy project can spend only
            # the third global grant, not either uncertain local retirement.
            with pytest.raises(UnavailableError):
                await a.run(_owned_work, str(new_a))
            assert not new_a.exists()
            assert _grant_keys(await _issued(fixture, "slot-a")) == charged
            task_b = submit(b, first_b)
            await shared_fixture._until(first_b.exists)
            b_pid = int(first_b.read_text(encoding="ascii"))
            assert b_pid not in a_pids | before | {os.getpid()}
            await _counts(fixture, active=3)
            with pytest.raises(OverloadedError):
                await b.run_with(RunOptions(queue_timeout=0), _owned_work, str(rejected_b))
            assert not rejected_b.exists()
            assert _grant_keys(await _issued(fixture, "slot-a")) == charged
            b_rows = await _issued(fixture, "slot-b")
            assert len(_grant_keys(b_rows)) == 1
            assert [(r["reason"], r["wait_ms"]) for r in b_rows.values() if r["state"] == "REJECTED"] == [
                ("CAPACITY", 0),
            ]
            await _counts(fixture, active=3)

            allow_shutdown.set()
            await finish_a()
            assert joined.is_set()
            assert crash_process.exitcode == 13
            assert all(not process.is_alive() for process in a_processes.values())
            assert a_pids.isdisjoint({p.pid for p in multiprocessing.active_children()})
            assert not peer.with_suffix(".release").exists()
            rows = await _issued(fixture, "slot-a")
            registration = await shared_fixture._observe(fixture, "slot-a", Operation.REGISTRATION_STATUS)
            assert registration["generation"] == 1
            if prove_shutdown:
                assert a.state == "closed"
                assert registration["status"] == "CLOSED"
                assert {(lane, row["seq"]) for lane, row in rows.items()} == charged
                assert {(r["state"], r["reason"], r["origin"]) for r in rows.values()} == {
                    ("SETTLED", "GENERATION_TERMINATED", "CLIENT"),
                }
                await _counts(fixture, active=1)
                # Capacity freed by the verified shutdown is now available.
                next_b = submit(b, second_b)
                await shared_fixture._until(second_b.exists)
                next_pid = int(second_b.read_text(encoding="ascii"))
                assert next_pid not in a_pids | before | {os.getpid(), b_pid}
                await _counts(fixture, active=2)
                second_b.with_suffix(".release").touch()
                assert await next_b == next_pid
            else:
                assert a.state == "failed"
                assert registration["status"] == "ACTIVE"
                assert _grant_keys(rows) == charged
                assert all(r["origin"] is None and r["reason"] is None for r in rows.values())
                await _counts(fixture, active=3)
                # No admin recovery is attempted: the guard cannot assert
                # retirement when proof has been withheld.
                with pytest.raises(OverloadedError):
                    await b.run_with(RunOptions(queue_timeout=0), _owned_work, str(second_b))
                assert not second_b.exists()
                denied_rows = await _issued(fixture, "slot-b")
                assert len(_grant_keys(denied_rows)) == 1
                assert [(r["reason"], r["wait_ms"]) for r in denied_rows.values()
                        if r["state"] == "REJECTED"] == [("CAPACITY", 0)]
                await _counts(fixture, active=3)

            first_b.with_suffix(".release").touch()
            assert await task_b == b_pid
            await b.close()
            assert b.state == "closed"
            assert not new_a.exists() and not rejected_b.exists()
            await _counts(fixture, active=0 if prove_shutdown else 2)
    finally:
        allow_shutdown.set()
        for marker in markers:
            marker.with_suffix(".release").touch()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # Keep the independent service alive while the actual pools join,
        # even if an assertion failed. Unproven closure is expected only in
        # the variant where we deliberately withhold its proof.
        async with asyncio.timeout(15):
            a_result, b_result = await asyncio.gather(a.close(), b.close(), return_exceptions=True)
            if prove_shutdown or not isinstance(a_result, ShutdownError):
                assert a_result is None
            assert b_result is None

    assert {p.pid for p in multiprocessing.active_children()} <= before
    stop.set()
    await asyncio.to_thread(fixture._report, service_process, receiver, "stopped")
    with open_store(fixture.config, fixture.policy) as store:
        assert {(r.slot_id, r.status, r.generation) for r in store.snapshot.slots} == {
            ("slot-a", "CLOSED" if prove_shutdown else "ACTIVE", 1), ("slot-b", "CLOSED", 1),
        }
        a_rows = {r.lane: r for r in store.snapshot.lanes if r.slot_id == "slot-a" and r.seq}
        assert {(lane, row.seq) for lane, row in a_rows.items()} == charged
        expected = ("SETTLED", "GENERATION_TERMINATED", "CLIENT") if prove_shutdown else ("GRANTED", None, None)
        assert {(row.state, row.reason, row.completion_origin) for row in a_rows.values()} == {expected}
        assert not any(r.state in ("GRANTED", "QUEUED") for r in store.snapshot.lanes if r.slot_id == "slot-b")
        assert sum(r.state == "GRANTED" for r in store.snapshot.lanes) == (0 if prove_shutdown else 2)
