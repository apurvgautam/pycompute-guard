"""Fixture-scoped, real operator recovery after loss of an application parent.

The old generation is launched exactly once into its own Linux session. The
only application is the bounded test workload (no process creation, session
escape, or other deployment members). This is a fixture containment witness,
not a general-purpose process discovery tool or deployment attestation.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import select
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path
from secrets import token_hex

import pytest
import test_shared_guard_service as shared_fixture
import test_shared_parent_failure as parent_fixture
from test_shared_guard_service import service

from pycompute_guard import OverloadedError, RunOptions, SharedConfig
from pycompute_guard._coordinator_client import AttemptKind
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, build_request
from pycompute_guard._coordinator_schema import recovery_fingerprint
from pycompute_guard._coordinator_store import open_store

pytestmark = parent_fixture.pytestmark


def _session_members(session: int) -> dict[int, tuple[str, int]]:
    """Inspect only membership of this fixture's isolated session via procfs."""
    members = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdecimal():
            continue
        pid = int(entry.name)
        try:
            if os.getsid(pid) != session:
                continue
            # comm may contain spaces or parentheses; the final parenthesis
            # precedes the state and numeric fields of the stat record.
            fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            if int(fields[3]) == session:
                members[pid] = (fields[0], int(fields[19]))  # state, start ticks
        except (FileNotFoundError, ProcessLookupError):
            continue
    return members


def _exited(handle: int) -> bool:
    poll = select.poll()
    poll.register(handle, select.POLLIN)
    return any(fd == handle and events & select.POLLIN for fd, events in poll.poll(0))


async def _expect_error(fixture, name, operation, error, **fields):
    request = build_request(operation, {"domain_id": fixture.config.domain_id, **fields})
    attempt = fixture.clients[name].attempt(request, lanes=None if name == "admin" else 8)
    outcome = await attempt.run()
    assert attempt.cleanup_joined
    assert outcome.kind == AttemptKind.REPLY and outcome.reply == error


@pytest.mark.asyncio
async def test_operator_recovers_only_after_fixture_generation_retirement(service):
    fixture, service_process, stop, receiver = service
    root = fixture.directory / "operator-recovery"
    root.mkdir(mode=0o700)
    config = SharedConfig(
        **fixture.urls, domain_id=fixture.config.domain_id, project_id="project-a",
        slot_id="slot-a", ca_file=str(fixture.ca), credential_file=str(fixture.directory / "slot-a"),
    )
    config_file = root / "application.json"
    config_file.write_text(json.dumps(asdict(config)), encoding="ascii")
    config_file.chmod(0o600)

    # A fresh interpreter (not a multiprocessing child of the test runner)
    # gives this generation its own pool AND resource tracker inside the
    # dedicated session. The parent has no restart loop. The imported
    # workload checks its parent before starting and never spawns descendants.
    parent = subprocess.Popen([
        sys.executable, "-c",
        "import json, sys; from pathlib import Path; "
        "from pycompute_guard import SharedConfig; "
        "from test_shared_parent_failure import _application; "
        "_application(SharedConfig(**json.loads(Path(sys.argv[1]).read_text())), sys.argv[2])",
        str(config_file), str(root),
    ], cwd=Path(__file__).parent, start_new_session=True, stdin=subprocess.DEVNULL)
    handles = {}
    competitor = shared_fixture._guard(fixture, "slot-b")
    replacement = shared_fixture._guard(fixture, "slot-a")
    blocked_marker = root / "blocked"
    fresh_marker = root / "fresh"
    fresh_job = None
    try:
        async with asyncio.timeout(30):
            await shared_fixture._until((root / "entered").exists)
            worker_pid, original_parent = map(int, (root / "entered").read_text().split())
            assert original_parent == parent.pid
            assert worker_pid not in (os.getpid(), parent.pid, service_process.pid)
            session = parent.pid
            members = _session_members(session)
            assert os.getsid(parent.pid) == os.getsid(worker_pid) == session
            # The sole application, its one worker, and its resource tracker.
            # A different or escaping fixture topology does not attest recovery.
            assert len(members) == 3 and {parent.pid, worker_pid} <= members.keys()
            (tracker_pid,) = members.keys() - {parent.pid, worker_pid}
            assert b"multiprocessing.resource_tracker" in (
                Path("/proc") / str(tracker_pid) / "cmdline").read_bytes()
            identities = {pid: ticks for pid, (_, ticks) in members.items()}
            for pid in members:
                handles[pid] = os.pidfd_open(pid)
            assert {pid: ticks for pid, (_, ticks) in _session_members(session).items()} == identities
            assert not any(_exited(handle) for handle in handles.values())
            registration = await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTRATION_STATUS)
            assert (registration["generation"], registration["status"]) == (1, "ACTIVE")
            row = await shared_fixture._row(fixture, "slot-a", "GRANTED")
            assert (row["seq"], row["uncertain"]) == (1, 0)

            # Real abrupt application loss, not cancellation or virtual time.
            (root / "crash").touch()
            assert await asyncio.to_thread(parent.wait, 5) == 73
            assert _exited(handles[parent.pid])
            await shared_fixture._until((root / "survived").exists)
            survived_pid, adopted_parent = map(int, (root / "survived").read_text().split())
            assert survived_pid == worker_pid and adopted_parent != original_parent
            assert not _exited(handles[worker_pid])
            counts = await shared_fixture._status(fixture)
            assert (counts["global_limit"], counts["active"], counts["queued"],
                    counts["uncertain"]) == (1, 1, 0, 0)
            assert await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTRATION_STATUS) == registration
            await parent_fixture._refuse_fresh_register(fixture, token_hex(16))
            await competitor.start()
            with pytest.raises(OverloadedError):
                await competitor.run_with(RunOptions(queue_timeout=0),
                                          shared_fixture._blocking_work, str(blocked_marker), 1)
            assert not blocked_marker.exists()
            challenge = token_hex(16)
            parent_fixture._publish(root / "probe", challenge)
            await shared_fixture._until((root / "ack").exists)
            assert (root / "ack").read_text().split() == [
                str(worker_pid), str(adopted_parent), challenge,
            ]
            assert not _exited(handles[worker_pid])

            # Cooperatively stop ONLY this fixture-owned orphan. Neither
            # elapsed time, parent exit, nor an orphan's marker is retirement
            # evidence. Require kernel exit readiness for EVERY member of
            # the closed generation's exact, independently observed session.
            # No further process can be launched by this fixture generation.
            (root / "release").touch()
            await shared_fixture._until(lambda: all(_exited(h) for h in handles.values()))
            assert all(identities.get(pid) == ticks and state == "Z"
                       for pid, (state, ticks) in _session_members(session).items())
            assert (await shared_fixture._status(fixture))["active"] == 1

            scope = {"slot_id": "slot-a", "generation": registration["generation"]}
            fenced = await shared_fixture._observe(fixture, "admin", Operation.FENCE, **scope)
            assert (fenced["generation"], fenced["status"]) == (1, "FENCED")
            # Read the complete bounded lane set using the independent
            # authenticated operator transport, not the guard's local history.
            status = await shared_fixture._observe(
                fixture, "admin", Operation.STATUS, slot_id="slot-a", after_lane=0, limit=8)
            assert status["generation"] == scope["generation"]
            assert (status["lanes"], status["next_after"]) == (8, None)
            assert (status["active"], status["queued"], status["uncertain"]) == (1, 0, 1)
            charged = [{"lane": r["lane"], "seq": r["seq"]}
                       for r in status["items"] if r["state"] == "GRANTED"]
            assert charged == [{"lane": 1, "seq": 1}]
            assert all(_exited(h) for h in handles.values())

            # Evidence reference identifies the exact observed generation and
            # scope. The protected local record is generated AFTER retirement.
            witness = {
                "domain_id": fixture.config.domain_id, **scope,
                "boot_nonce": registration["boot_nonce"], "charged": charged,
                "session": session, "worker": worker_pid,
                "pidfd_confirmed_exited": identities,
                "parent_exitcode": parent.returncode, "probe": challenge,
            }
            evidence_bytes = json.dumps(witness, sort_keys=True).encode("ascii")
            evidence_file = root / "retirement.json"
            evidence_file.write_bytes(evidence_bytes)
            evidence_file.chmod(0o600)
            evidence_ref = "fixture-session:" + hashlib.sha256(evidence_bytes).hexdigest()
            recovery = {**scope, "charged": charged, "evidence_ref": evidence_ref}
            receipt = await shared_fixture._observe(fixture, "admin", Operation.RECOVER, **recovery)
            assert (receipt["generation"], receipt["status"], receipt["settled_count"]) == (1, "CLOSED", 1)
            settled = await shared_fixture._row(fixture, "slot-a", "SETTLED")
            assert (settled["seq"], settled["origin"], settled["reason"], settled["uncertain"]) == (
                1, "ADMIN", "GENERATION_TERMINATED", 0)
            counts = await shared_fixture._status(fixture)
            assert (counts["active"], counts["queued"], counts["uncertain"]) == (0, 0, 0)
            assert await shared_fixture._observe(fixture, "admin", Operation.RECOVER, **recovery) == receipt
            assert await shared_fixture._row(fixture, "slot-a", "SETTLED") == settled
            # Exact old REGISTER retries cannot reopen a recovered generation.
            old_registration = await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTER, expected_generation=0,
                boot_nonce=registration["boot_nonce"])
            assert old_registration == {**registration, "status": "CLOSED"}

            # Actual fresh guard/pool, not a manually constructed registration.
            await replacement.start()
            new = await shared_fixture._observe(fixture, "slot-a", Operation.REGISTRATION_STATUS)
            assert (new["generation"], new["status"]) == (2, "ACTIVE")
            assert new["boot_nonce"] != registration["boot_nonce"]
            fresh_job = asyncio.create_task(replacement.run(
                shared_fixture._blocking_work, str(fresh_marker), 42))
            await shared_fixture._until(fresh_marker.exists)
            fresh_pid = int(fresh_marker.read_text())
            assert fresh_pid != os.getpid()
            assert fresh_pid in replacement._executor.initial_pids
            fresh_handle = os.pidfd_open(fresh_pid)
            try:
                # Distinct kernel lifetime even in the event of numeric
                # PID reuse: the prior worker's handle remains readable.
                assert not _exited(fresh_handle)
                assert _exited(handles[worker_pid])
            finally:
                os.close(fresh_handle)
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 1

            # The new generation has reused lane/sequence 1. Delayed old
            # operations, including replay of the successful admin recovery,
            # must not settle or fence the new actual execution.
            await _expect_error(fixture, "admin", Operation.FENCE, ErrorCode.STALE, **scope)
            await _expect_error(fixture, "admin", Operation.RECOVER, ErrorCode.STALE, **recovery)
            stale = {"generation": 1, "boot_nonce": registration["boot_nonce"], "lane": 1, "seq": 1}
            await _expect_error(fixture, "slot-a", Operation.COMPLETE, ErrorCode.STALE,
                                **stale, reason="RETIRED")
            await _expect_error(fixture, "slot-a", Operation.ACQUIRE, ErrorCode.STALE, **stale, wait_ms=0)
            assert await shared_fixture._observe(
                fixture, "slot-a", Operation.REGISTRATION_STATUS) == new
            new_row = await shared_fixture._row(fixture, "slot-a", "GRANTED")
            assert new_row["seq"] == 1 and not new_row["uncertain"]
            counts = await shared_fixture._status(fixture)
            assert (counts["active"], counts["queued"], counts["uncertain"]) == (1, 0, 0)
            assert not fresh_job.done()
            with pytest.raises(OverloadedError):
                await competitor.run_with(RunOptions(queue_timeout=0),
                                          shared_fixture._blocking_work, str(blocked_marker), 2)
            assert not blocked_marker.exists()
            assert not fresh_job.done()
            fresh_marker.with_suffix(".release").touch()
            assert await fresh_job == (fresh_pid, 42)
            assert (await shared_fixture._row(fixture, "slot-a", "SETTLED"))["origin"] == "CLIENT"
            await asyncio.gather(replacement.close(), competitor.close())
            counts = await shared_fixture._status(fixture)
            assert (counts["active"], counts["queued"], counts["uncertain"]) == (0, 0, 0)
    finally:
        (root / "release").touch()
        fresh_marker.with_suffix(".release").touch()
        blocked_marker.with_suffix(".release").touch()
        if fresh_job is not None:
            if not fresh_job.done():
                fresh_job.cancel()
            await asyncio.gather(fresh_job, return_exceptions=True)
        try:
            async with asyncio.timeout(10):
                await asyncio.gather(replacement.close(), competitor.close())
        finally:
            try:
                await asyncio.to_thread(parent.wait, 5)
            except subprocess.TimeoutExpired:
                # Popen's own still-unreaped child only; never signal an
                # orphan or arbitrary PID. This is failure cleanup, not proof.
                parent.kill()
                await asyncio.to_thread(parent.wait, 5)
            try:
                await shared_fixture._until(lambda: not any(
                    state != "Z" for state, _ in _session_members(parent.pid).values()))
            finally:
                for handle in handles.values():
                    os.close(handle)

    stop.set()
    await asyncio.to_thread(fixture._report, service_process, receiver, "stopped")
    with open_store(fixture.config, fixture.policy) as store:
        assert {(r.slot_id, r.generation, r.status) for r in store.snapshot.slots} == {
            ("slot-a", 2, "CLOSED"), ("slot-b", 1, "CLOSED"),
        }
        (audit,) = store.snapshot.recoveries
        assert (audit.slot_id, audit.generation, audit.operator_id, audit.evidence_ref,
                audit.settled_count, audit.outcome) == ("slot-a", 1, "admin", evidence_ref, 1, "CLOSED")
        assert audit.fingerprint == recovery_fingerprint(
            fixture.config.domain_id, "slot-a", 1, ((1, 1),), evidence_ref, "admin")
        assert hashlib.sha256(evidence_file.read_bytes()).hexdigest() == evidence_ref.split(":")[1]
        assert not any(r.state in ("GRANTED", "QUEUED") or r.uncertain for r in store.snapshot.lanes)
        (fresh,) = [r for r in store.snapshot.lanes if r.slot_id == "slot-a" and r.seq]
        assert (fresh.generation, fresh.lane, fresh.seq, fresh.state, fresh.completion_origin) == (
            2, 1, 1, "SETTLED", "CLIENT")
