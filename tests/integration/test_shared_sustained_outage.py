"""Local C12 sustained coordinator-outage witness (not a reference benchmark).

Opt in on Linux, with the shared/coordinator dependencies and OpenSSL installed:
    PCG_RUN_SUSTAINED_OUTAGE=1 python -m pytest -s -q tests/integration/test_shared_sustained_outage.py

Uses real wall-clock monotonic intervals, a fixture-owned TLS/SQLite coordinator
and actual spawn workers. The coordinator stays dead for at least 60 seconds;
no timer acceleration, manufactured RPC outcome or external containment action.
This single local trial does not certify the C12 30-minute/reference load lanes,
repeated recovery trials, supported deployments, or the P2-G numerical gates.
"""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import shutil
import sys
import time
from pathlib import Path

import pytest
import test_shared_guard_service as shared_fixture
import test_shared_recovery_service as recovery_fixture

from pycompute_guard import UnavailableError
from pycompute_guard._coordinator_client import AttemptKind
from pycompute_guard._coordinator_protocol import Operation, build_request
from pycompute_guard._shared_rpc import _SharedRpc

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux protected files and sockets"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
    pytest.mark.skipif(os.getenv("PCG_RUN_SUSTAINED_OUTAGE") != "1",
                       reason="opt in to actual 60-second outage with PCG_RUN_SUSTAINED_OUTAGE=1"),
]

# Reuse the exact fixture without importing any other test into collection.
recovery_service = recovery_fixture.recovery_service


def _sustained_work(marker: str, value: int) -> tuple[int, int]:
    # As in the shorter fixture, record every invocation rather than allowing
    # a duplicate execution to overwrite the first PID. Allow the worker to
    # remain genuinely in-flight across the first half of the outage.
    path = Path(marker)
    pid = os.getpid()
    with path.with_suffix(".calls").open("a", encoding="ascii") as calls:
        calls.write(f"{pid}\n")
    temporary = path.with_suffix(".tmp")
    temporary.write_text(str(pid), encoding="ascii")
    temporary.replace(path)
    deadline = time.monotonic() + 90
    while not path.with_suffix(".release").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("sustained worker fixture release timed out")
        time.sleep(.02)
    return pid, value


async def _confirm_offline(fixture):
    request = build_request(Operation.STATUS, {
        "domain_id": fixture.config.domain_id, "slot_id": None, "after_lane": 0, "limit": 8,
    })
    attempt = fixture.clients["admin"].attempt(request, lanes=None)
    outcome = await attempt.run()
    assert attempt.cleanup_joined
    assert outcome.kind in (AttemptKind.UNAVAILABLE, AttemptKind.TIMEOUT)
    assert outcome.reply is None


@pytest.mark.asyncio
async def test_real_sixty_second_outage_retains_and_reconciles_claims(recovery_service, monkeypatch):
    service = recovery_service
    fixture = service.fixture
    before = {p.pid for p in multiprocessing.active_children()}
    a, b = (shared_fixture._guard(fixture, name) for name in ("slot-a", "slot-b"))
    running, queued, fresh = (fixture.directory / name for name in ("running", "queued", "fresh"))
    rejected = []
    tasks = []
    acquires = []
    original = _SharedRpc.run

    async def observe(rpc, request, emit):
        # Observation only: retain original transport, validation, retries and
        # physical cleanup. Detect any additional ACQUIRE/replay of old work.
        if request.operation == Operation.ACQUIRE:
            acquires.append((request.fields["boot_nonce"], request.fields["lane"], request.fields["seq"]))
        return await original(rpc, request, emit)

    async def expect_no_work(guard, name):
        marker = fixture.directory / name
        rejected.append(marker)
        with pytest.raises(UnavailableError):
            await asyncio.wait_for(guard.run(_sustained_work, str(marker), -1), timeout=3)
        recovery_fixture._assert_calls((), (marker,))

    try:
        async with asyncio.timeout(110):
            await asyncio.gather(a.start(), b.start())
            a_reg, b_reg = await asyncio.gather(*(
                shared_fixture._observe(fixture, name, Operation.REGISTRATION_STATUS)
                for name in ("slot-a", "slot-b")
            ))
            monkeypatch.setattr(_SharedRpc, "run", observe)
            original_acquires = [(a_reg["boot_nonce"], 1, 1), (b_reg["boot_nonce"], 1, 1)]
            first = asyncio.create_task(a.run(_sustained_work, str(running), 10))
            tasks.append(first)
            await shared_fixture._until(running.exists)
            pid_a = int(running.read_text(encoding="ascii"))
            assert pid_a in a._executor.initial_pids and pid_a != os.getpid()
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 1
            pending = asyncio.create_task(b.run(_sustained_work, str(queued), 20))
            tasks.append(pending)
            assert (await shared_fixture._row(fixture, "slot-b", "QUEUED"))["seq"] == 1
            await shared_fixture._until(lambda: b._shared.lanes[0].history.observed is not None
                                        and b._shared.lanes[0].history.observed.state == "QUEUED")
            counts = await shared_fixture._status(fixture)
            assert (counts["global_limit"], counts["active"], counts["queued"], counts["uncertain"]) == (1, 1, 1, 0)
            assert acquires == original_acquires

            service.crash()
            outage_start = time.monotonic()  # confirmed exited; conservative outage lower bound
            expected = {
                ("slot-a", 1, 1): (1, "GRANTED", None, None, 0),
                ("slot-b", 1, 1): (1, "QUEUED", None, None, 0),
            }
            await _confirm_offline(fixture)
            with pytest.raises(UnavailableError):
                await asyncio.wait_for(pending, timeout=5)
            detected = time.monotonic()
            assert not b._shared.gate

            # Sample before and after genuine retirement during the outage.
            # New application requests must not execute or issue fresh remote
            # ACQUIRE identities even though the coordinator cannot answer.
            for offset in (0, 10, 20, 30, 40, 50, 60):
                await asyncio.sleep(max(0, outage_start + offset - time.monotonic()))
                assert not service.process.is_alive()
                assert recovery_fixture._snapshot(fixture) == expected
                shared_fixture._local(a, active=1, waiting=0)
                shared_fixture._local(b, active=1, waiting=0)
                await expect_no_work(b, f"outage-b-{offset}")
                assert not b._shared.gate
                if offset < 30:
                    assert not first.done()
                elif offset == 30:
                    assert not first.done()
                    running.with_suffix(".release").touch()
                    assert await asyncio.wait_for(first, timeout=5) == (pid_a, 10)
                    retired = time.monotonic()
                    await shared_fixture._until(lambda: not a._shared.gate)
                if offset >= 30:
                    await expect_no_work(a, f"outage-a-{offset}")
                    assert not a._shared.gate
                # Genuine retirement is not proof of coordinator settlement.
                assert recovery_fixture._snapshot(fixture) == expected
                assert acquires == original_acquires
                recovery_fixture._assert_calls((running,), (queued, *rejected))

            restarting = time.monotonic()
            outage = restarting - outage_start
            assert outage >= 60
            service.start()  # same durable domain and identities, no reset
            ready = time.monotonic()
            counts = await shared_fixture._status(fixture)  # authenticated independent TLS observation
            connectivity = time.monotonic()
            assert counts["global_limit"] == 1
            # Wait for evidence-backed durable reconciliation AND local owner
            # recovery. The deadline also starts at ready (earlier than the
            # independent reply), so slow observer calls cannot hide a miss.
            async with asyncio.timeout_at(asyncio.get_running_loop().time() + max(0, ready + 10 - time.monotonic())):
                a_row, b_row = await asyncio.gather(
                    shared_fixture._row(fixture, "slot-a", "SETTLED"),
                    shared_fixture._row(fixture, "slot-b", "CANCELLED"),
                )
                assert (a_row["seq"], a_row["reason"], a_row["origin"], a_row["uncertain"]) == (
                    1, "RETIRED", "CLIENT", False,
                )
                assert (b_row["seq"], b_row["reason"], b_row["uncertain"]) == (1, "RESTART", False)
                assert await shared_fixture._observe(fixture, "slot-a", Operation.REGISTRATION_STATUS) == a_reg
                assert await shared_fixture._observe(fixture, "slot-b", Operation.REGISTRATION_STATUS) == b_reg
                await shared_fixture._until(lambda: a._shared.gate and b._shared.gate and not a._active and not b._active,
                                            timeout=10)
                counts = await shared_fixture._status(fixture)
                assert (counts["active"], counts["queued"], counts["uncertain"]) == (0, 0, 0)
            reconciled = time.monotonic()
            assert reconciled - ready <= 10
            assert reconciled - connectivity <= 10
            assert acquires == original_acquires
            recovery_fixture._assert_calls((running,), (queued, *rejected))

            # Sufficient authority, both local capacity and durable global
            # capacity are now confirmed; present backed eligible demand.
            # Time from submission through independent grant AND actual work
            # marker observation is an upper bound on the first grant latency.
            eligible = time.monotonic()
            async with asyncio.timeout(5):
                next_job = asyncio.create_task(b.run(_sustained_work, str(fresh), 30))
                tasks.append(next_job)
                await shared_fixture._until(fresh.exists)
                assert (await shared_fixture._row(fixture, "slot-b", "GRANTED"))["seq"] == 2
            granted = time.monotonic()
            assert granted - eligible <= 5
            pid_b = int(fresh.read_text(encoding="ascii"))
            assert pid_b in b._executor.initial_pids and pid_b not in (pid_a, os.getpid())
            assert acquires == [*original_acquires, (b_reg["boot_nonce"], 1, 2)]
            fresh.with_suffix(".release").touch()
            assert await next_job == (pid_b, 30)
            assert (await shared_fixture._row(fixture, "slot-b", "SETTLED"))["origin"] == "CLIENT"
            await recovery_fixture._closed(fixture, a, b)
            print(f"Local C12: outage_lower_bound={outage:.3f}s, detection={detected-outage_start:.3f}s, "
                  f"retirement={retired-outage_start:.3f}s after confirmed fault, "
                  f"restart_to_tls_status={connectivity-restarting:.3f}s, "
                  f"reconciliation_from_ready={reconciled-ready:.3f}s, "
                  f"reconciliation_from_confirmed_connectivity={reconciled-connectivity:.3f}s, "
                  f"eligible_to_confirmed_grant_and_work={granted-eligible:.3f}s; "
                  f"{len(rejected)} rejected outage submissions, 2 actual executions")
    finally:
        for marker in (running, queued, fresh, *rejected):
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
    recovery_fixture._assert_calls((running, fresh), (queued, *rejected))
    assert recovery_fixture._snapshot(fixture) == {
        ("slot-a", 1, 1): (1, "SETTLED", "RETIRED", "CLIENT", 0),
        ("slot-b", 1, 1): (2, "SETTLED", "RETIRED", "CLIENT", 0),
    }
