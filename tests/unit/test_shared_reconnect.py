"""Runtime reconciliation over the actual guard owner and durable coordinator.

Controllable RPC boundaries allow commit, logical receipt and physical join
to be independently ordered. SQLite snapshots are independent of the guard
and coordinator history objects. These are not live network/process tests.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
import sqlite3

import pytest

from pycompute_guard import ComputeGuard, GuardConfig, RunOptions, UnavailableError
from pycompute_guard._coordinator_dispatch import AuthenticatedRequest
from pycompute_guard._coordinator_files import Principal
from pycompute_guard._coordinator_owner import CoordinatorOwner
from pycompute_guard._coordinator_protocol import (
    ErrorCode, Operation, Request, Result, ROUTES, WireError, build_request, build_result,
)
from pycompute_guard._coordinator_schema import bootstrap_ledger, configure_writer
from pycompute_guard._shared_reconciliation import _GateState
from pycompute_guard.errors import ShutdownError
from test_coordinator_owner_policy import DOMAIN, Slot, config, project
from test_engine import Fake, identity, until
from test_shared_guard_lifecycle import settings, spin


@dataclass
class Attempt:
    request: Request
    emit: Callable[[Result | ErrorCode], None]
    join: asyncio.Future[bool]
    taken: bool = False

    @property
    def lane(self) -> int | None:
        return self.request.fields.get("lane")


class Harness:
    def __init__(self, path: Path, slots: int, lanes: int, *, global_limit: int = 1) -> None:
        self.path = path
        self.config = config(global_limit, lanes,
                             project("project", global_limit, lanes, Slot("slot", slots, lanes, lanes)))
        self.writer = sqlite3.connect(path, isolation_level=None)
        bootstrap_ledger(self.writer, self.config)
        self.reader = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, isolation_level=None)
        self.owner = self.new_owner()
        self.backend = Fake(slots, 4)
        self.guard = ComputeGuard(GuardConfig(queue_timeout=None))
        self.guard._executor = self.backend
        self.guard._configure_shared(settings(), rpc_factory=lambda _: self)
        self.slots, self.lanes = slots, lanes
        self.attempts: list[Attempt] = []
        self.live: set[int | None] = set()
        self.peak = 0
        self.pinned = False

    def new_owner(self) -> CoordinatorOwner:
        return CoordinatorOwner(self.writer, self.config, check_headroom=lambda: None, clock_ns=lambda: 0)

    def restart(self) -> None:
        self.writer.close()
        self.writer = sqlite3.connect(self.path, isolation_level=None)
        configure_writer(self.writer)
        self.owner = self.new_owner()

    def set_lanes(self, lanes: int) -> None:
        assert lanes == self.lanes and not self.live and not self.pinned
        self.pinned = True

    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        lane = request.fields.get("lane")
        assert lane not in self.live
        assert lane is None or (self.pinned and type(lane) is int and 1 <= lane <= self.lanes)
        self.live.add(lane)
        self.peak = max(self.peak, sum(n is not None for n in self.live))
        assert self.peak <= min(self.slots, self.lanes)
        attempt = Attempt(request, emit, asyncio.get_running_loop().create_future())
        self.attempts.append(attempt)
        try:
            return await attempt.join
        finally:
            self.live.remove(lane)

    def result(self, attempt: Attempt) -> Result | ErrorCode:
        try:
            return self.owner.execute(AuthenticatedRequest(
                Principal("slot", "project", "slot"), attempt.request,
                ROUTES[attempt.request.operation].listener,
            ))
        except WireError as exc:
            return exc.code

    def respond(self, attempt: Attempt, *, join: bool | None = True) -> Result:
        reply = self.result(attempt)
        assert isinstance(reply, Result), (attempt.request.operation, reply)
        attempt.emit(reply)
        if join is not None:
            attempt.join.set_result(join)
        return reply

    def lose(self, attempt: Attempt, *, join: bool | None = True) -> None:
        attempt.emit(ErrorCode.UNAVAILABLE)
        if join is not None:
            attempt.join.set_result(join)

    async def take(self, op: Operation, lane: int | None = None) -> Attempt:
        def matches(a: Attempt) -> bool:
            return not a.taken and a.request.operation == op and (lane is None or a.lane == lane)

        await until(lambda: any(matches(a) for a in self.attempts))
        a = next(a for a in self.attempts if matches(a))
        a.taken = True
        return a

    @property
    def session(self):
        assert self.guard._shared is not None
        return self.guard._shared

    def state(self) -> str:
        return self.reader.execute("SELECT status FROM slot").fetchone()[0]

    def rows(self) -> list[tuple]:
        return self.reader.execute(
            "SELECT lane,seq,state,reason,uncertain FROM lane ORDER BY lane"
        ).fetchall()

    async def start(self) -> None:
        task = asyncio.create_task(self.guard.start())
        self.respond(await self.take(Operation.REGISTRATION_STATUS))
        self.respond(await self.take(Operation.REGISTER))
        await asyncio.wait_for(task, 5)
        assert self.session.gate and self.state() == "ACTIVE"

    async def settle_recovery(self) -> None:
        """Return one real response/join at a time; no hidden daemon tasks."""
        async with asyncio.timeout(5):
            while not self.session.gate:
                assert self.session._gate.state is _GateState.RECOVERING
                pending = [a for a in self.attempts if not a.taken]
                for a in pending:
                    a.taken = True
                    assert a.request.operation != Operation.ACQUIRE
                    self.respond(a)
                await asyncio.sleep(.001)
        assert not self.live and self.session._gate.state is _GateState.OPEN

    async def close(self) -> None:
        task = asyncio.create_task(self.guard.close())
        async with asyncio.timeout(5):
            while not task.done():
                for a in [a for a in self.attempts if not a.taken]:
                    a.taken = True
                    assert a.request.operation != Operation.ACQUIRE
                    self.respond(a)
                await asyncio.sleep(.001)
        await task
        assert self.state() == "CLOSED" and not self.live

    def cleanup(self) -> None:
        self.writer.close()
        self.reader.close()


@pytest.fixture
def harness(tmp_path):
    instances = []

    def create(slots: int, lanes: int, *, global_limit: int = 1) -> Harness:
        h = Harness(tmp_path / f"ledger-{len(instances)}.db", slots, lanes, global_limit=global_limit)
        instances.append(h)
        return h

    yield create
    for h in instances:
        h.cleanup()


@pytest.mark.asyncio
async def test_restart_reconciles_running_queued_and_all_idle_lanes(harness) -> None:
    h = harness(2, 5)
    await h.start()
    running = asyncio.create_task(h.guard.run(identity, 1))
    a = await h.take(Operation.ACQUIRE, 1)
    h.respond(a)
    await until(lambda: len(h.backend.submissions) == 1)
    queued = asyncio.create_task(h.guard.run(identity, 2))
    a2 = await h.take(Operation.ACQUIRE, 2)
    assert h.respond(a2).fields["state"] == "QUEUED"
    waiting = asyncio.create_task(h.guard.run(identity, 3))
    await until(lambda: len(h.guard._waiting) == 2)
    poll = await h.take(Operation.READ, 2)
    old_queued = h.result(poll)
    assert isinstance(old_queued, Result)
    h.lose(poll, join=None)
    for t in (queued, waiting):
        with pytest.raises(UnavailableError):
            await t
    with pytest.raises(UnavailableError):
        await h.guard.run(identity, 4)
    assert not h.session.gate
    epoch = h.session._gate.epoch
    assert len(h.session.claims) == 2 and not running.done()

    # Restart durably cancels queued work and leaves the running grant
    # charged/uncertain. A previously applied old queue receipt is stale.
    h.restart()
    assert h.rows()[:2] == [(1, 1, "GRANTED", None, 1), (2, 1, "CANCELLED", "RESTART", 0)]
    status = await h.take(Operation.REGISTRATION_STATUS)
    h.respond(status, join=None)
    read_running = await h.take(Operation.READ, 1)
    assert h.respond(read_running).fields["uncertain"] is True
    await until(lambda: h.session._gate.epoch is not epoch)
    assert not h.session.gate
    status.join.set_result(True)  # cannot attest registration in the new epoch
    poll.emit(old_queued)
    poll.join.set_result(True)
    await h.settle_recovery()

    assert h.session.gate and h.peak == 2
    assert h.rows()[0] == (1, 1, "GRANTED", None, 1)
    assert not running.done() and len(h.session.claims) == 1
    reads = [a for a in h.attempts if a.request.operation == Operation.READ]
    assert {a.lane for a in reads} == {1, 2, 3, 4, 5}
    assert all(a.request.fields["seq"] == 1 for a in reads)
    assert len([a for a in h.attempts if a.request.operation == Operation.ACQUIRE]) == 2
    assert len([a for a in h.attempts if a.request.operation == Operation.REGISTRATION_STATUS]) >= 3
    assert len(h.backend.submissions) == 1
    h.backend.finish(0)
    assert await running == 1
    complete = await h.take(Operation.COMPLETE, 1)
    h.respond(complete)
    await until(lambda: not h.guard._active)

    # New work, not replay, may use the free pair after reconciliation.
    fresh = asyncio.create_task(h.guard.run(identity, 5))
    new = await h.take(Operation.ACQUIRE, 1)
    assert new.request.fields["seq"] == 2
    h.respond(new)
    await until(lambda: len(h.backend.submissions) == 2)
    h.backend.finish(1)
    assert await fresh == 5
    await h.close()


@pytest.mark.asyncio
async def test_lost_grant_cancel_complete_and_idle_read_join(harness) -> None:
    h = harness(1, 4)
    await h.start()
    job = asyncio.create_task(h.guard.run_with(RunOptions(queue_timeout=0), identity, 1))
    acquire = await h.take(Operation.ACQUIRE, 1)
    grant = h.result(acquire)
    assert isinstance(grant, Result) and grant.fields["state"] == "GRANTED"
    h.lose(acquire, join=None)
    with pytest.raises(UnavailableError):
        await job
    status = await h.take(Operation.REGISTRATION_STATUS)
    h.respond(status)
    assert not h.session.gate and h.rows()[0][2] == "GRANTED"
    # L>S must not create any idle lane RPC until this reservation joins.
    assert h.live == {1, None} or h.live == {1}
    assert not any(a.request.operation == Operation.READ for a in h.attempts)
    acquire.emit(grant)  # superseded logical event, never eligible to dispatch
    acquire.join.set_result(True)

    # While lane 1 backs off, idle READ may run; feed such reads as they
    # arrive until proof-backed settlement can obtain the sole reservation.
    async def take_settlement(operation: Operation) -> Attempt:
        async with asyncio.timeout(5):
            while True:
                for a in [a for a in h.attempts if not a.taken]:
                    a.taken = True
                    if a.request.operation == operation:
                        return a
                    assert a.request.operation in (Operation.READ, Operation.REGISTRATION_STATUS)
                    h.respond(a)
                await asyncio.sleep(.001)

    cancel = await take_settlement(Operation.CANCEL)
    late_grant = h.result(cancel)
    assert isinstance(late_grant, Result) and late_grant.fields["state"] == "GRANTED"
    h.lose(cancel)
    retry_cancel = await take_settlement(Operation.CANCEL)
    assert retry_cancel.request == cancel.request
    cancel.emit(late_grant)
    assert h.respond(retry_cancel).fields["state"] == "GRANTED"
    complete = await take_settlement(Operation.COMPLETE)
    assert complete.request.fields["reason"] == "NOT_SUBMITTED"
    terminal = h.result(complete)
    assert isinstance(terminal, Result) and terminal.fields["state"] == "SETTLED"
    h.lose(complete)
    retry = await take_settlement(Operation.COMPLETE)
    assert retry.request == complete.request
    assert h.rows()[0][2:4] == ("SETTLED", "NOT_SUBMITTED")
    assert len(h.session.claims) == 1
    complete.emit(terminal)
    h.respond(retry, join=None)
    await spin()
    assert not h.session.gate and len(h.session.claims) == 1
    retry.join.set_result(True)
    # Last current scan has to positively join; logical success is not
    # sufficient, including terminal high-water on formerly occupied lanes.
    async with asyncio.timeout(5):
        while True:
            pending = [a for a in h.attempts if not a.taken]
            target = next((a for a in pending if a.request.operation == Operation.READ and a.lane == 1), None)
            for a in pending:
                a.taken = True
                h.respond(a, join=None if a is target else True)
            if target is not None:
                break
            await asyncio.sleep(.001)
    await spin()
    assert not h.session.gate and not h.guard._active
    target.join.set_result(True)
    await h.settle_recovery()
    assert h.peak == 1 and not h.backend.submissions
    assert sum(a.request.operation == Operation.ACQUIRE for a in h.attempts) == 1
    await h.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["fence", "close", "bad_history", "bad_identity", "unjoined"])
async def test_recovery_permanent_stop_and_close_waits_for_scan(harness, mode) -> None:
    h = harness(1, 3)
    await h.start()
    work = asyncio.create_task(h.guard.run(identity, 1))
    acquire = await h.take(Operation.ACQUIRE)
    # Never committed. Seal its exact unseen identity.
    h.lose(acquire)
    with pytest.raises(UnavailableError):
        await work
    status = await h.take(Operation.REGISTRATION_STATUS)
    # Idle scan can proceed while registration attempt is occupied.
    read = await h.take(Operation.READ)
    assert read.lane != 1

    if mode == "close":
        task = asyncio.create_task(h.guard.close())
        await until(lambda: h.guard.state == "closing")
        h.respond(status, join=None)
        h.respond(read, join=None)
        await spin()
        assert not task.done() and not h.session.gate
        status.join.set_result(True)
        read.join.set_result(True)
        cancel = await h.take(Operation.CANCEL, 1)
        h.respond(cancel)
        closed = await h.take(Operation.CLOSE)
        h.respond(closed)
        await asyncio.wait_for(task, 5)
        assert h.state() == "CLOSED" and not h.session.gate
        return

    if mode == "fence":
        request = build_request(Operation.FENCE, {"domain_id": DOMAIN, "slot_id": "slot", "generation": 1})
        reply = h.owner.execute(AuthenticatedRequest(
            Principal("admin", None, None), request, ROUTES[Operation.FENCE].listener,
        ))
        assert reply.fields["status"] == "FENCED"
        h.respond(status)
        h.respond(read)
    elif mode == "bad_identity":
        reply = h.result(status)
        assert isinstance(reply, Result)
        status.emit(build_result(Operation.REGISTRATION_STATUS, dict(reply.fields) | {"generation": 2}))
        status.join.set_result(True)
        h.respond(read)
    elif mode == "bad_history":
        reply = h.result(read)
        assert isinstance(reply, Result)
        # Syntactically well-formed receipt, but contradicts retained INITIAL.
        fields = dict(reply.fields)
        fields.pop("prior")
        fields.update(state="GRANTED", wait_ms=0)
        read.emit(build_result(Operation.READ, fields))
        read.join.set_result(True)
        h.respond(status)
    else:
        h.respond(read, join=False)
        h.respond(status)

    await until(lambda: h.session._gate.state is _GateState.STOPPED)
    with pytest.raises(UnavailableError):
        await h.guard.run(identity, 2)
    if mode == "fence":
        await h.close()
    else:
        task = asyncio.create_task(h.guard.close())
        async with asyncio.timeout(5):
            while not task.done():
                for a in [a for a in h.attempts if not a.taken]:
                    a.taken = True
                    assert a.request.operation == Operation.CANCEL
                    h.respond(a)
                await asyncio.sleep(.001)
        with pytest.raises(ShutdownError):
            await task
        assert h.state() == "ACTIVE"  # no fabricated CLOSE
    assert not h.session.gate and not h.backend.submissions


@pytest.mark.asyncio
async def test_retirement_during_scan_invalidates_lane_and_prioritizes_settlement(harness) -> None:
    h = harness(2, 4, global_limit=2)
    await h.start()
    running = asyncio.create_task(h.guard.run(identity, 1))
    h.respond(await h.take(Operation.ACQUIRE, 1))
    await until(lambda: len(h.backend.submissions) == 1)
    disarmed = asyncio.create_task(h.guard.run(identity, 2))
    h.lose(await h.take(Operation.ACQUIRE, 2))
    with pytest.raises(UnavailableError):
        await disarmed
    status = await h.take(Operation.REGISTRATION_STATUS)
    h.respond(status, join=None)
    read_running = await h.take(Operation.READ, 1)
    assert h.respond(read_running, join=None).fields["state"] == "GRANTED"
    read_idle = await h.take(Operation.READ, 3)
    # Both lane reservations are occupied. A proof recorded now may not
    # overtake cleanup on its lane, and the scan's old marker is invalid.
    old_marker = h.session._gate.lane_marker(1)
    h.backend.finish(0)
    assert await running == 1
    assert h.session._gate.lane_marker(1) is not old_marker
    assert h.rows()[0][2] == "GRANTED"
    await spin()
    assert not any(a.request.operation == Operation.COMPLETE for a in h.attempts)

    read_running.join.set_result(True)
    complete = await h.take(Operation.COMPLETE, 1)
    assert complete.request.fields["reason"] == "RETIRED"
    h.respond(complete, join=None)
    h.respond(read_idle)
    await spin()
    assert len(h.session.claims) == 2 and not h.session.gate
    assert not any(a.request.operation == Operation.READ and a.lane == 1
                   and a is not read_running for a in h.attempts)
    complete.join.set_result(True)

    # Retired proof must settle and receive a current idle READ; all lane
    # evidence alone, even positively joined, cannot replace STATUS join.
    async with asyncio.timeout(5):
        while h.session._gate.pending_lanes:
            for a in [a for a in h.attempts if not a.taken]:
                a.taken = True
                h.respond(a)
            await asyncio.sleep(.001)
    assert not h.session.claims and not h.session.gate
    assert h.session._gate.registration_pending
    status.join.set_result(True)
    await h.settle_recovery()
    assert h.session.gate and len(h.backend.submissions) == 1
    await h.close()


@pytest.mark.asyncio
async def test_runtime_status_uncertainty_invalidates_late_scan_receipt(harness) -> None:
    h = harness(1, 3)
    await h.start()
    work = asyncio.create_task(h.guard.run(identity, 1))
    h.lose(await h.take(Operation.ACQUIRE, 1))
    with pytest.raises(UnavailableError):
        await work
    status = await h.take(Operation.REGISTRATION_STATUS)
    idle = await h.take(Operation.READ, 2)
    h.respond(idle, join=None)
    await spin()
    assert 2 in h.session._gate.pending_lanes
    epoch = h.session._gate.epoch
    h.lose(status)
    await until(lambda: h.session._gate.epoch is not epoch)
    idle.join.set_result(True)
    # Joining the now-obsolete scan cannot attest its lane in the new epoch.
    await until(lambda: h.session.lanes[1].attempt is not None
                and h.session.lanes[1].task is not None
                and any(a.request.operation == Operation.READ and a.lane == 2 and a is not idle
                        for a in h.attempts))
    assert 2 in h.session._gate.pending_lanes
    assert not h.session.gate
    await h.settle_recovery()
    assert sum(a.request.operation == Operation.REGISTRATION_STATUS for a in h.attempts) == 3
    assert sum(a.request.operation == Operation.READ and a.lane == 2 for a in h.attempts) == 2
    assert not h.backend.submissions
    await h.close()
