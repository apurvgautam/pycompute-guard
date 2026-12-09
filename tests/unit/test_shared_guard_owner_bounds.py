"""C01/C05/C06 integration: real private guard lifecycle and durable SQLite owner.

The adapter calls the real owner synchronously in the test loop, not over
HTTP. Backend futures are controlled evidence of *fake* submissions and
retirements, not OS-process execution or resource certification. The
independent read-only connection is the oracle for durable live permits.
Synchronous SQLite transactions and the per-transition audit occupy the same
loop as the guard, so this structural witness does not certify RPC timing.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from concurrent.futures import Future
from contextlib import closing
from pathlib import Path
import pickle
import sqlite3
import threading
from typing import Callable

import pytest

from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError, RunOptions
from pycompute_guard import _shared_registration_driver, _shared_session
from pycompute_guard._coordinator_config import SharedConfig
from pycompute_guard._coordinator_dispatch import AuthenticatedRequest
from pycompute_guard._coordinator_files import Principal
from pycompute_guard._coordinator_owner import CoordinatorOwner
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, Request, Result, ROUTES
from pycompute_guard._coordinator_schema import bootstrap_ledger
from pycompute_guard._executor import Outcome
from pycompute_guard._scheduler import Record, _ClaimPhase
from test_coordinator_owner_policy import DOMAIN, Slot, config, project
from test_engine import Fake, identity


_SYNTHETIC_RPC_SECONDS = 60.0
_WATCHDOG_SECONDS = 90.0


@pytest.fixture(autouse=True)
def synthetic_owner_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    # Only this module's direct in-loop owner adapter: an RPC attempt also
    # waits behind unrelated SQLite commits, read-only audits and callbacks.
    # Keep eligibility/physical-join deadline enforcement intact, but with
    # headroom for those synthetic costs on hosted runners. The real transport
    # and separate deadline tests retain their production timing contract.
    monkeypatch.setattr(_shared_registration_driver, "_RPC_SECONDS", _SYNTHETIC_RPC_SECONDS)
    monkeypatch.setattr(_shared_session, "_RPC_SECONDS", _SYNTHETIC_RPC_SECONDS)


class ControlledBackend(Fake):
    """Only live fake futures are retained; submit runs on the guard control lane."""

    def __init__(self, slots: int, queue: int) -> None:
        super().__init__(slots, queue)
        self.lock = threading.Lock()
        self.live: dict[int, Future[Outcome]] = {}
        self.total = 0
        self.authorized: set[int] = set()

    def submit(self, fn, args, kwargs):
        future: Future[Outcome] = Future()
        assert fn is identity and not kwargs and len(args) == 1
        with self.lock:
            value = args[0]
            assert value not in self.live and value in self.authorized
            self.authorized.remove(value)
            self.live[value] = future
            self.total += 1
        return future

    def permit_for_submit(self, value: int) -> None:
        with self.lock:
            assert value not in self.authorized and len(self.authorized) < self.slots
            self.authorized.add(value)

    def pending(self) -> set[int]:
        with self.lock:
            assert all(not f.done() for f in self.live.values())
            return set(self.live)

    def retire_value(self, value: int) -> None:
        with self.lock:
            future = self.live.pop(value)
        future.set_result(Outcome("success", pickle.dumps(value)))

    def shutdown(self):
        assert not self.pending()
        return super().shutdown()


class CheckedGuard(ComputeGuard):
    audit: Callable[[], None] | None = None
    authorize: Callable[[Record], None] | None = None

    def _authorize_dispatch(self, record: Record, *, time: float, immediate: bool = False) -> bool:
        applied = super()._authorize_dispatch(record, time=time, immediate=immediate)
        if applied and self.authorize is not None:
            self.authorize(record)
        return applied

    def _advance(self) -> None:
        super()._advance()
        if self.audit is not None:
            self.audit()


class OwnerRpc:
    def __init__(self, witness: Witness, slot: Slot, project_id: str) -> None:
        self.witness, self.slot, self.project_id = witness, slot, project_id
        self.inflight: set[int | None] = set()
        self.lanes = None
        self.acquires = 0
        self.last_acquire: Request | None = None
        self.hold_next_grant = False
        self.held: asyncio.Event | None = None
        self.held_value: int | None = None

    def set_lanes(self, lanes: int) -> None:
        assert self.lanes is None and lanes == self.slot.lanes and not self.inflight
        self.lanes = lanes

    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        lane = request.fields.get("lane")
        assert lane is None or (self.lanes is not None and type(lane) is int and 1 <= lane <= self.lanes)
        assert lane not in self.inflight
        self.inflight.add(lane)
        try:
            if request.operation is Operation.ACQUIRE:
                assert isinstance(lane, int)
                shared = self.witness.guards[self.slot.id]._shared
                assert shared is not None
                record = shared.lanes[lane - 1].record
                assert record is not None and len(record.args) == 1
                self.witness.tokens[self.slot.id, lane] = (request.fields["seq"], record.args[0])
                self.acquires += 1
                self.last_acquire = request
            before = self.witness.rows()
            reply = self.witness.owner.execute(AuthenticatedRequest(
                Principal(self.slot.id, self.project_id, self.slot.id),
                request, ROUTES[request.operation].listener,
            ))
            self.witness.check_fifo(before)
            self.witness.check()
            if (self.hold_next_grant and request.operation is Operation.ACQUIRE
                    and reply.fields["state"] == "GRANTED"):
                self.hold_next_grant = False
                assert isinstance(lane, int)
                self.held_value = self.witness.tokens[self.slot.id, lane][1]
                self.held = asyncio.Event()
                await self.held.wait()
            emit(reply)
            return True
        finally:
            self.inflight.remove(lane)


class Witness:
    def __init__(self, owner, db, setup, slots, local_queue) -> None:
        self.owner, self.db, self.setup = owner, db, setup
        self.slots = {s.id: s for s in slots}
        self.local_queue = local_queue
        self.guards: dict[str, CheckedGuard] = {}
        self.backends: dict[str, ControlledBackend] = {}
        self.rpcs: dict[str, OwnerRpc] = {}
        # One latest payload identity per enrolled lane, never call history.
        self.tokens: dict[tuple[str, int], tuple[object, int]] = {}
        self.peaks: Counter[str] = Counter()
        self.checks = 0
        self.failure: Exception | None = None
        for p in setup.projects:
            for s in p.slots:
                guard = CheckedGuard(GuardConfig(queue_timeout=None))
                slot = self.slots[s.id]
                backend = ControlledBackend(slot.slots, local_queue)
                rpc = OwnerRpc(self, slot, p.id)
                guard._executor = backend
                guard._configure_shared(SharedConfig(
                    acquire_url="https://127.0.0.1:8743", observe_url="https://127.0.0.1:8744",
                    settlement_url="https://127.0.0.1:8745", domain_id=DOMAIN, slot_id=s.id,
                    project_id=p.id, ca_file="/synthetic/ca", credential_file="/synthetic/slot",
                ), rpc_factory=lambda _, rpc=rpc: rpc)
                self.guards[s.id], self.backends[s.id], self.rpcs[s.id] = guard, backend, rpc
                guard.audit = self.on_advance
                guard.authorize = lambda record, sid=s.id: self.on_authorize(sid, record)

    def on_authorize(self, sid, record) -> None:
        # Exactly the owner-application boundary, before the control thread
        # can take the command. No submitted fake future without this witness.
        guard = self.guards[sid]
        assert guard._shared is not None
        lane = guard._shared.claims[record]
        lane_number = guard._shared.lanes.index(lane) + 1
        seq, state, generation, nonce = self.db.execute(
            "SELECT l.seq,l.state,l.generation,s.boot_nonce FROM lane l"
            " JOIN slot s ON l.slot_id=s.slot_id WHERE l.slot_id=? AND l.lane=?",
            (sid, lane_number),
        ).fetchone()
        assert state == "GRANTED" and seq == lane.history.sequence
        assert guard._registration_driver is not None
        identity = guard._registration_driver.registration.identity
        assert identity is not None and (generation, nonce) == (identity.generation, identity.boot_nonce)
        assert self.tokens[sid, lane_number] == (seq, record.args[0])
        self.backends[sid].permit_for_submit(record.args[0])
        self.check()

    def check_fifo(self, before) -> None:
        # Compare prior committed rank order and the actual transition. Any
        # queued lane promoted within a project must precede all surviving
        # older queued lanes. New queue members append behind old survivors.
        after = self.rows()
        key = lambda row: tuple(row[1:4])  # slot/lane/sequence
        for p in self.setup.projects:
            old = [key(r) for r in sorted((r for r in before
                   if r[0] == p.id and r[4] == "QUEUED"), key=lambda r: r[5])]
            new = [key(r) for r in sorted((r for r in after
                   if r[0] == p.id and r[4] == "QUEUED"), key=lambda r: r[5])]
            granted = {key(r) for r in after if r[0] == p.id and r[4] == "GRANTED"}
            assert new == [k for k in old if k in new] + [k for k in new if k not in old]
            for i, k in enumerate(old):
                if k in granted:
                    assert not any(earlier in new for earlier in old[:i])

    def on_advance(self) -> None:
        # _advance can be called from loop callbacks with no awaiting caller.
        # Retain the first assertion failure so no such failure can be lost.
        try:
            self.check()
        except Exception as error:
            if self.failure is None:
                self.failure = error

    def bound(self, name: str, current: int, maximum: int) -> None:
        assert 0 <= current <= maximum, (name, current, maximum)
        self.peaks[name] = max(self.peaks[name], current)

    def rows(self):
        return self.db.execute(
            "SELECT l.project_id,l.slot_id,l.lane,l.seq,l.state,l.rank,l.uncertain,"
            " l.generation,s.boot_nonce,s.status FROM lane l JOIN slot s ON l.slot_id=s.slot_id"
        ).fetchall()

    def check(self) -> None:
        if self.failure is not None:
            raise self.failure
        self.checks += 1
        rows = self.rows()
        assert len(rows) == sum(s.lanes for s in self.slots.values())
        assert {(r[1], r[2]) for r in rows} == {
            (s.id, lane) for s in self.slots.values() for lane in range(1, s.lanes + 1)
        }
        projects = {p.id: p for p in self.setup.projects}
        grants, queues = Counter(), Counter()
        slot_grants, slot_queues = Counter(), Counter()
        live_grants: dict[str, set[int]] = {s: set() for s in self.slots}
        for pid, sid, lane, seq, state, rank, uncertain, generation, nonce, status in rows:
            assert not uncertain
            assert (rank is not None) == (state == "QUEUED")
            if state in ("QUEUED", "GRANTED"):
                guard = self.guards[sid]
                assert guard._shared is not None and guard._registration_driver is not None
                identity = guard._registration_driver.registration.identity
                assert identity is not None and (generation, nonce) == (identity.generation, identity.boot_nonce)
                assert status == "ACTIVE"
                local = guard._shared.lanes[lane - 1]
                assert local.record is not None and local.record in guard._active
                assert local.history.sequence == seq
                token_seq, value = self.tokens[sid, lane]
                assert token_seq == seq
                if state == "GRANTED":
                    grants[pid] += 1
                    slot_grants[sid] += 1
                    live_grants[sid].add(value)
                else:
                    queues[pid] += 1
                    slot_queues[sid] += 1
        self.bound("global_grants", sum(grants.values()), self.setup.global_limit)
        self.bound("global_queue", sum(queues.values()), self.setup.global_queue_limit)
        actual_pending = 0
        for pid, p in projects.items():
            self.bound(f"grants:{pid}", grants[pid], p.cap)
            self.bound(f"queue:{pid}", queues[pid], p.queue_limit)
            self.bound(f"pending:{pid}", sum(len(self.backends[s.id].pending()) for s in p.slots), p.cap)
        for sid, slot in self.slots.items():
            guard, backend = self.guards[sid], self.backends[sid]
            cap = min(slot.slots, slot.lanes)
            self.bound(f"grants:{sid}", slot_grants[sid], cap)
            self.bound(f"remote_queue:{sid}", slot_queues[sid], slot.queue)
            self.bound(f"active:{sid}", len(guard._active), cap)
            self.bound(f"waiting:{sid}", len(guard._waiting), self.local_queue)
            assert slot_grants[sid] + slot_queues[sid] <= len(guard._active)
            if guard._shared is not None:
                assert set(guard._shared.claims) == set(guard._active)
            pending = backend.pending()
            assert pending <= live_grants[sid], (sid, pending, live_grants[sid])
            self.bound(f"pending:{sid}", len(pending), cap)
            actual_pending += len(pending)
        self.bound("global_pending", actual_pending, self.setup.global_limit)

    def pending(self) -> list[tuple[str, int]]:
        return [(sid, value) for sid, backend in self.backends.items() for value in sorted(backend.pending())]

    def stable(self) -> bool:
        # No unobserved grant, pending control handoff or orphaned terminal
        # claim. Queued lanes may continue bounded READ polling.
        for guard in self.guards.values():
            assert guard._shared is not None
            for lane in guard._shared.lanes:
                record = lane.record
                if record is not None and (
                    record.phase not in (_ClaimPhase.PRECLAIM, _ClaimPhase.SUBMITTED)
                    or lane.history.observed is None
                    or lane.history.observed.state not in ("QUEUED", "GRANTED")
                    or (lane.history.observed.state == "GRANTED"
                        and record.phase is not _ClaimPhase.SUBMITTED)
                ):
                    return False
        return True

    def check_open(self) -> None:
        # Progress checks only, not the owner RPC oracle: an unexpected stop
        # must fail promptly without disrupting evidence-backed close/settlement.
        for sid, guard in self.guards.items():
            shared = guard._shared
            assert shared is not None
            assert guard.state == "ready" and shared.gate, (
                "unexpected admission stop in synthetic witness", sid, guard.state,
                {i: (lane.history.sequence,
                     lane.record.phase.name if lane.record is not None else None,
                     lane.attempt.request.operation.name if lane.attempt is not None else None,
                     lane.history.observed.state if lane.history.observed is not None else None,
                     {"poisoned": lane.poisoned, "failed": lane.history.failed,
                      "uncertain_reply": lane.uncertain_reply})
                 for i, lane in enumerate(shared.lanes, 1)},
            )

    async def until(self, predicate: Callable[[], bool]) -> None:
        async with asyncio.timeout(_WATCHDOG_SECONDS):
            while True:
                self.check()
                self.check_open()
                if predicate():
                    return
                await asyncio.sleep(.001)

    async def offered(self, sid: str, value: int, *, nowait: bool = False) -> str:
        guard = self.guards[sid]
        try:
            result = (await guard.run_with(RunOptions(queue_timeout=0), identity, value)
                      if nowait else await guard.run(identity, value))
        except (OverloadedError, QueueTimeoutError):
            return "rejected"
        else:
            assert result == value
            return "completed"
        finally:
            self.check()
            self.check_open()

    async def close(self) -> None:
        # Tests explicitly drain before successful close; in failure cleanup,
        # release the synthetic barriers and retire any live fake submissions.
        for rpc in self.rpcs.values():
            if rpc.held is not None:
                rpc.held.set()
        for sid, value in self.pending():
            self.backends[sid].retire_value(value)
        await asyncio.wait_for(asyncio.gather(*(g.close() for g in self.guards.values())), _WATCHDOG_SECONDS)


@pytest.mark.asyncio
@pytest.mark.parametrize("local_queue,global_queue,large", [
    (0, 0, False),
    (7, 0, False),
    (7, 6, False),
    (7, 6, True),
], ids=["zero-b-q", "zero-b", "positive-w", "s-exceeds-g"])
async def test_c01_c06_real_guard_owner_bounds(
    tmp_path: Path, local_queue: int, global_queue: int, large: bool,
) -> None:
    a1, a2 = Slot("a1", 3, 3, 0 if not global_queue else 2), Slot("a2", 3, 3, 0 if not global_queue else 2)
    b1 = Slot("b1", 8 if large else 5, 7 if large else 5, 0 if not global_queue else 3)
    b2 = Slot("b2", 5, 3, 0 if not global_queue else 3)
    slots = (a1, a2, b1, b2)
    setup = config(6, global_queue, project("a", 4, min(2, global_queue), a1, a2),
                   project("b", 6, min(4, global_queue), b1, b2))
    path = tmp_path / "guard-owner.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as writer:
        bootstrap_ledger(writer, setup)
        owner = CoordinatorOwner(writer, setup, check_headroom=lambda: None, clock_ns=lambda: 0)
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True,
                                     isolation_level=None)) as reader:
            w = Witness(owner, reader, setup, slots, local_queue)
            await asyncio.gather(*(g.start() for g in w.guards.values()))
            tasks: dict[int, asyncio.Task[str]] = {}
            outcomes: Counter[str] = Counter()
            offered = 0

            def offer(sid: str, *, nowait: bool = False) -> None:
                nonlocal offered
                tasks[offered] = asyncio.create_task(w.offered(sid, offered, nowait=nowait))
                offered += 1

            try:
                for cycle in range(10):
                    # 100 offers in four instance groups. Alternate the
                    # first project to witness both caps and idle reuse.
                    if cycle == 0:
                        w.rpcs["a1"].hold_next_grant = True
                        offer("a1")
                        await w.until(lambda: w.rpcs["a1"].held is not None)
                    for s in (slots if cycle % 2 == 0 else slots[2:] + slots[:2]):
                        for _ in range(24 if cycle == 0 and s == a1 else 25):
                            offer(s.id)
                    if cycle == 0:
                        rpc = w.rpcs["a1"]
                        # Let the flood settle local admission while the first
                        # durable grant's reply and synthetic join are withheld.
                        await asyncio.sleep(0)
                        w.check()
                        assert rpc.held_value is not None
                        assert rpc.held_value not in w.backends["a1"].pending()
                        assert w.peaks["global_grants"] > 0
                        assert rpc.held is not None
                        rpc.held.set()
                    await w.until(lambda: len(w.pending()) == 6 and w.stable())

                    # A full local waiting/claim set cannot yield unbounded
                    # ACQUIREs; slots with a free local pair may instead send
                    # a single zero-wait RPC that is durably rejected.
                    before_waiting = {s: len(g._waiting) for s, g in w.guards.items()}
                    before_acquire = {s: rpc.acquires for s, rpc in w.rpcs.items()}
                    for s in slots:
                        guard, rpc = w.guards[s.id], w.rpcs[s.id]
                        blocked = (len(guard._active) >= min(s.slots, s.lanes)
                                   or any(r.phase is _ClaimPhase.UNCLAIMED for r in guard._waiting))
                        offer(s.id, nowait=True)
                        assert await asyncio.wait_for(tasks[offered - 1], _WATCHDOG_SECONDS) == "rejected"
                        assert len(guard._waiting) == before_waiting[s.id]
                        assert rpc.acquires == before_acquire[s.id] + int(not blocked)
                        if not blocked:
                            assert rpc.last_acquire is not None
                            assert rpc.last_acquire.fields["wait_ms"] == 0
                            lane = rpc.last_acquire.fields["lane"]
                            assert reader.execute(
                                "SELECT state,reason FROM lane WHERE slot_id=? AND lane=?", (s.id, lane)
                            ).fetchone() == ("REJECTED", "CAPACITY")
                    await w.until(w.stable)

                    # Abandon a submitted caller without returning its
                    # actual fake executor capacity or durable grant.
                    if cycle == 0:
                        sid, value = w.pending()[0]
                        tasks[value].cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await tasks[value]
                        assert value in w.backends[sid].pending()
                        w.check()

                        if global_queue:
                            row = next(r for r in w.rows() if r[4] == "QUEUED")
                            sid, lane = row[1:3]
                            value = w.tokens[sid, lane][1]
                            tasks[value].cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await tasks[value]
                            await w.until(lambda: not any(r[1:3] == (sid, lane) and r[3] == row[3]
                                                          and r[4] == "QUEUED" for r in w.rows()))
                            assert value not in w.backends[sid].pending()

                    # Controlled fake future completions; each batch of
                    # retirements is followed by actual owner settlement and
                    # guard promotion, which also invoke the oracle.
                    async with asyncio.timeout(_WATCHDOG_SECONDS):
                        while any(g._active or g._waiting for g in w.guards.values()):
                            w.check()
                            w.check_open()
                            for sid, value in w.pending():
                                w.backends[sid].retire_value(value)
                                w.check()
                            await asyncio.sleep(.001)
                    results = await asyncio.gather(*tasks.values(), return_exceptions=True)
                    for result in results:
                        assert isinstance(result, (str, asyncio.CancelledError)), result
                        outcomes["cancelled" if isinstance(result, asyncio.CancelledError) else result] += 1
                    tasks.clear()
                    assert not w.pending()
                    assert not any(r[4] in ("QUEUED", "GRANTED") for r in w.rows())
                    w.check()
                # Verify explicit no-wait success on a truly idle pair.
                offer("a1", nowait=True)
                value = offered - 1
                await w.until(lambda: value in w.backends["a1"].pending())
                last = w.rpcs["a1"].last_acquire
                assert last is not None and last.fields["wait_ms"] == 0
                w.backends["a1"].retire_value(value)
                assert await asyncio.wait_for(tasks.pop(value), _WATCHDOG_SECONDS) == "completed"
                outcomes["completed"] += 1
                await w.until(lambda: not w.guards["a1"]._active)
                assert offered == 1041 == sum(outcomes.values())
                assert outcomes["rejected"] > 700
                assert outcomes["cancelled"] == (2 if global_queue else 1)
                assert outcomes["completed"] >= 59
                assert sum(b.total for b in w.backends.values()) == outcomes["completed"] + 1
                assert w.peaks["global_grants"] == w.peaks["global_pending"] == 6
                assert w.peaks["grants:a"] == 4
                assert w.peaks["grants:b"] == 6
                assert w.peaks["pending:b1"] == (6 if large else 5)
                assert w.peaks["pending:a1"] == 3
                assert w.peaks["waiting:a1"] == local_queue
                if global_queue:
                    assert w.peaks["global_queue"] == global_queue
                    assert w.peaks["queue:a"] == 2
                    assert w.peaks["queue:b"] == 4
                    assert w.peaks["remote_queue:b1"] == 3
                else:
                    assert w.peaks["global_queue"] == 0
                assert w.checks > offered
            finally:
                for task in tasks.values():
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks.values(), return_exceptions=True)
                await w.close()
            w.check()
            assert all(g.state == "closed" and not g._active and not g._waiting for g in w.guards.values())
            assert all(not rpc.inflight for rpc in w.rpcs.values())
            assert all(not b.authorized for b in w.backends.values())
            assert reader.execute("SELECT status FROM slot").fetchall() == [("CLOSED",)] * 4
            assert reader.execute("SELECT COUNT(*) FROM latest_admin_recovery").fetchone() == (0,)


@pytest.mark.asyncio
async def test_c05_real_guard_owner_three_project_fifo_120(tmp_path: Path) -> None:
    groups = {pid: tuple(Slot(f"{pid}{n}", 1, 1, 1) for n in (1, 2)) for pid in "abc"}
    slots = tuple(s for group in groups.values() for s in group)
    setup = config(1, 6, *(project(pid, 1, 2, *group) for pid, group in groups.items()))
    path = tmp_path / "guard-fairness.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as writer:
        bootstrap_ledger(writer, setup)
        owner = CoordinatorOwner(writer, setup, check_headroom=lambda: None, clock_ns=lambda: 0)
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True,
                                     isolation_level=None)) as reader:
            w = Witness(owner, reader, setup, slots, 1)
            await asyncio.gather(*(g.start() for g in w.guards.values()))
            tasks: dict[int, asyncio.Task[str]] = {}
            offers = 0

            def offer(sid: str) -> None:
                nonlocal offers
                tasks[offers] = asyncio.create_task(w.offered(sid, offers))
                offers += 1

            try:
                for sid in ("a2", "c2", "b2", "a1", "c1", "b1"):
                    offer(sid)
                await w.until(lambda: len(w.pending()) == 1 and w.stable()
                              and sum(r[4] == "QUEUED" for r in w.rows()) == 5)
                assert w.pending() == [("a2", 0)]
                counts: Counter[str] = Counter()
                latest: dict[str, int] = {}
                max_gap = 0
                for i in range(120):
                    sid, value = w.pending()[0]
                    # With G=1 and one active holder, every project has an
                    # eligible queued slot at the next retirement boundary.
                    expected = {p: reader.execute(
                        "SELECT slot_id,lane FROM lane WHERE project_id=? AND state='QUEUED'"
                        " ORDER BY rank LIMIT 1", (p,)
                    ).fetchone() for p in "abc"}
                    assert all(expected.values())
                    next_pid = "abc"[("abc".index(sid[0]) + 1) % 3]
                    next_sid, lane = expected[next_pid]
                    next_value = w.tokens[next_sid, lane][1]
                    w.backends[sid].retire_value(value)
                    w.check()
                    assert await asyncio.wait_for(tasks.pop(value), _WATCHDOG_SECONDS) == "completed"
                    await w.until(lambda: not w.guards[sid]._active and len(w.pending()) == 1 and w.stable())
                    assert w.pending() == [(next_sid, next_value)]
                    counts[next_pid] += 1
                    if next_pid in latest:
                        max_gap = max(max_gap, i - latest[next_pid])
                    latest[next_pid] = i
                    offer(sid)  # Replenish one demand while that peer is holding.
                    await w.until(lambda: w.stable() and sum(r[4] == "QUEUED" for r in w.rows()) == 5)
                    assert len(tasks) == 6
                assert counts == {"a": 40, "b": 40, "c": 40}
                assert max_gap == 3
                # Drain the five final waiters plus holder.
                async with asyncio.timeout(_WATCHDOG_SECONDS):
                    while any(g._active or g._waiting for g in w.guards.values()):
                        w.check()
                        w.check_open()
                        for sid, value in w.pending():
                            w.backends[sid].retire_value(value)
                            w.check()
                        await asyncio.sleep(.001)
                assert await asyncio.gather(*tasks.values()) == ["completed"] * 6
                tasks.clear()
                assert offers == 126 == sum(b.total for b in w.backends.values())
                assert w.peaks["global_grants"] == w.peaks["global_pending"] == 1
                assert w.peaks["global_queue"] == 5
                assert w.checks > offers
            finally:
                for task in tasks.values():
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks.values(), return_exceptions=True)
                await w.close()
            w.check()
            assert reader.execute("SELECT status FROM slot").fetchall() == [("CLOSED",)] * 6
            assert all(not b.pending() and not b.authorized for b in w.backends.values())
