"""P2-03c durable owner policy witnesses, using synthetic claims and clocks.

No pure policy-helper calls or owner snapshot/counter APIs in the oracle.
A separate SQLite connection checks committed rows after every event. Local
offers/claims here are a reference workload, not evidence of guard admission,
executor submissions, service reserve, crash recovery or production storage.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
import random
import sqlite3

import pytest

from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, PressureConfig, ProjectConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_dispatch import AuthenticatedRequest
from pycompute_guard._coordinator_files import Principal
from pycompute_guard._coordinator_owner import CoordinatorOwner
from pycompute_guard._coordinator_protocol import (
    ROUTES, ErrorCode, Operation, Result, WireError, build_request,
)
from pycompute_guard._coordinator_schema import bootstrap_ledger
from pycompute_guard._coordinator_trace import CoordinatorTrace, WeightedTransactionTrace
from pycompute_guard._memory_pressure import CgroupMemoryReading, PressureCapture


DOMAIN = "a" * 32
NONCE = "b" * 32
MS = 1_000_000
LIVE = frozenset({"QUEUED", "GRANTED"})
Key = tuple[str, int]


@dataclass(frozen=True)
class Slot:
    id: str
    slots: int  # modeled local S, not server enrollment L
    lanes: int
    queue: int  # server B_i


def project(id: str, cap: int, queue: int, *slots: Slot) -> ProjectConfig:
    return ProjectConfig(id=id, cap=cap, queue_limit=queue, slots=tuple(
        SlotConfig(id=s.id, lanes=s.lanes, queue_limit=s.queue,
                   credential_file=f"/synthetic/{s.id}") for s in slots))


def config(global_limit: int, queue: int, *projects: ProjectConfig) -> CoordinatorConfig:
    return CoordinatorConfig(
        schema_version=1, domain_id=DOMAIN, state_dir="/synthetic/state",
        global_limit=global_limit, global_queue_limit=queue, projects=projects,
        admin=AdminConfig(id="admin", credential_file="/synthetic/admin"),
        transport=TransportConfig(tls_cert_file="/synthetic/cert",
                                  tls_key_file="/synthetic/key",
                                  acquire_authorities=("localhost:11001",),
                                  observe_authorities=("localhost:11002",),
                                  settlement_authorities=("localhost:11003",)),
    )


@dataclass(frozen=True)
class Record:
    seq: int = 0
    state: str = "INITIAL"
    wait: int | None = None
    reason: str | None = None
    origin: str | None = None
    deadline: int | None = None


class Witness:
    """Independent chronological request history and queue oracle."""

    def __init__(self, db: sqlite3.Connection, owner: CoordinatorOwner,
                 setup: CoordinatorConfig, local: tuple[Slot, ...],
                 now: list[int], cycle: str | None, trace: CoordinatorTrace | None) -> None:
        self.db, self.owner, self.setup, self.now = db, owner, setup, now
        self.projects = {p.id: p for p in setup.projects}
        self.slot_project = {s.id: p.id for p in setup.projects for s in p.slots}
        self.local = {s.id: s for s in local}
        self.ring = tuple(sorted(self.projects)) if cycle is None else tuple(cycle)
        self.position = 0
        self.trace = trace
        self.rows = {(s.id, n): Record() for s in local for n in range(1, s.lanes + 1)}
        self.pending: list[Key] = []  # exactly owner admission order, no SQL rank use
        self.claims: set[Key] = set()
        self.peaks: Counter[str] = Counter()
        self.outcomes: Counter[tuple[str, str | None]] = Counter()
        self.grants: list[Key] = []
        self.registered: set[str] = set()
        for slot in local:
            req = build_request(Operation.REGISTER, {
                "domain_id": DOMAIN, "expected_generation": 0, "boot_nonce": NONCE,
            })
            self.owner.execute(AuthenticatedRequest(
                Principal(slot.id, self.slot_project[slot.id], slot.id),
                req, ROUTES[Operation.REGISTER].listener,
            ))
            self.registered.add(slot.id)
            self.check()

    def check(self) -> None:
        """Verify complete per-lane rows, independent SQL counts and FIFO."""
        query = self.db.execute(
            "SELECT slot_id,lane,generation,seq,state,wait_ms,reason,"
            "completion_origin,uncertain,deadline_ns,rank FROM lane"
        ).fetchall()
        assert len(query) == len(self.rows)
        assert {(r[0], r[1]) for r in query} == self.rows.keys()
        for slot, lane, gen, seq, state, wait, reason, origin, uncertain, deadline, rank in query:
            key = (slot, lane)
            expected = self.rows[key]
            assert gen == int(slot in self.registered)
            assert (seq, state, wait, reason, origin, deadline) == (
                expected.seq, expected.state, expected.wait, expected.reason,
                expected.origin, expected.deadline,
            ), (key, expected, state)
            assert uncertain == 0
            assert (rank is not None) == (state == "QUEUED")
        if self.setup.weighted_policy:
            assert self.db.execute("SELECT weighted_position FROM domain").fetchone() == (self.position,)
        else:
            assert self.db.execute("SELECT project_cursor FROM domain").fetchone() == (self.ring[self.position],)

        for name, cap, clause, bindings in [
            ("global", self.setup.global_limit, "", ()),
            ("global_queue", self.setup.global_queue_limit, "", ()),
            *((f"project:{p.id}", p.cap, " AND project_id=?", (p.id,))
              for p in self.setup.projects),
            *((f"project_queue:{p.id}", p.queue_limit, " AND project_id=?", (p.id,))
              for p in self.setup.projects),
            *((f"local:{s.id}", min(s.slots, s.lanes), " AND slot_id=?", (s.id,))
              for s in self.local.values()),
            *((f"slot_queue:{s.id}", s.queue, " AND slot_id=?", (s.id,))
              for s in self.local.values()),
        ]:
            state = "QUEUED" if "queue" in name else "GRANTED"
            actual = self.db.execute(
                "SELECT COUNT(*) FROM lane WHERE state=?" + clause, (state, *bindings)
            ).fetchone()[0]
            assert 0 <= actual <= cap, (name, actual, cap)
            self.peaks[name] = max(self.peaks[name], actual)
        actual_live = set(self.db.execute(
            "SELECT slot_id,lane FROM lane WHERE state IN ('GRANTED','QUEUED')"
        ).fetchall())
        # Exact independent workload backing, including queued and automatically
        # promoted claims before the modeled client's next observation.
        assert actual_live <= self.claims
        for s in self.local.values():
            claims = sum(key[0] == s.id for key in self.claims)
            assert claims <= min(s.slots, s.lanes)
            self.peaks[f"claims:{s.id}"] = max(self.peaks[f"claims:{s.id}"], claims)
        for p in self.projects:
            durable_order = self.db.execute(
                "SELECT slot_id,lane FROM lane WHERE project_id=? AND state='QUEUED'"
                " ORDER BY rank", (p,)
            ).fetchall()
            assert durable_order == [k for k in self.pending if self.slot_project[k[0]] == p]
        assert self.db.execute("SELECT COUNT(*) FROM domain").fetchone() == (1,)
        assert self.db.execute("SELECT COUNT(*) FROM project").fetchone() == (len(self.projects),)
        assert self.db.execute("SELECT COUNT(*) FROM slot").fetchone() == (len(self.local),)
        assert self.db.execute("SELECT COUNT(*) FROM latest_admin_recovery").fetchone() == (0,)

    def request(self, op: Operation, key: Key, seq: int, **fields: object) -> Result:
        slot, lane = key
        req = build_request(op, {
            "domain_id": DOMAIN, "generation": 1, "boot_nonce": NONCE,
            "lane": lane, "seq": seq, **fields,
        })
        return self.owner.execute(AuthenticatedRequest(
            Principal(slot, self.slot_project[slot], slot), req, ROUTES[op].listener,
        ))

    def finish(self, key: Key, state: str, reason: str) -> None:
        self.rows[key] = replace(self.rows[key], state=state, reason=reason,
                                 deadline=None, origin="CLIENT" if state == "SETTLED" else None)
        if key in self.pending:
            self.pending.remove(key)

    def capacity(self, p: str) -> bool:
        granted = [self.slot_project[k[0]] for k, r in self.rows.items() if r.state == "GRANTED"]
        return len(granted) < self.setup.global_limit and granted.count(p) < self.projects[p].cap

    def grant(self, key: Key) -> None:
        assert key in self.claims
        if key in self.pending:
            self.pending.remove(key)
        self.rows[key] = replace(self.rows[key], state="GRANTED", deadline=None)
        p = self.slot_project[key[0]]
        self.position = (self.position + self.turn_distance(p) + 1) % len(self.ring)
        self.grants.append(key)

    def turn_distance(self, project_id: str) -> int:
        return min((i - self.position) % len(self.ring)
                   for i, project in enumerate(self.ring) if project == project_id)

    def scheduling_event(self) -> None:
        for key in self.pending.copy():
            deadline = self.rows[key].deadline
            assert deadline is not None
            if deadline <= self.now[0]:
                self.finish(key, "EXPIRED", "QUEUE_DEADLINE")
        while True:
            # Select closest eligible project in cyclic order, then earliest
            # chronological entry among its pending lanes.
            eligible = {self.slot_project[k[0]] for k in self.pending
                        if self.capacity(self.slot_project[k[0]])}
            if not eligible:
                break
            p = min(eligible, key=self.turn_distance)
            self.grant(next(k for k in self.pending if self.slot_project[k[0]] == p))

    def observe(self, key: Key, result: Result) -> None:
        row = self.rows[key]
        assert result.fields["seq"] == row.seq
        assert result.fields["state"] == row.state
        assert result.fields["wait_ms"] == row.wait
        assert result.fields["reason"] == row.reason
        assert result.fields["origin"] == row.origin
        if row.state not in LIVE:
            self.claims.discard(key)
        self.check()

    def acquire(self, key: Key, wait: int) -> str:
        assert key not in self.claims and self.rows[key].state not in LIVE
        s = self.local[key[0]]
        assert sum(k[0] == s.id for k in self.claims) < min(s.slots, s.lanes)
        self.claims.add(key)  # modeled backing before request issuance
        seq = self.rows[key].seq + 1
        self.scheduling_event()
        self.rows[key] = Record(seq=seq, wait=wait)
        p = self.slot_project[key[0]]
        if self.capacity(p):
            self.grant(key)
        elif wait == 0:
            self.finish(key, "REJECTED", "CAPACITY")
        elif (len(self.pending) >= self.setup.global_queue_limit
              or sum(self.slot_project[k[0]] == p for k in self.pending) >= self.projects[p].queue_limit
              or sum(k[0] == s.id for k in self.pending) >= s.queue):
            self.finish(key, "REJECTED", "QUEUE_FULL")
        else:
            self.rows[key] = replace(self.rows[key], state="QUEUED",
                                     deadline=self.now[0] + wait * MS)
            self.pending.append(key)
        self.observe(key, self.request(Operation.ACQUIRE, key, seq, wait_ms=wait))
        r = self.rows[key]
        self.outcomes[r.state, r.reason] += 1
        return r.state

    def complete(self, key: Key) -> None:
        assert self.rows[key].state == "GRANTED"
        self.finish(key, "SETTLED", "RETIRED")
        self.scheduling_event()
        self.observe(key, self.request(Operation.COMPLETE, key, self.rows[key].seq,
                                       reason="RETIRED"))

    def cancel(self, key: Key) -> None:
        if self.rows[key].state == "QUEUED":
            self.finish(key, "CANCELLED", "CLIENT_CANCELLED")
            self.scheduling_event()
        self.observe(key, self.request(Operation.CANCEL, key, self.rows[key].seq))

    def read(self, key: Key) -> None:
        self.observe(key, self.request(Operation.READ, key, self.rows[key].seq))

    def replay(self, key: Key, op: Operation) -> None:
        r = self.rows[key]
        fields: dict[str, object] = {}
        if op == Operation.ACQUIRE:
            assert r.wait is not None
            fields["wait_ms"] = r.wait
        if op == Operation.COMPLETE:
            fields["reason"] = "RETIRED"
        self.observe(key, self.request(op, key, r.seq, **fields))

    def tick(self, elapsed_ms: int) -> None:
        self.now[0] += elapsed_ms * MS
        self.scheduling_event()
        self.owner.tick()
        self.check()

    def retire_expiries(self) -> None:
        for key in sorted(self.claims):
            if self.rows[key].state == "EXPIRED":
                self.read(key)

    def drain(self) -> None:
        for key in self.pending.copy():
            self.cancel(key)
        for key in sorted(self.claims):
            if self.rows[key].state == "GRANTED":
                self.complete(key)
            else:
                self.read(key)
        assert not self.claims
        self.check()


@contextmanager
def witness(
    path: Path, setup: CoordinatorConfig, *slots: Slot, cycle: str | None = None,
) -> Iterator[Witness]:
    now = [0]
    trace = CoordinatorTrace(1024, clock_ns=lambda: now[0]) if cycle is not None else None
    with closing(sqlite3.connect(path, isolation_level=None)) as writer:
        bootstrap_ledger(writer, setup)
        owner = CoordinatorOwner(writer, setup, check_headroom=lambda: None,
                                 clock_ns=lambda: now[0], trace=trace)
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True,
                                     isolation_level=None)) as reader:
            yield Witness(reader, owner, setup, slots, now, cycle, trace)


@pytest.mark.parametrize(("weights", "cycle", "opportunities_expected"), [
    (None, None, "bca" * 40),
    ((1, 1, 1), "abc", "bca" * 40),
    ((1, 2, 4), "cbcacbc", "cbccbca" * 18),
])
def test_three_continuously_eligible_projects_fifo(
    tmp_path: Path, weights: tuple[int, int, int] | None, cycle: str | None,
    opportunities_expected: str,
) -> None:
    groups = {p: tuple(Slot(f"{p}{i}", 2, 2, 2) for i in (1, 2)) for p in "abc"}
    setup = config(1, 12, *(project(p, 1, 4, *slots) for p, slots in groups.items()))
    if weights is not None:
        setup = replace(setup, weighted_policy=True, projects=tuple(
            replace(p, weight=weight) for p, weight in zip(setup.projects, weights, strict=True)
        ))
    with witness(tmp_path / "fairness.db", setup, *(s for g in groups.values() for s in g), cycle=cycle) as w:
        holding: Key = ("a1", 2)
        assert w.acquire(holding, 0) == "GRANTED"
        # Deliberately cross lane/slot sort order; admission times are identical.
        for slot_suffix, lane in ((2, 2), (1, 2), (2, 1), (1, 1)):
            for p in "cba":
                key = (f"{p}{slot_suffix}", lane)
                if key != holding:
                    assert w.acquire(key, 30_000) == "QUEUED"

        opportunities: list[str] = []
        for i in range(len(opportunities_expected)):
            before = len(w.grants)
            assert all(any(w.slot_project[k[0]] == p for k in w.pending) for p in "abc")
            previous = holding
            heads = {p: next(k for k in w.pending if w.slot_project[k[0]] == p) for p in "abc"}
            w.complete(previous)
            assert len(w.grants) == before + 1
            # Measure the actual opportunity from the committed row rather
            # than merely counting the oracle's predicted grant sequence.
            durable = w.db.execute(
                "SELECT slot_id,lane,project_id FROM lane WHERE state='GRANTED'"
            ).fetchall()
            assert len(durable) == 1
            slot_id, lane, p = durable[0]
            holding = (slot_id, lane)
            assert holding == w.grants[-1] == heads[p]
            opportunities.append(p)
            if w.trace is not None:
                event = w.trace.snapshot()[-1]
                assert isinstance(event, WeightedTransactionTrace)
                grant, = event.grants
                assert (grant.slot_id, grant.lane, grant.project_id, grant.eligible_projects) == (
                    slot_id, lane, p, ("a", "b", "c"),
                )
            assert w.acquire(previous, 30_000) == "QUEUED"
            assert p == opportunities_expected[i]

        normalized = [opportunities.count(p) / weight for p, weight in zip("abc", weights or (1, 1, 1))]
        jain = sum(normalized)**2 / (len(normalized) * sum(n**2 for n in normalized))
        assert jain >= 0.95
        for n in range(len(opportunities) - 19):
            assert set(opportunities[n:n + 20]) == set("abc")
        for p, weight in zip("abc", weights or (1, 1, 1)):
            indices = [n for n, chosen in enumerate(opportunities) if chosen == p]
            assert len(indices) == weight * (40 if weights != (1, 2, 4) else 18)
            assert max(b - a for a, b in zip(indices, indices[1:])) <= len(cycle or "abc")
        w.drain()


@pytest.mark.parametrize(("seed", "cycle"), [(seed, None) for seed in range(10)] + [(7, "aba")])
def test_c01_g6_backed_model_1000_offers_each(tmp_path: Path, seed: int, cycle: str | None) -> None:
    a, b = Slot("a1", 3, 7, 2), Slot("b1", 5, 8, 3)
    setup = config(6, 3, project("a", 4, 2, a), project("b", 6, 3, b))
    if cycle is not None:
        setup = replace(setup, weighted_policy=True, projects=(replace(setup.projects[0], weight=2),
                                                             setup.projects[1]))
    rng = random.Random(seed)
    with witness(tmp_path / f"offers-{seed}.db", setup, a, b, cycle=cycle) as w:
        # Local Q is not modeled; excess offers blocked by S/L never become
        # owner commands. No actual guard or local Q claim. First exercise
        # deterministic isolated idle use, then saturated mixed demand.
        for slot in (a, b):
            for n in range(1, slot.slots + 1):
                assert w.acquire((slot.id, n), 0) == "GRANTED"
            w.drain()
        for n in range(1, 4):
            assert w.acquire(("a1", n), 0) == "GRANTED"
        for n in range(1, 6):
            assert w.acquire(("b1", n), 1000) == ("GRANTED" if n <= 3 else "QUEUED")
        w.drain()
        offered = local_rejected = remote_offers = 0
        for _ in range(1000):
            # Interleaved retirement, abandonment, expiry, observation, and
            # offers from distinct instances. No model claim is recycled from
            # an expired queue until matching terminal READ, including unseen
            # automatic promotions held between operations.
            if rng.randrange(4) == 0:
                live = [k for k in sorted(w.claims) if w.rows[k].state in LIVE]
                if live:
                    key = rng.choice(live)
                    if w.rows[key].state == "GRANTED":
                        if rng.randrange(5) == 0:
                            w.cancel(key)  # cancellation does not release a grant
                        else:
                            w.complete(key)
                    else:
                        w.cancel(key)
            if rng.randrange(7) == 0:
                w.tick(rng.randrange(0, 20))
            if rng.randrange(3) == 0:
                w.retire_expiries()
            slot = rng.choice((a, b))
            offered += 1
            free = [k for k in w.rows if k[0] == slot.id and k not in w.claims]
            if not free or sum(k[0] == slot.id for k in w.claims) >= slot.slots:
                local_rejected += 1
                w.check()
                continue
            remote_offers += 1
            key = rng.choice(free)
            w.acquire(key, rng.choice((0, 1, 10, 30000)))
            if rng.randrange(8) == 0:
                w.replay(key, Operation.ACQUIRE)
        w.drain()
        assert offered == remote_offers + local_rejected == 1000
        assert remote_offers > 0 and local_rejected > 0
        assert w.peaks["global"] == 6
        assert w.peaks["local:a1"] == 3 and w.peaks["local:b1"] == 5
        assert w.peaks["claims:a1"] == 3 and w.peaks["claims:b1"] == 5
        assert w.outcomes["QUEUED", None] > 0
        assert w.outcomes["REJECTED", "CAPACITY"] > 0


def test_c01_multiple_instances_project_cap_and_idle_capacity(tmp_path: Path) -> None:
    a1, a2 = Slot("a1", 3, 3, 3), Slot("a2", 3, 3, 3)
    b = Slot("b1", 8, 7, 7)  # S > G, L < S
    setup = config(6, 7, project("a", 4, 6, a1, a2), project("b", 6, 7, b))
    with witness(tmp_path / "aggregate.db", setup, a1, a2, b) as w:
        for n in range(1, 4):
            assert w.acquire(("a1", n), 0) == "GRANTED"
        assert w.acquire(("a2", 1), 0) == "GRANTED"
        assert w.acquire(("a2", 2), 30000) == "QUEUED"  # project cap, two idle global
        assert w.acquire(("a2", 3), 0) == "REJECTED"
        assert w.acquire(("b1", 1), 0) == "GRANTED"
        assert w.acquire(("b1", 2), 0) == "GRANTED"
        assert w.acquire(("b1", 3), 30000) == "QUEUED"
        # A capped, so a B release goes to B even with older A queue.
        w.complete(("b1", 1))
        assert w.rows["b1", 3].state == "GRANTED"
        assert w.rows["a2", 2].state == "QUEUED"
        w.complete(("a1", 1))
        assert w.rows["a2", 2].state == "GRANTED"
        w.drain()
        for n in range(1, 8):
            assert w.acquire(("b1", n), 0) == ("GRANTED" if n <= 6 else "REJECTED")
        assert w.peaks["project:a"] == 4 and w.peaks["project:b"] == 6
        w.drain()


def test_c06_each_queue_cap_independent_and_no_wait_no_fallback(tmp_path: Path) -> None:
    a1, a2, a3 = Slot("a1", 2, 2, 1), Slot("a2", 2, 2, 2), Slot("a3", 2, 2, 2)
    b, c = Slot("b1", 3, 3, 3), Slot("c1", 2, 2, 2)
    setup = config(1, 3, project("a", 1, 2, a1, a2, a3),
                   project("b", 1, 3, b), project("c", 1, 2, c))
    with witness(tmp_path / "queuecaps.db", setup, a1, a2, a3, b, c) as w:
        assert w.acquire(("b1", 1), 0) == "GRANTED"
        assert w.acquire(("a1", 1), 0) == "REJECTED"  # all B quotas untouched
        assert not w.pending
        assert w.acquire(("a1", 1), 30_000) == "QUEUED"
        assert w.acquire(("a1", 2), 30_000) == "REJECTED"  # only B_i reached
        assert w.rows["a1", 2].reason == "QUEUE_FULL"
        assert w.acquire(("a2", 1), 30_000) == "QUEUED"
        assert w.acquire(("a3", 1), 30_000) == "REJECTED"  # only B_p reached
        assert w.rows["a3", 1].reason == "QUEUE_FULL"
        assert w.acquire(("b1", 2), 30_000) == "QUEUED"
        assert w.acquire(("c1", 1), 30_000) == "REJECTED"  # only B reached
        assert w.rows["c1", 1].reason == "QUEUE_FULL"
        assert w.peaks["global_queue"] == 3
        assert w.peaks["project_queue:a"] == 2 and w.peaks["slot_queue:a1"] == 1
        w.drain()


@pytest.mark.parametrize("global_b,project_b,slot_b", [(0, 2, 2), (2, 0, 2), (2, 2, 0)])
def test_zero_queue_independent_of_other_budgets(
    tmp_path: Path, global_b: int, project_b: int, slot_b: int,
) -> None:
    a, b = Slot("a1", 2, 2, slot_b), Slot("b1", 1, 1, 1)
    setup = config(1, global_b, project("a", 1, project_b, a), project("b", 1, 1, b))
    with witness(tmp_path / "zero.db", setup, a, b) as w:
        w.acquire(("b1", 1), 0)
        assert w.acquire(("a1", 1), 1) == "REJECTED"
        assert w.rows["a1", 1].reason == "QUEUE_FULL"
        assert w.acquire(("a1", 2), 0) == "REJECTED"
        assert w.rows["a1", 2].reason == "CAPACITY"
        w.complete(("b1", 1))
        assert w.acquire(("a1", 1), 1) == "GRANTED"  # zero B does not prohibit direct grant
        w.drain()


@pytest.mark.parametrize("cycle", [None, "cbcacbc"])
def test_c05_arrival_boundary_expiry_cancel_and_settled_replay(tmp_path: Path, cycle: str | None) -> None:
    a, b, c = Slot("a1", 4, 4, 4), Slot("b1", 3, 3, 3), Slot("c1", 3, 3, 3)
    setup = config(1, 8, *(project(p, 1, 4, s) for p, s in zip("abc", (a, b, c))))
    if cycle is not None:
        setup = replace(setup, weighted_policy=True, projects=tuple(
            replace(p, weight=weight) for p, weight in zip(setup.projects, (1, 2, 4), strict=True)
        ))
    with witness(tmp_path / "boundary.db", setup, a, b, c, cycle=cycle) as w:
        # Empty ring: a later project can use otherwise idle capacity.
        w.tick(1)
        assert w.acquire(("b1", 1), 0) == "GRANTED"
        assert w.acquire(("c1", 1), 10) == "QUEUED"
        assert w.acquire(("c1", 2), 20) == "QUEUED"
        assert w.acquire(("a1", 1), 20) == "QUEUED"
        assert w.acquire(("a1", 2), 20) == "QUEUED"
        # Earlier queued demand cannot be bypassed by a new arrival around
        # the completion boundary, even with a zero wait.
        assert w.acquire(("b1", 2), 0) == "REJECTED"
        w.now[0] += 10 * MS  # exact expiry tie at scheduling decision
        w.replay(("c1", 1), Operation.ACQUIRE)
        assert w.rows["c1", 1].state == "QUEUED"  # replay is observational
        w.cancel(("a1", 1))  # cancellation expires C1; older C2 still waiting
        w.read(("c1", 1))
        assert w.rows["c1", 1].state == "EXPIRED"
        w.replay(("c1", 1), Operation.ACQUIRE)
        w.replay(("a1", 1), Operation.CANCEL)
        w.complete(("b1", 1))
        assert w.rows["c1", 2].state == "GRANTED"
        assert w.acquire(("b1", 2), 0) == "REJECTED"
        w.replay(("b1", 1), Operation.COMPLETE)
        w.replay(("b1", 1), Operation.ACQUIRE)
        assert w.rows["c1", 2].state == "GRANTED"
        w.cancel(("c1", 2))  # cannot revoke charged grant
        w.complete(("c1", 2))
        assert w.rows["a1", 2].state == "GRANTED"
        w.complete(("a1", 2))
        assert w.acquire(("b1", 2), 0) == "GRANTED"
        w.complete(("b1", 2))
        assert w.acquire(("b1", 2), 0) == "GRANTED"
        # Old settled sequence is stale after actual advancement.
        with pytest.raises(WireError) as err:
            w.request(Operation.COMPLETE, ("b1", 2), w.rows["b1", 2].seq - 1,
                      reason="RETIRED")
        assert err.value.code == ErrorCode.STALE
        w.check()
        w.drain()


@pytest.mark.parametrize("weighted", [False, True])
def test_adaptive_owner_shrinks_below_retained_occupancy_and_keeps_settlement(
    tmp_path: Path, weighted: bool,
) -> None:
    slots = tuple(Slot(name, 1, 1, 1) for name in "abcd")
    setup = replace(config(2, 4, *(project(s.id, 2, 1, s) for s in slots)),
                    weighted_policy=weighted,
                    pressure=PressureConfig(minimum_limit=1, envelope="/fixture", participant_groups=("/fixture/apps",)))
    now = [0]
    billion = 1_000_000_000
    path = tmp_path / "pressure.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as writer, closing(sqlite3.connect(path)) as reader:
        bootstrap_ledger(writer, setup)
        owner = CoordinatorOwner(writer, setup, check_headroom=lambda: None, clock_ns=lambda: now[0])

        def command(op: Operation, slot: str, **fields: object) -> Result:
            request = build_request(op, {"domain_id": DOMAIN, "boot_nonce": NONCE, **fields})
            return owner.execute(AuthenticatedRequest(Principal(slot, slot, slot), request, ROUTES[op].listener))

        def acquire_lane(slot: str, *, seq: int = 1, wait: int = 30_000) -> Result:
            return command(Operation.ACQUIRE, slot, generation=1, lane=1, seq=seq, wait_ms=wait)

        def finish(slot: str, *, seq: int = 1) -> None:
            command(Operation.COMPLETE, slot, generation=1, lane=1, seq=seq, reason="RETIRED")

        def states() -> dict[str, str]:
            return dict(reader.execute("SELECT slot_id,state FROM lane"))

        def reading(second: int, data: CgroupMemoryReading, last_loss: int | None = None) -> None:
            scheduled = second * billion
            if data.status == "known":
                started = scheduled + 990 * MS
                observed = started + 20 * MS
                now[0] = observed + 30 * MS
                owner.tick(PressureCapture(scheduled, observed, data, last_loss, started_ns=started))
            else:
                now[0] = scheduled
                owner.tick(PressureCapture(scheduled, scheduled, data, last_loss))

        for slot in "abcd":
            command(Operation.REGISTER, slot, expected_generation=0)
        with pytest.raises(WireError) as starting:
            acquire_lane("a")
        assert starting.value.code == ErrorCode.UNAVAILABLE
        assert states() == dict.fromkeys("abcd", "INITIAL")

        low = CgroupMemoryReading("known", (70, 100))
        high = CgroupMemoryReading("known", (85, 100))
        reading(1, low)
        acquire_lane("a")
        acquire_lane("b")
        assert states() == {"a": "GRANTED", "b": "QUEUED", "c": "INITIAL", "d": "INITIAL"}
        for second in range(2, 5):
            reading(second, low)
            assert states()["b"] == "QUEUED"
        reading(5, low)
        acquire_lane("c")
        assert states() == {"a": "GRANTED", "b": "GRANTED", "c": "QUEUED", "d": "INITIAL"}
        for second in range(6, 16):
            reading(second, high)
        assert reader.execute("SELECT global_limit FROM domain").fetchone() == (2,)
        assert states() == {"a": "GRANTED", "b": "GRANTED", "c": "QUEUED", "d": "INITIAL"}

        finish("a")
        assert states() == {"a": "SETTLED", "b": "GRANTED", "c": "QUEUED", "d": "INITIAL"}
        acquire_lane("d", wait=0)
        assert states()["d"] == "REJECTED"

        reading(17, CgroupMemoryReading("lost"), 17 * billion)
        acquire_lane("b")
        finish("b")
        with pytest.raises(WireError) as suspended:
            acquire_lane("d", seq=2)
        assert suspended.value.code == ErrorCode.UNAVAILABLE
        assert states() == {"a": "SETTLED", "b": "SETTLED", "c": "QUEUED", "d": "REJECTED"}

        # Restore after cooldown so the fifth qualifying read can raise the limit.
        loss_ns = 17 * billion
        reading(26, low, loss_ns)
        assert states()["c"] == "GRANTED"
        acquire_lane("d", seq=2)
        assert states()["d"] == "QUEUED"
        for second in range(27, 30):
            reading(second, low, loss_ns)
            assert states()["d"] == "QUEUED"
        reading(30, low, loss_ns)
        assert states()["d"] == "GRANTED"
        finish("c")
        finish("d", seq=2)
        assert states() == dict.fromkeys("abcd", "SETTLED")
