"""Deterministic pure-policy witnesses, not transaction or service certification."""
from __future__ import annotations

from collections import Counter, deque
from contextlib import closing
from dataclasses import replace
import random
import sqlite3
from pathlib import Path

import pytest

from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_policy import SchedulingPlan, acquire, schedule, validate_clock_ns
from pycompute_guard._coordinator_schema import (
    MAX_RANK, MAX_SEQUENCE, MIN_CLOCK, DomainRow, LaneRow, LedgerError, LedgerSnapshot,
    ProjectRow, RecoveryRow, SlotRow, bootstrap_ledger, recovery_fingerprint, validate_ledger,
)

Key = tuple[str, int]
NS = 1_000_000


def _snapshot(
    *, global_cap: int = 1, global_queue: int = 20, project_cap: int = 1,
    project_queue: int = 4, cursor: str = "a", slot_queue: int = 4,
    projects: str = "abc", slots: int = 1, lanes: int = 4,
) -> LedgerSnapshot:
    """Synthetic, invariant-respecting active layout with canonical row ordering."""
    domain = DomainRow(1, 1, "ab" * 16, "0" * 64, global_cap, global_queue, cursor)
    ps = tuple(ProjectRow(p, project_cap, project_queue) for p in projects)
    ss = tuple(SlotRow(f"{p}{s}", p, lanes, slot_queue, f"{p}{s}", 1,
                       "01" * 16, "ACTIVE") for p in projects for s in range(1, slots + 1))
    ls = tuple(LaneRow(s.slot_id, n, s.project_id, 1, 0, "INITIAL", None,
                       None, None, 0, None, None) for s in ss for n in range(1, lanes + 1))
    return LedgerSnapshot(domain, ps, ss, ls, ())


def _get(s: LedgerSnapshot, k: Key) -> LaneRow:
    return next(x for x in s.lanes if (x.slot_id, x.lane) == k)


def _put(s: LedgerSnapshot, row: LaneRow) -> LedgerSnapshot:
    return replace(s, lanes=tuple(row if (x.slot_id, x.lane) == (row.slot_id, row.lane)
                                  else x for x in s.lanes))


def _set_grant(s: LedgerSnapshot, k: Key, uncertain: int = 0) -> LedgerSnapshot:
    return _put(s, replace(_get(s, k), seq=1, wait_ms=0, state="GRANTED", uncertain=uncertain))


def _set_queue(s: LedgerSnapshot, k: Key, rank: int, deadline: int = 30 * NS) -> LedgerSnapshot:
    return _put(s, replace(_get(s, k), seq=1, wait_ms=30, state="QUEUED", rank=rank, deadline_ns=deadline))


def _settle(s: LedgerSnapshot, k: Key) -> LedgerSnapshot:
    x = _get(s, k)
    assert x.state == "GRANTED"
    return _put(s, replace(x, state="SETTLED", uncertain=0, reason="RETIRED", completion_origin="CLIENT"))


def _cancel(s: LedgerSnapshot, k: Key) -> LedgerSnapshot:
    x = _get(s, k)
    assert x.state == "QUEUED"
    return _put(s, replace(x, state="CANCELLED", rank=None, deadline_ns=None, reason="CLIENT_CANCELLED"))


def _new(s: LedgerSnapshot, k: Key, wait: int, now: int = 0, *, admitted: int | None = None) -> SchedulingPlan:
    return acquire(s, slot_id=k[0], lane=k[1], seq=_get(s, k).seq + 1, wait_ms=wait,
                   admitted_ns=now if admitted is None else admitted, now_ns=now)


def _assert_plan(before: LedgerSnapshot, plan: SchedulingPlan, now: int) -> None:
    """Reapply each ordered replacement and independently check quotas and ranks."""
    result = plan.snapshot
    assert result.projects == before.projects
    assert result.slots == before.slots
    assert result.recoveries == before.recoveries
    assert (replace(result.domain, project_cursor=before.domain.project_cursor) == before.domain)
    current = before
    for row in plan.lane_updates:
        current = _put(current, row)
        _assert_bounds(current)
    assert replace(current, domain=result.domain) == result
    _assert_bounds(result)
    grants = [x for x in result.lanes if x.state == "GRANTED"]
    queues = [x for x in result.lanes if x.state == "QUEUED"]
    assert all(x.deadline_ns is not None and x.deadline_ns > now for x in queues)
    if len(grants) < result.domain.global_limit:
        assert all(sum(x.project_id == q.project_id for x in grants) >= next(
            p.cap for p in result.projects if q.project_id == p.project_id) for q in queues)


def _assert_bounds(s: LedgerSnapshot) -> None:
    grants = [x for x in s.lanes if x.state == "GRANTED"]
    queues = [x for x in s.lanes if x.state == "QUEUED"]
    assert len(grants) <= s.domain.global_limit
    assert len(queues) <= s.domain.global_queue_limit
    for p in s.projects:
        assert sum(x.project_id == p.project_id for x in grants) <= p.cap
        assert sum(x.project_id == p.project_id for x in queues) <= p.queue_limit
    for slot in s.slots:
        assert sum(x.slot_id == slot.slot_id for x in queues) <= slot.queue_limit
    ranks = [(x.project_id, x.rank) for x in queues]
    assert len(ranks) == len(set(ranks))
    assert all(rank is not None and 1 <= rank <= MAX_RANK for _, rank in ranks)


def test_three_continuously_eligible_rr_projects_120_promotions() -> None:
    s = _set_grant(_snapshot(cursor="b"), ("a1", 1))
    # FIFO not lane-number order; all three projects stay backlogged.
    fifo = {"a": deque([("a1", 3), ("a1", 2)]), "b": deque([("b1", 2), ("b1", 1)]),
            "c": deque([("c1", 4), ("c1", 3)])}
    for order in fifo.values():
        for rank, key in enumerate(order, start=1):
            s = _set_queue(s, key, rank * 11)
    occupied = ("a1", 1)
    observed: list[str] = []
    for i in range(120):
        before = _settle(s, occupied)
        plan = schedule(before, now_ns=i)
        _assert_plan(before, plan, i)
        assert len(plan.lane_updates) == 1
        p = "bca"[i % 3]
        expected = fifo[p].popleft()
        promoted = plan.lane_updates[0]
        assert (promoted.slot_id, promoted.lane) == expected
        assert promoted.state == "GRANTED"
        assert plan.snapshot.domain.project_cursor == "cab"[i % 3]
        next_plan = _new(plan.snapshot, occupied, 30, i)
        _assert_plan(plan.snapshot, next_plan, i)
        assert _get(next_plan.snapshot, occupied).state == "QUEUED"
        fifo[occupied[0][0]].append(occupied)
        occupied = expected
        observed.append(promoted.project_id)
        s = next_plan.snapshot
    assert observed == list("bca" * 40)
    assert Counter(observed) == {"a": 40, "b": 40, "c": 40}


def test_skip_capped_and_idle_project_no_cursor_turn_and_resaturation() -> None:
    s = _snapshot(global_cap=3, cursor="a")
    s = _set_grant(s, ("a1", 1), uncertain=1)
    s = _set_queue(s, ("a1", 2), 10)
    s = _set_queue(s, ("c1", 4), 10)
    s = _set_queue(s, ("c1", 3), 20)
    p = schedule(s, now_ns=0)
    _assert_plan(s, p, 0)
    assert [(x.slot_id, x.lane) for x in p.lane_updates] == [("c1", 4)]
    assert p.snapshot.domain.project_cursor == "a"
    assert _get(p.snapshot, ("a1", 1)).uncertain == 1
    assert schedule(p.snapshot, now_ns=1) == SchedulingPlan(p.snapshot, ())
    # An idle project can take the residual capacity despite older capped demand.
    p2 = _new(p.snapshot, ("b1", 1), 0)
    assert _get(p2.snapshot, ("b1", 1)).state == "GRANTED"
    assert p2.snapshot.domain.project_cursor == "c"
    # The newly uncapped project must be reconsidered, not permanently skipped.
    s3 = _settle(p2.snapshot, ("a1", 1))
    p3 = schedule(s3, now_ns=2)
    _assert_plan(s3, p3, 2)
    assert _get(p3.snapshot, ("a1", 2)).state == "GRANTED"
    assert p3.snapshot.domain.project_cursor == "b"


@pytest.mark.parametrize("wait", [0, 30])
def test_new_request_cannot_leapfrog_older_eligible_demand(wait: int) -> None:
    s = _set_queue(_snapshot(cursor="c"), ("b1", 4), 2)
    plan = _new(s, ("a1", 1), wait)
    _assert_plan(s, plan, 0)
    assert _get(plan.snapshot, ("b1", 4)).state == "GRANTED"
    row = _get(plan.snapshot, ("a1", 1))
    assert row.state == ("QUEUED" if wait else "REJECTED")
    assert row.reason == (None if wait else "CAPACITY")
    assert row.wait_ms == wait and row.seq == 1
    assert plan.snapshot.domain.project_cursor == "c"


@pytest.mark.parametrize("scope", ["global", "project", "slot"])
def test_independent_queue_caps(scope: str) -> None:
    s = _snapshot(global_queue=1 if scope == "global" else 12,
                  project_queue=1 if scope == "project" else 4,
                  slot_queue=1 if scope == "slot" else 4, slots=2)
    s = _set_grant(s, ("c1", 1))
    s = _set_queue(s, ("a1", 3), 8)
    key = {"global": ("b1", 1), "project": ("a2", 1), "slot": ("a1", 1)}[scope]
    p = _new(s, key, 30)
    _assert_plan(s, p, 0)
    row = _get(p.snapshot, key)
    assert (row.seq, row.state, row.wait_ms, row.reason) == (1, "REJECTED", 30, "QUEUE_FULL")
    assert row.rank is None and row.deadline_ns is None
    assert p.snapshot.domain.project_cursor == s.domain.project_cursor
    # Reuse exactly next seq after removal frees the specifically limiting scope.
    after = _cancel(p.snapshot, ("a1", 3))
    q = _new(after, key, 30)
    _assert_plan(after, q, 0)
    assert _get(q.snapshot, key).rank == 1
    assert _get(q.snapshot, key).seq == 2


@pytest.mark.parametrize("scope", ["global", "project", "slot", "all"])
def test_zero_queue_quota_allows_direct_grant_but_not_queue(scope: str) -> None:
    s = _snapshot(global_queue=0 if scope in ("global", "all") else 10,
                  project_queue=0 if scope in ("project", "all") else 4,
                  slot_queue=0 if scope in ("slot", "all") else 4)
    p = _new(s, ("a1", 1), 30)
    row = _get(p.snapshot, ("a1", 1))
    assert row.state == "GRANTED" and row.rank is None and row.deadline_ns is None
    assert p.snapshot.domain.project_cursor == "b"
    q = _new(p.snapshot, ("b1", 1), 30)
    assert _get(q.snapshot, ("b1", 1)).reason == "QUEUE_FULL"
    r = _new(q.snapshot, ("c1", 1), 0)
    assert _get(r.snapshot, ("c1", 1)).reason == "CAPACITY"


@pytest.mark.parametrize("cursor,projects,expected", [
    ("a", "a", "a"), ("a", "abc", "a"), ("b", "abc", "b"), ("c", "abc", "c"),
])
def test_ready_post_recovery_schedule_including_same_project(cursor: str, projects: str, expected: str) -> None:
    # Fixture represents the already-authorized, uncommitted RECOVER transition;
    # the pure scheduler must neither prove containment nor special-case its slot.
    s = _snapshot(cursor=cursor, projects=projects, slots=2)
    victim = replace(_get(s, ("a1", 1)), state="SETTLED", reason="GENERATION_TERMINATED",
                     seq=1, wait_ms=0, completion_origin="ADMIN")
    s = _put(s, victim)
    s = replace(s, slots=tuple(replace(slot, status="CLOSED") if slot.slot_id == "a1"
                               else slot for slot in s.slots), recoveries=(RecoveryRow(
        "a1", 1, recovery_fingerprint(s.domain.domain_id, "a1", 1, ((1, 1),), "proof", "op"),
        "op", "proof", 0, "CLOSED", 1),))
    for p in projects:
        s = _set_queue(s, (p + "2", 3), 5)
    plan = schedule(s, now_ns=0)
    _assert_plan(s, plan, 0)
    assert len(plan.lane_updates) == 1
    assert _get(plan.snapshot, (expected + "2", 3)).state == "GRANTED"
    assert _get(plan.snapshot, ("a1", 1)) == victim
    assert plan.snapshot.recoveries == s.recoveries


def test_expiry_boundary_and_grant_immutability_and_quota_release() -> None:
    s = _set_grant(_snapshot(global_cap=2, global_queue=2), ("a1", 1), uncertain=1)
    s = _set_queue(s, ("a1", 2), 1, -NS)
    s = _set_queue(s, ("b1", 3), 6, -NS + 1)
    p = schedule(s, now_ns=-NS)
    _assert_plan(s, p, -NS)
    assert [x.state for x in p.lane_updates] == ["EXPIRED", "GRANTED"]
    assert _get(p.snapshot, ("a1", 2)).reason == "QUEUE_DEADLINE"
    q = _new(p.snapshot, ("c1", 1), 1, -NS)
    _assert_plan(p.snapshot, q, -NS)
    assert _get(q.snapshot, ("c1", 1)).deadline_ns == 0
    r = schedule(q.snapshot, now_ns=MAX_RANK)
    _assert_plan(q.snapshot, r, MAX_RANK)
    assert _get(r.snapshot, ("a1", 1)) == _get(s, ("a1", 1))
    assert _get(r.snapshot, ("b1", 3)) == _get(p.snapshot, ("b1", 3))
    assert _get(r.snapshot, ("c1", 1)).state == "EXPIRED"


def test_candidate_expired_even_if_capacity_available() -> None:
    s = _snapshot()
    p = _new(s, ("a1", 1), 1, NS, admitted=0)
    assert (_get(p.snapshot, ("a1", 1)).state, p.snapshot.domain.project_cursor) == ("EXPIRED", "a")
    assert _get(p.snapshot, ("a1", 1)).reason == "QUEUE_DEADLINE"
    q = _new(s, ("a1", 1), 1, NS - 1, admitted=0)
    assert _get(q.snapshot, ("a1", 1)).state == "GRANTED"


@pytest.mark.parametrize("sample", [True, False, 0.0, 1.0, None, "0", MIN_CLOCK - 1, MAX_RANK + 1])
def test_clock_invalid(sample: object) -> None:
    with pytest.raises(LedgerError):
        validate_clock_ns(sample)
    with pytest.raises(LedgerError):
        schedule(_snapshot(), now_ns=sample)  # type: ignore[arg-type]
    with pytest.raises(LedgerError):
        _new(_snapshot(), ("a1", 1), 0, sample)  # type: ignore[arg-type]


def test_clock_bounds_monotonic_deadline_checked_even_for_direct_grant() -> None:
    assert validate_clock_ns(MIN_CLOCK) == MIN_CLOCK
    assert validate_clock_ns(MAX_RANK, MIN_CLOCK) == MAX_RANK
    assert validate_clock_ns(-1, -1) == -1
    with pytest.raises(LedgerError):
        validate_clock_ns(-2, -1)
    with pytest.raises(LedgerError):
        _new(_snapshot(), ("a1", 1), 0, -1, admitted=0)
    # Result cannot even be planned for a positive wait overflow, regardless
    # of capacity, full queues, or another eligible older demand.
    for s in (_snapshot(), _set_grant(_snapshot(global_queue=0), ("b1", 1)),
              _set_queue(_snapshot(), ("b1", 1), 1, MAX_RANK)):
        with pytest.raises(LedgerError):
            _new(s, ("a1", 1), 1, MAX_RANK - NS + 1)
    s = _snapshot()
    p = _new(s, ("a1", 1), 0, MAX_RANK)
    assert _get(p.snapshot, ("a1", 1)).state == "GRANTED"
    q = _new(_set_grant(s, ("a1", 1)), ("b1", 1), 1, MAX_RANK - NS)
    assert _get(q.snapshot, ("b1", 1)).deadline_ns == MAX_RANK
    q = _new(_set_grant(s, ("a1", 1)), ("b1", 1), 1, MIN_CLOCK)
    assert _get(q.snapshot, ("b1", 1)).deadline_ns == MIN_CLOCK + NS


def test_exact_next_sequence_only_and_no_wrap() -> None:
    s = _snapshot()
    for bad in (True, 0, 2, MAX_SEQUENCE + 1):
        with pytest.raises(LedgerError):
            acquire(s, slot_id="a1", lane=1, seq=bad, wait_ms=0, admitted_ns=0, now_ns=0)
    for bad_wait in (-1, 30_001, True, 1.0):
        with pytest.raises(LedgerError):
            _new(s, ("a1", 1), bad_wait)  # type: ignore[arg-type]
    s = _put(s, replace(_get(s, ("a1", 1)), state="REJECTED", seq=MAX_SEQUENCE - 1,
                        wait_ms=0, reason="CAPACITY"))
    p = _new(s, ("a1", 1), 30)
    assert _get(p.snapshot, ("a1", 1)).seq == MAX_SEQUENCE
    with pytest.raises(LedgerError):
        _new(_settle(p.snapshot, ("a1", 1)), ("a1", 1), 0)


def test_rank_rebase_order_is_safe_for_real_partial_unique_index(tmp_path: Path) -> None:
    config = CoordinatorConfig(
        schema_version=1, domain_id="ab" * 16, state_dir="/state", global_limit=1,
        global_queue_limit=8,
        admin=AdminConfig(id="op", credential_file="/secret/op"),
        transport=TransportConfig(tls_cert_file="/cert", tls_key_file="/key",
                                  acquire_authorities=("host:1",), observe_authorities=("host:2",),
                                  settlement_authorities=("host:3",)),
        projects=(ProjectConfig(id="a", cap=1, queue_limit=8, slots=(
            SlotConfig(id="a1", lanes=5, queue_limit=5, credential_file="/secret/a1"),
        )), ProjectConfig(id="b", cap=1, queue_limit=8, slots=(
            SlotConfig(id="b1", lanes=3, queue_limit=3, credential_file="/secret/b1"),
        ))),
    )
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        bootstrap_ledger(db, config)
        # Fixture-only establishment of a validated snapshot at rank exhaustion.
        db.execute("UPDATE slot SET generation=1, boot_nonce=?, status='ACTIVE'", ("01" * 16,))
        db.execute("UPDATE lane SET generation=1")
        db.execute("UPDATE lane SET seq=1, state='GRANTED', wait_ms=0 WHERE slot_id='b1' AND lane=1")
        for slot, lane, rank, deadline in (
            ("a1", 5, 2, 30 * NS), ("a1", 3, 3, 30 * NS), ("a1", 2, MAX_RANK, 30 * NS),
            ("a1", 4, 1, 0), ("b1", 3, MAX_RANK, 30 * NS),
        ):
            db.execute("UPDATE lane SET seq=1,state='QUEUED',wait_ms=30,rank=?,deadline_ns=? "
                       "WHERE slot_id=? AND lane=?", (rank, deadline, slot, lane))
        db.commit()
        db.execute("BEGIN IMMEDIATE")
        before = validate_ledger(db, config)
        plan = _new(before, ("a1", 1), 30)
        _assert_plan(before, plan, 0)
        assert [(r.slot_id, r.lane, r.rank, r.state) for r in plan.lane_updates] == [
            ("a1", 4, None, "EXPIRED"), ("a1", 5, 1, "QUEUED"),
            ("a1", 3, 2, "QUEUED"), ("a1", 2, 3, "QUEUED"),
            ("a1", 1, 4, "QUEUED"),
        ]
        # Test plan order against the actual schema. This fixture is not an
        # owner implementation or proof of transaction durability.
        for r in plan.lane_updates:
            db.execute("UPDATE lane SET seq=?,state=?,wait_ms=?,reason=?,completion_origin=?,"
                       "uncertain=?,rank=?,deadline_ns=? WHERE slot_id=? AND lane=?",
                       (r.seq, r.state, r.wait_ms, r.reason, r.completion_origin, r.uncertain,
                        r.rank, r.deadline_ns, r.slot_id, r.lane))
        assert validate_ledger(db, config) == plan.snapshot
        db.rollback()
        assert validate_ledger(db, config) == before


def test_rank_append_does_not_rebase_if_exhausted_rank_already_expired() -> None:
    s = _set_grant(_snapshot(), ("b1", 1))
    s = _set_queue(s, ("a1", 4), 12)
    s = _set_queue(s, ("a1", 2), MAX_RANK, 0)
    plan = _new(s, ("a1", 1), 30)
    _assert_plan(s, plan, 0)
    assert [(r.lane, r.rank) for r in plan.lane_updates] == [(2, None), (1, 13)]
    assert _get(plan.snapshot, ("a1", 4)).rank == 12


def _reference(s: LedgerSnapshot, now: int, request: tuple[Key, int, int] | None) -> LedgerSnapshot:
    """Slow row-scanning oracle, independent of the production queue indexes."""
    rows = list(s.lanes)
    cursor = s.domain.project_cursor
    ring = sorted(p.project_id for p in s.projects)
    caps = {p.project_id: p.cap for p in s.projects}
    project_wait = {p.project_id: p.queue_limit for p in s.projects}
    slot_wait = {slot.slot_id: slot.queue_limit for slot in s.slots}

    def count(state: str, project: str | None = None, slot: str | None = None) -> int:
        return sum(r.state == state and (project is None or r.project_id == project)
                   and (slot is None or r.slot_id == slot) for r in rows)

    def successor(p: str) -> str:
        return next((x for x in ring if x > p), ring[0])

    def rank(r: LaneRow) -> int:
        assert r.rank is not None
        return r.rank

    for i, r in enumerate(rows):
        if r.state == "QUEUED" and r.deadline_ns is not None and r.deadline_ns <= now:
            rows[i] = replace(r, state="EXPIRED", reason="QUEUE_DEADLINE", rank=None, deadline_ns=None)
    while count("GRANTED") < s.domain.global_limit:
        eligible = {r.project_id for r in rows if r.state == "QUEUED"
                    and count("GRANTED", r.project_id) < caps[r.project_id]}
        if not eligible:
            break
        p = min(eligible, key=lambda x: (x < cursor, x))
        head = min((r for r in rows if r.project_id == p and r.state == "QUEUED"), key=rank)
        rows[rows.index(head)] = replace(head, state="GRANTED", rank=None, deadline_ns=None)
        cursor = successor(p)
    if request is not None:
        key, wait, admitted = request
        old = next(r for r in rows if (r.slot_id, r.lane) == key)
        p = old.project_id
        # The oracle computes final row fields directly rather than applying
        # policy plan updates or consuming the implementation's derived counts.
        state, reason, ordinal, deadline = "GRANTED", None, None, None
        end = admitted + wait * NS
        if wait and now >= end:
            state, reason = "EXPIRED", "QUEUE_DEADLINE"
        elif count("GRANTED") < s.domain.global_limit and count("GRANTED", p) < caps[p]:
            cursor = successor(p)
        elif not wait:
            state, reason = "REJECTED", "CAPACITY"
        elif (count("QUEUED") >= s.domain.global_queue_limit or count("QUEUED", p) >= project_wait[p]
              or count("QUEUED", slot=old.slot_id) >= slot_wait[old.slot_id]):
            state, reason = "REJECTED", "QUEUE_FULL"
        else:
            order = sorted((r for r in rows if r.project_id == p and r.state == "QUEUED"), key=rank)
            maximum = max((rank(r) for r in order), default=0)
            if maximum == MAX_RANK:
                for ordinal, r in enumerate(order, 1):
                    rows[rows.index(r)] = replace(r, rank=ordinal)
                maximum = len(order)
            state, ordinal, deadline = "QUEUED", maximum + 1, end
        rows[rows.index(old)] = replace(old, state=state, seq=old.seq + 1, wait_ms=wait, reason=reason,
                                        uncertain=0, completion_origin=None, rank=ordinal, deadline_ns=deadline)
    return replace(s, domain=replace(s.domain, project_cursor=cursor), lanes=tuple(rows))


@pytest.mark.parametrize("seed", range(8))
def test_seeded_model_churn_checks_every_decision(seed: int) -> None:
    rng = random.Random(seed)
    g = rng.randint(1, 5)
    s = _snapshot(global_cap=g, global_queue=rng.randint(0, 12),
                  cursor=rng.choice("abc"), slots=2, lanes=3)
    s = replace(s, projects=tuple(replace(p, cap=rng.randint(1, g), queue_limit=rng.randint(0, 5))
                                   for p in s.projects), slots=tuple(replace(slot, queue_limit=rng.randint(0, 3))
                                                                    for slot in s.slots))
    now = -30 * NS
    for _ in range(350):
        earliest = now
        now += rng.randint(0, 2) * NS + rng.randint(0, 1)
        row = rng.choice(s.lanes)
        key = (row.slot_id, row.lane)
        request: tuple[Key, int, int] | None = None
        if rng.random() < 0.15:
            plan = schedule(s, now_ns=now)
        elif row.state == "GRANTED":
            s = _settle(s, key)
            plan = schedule(s, now_ns=now)
        elif row.state == "QUEUED":
            s = _cancel(s, key)
            plan = schedule(s, now_ns=now)
        else:
            wait = rng.choice([0, 1, 3, 30, 30_000])
            admitted = max(earliest, now - rng.randint(0, 2) * NS)
            request = (key, wait, admitted)
            plan = _new(s, key, wait, now, admitted=admitted)
        expected = _reference(s, now, request)
        _assert_plan(s, plan, now)
        assert plan.snapshot == expected
        assert len(plan.snapshot.lanes) == 18
        s = plan.snapshot
