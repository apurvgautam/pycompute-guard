"""Deterministic private coordinator trace witnesses; synthetic SQLite and frames."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from pathlib import Path
import sqlite3
from typing import Any
from unittest.mock import patch

import pytest

from pycompute_guard._coordinator_dispatch import DispatchAdmission
from pycompute_guard._coordinator_files import PrincipalRegistry
from pycompute_guard._coordinator_http import FramedRequest
from pycompute_guard._coordinator_owner import CoordinatorOwner
from pycompute_guard._coordinator_protocol import (
    ErrorCode, Operation, WireError, encode_request,
)
from pycompute_guard._coordinator_schema import bootstrap_ledger, configure_writer
from pycompute_guard._coordinator_trace import (
    CoordinatorTrace, GrantTrace, TraceOutcome, TransactionTrace, WeightedTransactionTrace,
)
from pycompute_guard._coordinator_views import Readiness
from test_coordinator_owner import (
    A, B, ADMIN, NONCE, Clock, FaultConnection, Headroom, _config, _request, _row,
)

_TOKENS = {principal: f"{i:064x}".encode() for i, principal in enumerate((ADMIN, A, B), 1)}


def _admission(trace: CoordinatorTrace | None) -> DispatchAdmission:
    return DispatchAdmission(_config(), PrincipalRegistry(tuple(_TOKENS.items())),
                             clock_ns=Clock(), trace=trace)


def _acquire_frame() -> FramedRequest:
    return FramedRequest(Operation.ACQUIRE, "host:1", b"Bearer " + _TOKENS[A],
                         encode_request(_request(Operation.ACQUIRE).request))


def test_framed_receipt_owner_entry_and_confirmed_commit_are_distinct(tmp_path: Path) -> None:
    config = _config()
    with closing(sqlite3.connect(tmp_path / "ledger.db", isolation_level=None)) as db:
        bootstrap_ledger(db, config)
        samples = iter((10, 20, 30, 40, 100, 120, 150))

        def sample() -> int:
            assert not db.in_transaction  # diagnostic clocks aren't sampled in SQLite work
            return next(samples)

        trace = CoordinatorTrace(100, clock_ns=sample)
        owner = CoordinatorOwner(db, config, check_headroom=Headroom(),
                                 clock_ns=Clock(), trace=trace)
        owner.execute(_request(Operation.REGISTER))
        dispatch = _admission(trace)
        frame = _acquire_frame()
        admitted = dispatch.admit(_request(Operation.ACQUIRE).listener, frame)
        assert admitted.framed_receipt_ns == 100
        assert owner.execute(admitted).fields["state"] == "GRANTED"
        start, register, acquire = trace.snapshot()
        assert type(acquire) is TransactionTrace  # legacy event shape
        assert start.operation == "STARTUP" and start.sequence == 1
        assert start.owner_entry_ns == 10 and start.commit_confirmed_ns == 20
        assert register.operation == Operation.REGISTER
        assert register.slot_id == A.slot_id and register.expected_generation == 0
        assert register.framed_receipt_ns is None and register.owner_entry_ns == 30
        assert len(register.changes) == 3
        assert all(c.before.generation == 0 and c.after.generation == 1 for c in register.changes)
        assert acquire.outcome == TraceOutcome.COMMITTED
        assert acquire.sequence == 3 and acquire.operation == Operation.ACQUIRE
        assert (acquire.slot_id, acquire.generation, acquire.lane, acquire.seq) == (A.slot_id, 1, 1, 1)
        assert (acquire.framed_receipt_ns, acquire.owner_entry_ns, acquire.commit_confirmed_ns) == (100, 120, 150)
        assert len(acquire.changes) == 1
        delta = acquire.changes[0]
        assert (delta.slot_id, delta.project_id, delta.lane) == (A.slot_id, A.project_id, 1)
        assert (delta.before.state, delta.before.seq, delta.after.state, delta.after.seq) == ("INITIAL", 0, "GRANTED", 1)
        assert _row(db)[:3] == (delta.after.generation, delta.after.seq, delta.after.state)
        assert trace.dropped == 0
        # Trace representation excludes raw request material and credentials.
        represented = repr(trace.snapshot())
        assert NONCE not in represented and _TOKENS[A].decode() not in represented
        assert "boot_nonce" not in represented and "wait_ms" not in represented


@pytest.mark.parametrize("capacity", [100, 6])
def test_weighted_trace_orders_old_promotions_even_when_new_acquire_rejects(
    tmp_path: Path, capacity: int,
) -> None:
    legacy = _config()
    a, b = legacy.projects
    config = replace(legacy, weighted_policy=True, global_limit=2, global_queue_limit=4, projects=(
        replace(a, cap=2), replace(b, weight=3, slots=(replace(b.slots[0], lanes=3),)),
    ))
    clock = Clock()
    trace = CoordinatorTrace(capacity, clock_ns=clock)
    with closing(sqlite3.connect(tmp_path / "weighted.db", isolation_level=None)) as db:
        bootstrap_ledger(db, config)
        owner = CoordinatorOwner(db, config, check_headroom=Headroom(), clock_ns=clock, trace=trace)
        for principal in (A, B):
            owner.execute(_request(Operation.REGISTER, principal))
        for principal, project_id, slot_id, token in ((A, "a", "s1", 1), (B, "b", "s2", 2)):
            owner.execute(_request(Operation.ACQUIRE, principal))
            direct = trace.snapshot()[-1]
            assert isinstance(direct, WeightedTransactionTrace)
            assert direct.grants == (GrantTrace(project_id, slot_id, 1, 1, 1, 0, None, token, ()),)
        assert db.execute("SELECT weighted_position FROM domain").fetchone() == (3,)
        assert owner.execute(_request(Operation.ACQUIRE, A, lane=3, wait_ms=1)).fields["state"] == "QUEUED"
        for principal, lane in ((A, 2), (B, 2), (B, 3)):
            assert owner.execute(_request(Operation.ACQUIRE, principal, lane=lane,
                                          wait_ms=1000)).fields["state"] == "QUEUED"
        # A synthetic committed free-slot snapshot isolates promotion during
        # ACQUIRE. A normal COMPLETE would promote in its own transaction.
        db.execute("UPDATE lane SET state='SETTLED', reason='RETIRED', completion_origin='CLIENT' "
                   "WHERE state='GRANTED'").close()
        previous, dropped = trace.snapshot()[-1], trace.dropped
        clock.now = 1_000_000
        rejected = _request(Operation.ACQUIRE, A, seq=2)
        assert owner.execute(rejected).fields["state"] == "REJECTED"
        assert db.execute("SELECT weighted_position FROM domain").fetchone() == (2,)
        assert db.execute("SELECT slot_id,lane,state FROM lane WHERE state IN ('EXPIRED','GRANTED') "
                          "ORDER BY slot_id,lane").fetchall() == [
                              ("s1", 2, "GRANTED"), ("s1", 3, "EXPIRED"), ("s2", 2, "GRANTED"),
                          ]
        assert _row(db, lane=3, slot="s2")[2] == "QUEUED"  # B became capped after its grant.
        if capacity == 6:
            assert trace.snapshot()[-1] == previous
            assert trace.dropped == dropped + 1
        else:
            event = trace.snapshot()[-1]
            assert isinstance(event, WeightedTransactionTrace)
            assert event.outcome == TraceOutcome.COMMITTED
            assert event.grants == (
                GrantTrace("b", "s2", 1, 2, 1, clock.now, 1_000_000_000, 3, ("a", "b")),
                GrantTrace("a", "s1", 1, 2, 1, clock.now, 1_000_000_000, 1, ("a",)),
            )
        assert owner.execute(rejected).fields["state"] == "REJECTED"
        owner.tick()
        assert trace.snapshot()[-1].sequence == previous.sequence + 2
        assert db.execute("SELECT weighted_position FROM domain").fetchone() == (2,)


def test_command_promotion_expiry_tick_shutdown_and_observational_replay(tmp_path: Path) -> None:
    clock = Clock()
    trace = CoordinatorTrace(100, clock_ns=clock)
    with closing(sqlite3.connect(tmp_path / "ledger.db", isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(),
                                 clock_ns=clock, trace=trace)
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.REGISTER, B))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.ACQUIRE, B, wait_ms=1000))
        before = trace.snapshot()
        assert owner.execute(_request(Operation.READ, B)).fields["state"] == "QUEUED"
        assert owner.execute(_request(Operation.ACQUIRE, B, wait_ms=1000)).fields["state"] == "QUEUED"
        assert trace.snapshot() == before  # no fabricated new commit on replay/read
        owner.execute(_request(Operation.COMPLETE))
        promoted = trace.snapshot()[-1]
        assert promoted.operation == Operation.COMPLETE and promoted.slot_id == A.slot_id
        assert [(c.slot_id, c.before.state, c.after.state) for c in promoted.changes] == [
            (A.slot_id, "GRANTED", "SETTLED"), (B.slot_id, "QUEUED", "GRANTED"),
        ]
        assert promoted.changes[1].after.seq == 1
        assert _row(db, slot="s2")[2] == "GRANTED"
        owner.execute(_request(Operation.ACQUIRE, seq=2, wait_ms=10))
        clock.now = 10_000_000
        owner.tick()
        expired = trace.snapshot()[-1]
        assert expired.operation == "TICK" and expired.slot_id is None
        assert len(expired.changes) == 1
        assert expired.changes[0].after.state == "EXPIRED"
        assert expired.changes[0].after.seq == 2
        owner.execute(_request(Operation.ACQUIRE, seq=3, wait_ms=1000))
        # Synthetic committed input with freed capacity and an eligible queue.
        # Normal completion promotes within the same command; this fixture
        # isolates the timer's existing scheduling path.
        db.execute("UPDATE lane SET state='SETTLED', reason='RETIRED', "
                   "completion_origin='CLIENT' WHERE slot_id='s2' AND lane=1").close()
        owner.tick()
        timer_grant = trace.snapshot()[-1]
        assert timer_grant.operation == "TICK" and timer_grant.slot_id is None
        assert len(timer_grant.changes) == 1
        assert timer_grant.changes[0].after.state == "GRANTED"
        assert timer_grant.changes[0].after.seq == 3
        assert _row(db)[1:3] == (3, "GRANTED")
        owner.execute(_request(Operation.ACQUIRE, B, seq=2, wait_ms=1000))
        owner.shutdown()
        drain = trace.snapshot()[-1]
        assert drain.operation == "SHUTDOWN" and len(drain.changes) == 1
        assert drain.changes[0].slot_id == B.slot_id
        assert drain.changes[0].after.state == "CANCELLED"
        assert _row(db)[2] == "GRANTED"


def test_bounded_ring_drops_whole_large_events_and_oldest(tmp_path: Path) -> None:
    trace = CoordinatorTrace(3, clock_ns=Clock())
    with closing(sqlite3.connect(tmp_path / "ledger.db", isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(),
                                 clock_ns=Clock(), trace=trace)
        owner.execute(_request(Operation.REGISTER))  # 3 deltas + one header exceeds capacity
        assert [e.sequence for e in trace.snapshot()] == [1]
        assert trace.dropped == 1
        owner.execute(_request(Operation.ACQUIRE))  # two units
        assert [e.sequence for e in trace.snapshot()] == [1, 3]
        owner.tick()  # no lane changes
        assert [e.sequence for e in trace.snapshot()] == [3, 4]
        assert trace.dropped == 2
        for _ in range(20):
            owner.tick()
            events = trace.snapshot()
            assert sum(1 + len(e.changes) for e in events) <= 3
            assert events[-1].outcome == TraceOutcome.COMMITTED
        assert trace.dropped == 21 and [e.sequence for e in trace.snapshot()] == [22, 23, 24]
        assert _row(db)[2] == "GRANTED"
        # A trace cannot combine two owner epochs.
        with pytest.raises(ValueError, match="already bound"):
            CoordinatorOwner(db, _config(), check_headroom=Headroom(),
                             clock_ns=Clock(), trace=trace)


class RollbackFault(FaultConnection):
    failed_write = False

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        if self.failure == "after_position_write" and sql.startswith("UPDATE domain SET weighted_position"):
            super().execute(sql, parameters).close()
            raise sqlite3.OperationalError("synthetic-private-marker")
        if self.failure == "rollback":
            if sql.startswith("UPDATE lane"):
                self.failed_write = True
                raise sqlite3.OperationalError("synthetic-private-marker")
            # Do not fail the initial read-only validation snapshot rollback.
            if self.failed_write and sql == "ROLLBACK":
                raise sqlite3.OperationalError("synthetic-private-marker")
        return super().execute(sql, parameters)


@pytest.mark.parametrize(("weighted", "failure", "expected"), [
    (False, "update", TraceOutcome.PRECOMMIT_FAILED),
    (False, "rollback", TraceOutcome.ROLLBACK_UNCERTAIN),
    (False, "before_commit", TraceOutcome.COMMIT_UNCERTAIN),
    (False, "after_commit", TraceOutcome.COMMIT_UNCERTAIN),
    (True, "after_position_write", TraceOutcome.PRECOMMIT_FAILED),
    (True, "before_commit", TraceOutcome.COMMIT_UNCERTAIN),
    (True, "after_commit", TraceOutcome.COMMIT_UNCERTAIN),
])
def test_failed_attempt_has_no_commit_time_or_deltas_and_reopen_is_new_epoch(
    tmp_path: Path, weighted: bool, failure: str, expected: TraceOutcome,
) -> None:
    path = tmp_path / "ledger.db"
    config = _config()
    if weighted:
        config = replace(config, weighted_policy=True, projects=(
            config.projects[0], replace(config.projects[1], weight=2),
        ))
    trace = CoordinatorTrace(100, clock_ns=Clock())
    with closing(sqlite3.connect(path, isolation_level=None, factory=RollbackFault)) as db:
        bootstrap_ledger(db, config)
        owner = CoordinatorOwner(db, config, check_headroom=Headroom(),
                                 clock_ns=Clock(), trace=trace)
        owner.execute(_request(Operation.REGISTER))
        db.failure = failure
        with pytest.raises(WireError) as error:
            owner.execute(_request(Operation.ACQUIRE))
        assert error.value.code == ErrorCode.UNAVAILABLE
        event = trace.snapshot()[-1]
        assert event.operation == Operation.ACQUIRE and event.outcome == expected
        assert event.commit_confirmed_ns is None and not event.changes
        if weighted:
            assert isinstance(event, WeightedTransactionTrace) and not event.grants
        if failure == "after_position_write":
            assert not db.in_transaction
            assert db.execute("SELECT weighted_position FROM domain").fetchone() == (0,)
            assert _row(db)[2] == "INITIAL"
        assert "synthetic-private-marker" not in repr(event)
        assert owner.readiness == Readiness.UNAVAILABLE
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        configure_writer(db)
        reopened = CoordinatorTrace(100, clock_ns=Clock())
        owner = CoordinatorOwner(db, config, check_headroom=Headroom(),
                                 clock_ns=Clock(), trace=reopened)
        start, = reopened.snapshot()
        assert start.sequence == 1 and start.operation == "STARTUP"
        assert start.outcome == TraceOutcome.COMMITTED
        if weighted:
            assert isinstance(start, WeightedTransactionTrace) and not start.grants
            assert db.execute("SELECT weighted_position FROM domain").fetchone() == (
                2 if failure == "after_commit" else 0,
            )
        if failure == "after_commit":
            assert len(start.changes) == 1
            delta = start.changes[0]
            assert delta.before.state == delta.after.state == "GRANTED"
            assert not delta.before.uncertain and delta.after.uncertain
        else:
            assert not start.changes


def test_trace_off_and_failed_clock_and_record_do_not_change_truth(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "off.db", isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        with patch.object(CoordinatorTrace, "sample_ns", side_effect=AssertionError) as sample:
            owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
            owner.execute(_request(Operation.REGISTER))
            admitted = _admission(None).admit(_request(Operation.ACQUIRE).listener, _acquire_frame())
            assert admitted.framed_receipt_ns is None
            assert owner.execute(admitted).fields["state"] == "GRANTED"
            sample.assert_not_called()

    def bad_clock() -> int:
        raise RuntimeError("private-clock-error")

    with closing(sqlite3.connect(tmp_path / "on.db", isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        trace = CoordinatorTrace(100, clock_ns=bad_clock)
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock(), trace=trace)
        owner.execute(_request(Operation.REGISTER))
        dispatch = _admission(trace)
        frame = _acquire_frame()
        with pytest.raises(WireError) as error:
            dispatch.admit(_request(Operation.ACQUIRE).listener,
                           replace(frame, authorization=b"Bearer invalid"))
        assert error.value.code is ErrorCode.UNAUTHENTICATED
        assert len(trace.snapshot()) == 2  # listener records no history
        admitted = dispatch.admit(_request(Operation.ACQUIRE).listener, frame)
        assert owner.execute(admitted).fields["state"] == "GRANTED"
        event = trace.snapshot()[-1]
        assert event.outcome == TraceOutcome.COMMITTED
        assert event.framed_receipt_ns is event.owner_entry_ns is event.commit_confirmed_ns is None
        assert "private-clock-error" not in repr(trace.snapshot())
        # A trace allocation/construction fault after commit drops the
        # entire trace record, not the successful committed response.
        with patch("pycompute_guard._coordinator_trace.LaneTraceChange", side_effect=MemoryError):
            assert owner.execute(_request(Operation.COMPLETE)).fields["state"] == "SETTLED"
        assert _row(db)[2] == "SETTLED" and owner.readiness == Readiness.READY
        assert trace.dropped == 1
        owner.tick()
        assert [e.sequence for e in trace.snapshot()] == [1, 2, 3, 5]
