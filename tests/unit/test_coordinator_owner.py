"""Deterministic serialized owner witnesses over synthetic SQLite files only."""
from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
import sqlite3
from typing import Any

import pytest

from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_dispatch import AuthenticatedRequest
from pycompute_guard._coordinator_files import Principal
from pycompute_guard._coordinator_owner import CoordinatorOwner
from pycompute_guard._coordinator_protocol import (
    ROUTES, ErrorCode, Listener, Operation, Request, WireError, build_request,
)
from pycompute_guard._coordinator_schema import (
    MAX_RANK, MAX_SEQUENCE, LedgerError, bootstrap_ledger, configure_writer,
    validate_ledger,
)
from pycompute_guard._coordinator_views import Readiness

DOMAIN = "0" * 32
NONCE = "1" * 32
OTHER = "2" * 32
A = Principal("s1", "a", "s1")
B = Principal("s2", "b", "s2")
ADMIN = Principal("op")


def _config() -> CoordinatorConfig:
    return CoordinatorConfig(
        schema_version=1, domain_id=DOMAIN, state_dir="/state", global_limit=1,
        global_queue_limit=3, admin=AdminConfig(id="op", credential_file="/secrets/op"),
        transport=TransportConfig(tls_cert_file="/cert", tls_key_file="/key",
                                  acquire_authorities=("host:1",), observe_authorities=("host:2",),
                                  settlement_authorities=("host:3",)),
        projects=(
            ProjectConfig(id="a", cap=1, queue_limit=3, slots=(
                SlotConfig(id="s1", lanes=3, queue_limit=3, credential_file="/secrets/s1"),)),
            ProjectConfig(id="b", cap=1, queue_limit=2, slots=(
                SlotConfig(id="s2", lanes=2, queue_limit=2, credential_file="/secrets/s2"),)),
        ),
    )


def _request(operation: Operation, principal: Principal = A, **kwargs: object) -> AuthenticatedRequest:
    fields: dict[str, object] = {"domain_id": DOMAIN}
    if operation == Operation.REGISTER:
        fields.update(expected_generation=0, boot_nonce=NONCE)
    if operation in (Operation.ACQUIRE, Operation.READ, Operation.CANCEL, Operation.COMPLETE, Operation.CLOSE):
        fields.update(generation=1, boot_nonce=NONCE)
    if operation in (Operation.ACQUIRE, Operation.READ, Operation.CANCEL, Operation.COMPLETE):
        fields.update(lane=1, seq=1)
    if operation == Operation.ACQUIRE:
        fields["wait_ms"] = 0
    if operation == Operation.COMPLETE:
        fields["reason"] = "RETIRED"
    if operation == Operation.STATUS:
        fields.update(slot_id=None, after_lane=0, limit=8)
    if operation == Operation.PROJECTS:
        fields.update(after=0, limit=8)
    return AuthenticatedRequest(principal, build_request(operation, {**fields, **kwargs}),
                                ROUTES[operation].listener)


@dataclass
class Clock:
    now: int = 0
    samples: int = 0

    def __call__(self) -> int:
        self.samples += 1
        return self.now


@dataclass
class Headroom:
    fail: bool = False
    calls: int = 0

    def __call__(self) -> None:
        self.calls += 1
        if self.fail:
            raise OSError("injected private path")


@contextmanager
def _owner(path: Path, *, clock: Clock | None = None,
           headroom: Headroom | None = None) -> Iterator[tuple[sqlite3.Connection, CoordinatorOwner]]:
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        yield db, CoordinatorOwner(db, _config(), check_headroom=headroom or Headroom(),
                                   clock_ns=clock or Clock())


def _error(owner: CoordinatorOwner, code: ErrorCode, operation: Operation,
           principal: Principal = A, **kwargs: object) -> None:
    with pytest.raises(WireError) as info:
        owner.execute(_request(operation, principal, **kwargs))
    assert info.value.code == code


def _row(db: sqlite3.Connection, lane: int = 1, slot: str = "s1") -> tuple[object, ...]:
    return db.execute(
        "SELECT generation,seq,state,wait_ms,reason,uncertain,completion_origin FROM lane "
        "WHERE slot_id=? AND lane=?", (slot, lane)).fetchone()


def _account(db: sqlite3.Connection, grants: int, queues: int) -> None:
    # Independent readback of every committed bound, not owner counts alone.
    assert not db.in_transaction
    assert db.execute("SELECT count(*) FROM lane WHERE state='GRANTED'").fetchone() == (grants,)
    assert db.execute("SELECT count(*) FROM lane WHERE state='QUEUED'").fetchone() == (queues,)
    validate_ledger(db, _config())


def test_c02_registration_cas_generation_and_lane_highwater_100(tmp_path: Path) -> None:
    with _owner(tmp_path / "ledger.db") as (db, owner):
        for i in range(100):
            nonce = f"{i+1:032x}"
            alternative = f"{i+101:032x}"
            # Alternating order deterministically witnesses either contender
            # installing a unique generation before its duplicate and rival.
            if i % 2:
                nonce, alternative = alternative, nonce
            reg = _request(Operation.REGISTER, expected_generation=i, boot_nonce=nonce)
            assert owner.execute(reg).fields["generation"] == i + 1
            assert owner.execute(reg).fields["status"] == "ACTIVE"
            _error(owner, ErrorCode.CONFLICT, Operation.REGISTER,
                   expected_generation=i, boot_nonce=alternative)
            assert _row(db) == (i + 1, 0, "INITIAL", None, None, 0, None)
            session = {"generation": i+1, "boot_nonce": nonce}
            if i:
                _error(owner, ErrorCode.STALE, Operation.READ, generation=i, boot_nonce=nonce)
            _error(owner, ErrorCode.CONFLICT, Operation.ACQUIRE, seq=2, **session)
            acquire = _request(Operation.ACQUIRE, **session)
            assert owner.execute(acquire).fields["state"] == "GRANTED"
            assert owner.execute(acquire).fields["state"] == "GRANTED"
            _error(owner, ErrorCode.CONFLICT, Operation.ACQUIRE, wait_ms=1, **session)
            _error(owner, ErrorCode.CONFLICT, Operation.CLOSE, **session)
            _account(db, 1, 0)
            assert owner.execute(_request(Operation.COMPLETE, **session)).fields["state"] == "SETTLED"
            assert owner.execute(_request(Operation.CLOSE, **session)).fields["status"] == "CLOSED"
            assert owner.execute(reg).fields["status"] == "CLOSED"
            assert owner.execute(_request(Operation.READ, seq=2, **session)).fields["state"] == "UNSEEN_NEXT"
            _error(owner, ErrorCode.CONFLICT, Operation.CANCEL, seq=2, **session)
            _error(owner, ErrorCode.CONFLICT, Operation.ACQUIRE, seq=2, **session)
            _error(owner, ErrorCode.CONFLICT, Operation.REGISTER,
                   expected_generation=i+1, boot_nonce=nonce)
            _account(db, 0, 0)


def test_c02_c03_identical_registration_and_current_acquire_replay_100(tmp_path: Path) -> None:
    clock, headroom = Clock(), Headroom()
    with _owner(tmp_path / "ledger.db", clock=clock, headroom=headroom) as (db, owner):
        reg = _request(Operation.REGISTER)
        registered = owner.execute(reg)
        assert registered.fields["generation"] == 1 and registered.fields["status"] == "ACTIVE"
        owner.execute(_request(Operation.REGISTER, B, boot_nonce=OTHER))
        acquire = _request(Operation.ACQUIRE)
        queued = _request(Operation.ACQUIRE, B, boot_nonce=OTHER, wait_ms=1000)
        grant_result, queue_result = owner.execute(acquire), owner.execute(queued)
        assert grant_result.fields["state"] == "GRANTED"
        assert queue_result.fields["state"] == "QUEUED"
        assert _row(db) == (1, 1, "GRANTED", 0, None, 0, None)
        assert _row(db, slot="s2") == (1, 1, "QUEUED", 1000, None, 0, None)
        _account(db, 1, 1)
        committed = validate_ledger(db, _config())
        changes, samples, checks = db.total_changes, clock.samples, headroom.calls
        # Retry each exact identity, including the same nonce CAS and both
        # charged/queued current lane sequences, without new ledger work.
        for _ in range(100):
            for request, expected in ((reg, registered), (acquire, grant_result),
                                      (queued, queue_result)):
                assert owner.execute(request) == expected
                assert validate_ledger(db, _config()) == committed
                assert (db.total_changes, clock.samples, headroom.calls) == (changes, samples, checks)
                _account(db, 1, 1)
        _error(owner, ErrorCode.CONFLICT, Operation.REGISTER, boot_nonce=OTHER)
        _error(owner, ErrorCode.CONFLICT, Operation.ACQUIRE, wait_ms=1)
        _error(owner, ErrorCode.CONFLICT, Operation.ACQUIRE, B, boot_nonce=OTHER, wait_ms=999)
        assert validate_ledger(db, _config()) == committed
        assert (db.total_changes, clock.samples, headroom.calls) == (changes, samples, checks)
        owner.execute(_request(Operation.COMPLETE))
        assert _row(db, slot="s2") == (1, 1, "GRANTED", 1000, None, 0, None)
        _account(db, 1, 0)
        owner.execute(_request(Operation.COMPLETE, B, boot_nonce=OTHER))
        _account(db, 0, 0)


def test_c03_seal_and_cancel_promotion_races_100_each_order(tmp_path: Path) -> None:
    with _owner(tmp_path / "ledger.db") as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.REGISTER, B))
        for seq in range(1, 201):
            # CANCEL first, then delayed ACQUIRE with any valid wait; READ
            # observes preceding history but cannot itself acknowledge a seal.
            unseen = owner.execute(_request(Operation.READ, lane=3, seq=seq))
            assert unseen.fields["state"] == "UNSEEN_NEXT"
            assert unseen.fields["prior"] == {
                "seq": seq-1, "state": "INITIAL" if seq == 1 else "CANCELLED",
                "wait_ms": None, "reason": None if seq == 1 else "SEALED_UNSEEN",
                "uncertain": False, "origin": None,
            }
            assert owner.execute(_request(Operation.CANCEL, lane=3, seq=seq)).fields["reason"] == "SEALED_UNSEEN"
            for wait in (0, 2000, 30000):
                assert owner.execute(_request(Operation.ACQUIRE, lane=3, seq=seq,
                                              wait_ms=wait)).fields["reason"] == "SEALED_UNSEEN"

            # ACQUIRE first, cancellation cannot revoke a charged grant.
            assert owner.execute(_request(Operation.ACQUIRE, seq=seq)).fields["state"] == "GRANTED"
            assert owner.execute(_request(Operation.CANCEL, seq=seq)).fields["state"] == "GRANTED"
            assert owner.execute(_request(Operation.ACQUIRE, B, seq=seq,
                                          wait_ms=1000)).fields["state"] == "QUEUED"
            _account(db, 1, 1)
            # Alternate winner for B's queued cancellation vs. promotion.
            if seq % 2:
                assert owner.execute(_request(Operation.CANCEL, B, seq=seq)).fields["reason"] == "CLIENT_CANCELLED"
                owner.execute(_request(Operation.COMPLETE, seq=seq))
                _account(db, 0, 0)
            else:
                owner.execute(_request(Operation.COMPLETE, seq=seq))
                assert owner.execute(_request(Operation.CANCEL, B, seq=seq)).fields["state"] == "GRANTED"
                _account(db, 1, 0)
                owner.execute(_request(Operation.COMPLETE, B, seq=seq))
            _account(db, 0, 0)


def test_c04_completion_identical_reason_once_100(tmp_path: Path) -> None:
    with _owner(tmp_path / "ledger.db") as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.REGISTER, B))
        for seq in range(1, 101):
            if seq > 1:
                _error(owner, ErrorCode.CONFLICT, Operation.COMPLETE, seq=seq)
            owner.execute(_request(Operation.ACQUIRE, seq=seq))
            owner.execute(_request(Operation.ACQUIRE, B, seq=seq, wait_ms=1000))
            first = owner.execute(_request(Operation.COMPLETE, seq=seq))
            assert first.fields["origin"] == "CLIENT"
            _account(db, 1, 0)
            assert _row(db, slot="s2")[2] == "GRANTED"
            assert owner.execute(_request(Operation.COMPLETE, seq=seq)) == first
            _error(owner, ErrorCode.CONFLICT, Operation.COMPLETE, seq=seq, reason="NOT_SUBMITTED")
            if seq > 1:
                _error(owner, ErrorCode.STALE, Operation.COMPLETE, seq=seq-1)
            _account(db, 1, 0)
            assert _row(db, slot="s2")[2] == "GRANTED"
            owner.execute(_request(Operation.COMPLETE, B, seq=seq, reason="GENERATION_TERMINATED"))
            _account(db, 0, 0)


def test_c04_committed_completion_replay_across_restart_and_lane_advance_100(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    complete = _request(Operation.COMPLETE)
    with _owner(path) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.REGISTER, B, boot_nonce=OTHER))
        assert owner.execute(_request(Operation.ACQUIRE)).fields["state"] == "GRANTED"
        assert owner.execute(_request(Operation.ACQUIRE, B, boot_nonce=OTHER,
                                      wait_ms=1000)).fields["state"] == "QUEUED"
        _account(db, 1, 1)
        # Model a reply lost at the owner boundary: the test observer retains
        # the result as an oracle, but the client retries the original request.
        first = owner.execute(complete)
        assert first.fields["state"] == "SETTLED"
        assert first.fields["reason"] == "RETIRED" and first.fields["origin"] == "CLIENT"
        assert _row(db) == (1, 1, "SETTLED", 0, "RETIRED", 0, "CLIENT")
        assert _row(db, slot="s2") == (1, 1, "GRANTED", 1000, None, 0, None)
        _account(db, 1, 0)
        committed = validate_ledger(db, _config())

    # Close the first connection and reopen the same initialized file. Startup
    # must reconcile B's already promoted grant, never undo A's settlement.
    clock, headroom = Clock(), Headroom()
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        configure_writer(db)
        assert validate_ledger(db, _config()) == committed
        owner = CoordinatorOwner(db, _config(), check_headroom=headroom, clock_ns=clock)
        assert owner.readiness == Readiness.READY
        recovered = replace(committed, lanes=tuple(
            replace(row, uncertain=1) if row.slot_id == "s2" and row.lane == 1 else row
            for row in committed.lanes
        ))
        assert validate_ledger(db, _config()) == recovered
        _account(db, 1, 0)
        changes, samples, checks = db.total_changes, clock.samples, headroom.calls
        for _ in range(100):
            assert owner.execute(complete) == first
            assert validate_ledger(db, _config()) == recovered
            assert (db.total_changes, clock.samples, headroom.calls) == (changes, samples, checks)
            _account(db, 1, 0)
        _error(owner, ErrorCode.CONFLICT, Operation.COMPLETE, reason="NOT_SUBMITTED")
        _error(owner, ErrorCode.DENIED, Operation.COMPLETE, Principal("s1", "b", "s1"))
        _error(owner, ErrorCode.CONFLICT, Operation.COMPLETE, B)  # A's nonce is not B's
        _error(owner, ErrorCode.STALE, Operation.COMPLETE, generation=2)
        _error(owner, ErrorCode.CONFLICT, Operation.COMPLETE, seq=2)
        assert validate_ledger(db, _config()) == recovered
        assert (db.total_changes, clock.samples, headroom.calls) == (changes, samples, checks)

        # B settles its own retained grant and A advances the same lane. Keep
        # B queued again so a duplicate release would visibly promote it.
        assert owner.execute(_request(Operation.COMPLETE, B, boot_nonce=OTHER,
                                      reason="GENERATION_TERMINATED")).fields["state"] == "SETTLED"
        _account(db, 0, 0)
        assert owner.execute(_request(Operation.ACQUIRE, seq=2)).fields["state"] == "GRANTED"
        assert owner.execute(_request(Operation.ACQUIRE, B, boot_nonce=OTHER, seq=2,
                                      wait_ms=1000)).fields["state"] == "QUEUED"
        assert _row(db) == (1, 2, "GRANTED", 0, None, 0, None)
        assert _row(db, slot="s2") == (1, 2, "QUEUED", 1000, None, 0, None)
        _account(db, 1, 1)
        advanced = validate_ledger(db, _config())
        changes, samples, checks = db.total_changes, clock.samples, headroom.calls
        for _ in range(100):
            with pytest.raises(WireError) as info:
                owner.execute(complete)
            assert info.value.code == ErrorCode.STALE
            assert validate_ledger(db, _config()) == advanced
            assert (db.total_changes, clock.samples, headroom.calls) == (changes, samples, checks)
            _account(db, 1, 1)
        assert owner.readiness == Readiness.READY
        assert owner.execute(_request(Operation.COMPLETE, seq=2)).fields["state"] == "SETTLED"
        assert _row(db, slot="s2") == (1, 2, "GRANTED", 1000, None, 0, None)
        _account(db, 1, 0)
        owner.execute(_request(Operation.COMPLETE, B, boot_nonce=OTHER, seq=2))
        _account(db, 0, 0)


def test_invalid_duplicate_reads_do_not_expire_or_promote(tmp_path: Path) -> None:
    clock, headroom = Clock(), Headroom()
    with _owner(tmp_path / "ledger.db", clock=clock, headroom=headroom) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        queued = _request(Operation.ACQUIRE, lane=2, wait_ms=1)
        owner.execute(queued)
        clock.now += 1_000_000
        commands: list[str] = []
        db.set_trace_callback(commands.append)
        samples, checks = clock.samples, headroom.calls
        assert owner.execute(queued).fields["state"] == "QUEUED"
        assert owner.execute(_request(Operation.READ, lane=2)).fields["state"] == "QUEUED"
        assert owner.execute(_request(Operation.CANCEL)).fields["state"] == "GRANTED"
        _error(owner, ErrorCode.CONFLICT, Operation.COMPLETE, lane=2)
        _error(owner, ErrorCode.INVALID_REQUEST, Operation.ACQUIRE, lane=4)
        _error(owner, ErrorCode.DENIED, Operation.READ, Principal("s1", "b", "s1"))
        _error(owner, ErrorCode.DENIED, Operation.STATUS, Principal("wrong"))
        _error(owner, ErrorCode.DENIED, Operation.PROJECTS)
        _error(owner, ErrorCode.DENIED, Operation.READ, domain_id="a" * 32)
        with pytest.raises(WireError, match="UNKNOWN_OPERATION"):
            owner.execute(replace(queued, listener=Listener.OBSERVE))
        # Forged schema envelope bypasses Request constructor, but owner
        # reconstructs and validates fields before touching durable state.
        bad = object.__new__(Request)
        object.__setattr__(bad, "operation", Operation.CANCEL)
        object.__setattr__(bad, "fields", {**_request(Operation.CANCEL).request.fields, "seq": True})
        with pytest.raises(WireError, match="INVALID_REQUEST"):
            owner.execute(AuthenticatedRequest(A, bad, Listener.SETTLEMENT))
        assert clock.samples == samples and headroom.calls == checks
        assert all(not sql.startswith(("UPDATE", "BEGIN IMMEDIATE", "COMMIT")) for sql in commands)
        status = owner.execute(_request(Operation.STATUS, ADMIN))
        assert status.fields["active"] == 1 and status.fields["queued"] == 1
        assert status.fields["oldest_queue_age_ms"] == 1
        assert owner.execute(_request(Operation.PROJECTS, ADMIN)).fields["items"]
        assert _row(db, 2)[2] == "QUEUED"
        owner.tick()
        assert _row(db, 2)[2:5] == ("EXPIRED", 1, "QUEUE_DEADLINE")
        _account(db, 1, 0)


def test_fenced_reconciliation_and_startup_from_fixture(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    with _owner(path) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        # Synthetic pre-existing fence fixture for startup reconciliation.
        db.execute("UPDATE slot SET status='FENCED' WHERE slot_id='s1'")
        db.execute("UPDATE lane SET uncertain=1 WHERE slot_id='s1' AND state='GRANTED'")
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        configure_writer(db)
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
        assert owner.execute(_request(Operation.REGISTER)).fields["status"] == "FENCED"
        assert owner.execute(_request(Operation.ACQUIRE)).fields["registration_status"] == "FENCED"
        _error(owner, ErrorCode.CONFLICT, Operation.ACQUIRE, lane=2)
        assert owner.execute(_request(Operation.CANCEL, lane=2)).fields["reason"] == "SEALED_UNSEEN"
        assert owner.execute(_request(Operation.FENCE, ADMIN, slot_id="s1", generation=1)).fields["status"] == "FENCED"
        _error(owner, ErrorCode.CONFLICT, Operation.RECOVER, ADMIN, slot_id="s1", generation=1,
               charged=[], evidence_ref="verified")
        _error(owner, ErrorCode.INVALID_REQUEST, Operation.RECOVER, ADMIN, slot_id="s1", generation=1,
               charged=[{"lane": 4, "seq": 1}], evidence_ref="verified")
        assert owner.execute(_request(Operation.COMPLETE)).fields["state"] == "SETTLED"
        assert owner.execute(_request(Operation.CLOSE)).fields["status"] == "CLOSED"


def test_reopen_and_shutdown_no_promotion_preserve_charge_and_cursor(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    headroom = Headroom()
    with _owner(path) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.REGISTER, B))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.ACQUIRE, B, wait_ms=1000))
        cursor = validate_ledger(db, _config()).domain.project_cursor
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        configure_writer(db)
        owner = CoordinatorOwner(db, _config(), check_headroom=headroom, clock_ns=Clock())
        assert owner.readiness == Readiness.READY
        assert _row(db) == (1, 1, "GRANTED", 0, None, 1, None)
        assert _row(db, slot="s2")[2:5] == ("CANCELLED", 1000, "RESTART")
        assert validate_ledger(db, _config()).domain.project_cursor == cursor
        assert headroom.calls == 0
        owner.execute(_request(Operation.ACQUIRE, B, seq=2, wait_ms=1000))
        owner.shutdown()
        assert owner.readiness == Readiness.DRAINING
        assert _row(db, slot="s2")[2:5] == ("CANCELLED", 1000, "SHUTDOWN")
        _error(owner, ErrorCode.UNAVAILABLE, Operation.ACQUIRE, lane=2)
        assert owner.execute(_request(Operation.STATUS, ADMIN)).fields["readiness"] == "DRAINING"
        owner.execute(_request(Operation.COMPLETE))
        owner.tick()
        assert owner.execute(_request(Operation.CANCEL, lane=2)).fields["reason"] == "SEALED_UNSEEN"
        owner.shutdown()
        _account(db, 0, 0)


def test_headroom_failure_during_promotion_rolls_back_settlement(tmp_path: Path) -> None:
    headroom = Headroom()
    with _owner(tmp_path / "ledger.db", headroom=headroom) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.ACQUIRE, lane=2, wait_ms=1000))
        saved = validate_ledger(db, _config())
        headroom.fail = True
        _error(owner, ErrorCode.UNAVAILABLE, Operation.COMPLETE)
        assert owner.readiness == Readiness.UNAVAILABLE
        assert validate_ledger(db, _config()) == saved
        headroom.fail = False
        _error(owner, ErrorCode.UNAVAILABLE, Operation.COMPLETE)
        _account(db, 1, 1)


@pytest.mark.parametrize("now,wait", [(True, 0), (MAX_RANK+1, 0), (MAX_RANK, 1), (-1, 0)])
def test_invalid_admission_clock_freezes_without_sequence_advance(tmp_path: Path, now: int, wait: int) -> None:
    clock = Clock()
    with _owner(tmp_path / "ledger.db", clock=clock) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.COMPLETE))
        snapshot = validate_ledger(db, _config())
        clock.now = now
        _error(owner, ErrorCode.UNAVAILABLE, Operation.ACQUIRE, seq=2, wait_ms=wait)
        assert owner.readiness == Readiness.UNAVAILABLE
        assert validate_ledger(db, _config()) == snapshot


def test_invalid_promotion_clock_and_thread_confinement(tmp_path: Path) -> None:
    clock = Clock()
    with _owner(tmp_path / "ledger.db", clock=clock) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.ACQUIRE, lane=2, wait_ms=1000))
        with ThreadPoolExecutor(max_workers=1) as pool:
            with pytest.raises(WireError, match="UNAVAILABLE"):
                pool.submit(owner.execute, _request(Operation.COMPLETE)).result(timeout=5)
        assert owner.readiness == Readiness.READY
        clock.now = -1
        _error(owner, ErrorCode.UNAVAILABLE, Operation.COMPLETE)
        _account(db, 1, 1)
        assert owner.readiness == Readiness.UNAVAILABLE


class FaultConnection(sqlite3.Connection):
    failure: str | None = None

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        if self.failure == "before_commit" and sql == "COMMIT":
            raise sqlite3.OperationalError("injected")
        if self.failure == "after_commit" and sql == "COMMIT":
            super().execute(sql, parameters).close()
            raise sqlite3.OperationalError("injected")
        if self.failure == "update" and sql.startswith("UPDATE lane"):
            raise sqlite3.OperationalError("injected")
        return super().execute(sql, parameters)


@pytest.mark.parametrize("failure", ["update", "before_commit", "after_commit"])
def test_fault_transaction_no_success_and_reopen(tmp_path: Path, failure: str) -> None:
    path = tmp_path / "ledger.db"
    with closing(sqlite3.connect(path, isolation_level=None, factory=FaultConnection)) as db:
        bootstrap_ledger(db, _config())
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
        owner.execute(_request(Operation.REGISTER))
        db.failure = failure
        _error(owner, ErrorCode.UNAVAILABLE, Operation.ACQUIRE)
        assert owner.readiness == Readiness.UNAVAILABLE
        db.failure = None
        _error(owner, ErrorCode.UNAVAILABLE, Operation.READ)
        if failure == "before_commit":
            # Possible commit exception: owner did not attempt rollback.
            assert db.in_transaction
        if failure == "update":
            assert not db.in_transaction
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        configure_writer(db)
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
        result = owner.execute(_request(Operation.READ))
        if failure == "after_commit":
            assert result.fields["state"] == "GRANTED" and result.fields["uncertain"] is True
        else:
            assert result.fields["state"] == "UNSEEN_NEXT"


def test_exhausted_generation_and_sequence_no_wrap(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    with _owner(path) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.CANCEL))
        owner.execute(_request(Operation.CLOSE))
        db.execute("BEGIN IMMEDIATE")
        db.execute("UPDATE slot SET generation=? WHERE slot_id='s1'", (MAX_SEQUENCE,))
        db.execute("UPDATE lane SET generation=? WHERE slot_id='s1'", (MAX_SEQUENCE,))
        db.execute("UPDATE lane SET seq=? WHERE slot_id='s1' AND lane=1", (MAX_SEQUENCE,))
        db.execute("COMMIT")
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        configure_writer(db)
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
        saved = validate_ledger(db, _config())
        _error(owner, ErrorCode.CONFLICT, Operation.REGISTER,
               expected_generation=MAX_SEQUENCE, boot_nonce=OTHER)
        assert owner.execute(_request(Operation.CANCEL, generation=MAX_SEQUENCE,
                                      seq=MAX_SEQUENCE)).fields["state"] == "CANCELLED"
        assert validate_ledger(db, _config()) == saved


def test_invalid_committed_ledger_freezes_before_read_or_mutation(tmp_path: Path) -> None:
    with _owner(tmp_path / "ledger.db") as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        db.execute("UPDATE project SET cap=2 WHERE project_id='a'")
        _error(owner, ErrorCode.UNAVAILABLE, Operation.READ)
        _error(owner, ErrorCode.UNAVAILABLE, Operation.ACQUIRE)
        assert owner.readiness == Readiness.UNAVAILABLE
        assert _row(db)[2] == "INITIAL"


def test_startup_never_serves_failed_validation(tmp_path: Path) -> None:
    path = tmp_path / "bad.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        db.execute("UPDATE project SET cap=2 WHERE project_id='a'")
        with pytest.raises(LedgerError):
            CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
        assert _row(db)[2] == "INITIAL"


def test_signed_clock_and_selection_deadline(tmp_path: Path) -> None:
    path = tmp_path / "ledger.db"
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        bootstrap_ledger(db, _config())
        samples = iter((-2_000_000, -1_000_000))
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=lambda: next(samples))
        owner.execute(_request(Operation.REGISTER))
        assert owner.execute(_request(Operation.ACQUIRE, wait_ms=1)).fields["reason"] == "QUEUE_DEADLINE"
        _account(db, 0, 0)


def test_rank_rebase_order_persisted_and_fifo(tmp_path: Path) -> None:
    with _owner(tmp_path / "ledger.db") as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.ACQUIRE, lane=2, wait_ms=1000))
        # Test-only synthetic committed high-rank injection, simulating
        # otherwise impractically long FIFO rank advancement.
        db.execute("UPDATE lane SET rank=? WHERE slot_id='s1' AND lane=2", (MAX_RANK,))
        owner.execute(_request(Operation.ACQUIRE, lane=3, wait_ms=1000))
        assert db.execute("SELECT lane,rank FROM lane WHERE state='QUEUED' ORDER BY rank").fetchall() == [(2, 1), (3, 2)]
        owner.execute(_request(Operation.COMPLETE))
        assert _row(db, 2)[2] == "GRANTED" and _row(db, 3)[2] == "QUEUED"
        owner.execute(_request(Operation.COMPLETE, lane=2))
        assert _row(db, 3)[2] == "GRANTED"
        _account(db, 1, 0)


def test_invalid_diagnostic_clock_freezes_without_expiry(tmp_path: Path) -> None:
    clock = Clock()
    with _owner(tmp_path / "ledger.db", clock=clock) as (db, owner):
        owner.execute(_request(Operation.REGISTER))
        owner.execute(_request(Operation.ACQUIRE))
        owner.execute(_request(Operation.ACQUIRE, lane=2, wait_ms=1000))
        clock.now = -1
        _error(owner, ErrorCode.UNAVAILABLE, Operation.STATUS, ADMIN)
        assert owner.readiness == Readiness.UNAVAILABLE
        _account(db, 1, 1)


class MismatchConnection(sqlite3.Connection):
    corrupt_plan: bool = False

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        cursor = super().execute(sql, parameters)
        if self.corrupt_plan and sql.startswith("UPDATE lane"):
            # Inject a different *valid* durable state than what was proposed.
            # Constraint, count and integrity checks alone would allow it.
            super().execute("UPDATE lane SET wait_ms=1 WHERE slot_id='s1' AND lane=1").close()
        return cursor


def test_proposed_snapshot_mismatch_aborts_before_commit(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db", isolation_level=None, factory=MismatchConnection)) as db:
        bootstrap_ledger(db, _config())
        owner = CoordinatorOwner(db, _config(), check_headroom=Headroom(), clock_ns=Clock())
        owner.execute(_request(Operation.REGISTER))
        saved = validate_ledger(db, _config())
        db.corrupt_plan = True
        _error(owner, ErrorCode.UNAVAILABLE, Operation.ACQUIRE)
        assert owner.readiness == Readiness.UNAVAILABLE
        assert validate_ledger(db, _config()) == saved
