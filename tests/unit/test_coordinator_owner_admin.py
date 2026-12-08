"""Serialized admin decisions over synthetic ledgers and attested evidence only.

The evidence reference is not actual containment verification; no workloads,
process discovery, external services or OS process-control actions are used.
"""
from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
import hashlib
import json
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
    ROUTES, ErrorCode, Operation, Result, WireError, build_request,
)
from pycompute_guard._coordinator_schema import (
    MAX_SEQUENCE, LedgerSnapshot, bootstrap_ledger, configure_writer, validate_ledger,
)
from pycompute_guard._coordinator_trace import CoordinatorTrace, TraceOutcome
from pycompute_guard._coordinator_views import Readiness

DOMAIN = "a" * 32
NONCE = "b" * 32
NEXT_NONCE = "c" * 32
ADMIN = Principal("operator")
A1 = Principal("a1", "a", "a1")
A2 = Principal("a2", "a", "a2")
B = Principal("b1", "b", "b1")
EVIDENCE = "synthetic-containment:1"
MS = 1_000_000


def _config(limit: int = 1, *, lanes: int = 3) -> CoordinatorConfig:
    def slot(slot_id: str, count: int) -> SlotConfig:
        return SlotConfig(id=slot_id, lanes=count, queue_limit=count,
                          credential_file=f"/secrets/{slot_id}")

    return CoordinatorConfig(
        schema_version=1, domain_id=DOMAIN, state_dir="/state",
        global_limit=limit, global_queue_limit=lanes+6,
        admin=AdminConfig(id=ADMIN.principal_id, credential_file="/secrets/operator"),
        transport=TransportConfig(tls_cert_file="/cert", tls_key_file="/key",
                                  acquire_authorities=("localhost:1",),
                                  observe_authorities=("localhost:2",),
                                  settlement_authorities=("localhost:3",)),
        projects=(
            ProjectConfig(id="a", cap=limit, queue_limit=lanes+3,
                          slots=(slot("a1", lanes), slot("a2", 3))),
            ProjectConfig(id="b", cap=limit, queue_limit=3, slots=(slot("b1", 3),)),
        ),
    )


def _request(operation: Operation, principal: Principal, **kwargs: object) -> AuthenticatedRequest:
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
    if operation in (Operation.FENCE, Operation.RECOVER):
        fields.update(slot_id="a1", generation=1)
    if operation == Operation.RECOVER:
        fields.update(charged=[{"lane": 1, "seq": 1}], evidence_ref=EVIDENCE)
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

    def __call__(self) -> None:
        if self.fail:
            raise OSError("fixture headroom")


class FaultConnection(sqlite3.Connection):
    failure: str | None = None

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        if self.failure == "before_commit" and sql == "COMMIT":
            raise sqlite3.OperationalError("fixture commit")
        if self.failure == "after_commit" and sql == "COMMIT":
            super().execute(sql, parameters).close()
            raise sqlite3.OperationalError("fixture commit")
        if self.failure == "lane_write" and sql.startswith("UPDATE lane"):
            raise sqlite3.OperationalError("fixture write")
        if self.failure == "receipt_write" and sql.startswith("INSERT INTO latest_admin_recovery"):
            raise sqlite3.OperationalError("fixture write")
        return super().execute(sql, parameters)


class Ledger:
    def __init__(self, db: FaultConnection, config: CoordinatorConfig) -> None:
        self.db, self.config = db, config
        self.clock = Clock()
        self.audit_clock = Clock(now=123456789)
        self.headroom = Headroom()
        self.trace = CoordinatorTrace(2048, clock_ns=lambda: self.clock.now)
        self.owner = CoordinatorOwner(db, config, check_headroom=self.headroom,
                                      clock_ns=self.clock, wall_clock_ms=self.audit_clock,
                                      trace=self.trace)

    def snapshot(self) -> LedgerSnapshot:
        return validate_ledger(self.db, self.config)

    def row(self, slot: str, lane: int = 1) -> tuple[object, ...]:
        return self.db.execute(
            "SELECT generation,seq,state,wait_ms,reason,completion_origin,uncertain "
            "FROM lane WHERE slot_id=? AND lane=?", (slot, lane),
        ).fetchone()

    def call(self, operation: Operation, principal: Principal = A1, **kwargs: object) -> Result:
        return self.owner.execute(_request(operation, principal, **kwargs))

    def register(self, *principals: Principal) -> None:
        for principal in principals:
            assert self.call(Operation.REGISTER, principal).fields["status"] == "ACTIVE"

    def fence(self, **kwargs: object) -> Result:
        return self.call(Operation.FENCE, ADMIN, **kwargs)

    def recover(self, **kwargs: object) -> Result:
        return self.call(Operation.RECOVER, ADMIN, **kwargs)

    def error(self, code: ErrorCode, operation: Operation, principal: Principal = ADMIN,
              **kwargs: object) -> None:
        before = self.snapshot()
        trace_before = self.trace.snapshot()
        clocks = (self.clock.samples, self.audit_clock.samples)
        with pytest.raises(WireError) as exc:
            self.call(operation, principal, **kwargs)
        assert exc.value.code == code
        assert self.snapshot() == before
        assert self.trace.snapshot() == trace_before
        assert (self.clock.samples, self.audit_clock.samples) == clocks


@contextmanager
def _ledger(path: Path, config: CoordinatorConfig, *, reopen: bool = False) -> Iterator[Ledger]:
    with closing(sqlite3.connect(path, isolation_level=None, factory=FaultConnection)) as db:
        if reopen:
            configure_writer(db)
        else:
            bootstrap_ledger(db, config)
        yield Ledger(db, config)


def test_fence_and_recover_same_project_single_transaction(tmp_path: Path) -> None:
    with _ledger(tmp_path / "ledger.db", _config()) as d:
        d.register(A1, A2, B)
        assert d.call(Operation.ACQUIRE).fields["state"] == "GRANTED"
        assert d.call(Operation.ACQUIRE, lane=2, wait_ms=1).fields["state"] == "QUEUED"
        assert d.call(Operation.ACQUIRE, A2, wait_ms=1000).fields["state"] == "QUEUED"
        assert d.call(Operation.ACQUIRE, B, wait_ms=1).fields["state"] == "QUEUED"
        d.clock.now = MS
        # Fence wins over expiry for the target; ordinary scheduling expires
        # other due rows but must not release the existing charged permit.
        fenced = d.fence()
        assert fenced.fields["status"] == "FENCED"
        assert d.row("a1") == (1, 1, "GRANTED", 0, None, None, 1)
        assert d.row("a1", 2) == (1, 1, "CANCELLED", 1, "FENCED", None, 0)
        assert d.row("b1")[2:5] == ("EXPIRED", 1, "QUEUE_DEADLINE")
        assert d.row("a2")[2] == "QUEUED"
        assert d.snapshot().domain.project_cursor == "b"
        assert d.trace.snapshot()[-1].operation == Operation.FENCE
        # Exact FENCE retry has no writes, not even scheduling or clock samples.
        before = d.snapshot()
        trace_before = d.trace.snapshot()
        samples = d.clock.samples
        changes = d.db.total_changes
        assert d.fence() == fenced
        assert d.snapshot() == before
        assert d.trace.snapshot() == trace_before
        assert d.clock.samples == samples
        assert d.db.total_changes == changes
        d.error(ErrorCode.CONFLICT, Operation.ACQUIRE, A1, lane=3)
        assert d.call(Operation.CANCEL, lane=3).fields["reason"] == "SEALED_UNSEEN"
        assert d.call(Operation.ACQUIRE, lane=3).fields["reason"] == "SEALED_UNSEEN"
        assert d.call(Operation.READ).fields["uncertain"] is True
        receipt = d.recover()
        assert receipt.fields["settled_count"] == 1
        assert receipt.fields["status"] == "CLOSED"
        assert d.row("a1") == (1, 1, "SETTLED", 0, "GENERATION_TERMINATED", "ADMIN", 0)
        assert d.row("a2")[2] == "GRANTED"
        assert d.row("a1", 2)[4] == "FENCED"
        assert d.row("a1", 3)[4] == "SEALED_UNSEEN"
        # Independent SQL readback and fingerprint computation.
        canonical = dict(domain_id=DOMAIN, slot_id="a1", generation=1,
                         charged=[{"lane": 1, "seq": 1}], evidence_ref=EVIDENCE,
                         operator_id=ADMIN.principal_id)
        digest = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":"))
                                .encode("utf-8")).hexdigest()
        assert d.db.execute("SELECT * FROM latest_admin_recovery").fetchall() == [
            ("a1", 1, digest, "operator", EVIDENCE, 123456789, "CLOSED", 1),
        ]
        # Owner trace confirms both same-project lane transitions under one commit.
        event = d.trace.snapshot()[-1]
        assert event.operation == Operation.RECOVER and event.outcome == TraceOutcome.COMMITTED
        assert [(c.slot_id, c.before.state, c.after.state) for c in event.changes] == [
            ("a1", "GRANTED", "SETTLED"), ("a2", "QUEUED", "GRANTED"),
        ]
        d.error(ErrorCode.CONFLICT, Operation.COMPLETE, A1)
        d.error(ErrorCode.CONFLICT, Operation.COMPLETE, A1, reason="GENERATION_TERMINATED")
        assert d.call(Operation.READ).fields["origin"] == "ADMIN"
        d.error(ErrorCode.CONFLICT, Operation.FENCE)
        before = d.snapshot()
        trace_before = d.trace.snapshot()
        samples = (d.clock.samples, d.audit_clock.samples)
        changes = d.db.total_changes
        assert d.recover() == receipt
        assert d.snapshot() == before
        assert d.trace.snapshot() == trace_before
        assert (d.clock.samples, d.audit_clock.samples) == samples
        assert d.db.total_changes == changes


@pytest.mark.parametrize("cursor", ["a", "b"])
def test_recovery_ordinary_round_robin_and_fifo(tmp_path: Path, cursor: str) -> None:
    with _ledger(tmp_path / "ledger.db", _config(2)) as d:
        d.register(A1, A2, B)
        # Natural committed ring starts: B granted last -> cursor A and
        # A1 last -> cursor B. Both projects have backed queued demand.
        for principal in ((A1, B) if cursor == "a" else (B, A1)):
            d.call(Operation.ACQUIRE, principal)
        d.call(Operation.ACQUIRE, A2, lane=2, wait_ms=1000)
        d.call(Operation.ACQUIRE, A2, lane=1, wait_ms=1000)
        d.call(Operation.ACQUIRE, B, lane=3, wait_ms=1000)
        d.call(Operation.ACQUIRE, B, lane=2, wait_ms=1000)
        assert d.snapshot().domain.project_cursor == cursor
        d.fence()
        d.recover()
        winner, lane = (A2, 2) if cursor == "a" else (B, 3)
        other, other_lane = (B, 3) if cursor == "a" else (A2, 2)
        assert d.row(winner.slot_id or "", lane)[2] == "GRANTED"
        assert d.row(other.slot_id or "", other_lane)[2] == "QUEUED"
        assert d.row("a2")[2] == d.row("b1", 2)[2] == "QUEUED"
        assert d.snapshot().domain.project_cursor == other.project_id
        d.call(Operation.COMPLETE, winner, lane=lane)
        assert d.row(other.slot_id or "", other_lane)[2] == "GRANTED"
        assert d.row("a2")[2] == d.row("b1", 2)[2] == "QUEUED"
        assert d.snapshot().domain.project_cursor == cursor


def test_exact_scope_and_no_mutation_for_conflict_stale_or_draining(tmp_path: Path) -> None:
    with _ledger(tmp_path / "ledger.db", _config(2)) as d:
        d.error(ErrorCode.CONFLICT, Operation.FENCE)  # NEVER
        d.error(ErrorCode.CONFLICT, Operation.RECOVER, charged=[])
        d.register(A1, A2)
        d.call(Operation.ACQUIRE)
        d.call(Operation.ACQUIRE, lane=2)
        d.error(ErrorCode.CONFLICT, Operation.RECOVER)  # ACTIVE
        d.error(ErrorCode.DENIED, Operation.FENCE, A1)
        d.error(ErrorCode.DENIED, Operation.RECOVER, A1)
        d.error(ErrorCode.DENIED, Operation.RECOVER, slot_id="not-enrolled")
        d.error(ErrorCode.DENIED, Operation.FENCE, domain_id="0"*32)
        d.error(ErrorCode.STALE, Operation.FENCE, generation=2)
        d.fence()
        for charged in ([], [{"lane": 1, "seq": 1}],
                        [{"lane": 1, "seq": 1}, {"lane": 2, "seq": 2}],
                        [{"lane": 1, "seq": 1}, {"lane": 2, "seq": 1}, {"lane": 3, "seq": 1}]):
            d.error(ErrorCode.CONFLICT, Operation.RECOVER, charged=charged)
        d.error(ErrorCode.INVALID_REQUEST, Operation.RECOVER, charged=[{"lane": 4, "seq": 1}])
        d.error(ErrorCode.STALE, Operation.RECOVER, generation=2)
        # A client's evidence-backed completion wins the race against the
        # formerly observed full charged set; a fresh operator read is required.
        d.call(Operation.COMPLETE)
        d.error(ErrorCode.CONFLICT, Operation.RECOVER,
                charged=[{"lane": 1, "seq": 1}, {"lane": 2, "seq": 1}])
        receipt = d.recover(charged=[{"lane": 2, "seq": 1}])
        assert receipt.fields["settled_count"] == 1
        assert d.row("a1")[5] == "CLIENT"
        d.error(ErrorCode.CONFLICT, Operation.RECOVER, charged=[{"lane": 2, "seq": 1}],
                evidence_ref="synthetic-containment:changed")
        d.error(ErrorCode.CONFLICT, Operation.RECOVER, charged=[])
        assert d.call(Operation.REGISTER, expected_generation=1, boot_nonce=NEXT_NONCE).fields["generation"] == 2
        d.error(ErrorCode.STALE, Operation.RECOVER, charged=[{"lane": 2, "seq": 1}])
        d.error(ErrorCode.STALE, Operation.FENCE)
        d.fence(generation=2)
        d.owner.shutdown()
        d.error(ErrorCode.UNAVAILABLE, Operation.FENCE, generation=2)
        d.error(ErrorCode.UNAVAILABLE, Operation.RECOVER, generation=2, charged=[])


def test_zero_set_retained_historical_marker_and_cooperative_close(tmp_path: Path) -> None:
    path, config = tmp_path / "ledger.db", _config()
    with _ledger(path, config) as d:
        d.register(A1)
        d.fence()
        # Empty set still represents explicit operator-attested containment.
        first = d.recover(charged=[])
        assert first.fields["settled_count"] == 0
        assert d.recover(charged=[]) == first
        first_marker, = d.snapshot().recoveries
        d.call(Operation.REGISTER, expected_generation=1, boot_nonce=NEXT_NONCE)
        assert d.snapshot().recoveries == (first_marker,)
        d.fence(generation=2)
        d.call(Operation.CLOSE, generation=2, boot_nonce=NEXT_NONCE)
        d.error(ErrorCode.CONFLICT, Operation.RECOVER, generation=2, charged=[])
    with _ledger(path, config, reopen=True) as d:
        assert d.snapshot().recoveries == (first_marker,)
        d.error(ErrorCode.CONFLICT, Operation.RECOVER, generation=2, charged=[])
        d.call(Operation.REGISTER, expected_generation=2, boot_nonce=NONCE)
        d.fence(generation=3)
        d.audit_clock.now = MAX_SEQUENCE
        assert d.recover(generation=3, charged=[], evidence_ref="x"*128).fields["settled_count"] == 0
        assert len(d.snapshot().recoveries) == 1
        marker, = d.snapshot().recoveries
        assert marker.generation == 3 and marker.audit_time_ms == MAX_SEQUENCE
        d.error(ErrorCode.STALE, Operation.RECOVER, charged=[])
        d.owner.shutdown()
        d.error(ErrorCode.UNAVAILABLE, Operation.RECOVER, generation=3, charged=[], evidence_ref="x"*128)


@pytest.mark.parametrize("bad_time", [True, -1, 1.5, MAX_SEQUENCE+1])
def test_invalid_audit_time_freezes_before_mutation(tmp_path: Path, bad_time: int) -> None:
    with _ledger(tmp_path / "ledger.db", _config()) as d:
        d.register(A1, A2)
        d.call(Operation.ACQUIRE)
        d.call(Operation.ACQUIRE, A2, wait_ms=1000)
        d.fence()
        before = d.snapshot()
        d.audit_clock.now = bad_time
        with pytest.raises(WireError, match="UNAVAILABLE"):
            d.recover()
        assert d.snapshot() == before
        assert d.owner.readiness == Readiness.UNAVAILABLE
        assert d.trace.snapshot()[-1].outcome == TraceOutcome.PRECOMMIT_FAILED


@pytest.mark.parametrize("operation", [Operation.FENCE, Operation.RECOVER])
@pytest.mark.parametrize("failure", ["lane_write", "before_commit", "after_commit"])
def test_commit_ambiguity_and_reopen(tmp_path: Path, operation: Operation, failure: str) -> None:
    path, config = tmp_path / "ledger.db", _config()
    with _ledger(path, config) as d:
        d.register(A1, A2)
        d.call(Operation.ACQUIRE)
        d.call(Operation.ACQUIRE, lane=2, wait_ms=1000)
        d.call(Operation.ACQUIRE, A2, wait_ms=1000)
        if operation == Operation.RECOVER:
            d.fence()
        before = d.snapshot()
        d.db.failure = failure
        with pytest.raises(WireError, match="UNAVAILABLE"):
            d.call(operation, ADMIN)
        assert d.owner.readiness == Readiness.UNAVAILABLE
        with pytest.raises(WireError, match="UNAVAILABLE"):
            d.call(operation, ADMIN)
        d.db.failure = None
        event = d.trace.snapshot()[-1]
        if failure == "lane_write":
            assert event.outcome == TraceOutcome.PRECOMMIT_FAILED
            assert not d.db.in_transaction
            assert d.snapshot() == before
        else:
            assert event.outcome == TraceOutcome.COMMIT_UNCERTAIN
            assert d.db.in_transaction == (failure == "before_commit")
    with _ledger(path, config, reopen=True) as d:
        if operation == Operation.RECOVER and failure == "after_commit":
            assert d.row("a1")[2:] == ("SETTLED", 0, "GENERATION_TERMINATED", "ADMIN", 0)
            assert d.row("a2")[2:] == ("GRANTED", 1000, None, None, 1)
            # Reopen marks the promoted grant uncertain, original count persists.
            assert d.recover().fields["settled_count"] == 1
            assert d.audit_clock.samples == 0
            assert d.trace.snapshot()[-1].operation == "STARTUP"
        elif operation == Operation.RECOVER:
            assert d.row("a1")[2] == "GRANTED"
            assert d.row("a2")[4] == "RESTART"
            assert not d.snapshot().recoveries
            assert d.recover().fields["settled_count"] == 1
        else:
            assert d.row("a1")[2:] == ("GRANTED", 0, None, None, 1)
            assert d.row("a1", 2)[4] == ("FENCED" if failure == "after_commit" else "RESTART")
            assert d.row("a2")[4] == "RESTART"
            assert d.fence().fields["status"] == "FENCED"
            assert not d.snapshot().recoveries


@pytest.mark.parametrize("failure", ["receipt_write", "headroom", "clock"])
def test_recovery_failure_rolls_back_all_rows_and_marker(tmp_path: Path, failure: str) -> None:
    with _ledger(tmp_path / "ledger.db", _config()) as d:
        d.register(A1, A2)
        d.call(Operation.ACQUIRE)
        d.call(Operation.ACQUIRE, A2, wait_ms=1000)
        d.fence()
        before = d.snapshot()
        if failure == "headroom":
            d.headroom.fail = True
        elif failure == "clock":
            d.clock.now = -1
        else:
            d.db.failure = failure
        with pytest.raises(WireError, match="UNAVAILABLE"):
            d.recover()
        assert d.owner.readiness == Readiness.UNAVAILABLE
        assert d.snapshot() == before
        assert d.trace.snapshot()[-1].outcome == TraceOutcome.PRECOMMIT_FAILED


def test_maximum_charged_set_and_finite_receipts(tmp_path: Path) -> None:
    with _ledger(tmp_path / "ledger.db", _config(64, lanes=64)) as d:
        d.register(A1, A2)
        for lane in range(1, 65):
            assert d.call(Operation.ACQUIRE, lane=lane).fields["state"] == "GRANTED"
        for lane in range(1, 4):
            assert d.call(Operation.ACQUIRE, A2, lane=lane, wait_ms=1000).fields["state"] == "QUEUED"
        d.fence()
        charged = [{"lane": i, "seq": 1} for i in range(1, 65)]
        assert d.recover(charged=charged, evidence_ref="a"*128).fields["settled_count"] == 64
        assert d.db.execute("SELECT count(*) FROM lane WHERE completion_origin='ADMIN'").fetchone() == (64,)
        assert d.db.execute("SELECT count(*) FROM lane WHERE state='GRANTED'").fetchone() == (3,)
        assert d.db.execute("SELECT count(*) FROM latest_admin_recovery").fetchone() == (1,)
        assert len(d.snapshot().lanes) == 70
        d.fence(slot_id="a2")
        assert d.recover(slot_id="a2", charged=[{"lane": i, "seq": 1} for i in range(1, 4)]).fields["settled_count"] == 3
        assert len(d.snapshot().recoveries) == 2
        assert d.recover(charged=charged, evidence_ref="a"*128).fields["settled_count"] == 64
