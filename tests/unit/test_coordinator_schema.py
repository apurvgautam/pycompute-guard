"""Synthetic file-backed ledger validation; not filesystem or service certification."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig, semantic_digest,
)
from pycompute_guard._coordinator_schema import (
    CommitUncertainError, LedgerError, MAX_PAGES, MAX_RANK, MAX_SEQUENCE,
    MIN_CLOCK, PAGE_SIZE, bootstrap_ledger, configure_writer, recovery_fingerprint, validate_ledger,
)

DOMAIN = "ab" * 16
NONCE = "01" * 16


def _config() -> CoordinatorConfig:
    return CoordinatorConfig(
        schema_version=1, domain_id=DOMAIN, state_dir="/state", global_limit=3,
        global_queue_limit=3, admin=AdminConfig(id="op", credential_file="/secrets/op"),
        transport=TransportConfig(tls_cert_file="/cert", tls_key_file="/key",
                                  acquire_authorities=("host:1",), observe_authorities=("host:2",),
                                  settlement_authorities=("host:3",)),
        projects=(
            ProjectConfig(id="b", cap=2, queue_limit=2,
                          slots=(SlotConfig(id="s3", lanes=3, queue_limit=3, credential_file="/secrets/s3"),)),
            ProjectConfig(id="a", cap=2, queue_limit=2, slots=(
                SlotConfig(id="s2", lanes=2, queue_limit=1, credential_file="/secrets/s2"),
                SlotConfig(id="s1", lanes=3, queue_limit=2, credential_file="/secrets/s1"),
            )),
        ),
    )


def _activate(db: sqlite3.Connection, slot_id: str, generation: int = 1,
              status: str = "ACTIVE") -> None:
    # Fixture-only committed snapshots; not an implementation of REGISTER.
    db.execute("UPDATE slot SET generation=?,boot_nonce=?,status=? WHERE slot_id=?",
               (generation, NONCE, status, slot_id))
    db.execute("UPDATE lane SET generation=? WHERE slot_id=?", (generation, slot_id))


def _grant(db: sqlite3.Connection, slot_id: str, lane: int, *, uncertain: int = 0) -> None:
    db.execute("UPDATE lane SET state='GRANTED',seq=1,wait_ms=0,uncertain=? WHERE slot_id=? AND lane=?",
               (uncertain, slot_id, lane))


def _queue(db: sqlite3.Connection, slot_id: str, lane: int, rank: int) -> None:
    db.execute("""UPDATE lane SET state='QUEUED',seq=1,wait_ms=1,rank=?,deadline_ns=?
                  WHERE slot_id=? AND lane=?""", (rank, MIN_CLOCK + 1000000, slot_id, lane))


def test_bootstrap_fixed_layout_settings_and_reopen(tmp_path: Path) -> None:
    path = tmp_path / "new.db"
    config = _config()
    with closing(sqlite3.connect(path)) as db:
        before = bootstrap_ledger(db, config)
        assert not db.in_transaction
        assert before.domain.config_digest == semantic_digest(config)
        # Canonical policy and exact SQLite schema captured from the v0.2.0 release source.
        assert before.domain.config_digest == "63e7e66a1e2cd2c7e51e94ace2c5212e25c9f5fa59bdf122faadfc1a98cadfca"
        schema = db.execute("SELECT type,name,tbl_name,sql FROM main.sqlite_master ORDER BY name").fetchall()
        assert hashlib.sha256(json.dumps(schema, separators=(",", ":")).encode()).hexdigest() == (
            "50c3567b8c81f24fe1016840b0f103d4fffc65e56b7d6b4fab7bb6a999d03f0d"
        )
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert before.domain.project_cursor == "a"
        assert [(s.slot_id, s.project_id, s.principal_id, s.generation, s.boot_nonce, s.status)
                for s in before.slots] == [
                    ("s1", "a", "s1", 0, None, "NEVER"), ("s2", "a", "s2", 0, None, "NEVER"),
                    ("s3", "b", "s3", 0, None, "NEVER")]
        assert [(row.slot_id, row.lane) for row in before.lanes] == [
            ("s1", 1), ("s1", 2), ("s1", 3), ("s2", 1), ("s2", 2), ("s3", 1), ("s3", 2), ("s3", 3)]
        assert all(row.state == "INITIAL" and row.seq == row.generation == row.uncertain == 0
                   and row.wait_ms is None and row.reason is None and row.completion_origin is None
                   and row.rank is None and row.deadline_ns is None
                   for row in before.lanes)
        assert not before.recoveries
        assert db.execute("PRAGMA page_size").fetchone() == (PAGE_SIZE,)
        assert db.execute("PRAGMA max_page_count").fetchone() == (MAX_PAGES,)
        assert db.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        assert db.execute("PRAGMA synchronous").fetchone() == (3,)
        assert db.execute("PRAGMA foreign_keys").fetchone() == (1,)
        assert db.execute("PRAGMA busy_timeout").fetchone() == (0,)
    original_bytes = path.read_bytes()
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True)) as db:
        configure_writer(db)
        assert validate_ledger(db, config) == before
        assert not db.in_transaction
        with pytest.raises(LedgerError):
            bootstrap_ledger(db, config)
        with pytest.raises(LedgerError):
            validate_ledger(db, replace(config, domain_id="ff" * 16))
        with pytest.raises(LedgerError):
            validate_ledger(db, replace(config, global_limit=4))
        with pytest.raises(LedgerError):
            validate_ledger(db, replace(config, weighted_policy=True))
    assert path.read_bytes() == original_bytes
    assert b"/secrets/" not in original_bytes


def test_weighted_ledger_requires_version_policy_weights_and_bounded_position(tmp_path: Path) -> None:
    path = tmp_path / "weighted.db"
    legacy = _config()
    config = replace(legacy, weighted_policy=True)
    changed = replace(config, projects=(replace(config.projects[0], weight=2), config.projects[1]))
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        initial = bootstrap_ledger(db, config)
        assert initial.domain.schema_version == 2
        assert initial.domain.weighted_position == 0
        assert initial.weighted_cycle == ("a", "b")
        assert db.execute("PRAGMA user_version").fetchone() == (2,)
        pristine = path.read_bytes()
        for incompatible in (legacy, changed):
            with pytest.raises(LedgerError):
                validate_ledger(db, incompatible)
            assert path.read_bytes() == pristine
        for corrupt, restore in (
            ("UPDATE domain SET weighted_position=2", "UPDATE domain SET weighted_position=0"),
            ("PRAGMA user_version=3", "PRAGMA user_version=2"),
            ("CREATE TABLE unknown (n INTEGER)", "DROP TABLE unknown"),
        ):
            db.execute(corrupt)
            invalid = path.read_bytes()
            with pytest.raises(LedgerError):
                validate_ledger(db, config)
            assert path.read_bytes() == invalid
            db.execute(restore)
        assert validate_ledger(db, config) == initial


def test_bootstrap_refuses_memory_existing_empty_format_and_wal(tmp_path: Path) -> None:
    config = _config()
    with closing(sqlite3.connect(":memory:")) as db, pytest.raises(LedgerError):
        bootstrap_ledger(db, config)
    with closing(sqlite3.connect(tmp_path / "preexisting.db")) as db:
        db.execute("CREATE TABLE unrelated (id INTEGER)")
        db.execute("DROP TABLE unrelated")
        db.commit()
        assert db.execute("PRAGMA page_count").fetchone()[0] > 0
        with pytest.raises(LedgerError):
            bootstrap_ledger(db, config)
        db.execute("PRAGMA journal_mode=WAL")
        with pytest.raises(LedgerError):
            configure_writer(db)
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_empty_runtime_and_wrong_page_size_refused(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "empty.db")) as db:
        configure_writer(db)
        with pytest.raises(LedgerError):
            validate_ledger(db, _config())
    with closing(sqlite3.connect(tmp_path / "wrong-page.db")) as db:
        db.execute("PRAGMA page_size=8192")
        db.execute("CREATE TABLE t (id INTEGER)")
        with pytest.raises(LedgerError):
            configure_writer(db)


def test_failed_atomic_bootstrap_and_uncertain_commit(tmp_path: Path) -> None:
    config = _config()
    with closing(sqlite3.connect(tmp_path / "fail.db")) as db:
        def deny_lane(action: int, arg1: str | None, arg2: str | None,
                      database: str | None, source: str | None) -> int:
            if action == sqlite3.SQLITE_INSERT and arg1 == "lane":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        db.set_authorizer(deny_lane)
        with pytest.raises(LedgerError) as caught:
            bootstrap_ledger(db, config)
        assert not isinstance(caught.value, CommitUncertainError)
        assert not db.in_transaction
        db.set_authorizer(None)
        assert db.execute("SELECT name FROM sqlite_master").fetchall() == []
        assert db.execute("PRAGMA user_version").fetchone() == (0,)

    with closing(sqlite3.connect(tmp_path / "uncertain.db")) as db:
        def deny_commit(action: int, arg1: str | None, arg2: str | None,
                        database: str | None, source: str | None) -> int:
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_TRANSACTION and arg1 == "COMMIT" else sqlite3.SQLITE_OK

        db.set_authorizer(deny_commit)
        with pytest.raises(CommitUncertainError):
            bootstrap_ledger(db, config)
        # No decision about commit outcome made by primitive; it does not
        # roll back an attempted commit. A real owner must discard this connection.
        assert db.in_transaction


@pytest.mark.parametrize("setting", [
    "foreign_keys=OFF", "synchronous=FULL", "busy_timeout=10",
    "ignore_check_constraints=ON", "trusted_schema=ON", "max_page_count=32768",
])
def test_effective_settings_rechecked(tmp_path: Path, setting: str) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        db.execute(f"PRAGMA {setting}")
        with pytest.raises(LedgerError):
            validate_ledger(db, config)
        configure_writer(db)
        validate_ledger(db, config)


@pytest.mark.parametrize("sql", [
    "CREATE TABLE extra (n INTEGER)",
    "DROP INDEX lane_project_fifo",
    "CREATE TRIGGER spare AFTER INSERT ON lane BEGIN SELECT 1; END",
    "PRAGMA user_version=2",
    "DELETE FROM lane WHERE slot_id='s1' AND lane=1",
    "UPDATE lane SET lane=4 WHERE slot_id='s1' AND lane=3",
    "UPDATE domain SET config_digest='" + "e" * 64 + "'",
    "UPDATE project SET cap=1 WHERE project_id='a'",
    "UPDATE slot SET principal_id='other' WHERE slot_id='s1'",
])
def test_invalid_schema_or_layout_fails_without_repair(tmp_path: Path, sql: str) -> None:
    config = _config()
    path = tmp_path / "ledger.db"
    with closing(sqlite3.connect(path)) as db:
        bootstrap_ledger(db, config)
        db.execute(sql)
        db.commit()
        before = path.read_bytes()
        with pytest.raises(LedgerError):
            validate_ledger(db, config)
        assert path.read_bytes() == before


@pytest.mark.parametrize("fields", [
    "seq=1,state='INITIAL'",
    "seq=1,state='QUEUED',wait_ms=NULL,rank=1,deadline_ns=1",
    "seq=1,state='QUEUED',wait_ms=1,rank=NULL,deadline_ns=1",
    "seq=1,state='QUEUED',wait_ms=1,rank=1,deadline_ns=-9223372036854775808",
    "seq=1,state='GRANTED',wait_ms=0.5",
    "seq=1,state='GRANTED',wait_ms=0,uncertain=2",
    "seq=1,state='REJECTED',reason=NULL,wait_ms=0",
    "seq=1,state='REJECTED',reason='CAPACITY',wait_ms=1",
    "seq=1,state='REJECTED',reason='QUEUE_FULL',wait_ms=0",
    "seq=1,state='CANCELLED',reason='SEALED_UNSEEN',wait_ms=1",
    "seq=1,state='CANCELLED',reason='RESTART',wait_ms=NULL",
    "seq=1,state='EXPIRED',reason='QUEUE_DEADLINE',wait_ms=0",
    "seq=1,state='SETTLED',reason='NOT_SUBMITTED',wait_ms=0,completion_origin='ADMIN'",
    "seq=1,state='SETTLED',reason='RETIRED',wait_ms=0,completion_origin=NULL",
    "seq=1,state='SETTLED',reason='RETIRED',wait_ms=0,completion_origin='CLIENT',uncertain=1",
])
def test_lane_row_constraints_and_validation(tmp_path: Path, fields: str) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1")
        db.commit()
        sql = f"UPDATE lane SET {fields} WHERE slot_id='s1' AND lane=1"
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(sql)
        db.rollback()
        # Emulate an inconsistent committed snapshot with checks bypassed in
        # this fixture only. Production code never disables constraints.
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute(sql)
        db.commit()
        db.execute("PRAGMA ignore_check_constraints=OFF")
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


def test_deferred_generation_binding_and_fifo_rank_uniqueness(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        db.execute("UPDATE slot SET status='ACTIVE', generation=1,boot_nonce=? WHERE slot_id='s1'", (NONCE,))
        with pytest.raises(sqlite3.IntegrityError):
            db.commit()
        db.rollback()
        _activate(db, "s1")
        _activate(db, "s2")
        _activate(db, "s3")
        _queue(db, "s1", 1, MAX_RANK)
        with pytest.raises(sqlite3.IntegrityError):
            _queue(db, "s2", 1, MAX_RANK)
        _queue(db, "s3", 1, MAX_RANK)  # Same rank in distinct project is legal.
        assert sum(row.state == "QUEUED" for row in validate_ledger(db, config).lanes) == 2
        assert db.in_transaction
        db.commit()
        validate_ledger(db, config)


@pytest.mark.parametrize("slot_status,fields", [
    ("ACTIVE", "state='CANCELLED',reason='FENCED',wait_ms=1,seq=1"),
    ("FENCED", "state='GRANTED',wait_ms=0,seq=1,uncertain=0"),
    ("FENCED", "state='QUEUED',wait_ms=1,seq=1,rank=1,deadline_ns=1"),
    ("CLOSED", "state='GRANTED',wait_ms=0,seq=1"),
    ("CLOSED", "state='QUEUED',wait_ms=1,seq=1,rank=1,deadline_ns=1"),
])
def test_role_state_invariants(tmp_path: Path, slot_status: str, fields: str) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1", status=slot_status)
        db.execute(f"UPDATE lane SET {fields} WHERE slot_id='s1' AND lane=1")
        db.commit()
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


@pytest.mark.parametrize("kind,entries", [
    ("grant", (("s1", 1), ("s1", 2), ("s2", 1))),  # project cap
    ("grant", (("s1", 1), ("s1", 2), ("s3", 1), ("s3", 2))),  # global cap
    ("queue", (("s2", 1), ("s2", 2))),  # slot quota
    ("queue", (("s1", 1), ("s1", 2), ("s2", 1))),  # project quota
    ("queue", (("s1", 1), ("s1", 2), ("s3", 1), ("s3", 2))),  # global quota
])
def test_live_counts_and_caps(tmp_path: Path, kind: str, entries: tuple[tuple[str, int], ...]) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        for slot in ("s1", "s2", "s3"):
            _activate(db, slot)
        for rank, (slot, lane) in enumerate(entries, start=1):
            if kind == "grant":
                _grant(db, slot, lane, uncertain=1)
            else:
                _queue(db, slot, lane, rank)
        db.commit()
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


def _marker(db: sqlite3.Connection, *, generation: int = 1,
            charged: tuple[tuple[int, int], ...] = ((1, 5),)) -> str:
    fingerprint = recovery_fingerprint(DOMAIN, "s1", generation, charged, "ev:1.test-X", "op")
    db.execute("INSERT INTO latest_admin_recovery VALUES (?,?,?,?,?,0,'CLOSED',?)",
               ("s1", generation, fingerprint, "op", "ev:1.test-X", len(charged)))
    return fingerprint


def test_fingerprint_and_valid_current_historical_zero_recovery(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1", status="CLOSED")
        db.execute("""UPDATE lane SET state='SETTLED',seq=5,wait_ms=0,reason='GENERATION_TERMINATED',
                       completion_origin='ADMIN' WHERE slot_id='s1' AND lane=1""")
        fingerprint = _marker(db)
        request = {"domain_id": DOMAIN, "slot_id": "s1", "generation": 1,
                   "charged": [{"lane": 1, "seq": 5}], "evidence_ref": "ev:1.test-X", "operator_id": "op"}
        assert fingerprint == hashlib.sha256(
            json.dumps(request, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        db.commit()
        assert validate_ledger(db, config).recoveries[0].settled_count == 1
        _activate(db, "s1", generation=2)
        db.execute("""UPDATE lane SET state='INITIAL',seq=0,wait_ms=NULL,reason=NULL,completion_origin=NULL
                      WHERE slot_id='s1'""")
        db.commit()
        assert validate_ledger(db, config).recoveries[0].generation == 1
        db.execute("DELETE FROM latest_admin_recovery")
        db.execute("UPDATE slot SET status='CLOSED' WHERE slot_id='s1'")
        _marker(db, generation=2, charged=())
        db.commit()
        assert validate_ledger(db, config).recoveries[0].settled_count == 0


@pytest.mark.parametrize("mutation", [
    "DELETE FROM latest_admin_recovery",
    "UPDATE latest_admin_recovery SET generation=1",
    "UPDATE latest_admin_recovery SET generation=3",
    "UPDATE latest_admin_recovery SET fingerprint='" + "a" * 64 + "'",
    "UPDATE latest_admin_recovery SET evidence_ref='other'",
    "UPDATE latest_admin_recovery SET operator_id='other'",
    "UPDATE latest_admin_recovery SET settled_count=0",
    "UPDATE latest_admin_recovery SET settled_count=4",
    "UPDATE lane SET seq=6 WHERE slot_id='s1' AND lane=1",
    "UPDATE slot SET status='ACTIVE' WHERE slot_id='s1'",
])
def test_current_marker_inconsistency(tmp_path: Path, mutation: str) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1", generation=2, status="CLOSED")
        db.execute("""UPDATE lane SET state='SETTLED',seq=5,wait_ms=1,reason='GENERATION_TERMINATED',
                      completion_origin='ADMIN' WHERE slot_id='s1' AND lane=1""")
        _marker(db, generation=2)
        db.commit()
        validate_ledger(db, config)
        db.execute(mutation)
        db.commit()
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


@pytest.mark.parametrize("fields", [
    "generation=0", "generation=3", "operator_id='not-op'", "settled_count=4",
    "audit_time_ms=-1", "audit_time_ms=1.5", "evidence_ref='bad/opaque'",
    "fingerprint='abc'", "outcome='OTHER'",
])
def test_historical_marker_invalid_metadata(tmp_path: Path, fields: str) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1", generation=2)
        _marker(db)
        db.commit()
        validate_ledger(db, config)
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute(f"UPDATE latest_admin_recovery SET {fields}")
        db.commit()
        db.execute("PRAGMA ignore_check_constraints=OFF")
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


def test_maximum_layout_and_worst_metadata_within_page_cap(tmp_path: Path) -> None:
    path = tmp_path / "max.db"
    # This fixture proves bounded schema cardinality and one metadata-heavy
    # snapshot, not long-churn storage, fsync or deployment certification.
    projects = tuple(
        ProjectConfig(id=f"p{p:02d}" + "x" * 29, cap=16384, queue_limit=1024, slots=tuple(
            SlotConfig(id=f"s{p:02d}{s:02d}" + "x" * 27, lanes=64, queue_limit=64,
                       credential_file=f"/secrets/{p}/{s}")
            for s in range(16))) for p in range(16))
    config = replace(_config(), projects=projects, global_limit=16384, global_queue_limit=16384)
    with closing(sqlite3.connect(path)) as db:
        snap = bootstrap_ledger(db, config)
        assert len(snap.projects) == 16 and len(snap.slots) == 256 and len(snap.lanes) == 16384
        for n, slot in enumerate(snap.slots):
            _activate(db, slot.slot_id, generation=MAX_SEQUENCE)
            db.execute("""UPDATE lane SET state='QUEUED',seq=?,wait_ms=30000,
                          rank=?+lane,deadline_ns=? WHERE slot_id=?""",
                       (MAX_SEQUENCE, MAX_RANK - 1024 + (n % 16) * 64, MAX_RANK, slot.slot_id))
            fingerprint = recovery_fingerprint(DOMAIN, slot.slot_id, MAX_SEQUENCE - 1, (), "x" * 128, "op")
            db.execute("INSERT INTO latest_admin_recovery VALUES (?,?,?,?,?,?,'CLOSED',0)",
                       (slot.slot_id, MAX_SEQUENCE - 1, fingerprint, "op", "x" * 128, MAX_SEQUENCE))
        db.commit()
        snap = validate_ledger(db, config)
        assert len(snap.recoveries) == 256
        assert all(lane.state == "QUEUED" for lane in snap.lanes)
        assert path.stat().st_size <= PAGE_SIZE * MAX_PAGES


def test_committed_foreign_key_violation_refused(tmp_path: Path) -> None:
    config = _config()
    path = tmp_path / "fk.db"
    with closing(sqlite3.connect(path)) as db:
        bootstrap_ledger(db, config)
        db.execute("PRAGMA foreign_keys=OFF")
        db.execute("UPDATE lane SET generation=1 WHERE slot_id='s1' AND lane=1")
        db.commit()
        configure_writer(db)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("PRAGMA foreign_key_check").fetchone() is not None
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


@pytest.mark.parametrize("fields", [
    "seq=1,state='QUEUED',wait_ms=1,rank=1,deadline_ns=1000000",
    "seq=1,state='GRANTED',wait_ms=30000,uncertain=1",
    "seq=1,state='REJECTED',reason='CAPACITY',wait_ms=0",
    "seq=1,state='REJECTED',reason='QUEUE_FULL',wait_ms=30000",
    "seq=1,state='CANCELLED',reason='SEALED_UNSEEN',wait_ms=NULL",
    "seq=1,state='CANCELLED',reason='CLIENT_CANCELLED',wait_ms=1",
    "seq=1,state='CANCELLED',reason='RESTART',wait_ms=1",
    "seq=1,state='CANCELLED',reason='SHUTDOWN',wait_ms=1",
    "seq=1,state='EXPIRED',reason='QUEUE_DEADLINE',wait_ms=30000",
    "seq=1,state='SETTLED',reason='NOT_SUBMITTED',wait_ms=0,completion_origin='CLIENT'",
    "seq=1,state='SETTLED',reason='RETIRED',wait_ms=30000,completion_origin='CLIENT'",
    "seq=1,state='SETTLED',reason='GENERATION_TERMINATED',wait_ms=0,completion_origin='CLIENT'",
])
def test_valid_active_lane_combinations(tmp_path: Path, fields: str) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1")
        db.execute(f"UPDATE lane SET {fields} WHERE slot_id='s1' AND lane=1")
        db.commit()
        assert validate_ledger(db, config).lanes[0].seq == 1


def test_valid_fenced_grant_and_fenced_cancel(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1", status="FENCED")
        _grant(db, "s1", 1, uncertain=1)
        db.execute("""UPDATE lane SET state='CANCELLED',seq=2,wait_ms=1,reason='FENCED'
                      WHERE slot_id='s1' AND lane=2""")
        db.commit()
        snap = validate_ledger(db, config)
        assert snap.lanes[0].state == "GRANTED" and snap.lanes[0].uncertain == 1


def test_current_zero_marker_requires_closed(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db")) as db:
        config = _config()
        bootstrap_ledger(db, config)
        _activate(db, "s1")
        _marker(db, charged=())
        db.commit()
        with pytest.raises(LedgerError):
            validate_ledger(db, config)


def test_explicit_autocommit_connection_transactions(tmp_path: Path) -> None:
    with closing(sqlite3.connect(tmp_path / "ledger.db", isolation_level=None)) as db:
        config = _config()
        snap = bootstrap_ledger(db, config)
        assert not db.in_transaction
        assert validate_ledger(db, config) == snap
        assert not db.in_transaction
