"""Internal fixed-format SQLite ledger primitives (no storage ownership).

The caller must own a trusted, exclusively locked local state directory and a
dedicated SQLite connection. These routines neither open files nor establish
containment, authenticate principals, or perform readiness recovery. Bootstrap
requires separately established clean-domain and new-file authority.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from collections import Counter
from dataclasses import dataclass
from typing import cast

from ._coordinator_config import MAX_TOTAL_WEIGHT, CoordinatorConfig, semantic_digest

SCHEMA_VERSION = 1
WEIGHTED_SCHEMA_VERSION = 2
PAGE_SIZE = 4096
MAX_PAGES = 16384
MAX_SEQUENCE = (1 << 53) - 1
MAX_RANK = (1 << 63) - 1
MIN_CLOCK = -(1 << 63)
_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}", re.ASCII)
_NONCE = re.compile(r"[0-9a-f]{32}", re.ASCII)
_DIGEST = re.compile(r"[0-9a-f]{64}", re.ASCII)
_EVIDENCE = re.compile(r"[a-zA-Z0-9_.:-]{1,128}", re.ASCII)

# Only fixed internal identifiers are used in these DDL helpers.
def _text_pattern(column: str, size: int, invalid: str, *, exact: bool = False) -> str:
    length = f"length({column}) = {size}" if exact else f"length({column}) BETWEEN 1 AND {size}"
    return (f"typeof({column}) = 'text' AND {length} AND "
            f"instr({column}, char(0)) = 0 AND {column} NOT GLOB '*{invalid}*'")


def _id_check(column: str) -> str:
    return (_text_pattern(column, 32, "[^a-z0-9_-]")
            + f" AND {column} GLOB '[a-z0-9]*'")


def _int_check(column: str, minimum: int, maximum: int) -> str:
    return f"typeof({column}) = 'integer' AND {column} BETWEEN {minimum} AND {maximum}"


def _domain_ddl(version: int, cursor_column: str) -> tuple[str, str, str, str]:
    return ("table", "domain", "domain", f"""CREATE TABLE domain (
    singleton INTEGER NOT NULL PRIMARY KEY CHECK (singleton = 1),
    schema_version INTEGER NOT NULL CHECK ({_int_check("schema_version", version, version)}),
    domain_id TEXT NOT NULL CHECK ({_text_pattern("domain_id", 32, "[^0-9a-f]", exact=True)}),
    config_digest TEXT NOT NULL CHECK ({_text_pattern("config_digest", 64, "[^0-9a-f]", exact=True)}),
    global_limit INTEGER NOT NULL CHECK ({_int_check("global_limit", 1, 16384)}),
    global_queue_limit INTEGER NOT NULL CHECK ({_int_check("global_queue_limit", 0, 16384)}),
    {cursor_column}
)""")


_DDL: tuple[tuple[str, str, str, str], ...] = (
    ("table", "project", "project", f"""CREATE TABLE project (
    project_id TEXT NOT NULL PRIMARY KEY CHECK ({_id_check("project_id")}),
    cap INTEGER NOT NULL CHECK ({_int_check("cap", 1, 16384)}),
    queue_limit INTEGER NOT NULL CHECK ({_int_check("queue_limit", 0, 1024)})
)"""),
    _domain_ddl(SCHEMA_VERSION, "project_cursor TEXT NOT NULL REFERENCES project(project_id)"),
    ("table", "slot", "slot", f"""CREATE TABLE slot (
    slot_id TEXT NOT NULL PRIMARY KEY CHECK ({_id_check("slot_id")}),
    project_id TEXT NOT NULL REFERENCES project(project_id),
    lanes INTEGER NOT NULL CHECK ({_int_check("lanes", 1, 64)}),
    queue_limit INTEGER NOT NULL CHECK ({_int_check("queue_limit", 0, 64)}),
    principal_id TEXT NOT NULL UNIQUE CHECK ({_id_check("principal_id")}),
    generation INTEGER NOT NULL CHECK ({_int_check("generation", 0, MAX_SEQUENCE)}),
    boot_nonce TEXT CHECK (boot_nonce IS NULL OR ({_text_pattern("boot_nonce", 32, "[^0-9a-f]", exact=True)})),
    status TEXT NOT NULL CHECK (status IN ('NEVER','ACTIVE','FENCED','CLOSED')),
    CHECK ((status = 'NEVER' AND generation = 0 AND boot_nonce IS NULL)
        OR (status <> 'NEVER' AND generation > 0 AND boot_nonce IS NOT NULL)),
    UNIQUE (slot_id, project_id, generation)
)"""),
    ("table", "lane", "lane", f"""CREATE TABLE lane (
    slot_id TEXT NOT NULL,
    lane INTEGER NOT NULL CHECK ({_int_check("lane", 1, 64)}),
    project_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK ({_int_check("generation", 0, MAX_SEQUENCE)}),
    seq INTEGER NOT NULL CHECK ({_int_check("seq", 0, MAX_SEQUENCE)}),
    state TEXT NOT NULL CHECK (state IN ('INITIAL','QUEUED','GRANTED','REJECTED','CANCELLED','EXPIRED','SETTLED')),
    wait_ms INTEGER CHECK (wait_ms IS NULL OR ({_int_check("wait_ms", 0, 30000)})),
    reason TEXT,
    completion_origin TEXT,
    uncertain INTEGER NOT NULL CHECK ({_int_check("uncertain", 0, 1)}),
    rank INTEGER CHECK (rank IS NULL OR ({_int_check("rank", 1, MAX_RANK)})),
    deadline_ns INTEGER CHECK (deadline_ns IS NULL OR ({_int_check("deadline_ns", MIN_CLOCK, MAX_RANK)})),
    PRIMARY KEY (slot_id, lane),
    FOREIGN KEY (slot_id, project_id, generation)
        REFERENCES slot(slot_id, project_id, generation) DEFERRABLE INITIALLY DEFERRED,
    CHECK ((state = 'INITIAL') = (seq = 0)),
    CHECK ((state = 'QUEUED' AND rank IS NOT NULL AND deadline_ns IS NOT NULL)
        OR (state <> 'QUEUED' AND rank IS NULL AND deadline_ns IS NULL)),
    CHECK (state = 'GRANTED' OR uncertain = 0),
    CHECK (CASE
        WHEN state = 'INITIAL' THEN wait_ms IS NULL AND reason IS NULL AND completion_origin IS NULL
        WHEN state = 'QUEUED' THEN wait_ms IS NOT NULL AND wait_ms > 0 AND reason IS NULL AND completion_origin IS NULL
        WHEN state = 'GRANTED' THEN wait_ms IS NOT NULL AND reason IS NULL AND completion_origin IS NULL
        WHEN state = 'REJECTED' THEN reason IS NOT NULL AND wait_ms IS NOT NULL AND completion_origin IS NULL
            AND ((reason = 'CAPACITY' AND wait_ms = 0) OR (reason = 'QUEUE_FULL' AND wait_ms > 0))
        WHEN state = 'CANCELLED' THEN reason IS NOT NULL AND completion_origin IS NULL
            AND ((reason = 'SEALED_UNSEEN' AND wait_ms IS NULL)
              OR (reason IN ('CLIENT_CANCELLED','FENCED','RESTART','SHUTDOWN') AND wait_ms IS NOT NULL AND wait_ms > 0))
        WHEN state = 'EXPIRED' THEN reason IS NOT NULL AND reason = 'QUEUE_DEADLINE'
            AND wait_ms IS NOT NULL AND wait_ms > 0 AND completion_origin IS NULL
        WHEN state = 'SETTLED' THEN reason IS NOT NULL AND wait_ms IS NOT NULL AND completion_origin IS NOT NULL
            AND ((completion_origin = 'CLIENT' AND reason IN ('NOT_SUBMITTED','RETIRED','GENERATION_TERMINATED'))
              OR (completion_origin = 'ADMIN' AND reason = 'GENERATION_TERMINATED'))
        ELSE 0 END),
    CHECK (generation > 0 OR state = 'INITIAL'),
    CHECK (state <> 'QUEUED' OR deadline_ns >= {MIN_CLOCK} + wait_ms * 1000000)
)"""),
    ("table", "latest_admin_recovery", "latest_admin_recovery", f"""CREATE TABLE latest_admin_recovery (
    slot_id TEXT NOT NULL PRIMARY KEY REFERENCES slot(slot_id),
    generation INTEGER NOT NULL CHECK ({_int_check("generation", 1, MAX_SEQUENCE)}),
    fingerprint TEXT NOT NULL CHECK ({_text_pattern("fingerprint", 64, "[^0-9a-f]", exact=True)}),
    operator_id TEXT NOT NULL CHECK ({_id_check("operator_id")}),
    evidence_ref TEXT NOT NULL CHECK ({_text_pattern("evidence_ref", 128, "[^a-zA-Z0-9_.:-]")}),
    audit_time_ms INTEGER NOT NULL CHECK ({_int_check("audit_time_ms", 0, MAX_SEQUENCE)}),
    outcome TEXT NOT NULL CHECK (outcome = 'CLOSED'),
    settled_count INTEGER NOT NULL CHECK ({_int_check("settled_count", 0, 64)})
)"""),
    ("index", "slot_project", "slot", "CREATE INDEX slot_project ON slot(project_id)"),
    ("index", "lane_state_slot", "lane", "CREATE INDEX lane_state_slot ON lane(state, slot_id)"),
    ("index", "lane_project_fifo", "lane",
     "CREATE UNIQUE INDEX lane_project_fifo ON lane(project_id, rank) WHERE state = 'QUEUED'"),
)

_WEIGHTED_DOMAIN = _domain_ddl(
    WEIGHTED_SCHEMA_VERSION,
    f"weighted_position INTEGER NOT NULL CHECK ({_int_check('weighted_position', 0, MAX_TOTAL_WEIGHT - 1)})",
)
_WEIGHTED_DDL = tuple(_WEIGHTED_DOMAIN if row[1] == "domain" else row for row in _DDL)

_AUTO_INDEXES = (
    ("index", "sqlite_autoindex_project_1", "project", None),
    ("index", "sqlite_autoindex_slot_1", "slot", None),
    ("index", "sqlite_autoindex_slot_2", "slot", None),
    ("index", "sqlite_autoindex_slot_3", "slot", None),
    ("index", "sqlite_autoindex_lane_1", "lane", None),
    ("index", "sqlite_autoindex_latest_admin_recovery_1", "latest_admin_recovery", None),
)
_EXPECTED_SCHEMA = frozenset((*_DDL, *_AUTO_INDEXES))
_WEIGHTED_SCHEMA = frozenset((*_WEIGHTED_DDL, *_AUTO_INDEXES))


class LedgerError(Exception):
    """Storage or validation failure; no readiness or mutation success."""


class CommitUncertainError(LedgerError):
    """Bootstrap commit outcome is unknown; discard connection and do not retry."""


@dataclass(frozen=True)
class DomainRow:
    singleton: int
    schema_version: int
    domain_id: str
    config_digest: str
    global_limit: int
    global_queue_limit: int
    project_cursor: str | None
    weighted_position: int | None = None


@dataclass(frozen=True)
class ProjectRow:
    project_id: str
    cap: int
    queue_limit: int


@dataclass(frozen=True)
class SlotRow:
    slot_id: str
    project_id: str
    lanes: int
    queue_limit: int
    principal_id: str
    generation: int
    boot_nonce: str | None
    status: str


@dataclass(frozen=True)
class LaneRow:
    slot_id: str
    lane: int
    project_id: str
    generation: int
    seq: int
    state: str
    wait_ms: int | None
    reason: str | None
    completion_origin: str | None
    uncertain: int
    rank: int | None
    deadline_ns: int | None


@dataclass(frozen=True)
class RecoveryRow:
    slot_id: str
    generation: int
    fingerprint: str
    operator_id: str
    evidence_ref: str
    audit_time_ms: int
    outcome: str
    settled_count: int


@dataclass(frozen=True)
class LedgerSnapshot:
    domain: DomainRow
    projects: tuple[ProjectRow, ...]
    slots: tuple[SlotRow, ...]
    lanes: tuple[LaneRow, ...]
    recoveries: tuple[RecoveryRow, ...]
    weighted_cycle: tuple[str, ...] | None = None


def _require(condition: bool) -> None:
    if not condition:
        raise LedgerError("Ledger validation failed")


def _rows(connection: sqlite3.Connection, sql: str, args: tuple[object, ...] = ()) -> list[tuple[object, ...]]:
    # A dedicated stdlib connection with default tuple/text factories is
    # required; do not allow caller-supplied conversion to hide stored types.
    cursor = connection.execute(sql, args)
    return cast(list[tuple[object, ...]], cursor.fetchall())


def _scalar(connection: sqlite3.Connection, sql: str) -> object:
    rows = _rows(connection, sql)
    _require(len(rows) == 1 and len(rows[0]) == 1)
    return rows[0][0]


def _check_connection(connection: sqlite3.Connection) -> None:
    _require(connection.row_factory is None and connection.text_factory is str)
    dbs = _rows(connection, "PRAGMA database_list")
    _require(any(name == "main" and type(path) is str and bool(path) for _, name, path in dbs))
    _require(all(name in ("main", "temp") for _, name, _ in dbs))
    _require(not _rows(connection, "SELECT name FROM sqlite_temp_master LIMIT 1"))


def _settings(connection: sqlite3.Connection) -> None:
    for pragma, expected in (
        ("foreign_keys", 1), ("journal_mode", "delete"), ("synchronous", 3),
        ("page_size", PAGE_SIZE), ("max_page_count", MAX_PAGES),
        ("busy_timeout", 0), ("ignore_check_constraints", 0), ("trusted_schema", 0),
    ):
        actual = _scalar(connection, f"PRAGMA {pragma}")
        _require(type(actual) is type(expected) and actual == expected)
    pages = _scalar(connection, "PRAGMA page_count")
    _integer(pages, 0, MAX_PAGES)


def configure_writer(connection: sqlite3.Connection, *, initializing: bool = False) -> None:
    """Apply/read back durable settings on an idle caller-owned file connection.

    Existing non-DELETE journal mode is rejected, not converted. Initializing
    is only valid for a physically new, empty database. No connection or path
    is acquired here; failures must prevent the caller from serving.
    """
    try:
        _require(not connection.in_transaction)
        _check_connection(connection)
        _require(_scalar(connection, "PRAGMA journal_mode") == "delete")
        if initializing:
            _require(_scalar(connection, "PRAGMA page_count") == 0)
            connection.execute("PRAGMA page_size = 4096")
        _require(_scalar(connection, "PRAGMA journal_mode = DELETE") == "delete")
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = EXTRA")
        connection.execute("PRAGMA busy_timeout = 0")
        connection.execute("PRAGMA ignore_check_constraints = OFF")
        connection.execute("PRAGMA trusted_schema = OFF")
        connection.execute("PRAGMA max_page_count = 16384")
        _settings(connection)
    except (sqlite3.Error, UnicodeError, OverflowError):
        raise LedgerError("Ledger settings unavailable") from None


def _integer(value: object, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise LedgerError("Invalid ledger integer")
    return value


def _optional_integer(value: object, minimum: int, maximum: int) -> int | None:
    return None if value is None else _integer(value, minimum, maximum)


def _pattern(value: object, pattern: re.Pattern[str]) -> str:
    if type(value) is not str or pattern.fullmatch(value) is None:
        raise LedgerError("Invalid ledger text")
    return value


def _enum(value: object, allowed: tuple[str, ...]) -> str:
    if type(value) is not str or value not in allowed:
        raise LedgerError("Invalid ledger enum")
    return value


def _optional_enum(value: object, allowed: tuple[str, ...]) -> str | None:
    return None if value is None else _enum(value, allowed)


def recovery_fingerprint(
    domain_id: str, slot_id: str, generation: int,
    charged: tuple[tuple[int, int], ...], evidence_ref: str, operator_id: str,
) -> str:
    """Canonical v1 recovery request + authenticated operator fingerprint."""
    _pattern(domain_id, _NONCE)
    _pattern(slot_id, _ID)
    _pattern(operator_id, _ID)
    _pattern(evidence_ref, _EVIDENCE)
    _integer(generation, 1, MAX_SEQUENCE)
    _require(type(charged) is tuple and len(charged) <= 64)
    prior_lane = 0
    for pair in charged:
        _require(type(pair) is tuple and len(pair) == 2)
        lane, seq = pair
        _integer(lane, prior_lane + 1, 64)
        _integer(seq, 1, MAX_SEQUENCE)
        prior_lane = lane
    canonical = {
        "domain_id": domain_id, "slot_id": slot_id, "generation": generation,
        "charged": [{"lane": lane, "seq": seq} for lane, seq in charged],
        "evidence_ref": evidence_ref, "operator_id": operator_id,
    }
    return hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False, allow_nan=False).encode("utf-8")).hexdigest()


def _lane(row: tuple[object, ...]) -> LaneRow:
    a, b, c, d, e, f, g, h, i, j, k, l = row
    lane = LaneRow(
        _pattern(a, _ID), _integer(b, 1, 64), _pattern(c, _ID),
        _integer(d, 0, MAX_SEQUENCE), _integer(e, 0, MAX_SEQUENCE),
        _enum(f, ("INITIAL", "QUEUED", "GRANTED", "REJECTED", "CANCELLED", "EXPIRED", "SETTLED")),
        _optional_integer(g, 0, 30000),
        _optional_enum(h, ("CAPACITY", "QUEUE_FULL", "SEALED_UNSEEN", "CLIENT_CANCELLED",
                           "FENCED", "RESTART", "SHUTDOWN", "QUEUE_DEADLINE", "NOT_SUBMITTED",
                           "RETIRED", "GENERATION_TERMINATED")),
        _optional_enum(i, ("CLIENT", "ADMIN")), _integer(j, 0, 1),
        _optional_integer(k, 1, MAX_RANK), _optional_integer(l, MIN_CLOCK, MAX_RANK),
    )
    state, reason, wait = lane.state, lane.reason, lane.wait_ms
    _require((state == "INITIAL") == (lane.seq == 0))
    _require(lane.generation > 0 or state == "INITIAL")
    _require(state == "GRANTED" or lane.uncertain == 0)
    if state == "QUEUED":
        _require(lane.rank is not None and lane.deadline_ns is not None)
        if wait is None or lane.deadline_ns is None or lane.deadline_ns - wait * 1000000 < MIN_CLOCK:
            raise LedgerError("Invalid queue deadline")
    else:
        _require(lane.rank is None and lane.deadline_ns is None)
    if state != "SETTLED":
        _require(lane.completion_origin is None)
    positive_wait = wait is not None and wait > 0
    if state == "INITIAL":
        _require(reason is None and wait is None)
    elif state == "QUEUED":
        _require(reason is None and positive_wait)
    elif state == "GRANTED":
        _require(reason is None and wait is not None)
    elif state == "REJECTED":
        _require((reason == "CAPACITY" and wait == 0) or
                 (reason == "QUEUE_FULL" and positive_wait))
    elif state == "CANCELLED":
        _require((reason == "SEALED_UNSEEN" and wait is None) or
                 (reason in ("CLIENT_CANCELLED", "FENCED", "RESTART", "SHUTDOWN") and positive_wait))
    elif state == "EXPIRED":
        _require(reason == "QUEUE_DEADLINE" and positive_wait)
    elif state == "SETTLED":
        _require(wait is not None and (
            (lane.completion_origin == "CLIENT" and reason in ("NOT_SUBMITTED", "RETIRED", "GENERATION_TERMINATED"))
            or (lane.completion_origin == "ADMIN" and reason == "GENERATION_TERMINATED")))
    return lane


def _validate(connection: sqlite3.Connection, config: CoordinatorConfig) -> LedgerSnapshot:
    _check_connection(connection)
    _settings(connection)
    _require(type(config) is CoordinatorConfig)
    cycle = config.weighted_cycle
    version = SCHEMA_VERSION if cycle is None else WEIGHTED_SCHEMA_VERSION
    expected_schema = _EXPECTED_SCHEMA if cycle is None else _WEIGHTED_SCHEMA
    _require(_scalar(connection, "PRAGMA user_version") == version)
    schema = _rows(connection, "SELECT type,name,tbl_name,sql FROM main.sqlite_master LIMIT 15")
    _require(len(schema) == len(expected_schema) and frozenset(schema) == expected_schema)
    _require(_rows(connection, "PRAGMA integrity_check(1)") == [("ok",)])
    _require(connection.execute("PRAGMA foreign_key_check").fetchone() is None)

    projects = tuple(ProjectRow(p.id, p.cap, p.queue_limit) for p in config.projects)
    expected_slots = sorted(
        (s.id, p.id, s.lanes, s.queue_limit, s.id) for p in config.projects for s in p.slots
    )
    expected_lanes = sum(s[2] for s in expected_slots)
    _require(_scalar(connection, "SELECT count(*) FROM domain") == 1)
    _require(_scalar(connection, "SELECT count(*) FROM project") == len(projects))
    _require(_scalar(connection, "SELECT count(*) FROM slot") == len(expected_slots))
    _require(_scalar(connection, "SELECT count(*) FROM lane") == expected_lanes)
    recovery_count = _scalar(connection, "SELECT count(*) FROM latest_admin_recovery")
    _integer(recovery_count, 0, len(expected_slots))

    a, b, c, d, e, f, g = _rows(connection, "SELECT * FROM domain")[0]
    domain = DomainRow(_integer(a, 1, 1), _integer(b, version, version), _pattern(c, _NONCE),
                       _pattern(d, _DIGEST), _integer(e, 1, 16384), _integer(f, 0, 16384),
                       _pattern(g, _ID) if cycle is None else None,
                       None if cycle is None else _integer(g, 0, len(cycle) - 1))
    project_map = {p.project_id: p for p in projects}
    _require(domain.domain_id == config.domain_id and domain.config_digest == semantic_digest(config)
             and domain.global_limit == config.global_limit
             and domain.global_queue_limit == config.global_queue_limit
             and (cycle is not None or domain.project_cursor in project_map))
    actual_projects = tuple(
        ProjectRow(_pattern(a, _ID), _integer(b, 1, 16384), _integer(c, 0, 1024))
        for a, b, c in _rows(connection, "SELECT * FROM project ORDER BY project_id")
    )
    _require(actual_projects == projects)

    slots: list[SlotRow] = []
    for row, expected in zip(_rows(connection, "SELECT * FROM slot ORDER BY slot_id"),
                             expected_slots, strict=True):
        a, b, c, d, e, f, g, h = row
        slot = SlotRow(_pattern(a, _ID), _pattern(b, _ID), _integer(c, 1, 64),
                       _integer(d, 0, 64), _pattern(e, _ID),
                       _integer(f, 0, MAX_SEQUENCE), None if g is None else _pattern(g, _NONCE),
                       _enum(h, ("NEVER", "ACTIVE", "FENCED", "CLOSED")))
        _require((slot.slot_id, slot.project_id, slot.lanes, slot.queue_limit, slot.principal_id) == expected)
        _require((slot.status == "NEVER") == (slot.generation == 0) == (slot.boot_nonce is None))
        slots.append(slot)
    slot_map = {s.slot_id: s for s in slots}

    lanes: list[LaneRow] = []
    active: Counter[str] = Counter()
    queued: Counter[str] = Counter()
    slot_queued: Counter[str] = Counter()
    ranks: set[tuple[str, int]] = set()
    admin_rows: dict[str, list[tuple[int, int]]] = {}
    expected_keys = ((slot.slot_id, n) for slot in slots for n in range(1, slot.lanes + 1))
    for row, key in zip(_rows(connection, "SELECT * FROM lane ORDER BY slot_id, lane"), expected_keys, strict=True):
        lane = _lane(row)
        _require((lane.slot_id, lane.lane) == key)
        slot = slot_map[key[0]]
        _require(lane.project_id == slot.project_id and lane.generation == slot.generation)
        if slot.status == "NEVER":
            _require(lane.state == "INITIAL")
        if slot.status == "CLOSED":
            _require(lane.state not in ("GRANTED", "QUEUED"))
        if slot.status == "FENCED":
            _require(lane.state != "QUEUED" and (lane.state != "GRANTED" or lane.uncertain == 1))
        if slot.status == "ACTIVE":
            _require(lane.reason != "FENCED")
        if lane.state == "GRANTED":
            active[lane.project_id] += 1
        if lane.state == "QUEUED":
            queued[lane.project_id] += 1
            slot_queued[lane.slot_id] += 1
            if lane.rank is None:
                raise LedgerError("Missing queue rank")
            rank = (lane.project_id, lane.rank)
            _require(rank not in ranks)
            ranks.add(rank)
        if lane.completion_origin == "ADMIN":
            admin_rows.setdefault(lane.slot_id, []).append((lane.lane, lane.seq))
        lanes.append(lane)
    _require(sum(active.values()) <= domain.global_limit and sum(queued.values()) <= domain.global_queue_limit)
    for project in projects:
        _require(active[project.project_id] <= project.cap and queued[project.project_id] <= project.queue_limit)
    for slot in slots:
        _require(slot_queued[slot.slot_id] <= slot.queue_limit)

    recoveries: list[RecoveryRow] = []
    for row in _rows(connection, "SELECT * FROM latest_admin_recovery ORDER BY slot_id"):
        a, b, c, d, e, f, g, h = row
        marker = RecoveryRow(_pattern(a, _ID), _integer(b, 1, MAX_SEQUENCE), _pattern(c, _DIGEST),
                             _pattern(d, _ID), _pattern(e, _EVIDENCE), _integer(f, 0, MAX_SEQUENCE),
                             _enum(g, ("CLOSED",)), _integer(h, 0, 64))
        slot_or_none = slot_map.get(marker.slot_id)
        if slot_or_none is None:
            raise LedgerError("Invalid recovery scope")
        slot = slot_or_none
        _require(marker.operator_id == config.admin.id and marker.generation <= slot.generation
                 and marker.settled_count <= slot.lanes)
        if marker.generation == slot.generation:
            _require(slot.status == "CLOSED")
            charged = tuple(admin_rows.pop(slot.slot_id, []))
            _require(marker.settled_count == len(charged))
            _require(marker.fingerprint == recovery_fingerprint(
                domain.domain_id, slot.slot_id, marker.generation, charged, marker.evidence_ref, marker.operator_id))
        recoveries.append(marker)
    _require(not admin_rows)
    return LedgerSnapshot(domain, actual_projects, tuple(slots), tuple(lanes), tuple(recoveries), cycle)


def _rollback(connection: sqlite3.Connection) -> None:
    # Explicit SQL transaction control also works with connections created
    # with isolation_level=None / Python 3.12+ autocommit=True.
    try:
        connection.execute("ROLLBACK")
    except sqlite3.Error:
        raise LedgerError("Ledger rollback unavailable; discard connection") from None


def validate_ledger(connection: sqlite3.Connection, config: CoordinatorConfig) -> LedgerSnapshot:
    """Read a validated consistent snapshot; never perform repairs.

    A caller-held write transaction may be validated before commit. If idle,
    this routine uses a read transaction and ends it without writing. Failure
    in a caller-held transaction requires caller rollback/unavailability.
    """
    owns_transaction = not connection.in_transaction
    try:
        if owns_transaction:
            connection.execute("BEGIN")
        return _validate(connection, config)
    except (sqlite3.Error, UnicodeError, OverflowError, ValueError):
        raise LedgerError("Ledger validation unavailable") from None
    finally:
        if owns_transaction and connection.in_transaction:
            _rollback(connection)


def bootstrap_ledger(connection: sqlite3.Connection, config: CoordinatorConfig) -> LedgerSnapshot:
    """Provision a new empty file atomically after caller verifies clean domain.

    This routine cannot establish exclusive filesystem authority or directory
    fsync. Its result is *not* a complete bootstrap/readiness certification.
    """
    _require(type(config) is CoordinatorConfig)
    configure_writer(connection, initializing=True)
    version = WEIGHTED_SCHEMA_VERSION if config.weighted_policy else SCHEMA_VERSION
    try:
        connection.execute("BEGIN IMMEDIATE")
        # SQLite may initialize page 1 inside BEGIN IMMEDIATE. The physical
        # zero-page precondition was verified immediately before this under
        # the caller's exclusive lifetime lock.
        _integer(_scalar(connection, "PRAGMA page_count"), 0, 1)
        _require(_scalar(connection, "PRAGMA user_version") == 0)
        _require(not _rows(connection, "SELECT name FROM main.sqlite_master LIMIT 1"))
        for _, _, _, ddl in (_WEIGHTED_DDL if config.weighted_policy else _DDL):
            connection.execute(ddl)
        connection.execute(f"PRAGMA user_version = {version}")
        for project in config.projects:
            connection.execute("INSERT INTO project VALUES (?,?,?)", (project.id, project.cap, project.queue_limit))
            for slot in project.slots:
                connection.execute("INSERT INTO slot VALUES (?,?,?,?,?,0,NULL,'NEVER')",
                                   (slot.id, project.id, slot.lanes, slot.queue_limit, slot.id))
                connection.executemany(
                    "INSERT INTO lane VALUES (?,?,?,0,0,'INITIAL',NULL,NULL,NULL,0,NULL,NULL)",
                    ((slot.id, index, project.id) for index in range(1, slot.lanes + 1)),
                )
        connection.execute("INSERT INTO domain VALUES (1,?,?,?,?,?,?)",
                           (version, config.domain_id, semantic_digest(config), config.global_limit,
                            config.global_queue_limit, 0 if config.weighted_policy else config.projects[0].id))
        result = _validate(connection, config)
    except BaseException as error:
        if connection.in_transaction:
            _rollback(connection)
        if isinstance(error, (sqlite3.Error, UnicodeError, OverflowError)):
            raise LedgerError("Ledger bootstrap failed before commit") from None
        raise
    try:
        connection.execute("COMMIT")
        _require(not connection.in_transaction)
    except BaseException:
        # Not proven rolled back. The owner must discard the connection and
        # investigate the initial file instead of reporting success/retrying.
        raise CommitUncertainError("Ledger bootstrap commit outcome unknown") from None
    return result
