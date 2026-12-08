"""Pure projections over synthetic, semantically valid committed snapshots."""
from __future__ import annotations

from dataclasses import replace

import pytest

from pycompute_guard._coordinator_dispatch import AuthenticatedRequest
from pycompute_guard._coordinator_files import Principal
from pycompute_guard._coordinator_protocol import (
    MAX_COUNTER, ROUTES, ErrorCode, Operation, Result, WireError, build_request,
    encode_response, parse_response,
)
from pycompute_guard._coordinator_schema import (
    MAX_RANK, MIN_CLOCK, DomainRow, LaneRow, LedgerSnapshot, ProjectRow,
    RecoveryRow, SlotRow, recovery_fingerprint,
)
from pycompute_guard._coordinator_views import (
    AgeContext, Readiness, RecoveryHint, lane_result, projects_result,
    registration_result, status_result,
)

_DOMAIN = "a" * 32
_NONCE = "b" * 32
_OTHER_NONCE = "c" * 32
_ADMIN = Principal("operator")
_OWN = Principal("slot-a", "project-a", "slot-a")
_SIBLING = Principal("slot-b", "project-a", "slot-b")
_OTHER = Principal("slot-c", "project-b", "slot-c")
_CLOSED = Principal("slot-d", "project-b", "slot-d")
_NOW = 100_000_000


def _request(operation: Operation, principal: Principal = _OWN, **kwargs: object) -> AuthenticatedRequest:
    defaults: dict[str, object] = {"domain_id": _DOMAIN}
    if operation in (Operation.ACQUIRE, Operation.READ, Operation.CANCEL, Operation.COMPLETE, Operation.CLOSE):
        defaults.update(generation=2, boot_nonce=_NONCE)
    if operation in (Operation.ACQUIRE, Operation.READ, Operation.CANCEL, Operation.COMPLETE):
        defaults.update(lane=1, seq=4)
    if operation == Operation.STATUS:
        defaults.update(slot_id=None, after_lane=0, limit=8)
    if operation == Operation.PROJECTS:
        defaults.update(after=0, limit=8)
    request = build_request(operation, {**defaults, **kwargs})
    return AuthenticatedRequest(principal, request, ROUTES[operation].listener)


def _lane(slot: SlotRow, lane: int, state: str = "INITIAL", *, seq: int = 0,
          wait: int | None = None, reason: str | None = None, origin: str | None = None,
          uncertain: int = 0, rank: int | None = None, deadline: int | None = None) -> LaneRow:
    return LaneRow(slot.slot_id, lane, slot.project_id, slot.generation, seq, state,
                   wait, reason, origin, uncertain, rank, deadline)


@pytest.fixture
def snapshot() -> LedgerSnapshot:
    a = SlotRow("slot-a", "project-a", 10, 3, "slot-a", 2, _NONCE, "ACTIVE")
    b = SlotRow("slot-b", "project-a", 1, 0, "slot-b", 4, _OTHER_NONCE, "FENCED")
    c = SlotRow("slot-c", "project-b", 2, 2, "slot-c", 0, None, "NEVER")
    d = SlotRow("slot-d", "project-b", 1, 0, "slot-d", 3, _OTHER_NONCE, "CLOSED")
    fingerprint = recovery_fingerprint(_DOMAIN, d.slot_id, 3, ((1, 7),), "verified.ref", _ADMIN.principal_id)
    return LedgerSnapshot(
        DomainRow(1, 1, _DOMAIN, "0" * 64, 8, 8, "project-a"),
        (ProjectRow("project-a", 4, 3), ProjectRow("project-b", 4, 2)),
        (a, b, c, d),
        (
            _lane(a, 1, "GRANTED", seq=4, wait=0),
            _lane(a, 2, "QUEUED", seq=1, wait=30, rank=2, deadline=_NOW + 10_000_000),
            _lane(a, 3, "REJECTED", seq=9, wait=0, reason="CAPACITY"),
            _lane(a, 4, "CANCELLED", seq=3, reason="SEALED_UNSEEN"),
            _lane(a, 5, "EXPIRED", seq=2, wait=1, reason="QUEUE_DEADLINE"),
            _lane(a, 6, "SETTLED", seq=7, wait=0, reason="RETIRED", origin="CLIENT"),
            _lane(a, 7), _lane(a, 8),
            _lane(a, 9, "QUEUED", seq=1, wait=100, rank=1, deadline=_NOW + 10_000_000),
            _lane(a, 10, "GRANTED", seq=3, wait=1),
            _lane(b, 1, "GRANTED", seq=8, wait=9, uncertain=1),
            _lane(c, 1), _lane(c, 2),
            _lane(d, 1, "SETTLED", seq=7, wait=0, reason="GENERATION_TERMINATED", origin="ADMIN"),
        ),
        (RecoveryRow(d.slot_id, 3, fingerprint, _ADMIN.principal_id, "verified.ref", 100,
                     "CLOSED", 1),),
    )


def _roundtrip(result: Result) -> None:
    status, body = encode_response(result)
    assert status == 200 and len(body) <= 4096
    assert parse_response(result.operation, status, body) == result


def test_registration_status_and_retries(snapshot: LedgerSnapshot) -> None:
    for principal, generation, nonce, status in (
        (_OWN, 2, _NONCE, "ACTIVE"), (_SIBLING, 4, _OTHER_NONCE, "FENCED"),
        (_OTHER, 0, None, "NEVER"), (_CLOSED, 3, _OTHER_NONCE, "CLOSED"),
    ):
        result = registration_result(snapshot, _request(Operation.REGISTRATION_STATUS, principal))
        assert result.fields == {"domain_id": _DOMAIN, "project_id": principal.project_id,
                                 "slot_id": principal.slot_id, "generation": generation,
                                 "boot_nonce": nonce, "status": status,
                                 "lanes": next(s.lanes for s in snapshot.slots if s.slot_id == principal.slot_id)}
        _roundtrip(result)
        if generation:
            assert registration_result(snapshot, _request(Operation.REGISTER, principal,
                       expected_generation=generation - 1, boot_nonce=nonce)).fields == result.fields
    closed = registration_result(snapshot, _request(Operation.CLOSE, _CLOSED,
                                                     generation=3, boot_nonce=_OTHER_NONCE))
    assert closed.fields["status"] == "CLOSED"


def test_admin_registration_and_persisted_recovery_count(snapshot: LedgerSnapshot) -> None:
    fence = registration_result(snapshot, _request(Operation.FENCE, _ADMIN, slot_id="slot-b", generation=4))
    assert fence.fields == {"domain_id": _DOMAIN, "project_id": "project-a", "slot_id": "slot-b",
                            "generation": 4, "status": "FENCED", "lanes": 1}
    request = _request(Operation.RECOVER, _ADMIN, slot_id="slot-d", generation=3,
                       charged=[{"lane": 1, "seq": 7}], evidence_ref="verified.ref")
    recovered = registration_result(snapshot, request)
    assert recovered.fields == {"domain_id": _DOMAIN, "project_id": "project-b", "slot_id": "slot-d",
                                "generation": 3, "status": "CLOSED", "lanes": 1, "settled_count": 1}
    _roundtrip(recovered)
    _, body = encode_response(recovered)
    assert b"verified.ref" not in body and b"fingerprint" not in body and _OTHER_NONCE.encode() not in body
    # Older receipts cannot stand in for this generation's count.
    with pytest.raises(WireError, match="CONFLICT"):
        registration_result(replace(snapshot, recoveries=(replace(snapshot.recoveries[0], generation=2),)), request)


def test_authoritative_lane_current_and_sealed_replay(snapshot: LedgerSnapshot) -> None:
    current = lane_result(snapshot, _request(Operation.ACQUIRE, wait_ms=0))
    assert current.fields == {
        "domain_id": _DOMAIN, "slot_id": "slot-a", "generation": 2, "boot_nonce": _NONCE,
        "registration_status": "ACTIVE", "lane": 1, "seq": 4, "state": "GRANTED",
        "wait_ms": 0, "reason": None, "uncertain": False, "origin": None,
    }
    sealed = lane_result(snapshot, _request(Operation.ACQUIRE, lane=4, seq=3, wait_ms=30000))
    assert sealed.fields["state"] == "CANCELLED" and sealed.fields["wait_ms"] is None
    uncertain = lane_result(snapshot, _request(Operation.CANCEL, _SIBLING, generation=4,
                                               boot_nonce=_OTHER_NONCE, seq=8))
    assert uncertain.fields["uncertain"] is True and uncertain.fields["registration_status"] == "FENCED"
    settled = lane_result(snapshot, _request(Operation.COMPLETE, lane=6, seq=7, reason="RETIRED"))
    assert settled.fields["origin"] == "CLIENT"
    for result in (current, sealed, uncertain, settled):
        _roundtrip(result)


@pytest.mark.parametrize("lane,seq,prior", [(7, 1, "INITIAL"), (3, 10, "REJECTED"), (6, 8, "SETTLED")])
def test_unseen_next(snapshot: LedgerSnapshot, lane: int, seq: int, prior: str) -> None:
    result = lane_result(snapshot, _request(Operation.READ, lane=lane, seq=seq), unseen_next=True)
    previous = snapshot.lanes[lane - 1]
    assert result.fields["state"] == "UNSEEN_NEXT" and result.fields["seq"] == seq
    assert result.fields["uncertain"] is False
    assert all(result.fields[k] is None for k in ("reason", "origin", "wait_ms"))
    assert result.fields["prior"] == {"seq": seq - 1, "state": prior,
                                     "reason": previous.reason, "origin": previous.completion_origin,
                                     "wait_ms": previous.wait_ms, "uncertain": False}
    _roundtrip(result)


def test_closed_unseen_and_identity_errors(snapshot: LedgerSnapshot) -> None:
    closed = lane_result(snapshot, _request(Operation.READ, _CLOSED, generation=3,
                                           boot_nonce=_OTHER_NONCE, seq=8), unseen_next=True)
    assert closed.fields["registration_status"] == "CLOSED"
    assert closed.fields["prior"] == {"seq": 7, "state": "SETTLED", "reason": "GENERATION_TERMINATED",
                                      "wait_ms": 0, "origin": "ADMIN", "uncertain": False}
    for request, unseen in (
        (_request(Operation.READ, seq=5), True),  # live predecessor
        (_request(Operation.READ, lane=7, seq=2), True),  # sequence gap
        (_request(Operation.READ, lane=7, seq=1), False),
        (_request(Operation.READ, generation=1), False),
        (_request(Operation.READ, boot_nonce=_OTHER_NONCE), False),
        (_request(Operation.ACQUIRE, wait_ms=1), False),
    ):
        with pytest.raises(WireError, match="CONFLICT"):
            lane_result(snapshot, request, unseen_next=unseen)


def test_exact_scope_counts_and_cursor_independent_of_page(snapshot: LedgerSnapshot) -> None:
    request = _request(Operation.STATUS, limit=1, after_lane=4)
    status = status_result(snapshot, request)
    assert status.fields == {
        "domain_id": _DOMAIN, "scope": "slot", "readiness": "READY", "budget_source": "OPERATOR_EXPLICIT",
        "global_limit": None, "project_id": "project-a", "slot_id": "slot-a", "generation": 2,
        "registration_status": "ACTIVE", "lanes": 10, "active": 2, "queued": 2, "uncertain": 0,
        "oldest_queue_age_ms": None, "oldest_grant_age_ms": None, "recovery_hint": "NONE", "next_after": 5,
        "items": ({"lane": 5, "seq": 2, "state": "EXPIRED", "wait_ms": 1,
                   "reason": "QUEUE_DEADLINE", "origin": None, "uncertain": False, "age_ms": None},),
    }
    # Null and explicit self target refer to exactly the same trusted scope.
    assert status_result(snapshot, _request(Operation.STATUS, slot_id="slot-a", limit=1, after_lane=4)) == status
    assert status_result(snapshot, _request(Operation.STATUS, _ADMIN, slot_id="slot-a", limit=1, after_lane=4)) == status
    last = status_result(snapshot, _request(Operation.STATUS, after_lane=8))
    assert last.fields["next_after"] is None
    assert len(last.fields["items"]) == 2
    for after in (10, 64):
        empty = status_result(snapshot, _request(Operation.STATUS, after_lane=after))
        assert empty.fields["items"] == () and empty.fields["next_after"] is None
        assert empty.fields["active"] == 2 and empty.fields["queued"] == 2
    _, body = encode_response(status)
    for forbidden in (b"slot-b", b"project-b", b"boot_nonce", _NONCE.encode(), b"rank", b"deadline_ns"):
        assert forbidden not in body
    _roundtrip(status)


def test_aggregate_status_and_readiness_hint(snapshot: LedgerSnapshot) -> None:
    aggregate = status_result(snapshot, _request(Operation.STATUS, _ADMIN))
    assert aggregate.fields == {
        "domain_id": _DOMAIN, "scope": "aggregate", "readiness": "READY", "budget_source": "OPERATOR_EXPLICIT",
        "global_limit": 8, "project_id": None, "slot_id": None, "generation": None,
        "registration_status": None, "lanes": None, "active": 3, "queued": 2, "uncertain": 1,
        "oldest_queue_age_ms": None, "oldest_grant_age_ms": None,
        "recovery_hint": "VERIFY_CONTAINMENT", "items": (), "next_after": None,
    }
    own = status_result(snapshot, _request(Operation.STATUS), readiness=Readiness.DRAINING)
    assert own.fields["readiness"] == "DRAINING" and own.fields["recovery_hint"] == "RETAIN_RECONCILE"
    fenced = status_result(snapshot, _request(Operation.STATUS, _SIBLING))
    assert fenced.fields["recovery_hint"] == "VERIFY_CONTAINMENT"
    assert fenced.fields["active"] == fenced.fields["uncertain"] == 1
    unavailable = status_result(snapshot, _request(Operation.STATUS), readiness=Readiness.UNAVAILABLE,
                                recovery_hint=RecoveryHint.FULL_DOMAIN_RECOVERY)
    assert unavailable.fields["active"] == 2  # owner still has verified committed counts
    assert unavailable.fields["recovery_hint"] == "FULL_DOMAIN_RECOVERY"
    with pytest.raises(WireError, match="UNAVAILABLE"):
        status_result(None, _request(Operation.STATUS), readiness=Readiness.UNAVAILABLE)
    with pytest.raises(WireError, match="UNAVAILABLE"):
        projects_result(None, _request(Operation.PROJECTS, _ADMIN))
    _roundtrip(aggregate)


def test_checked_ages_oldest_and_unknown(snapshot: LedgerSnapshot) -> None:
    context = AgeContext(_NOW, {("slot-a", 2, 1, 4): _NOW - 11_000_001,
                               ("slot-a", 2, 10, 3): _NOW - 27_000_000})
    first = status_result(snapshot, _request(Operation.STATUS, limit=2), ages=context)
    assert first.fields["oldest_queue_age_ms"] == 90  # lane 9, off-page
    assert first.fields["oldest_grant_age_ms"] == 27  # lane 10, off-page
    assert [item["age_ms"] for item in first.fields["items"]] == [11, 20]
    aggregate = status_result(snapshot, _request(Operation.STATUS, _ADMIN), ages=context)
    assert aggregate.fields["oldest_grant_age_ms"] is None  # sibling's grant unknown
    for bad_timestamp in (_NOW + 1, MAX_RANK + 1, MIN_CLOCK - 1, True):
        invalid = AgeContext(_NOW, {("slot-a", 2, 1, 4): bad_timestamp, ("slot-a", 2, 10, 3): _NOW})
        output = status_result(snapshot, _request(Operation.STATUS), ages=invalid)
        assert output.fields["oldest_grant_age_ms"] is None
        assert output.fields["oldest_queue_age_ms"] == 90
        assert output.fields["items"][0]["age_ms"] is None
    stale = AgeContext(_NOW, {("slot-a", 1, 1, 4): 0, ("slot-a", 2, 10, 2): 0})
    output = status_result(snapshot, _request(Operation.STATUS), ages=stale)
    assert output.fields["oldest_grant_age_ms"] is None
    for invalid_clock in (MIN_CLOCK - 1, MAX_RANK + 1, True, 0):
        output = status_result(snapshot, _request(Operation.STATUS), ages=AgeContext(invalid_clock))
        assert output.fields["oldest_queue_age_ms"] is None
    output = status_result(snapshot, _request(Operation.STATUS, _OTHER), ages=context)
    assert output.fields["oldest_grant_age_ms"] is output.fields["oldest_queue_age_ms"] is None
    assert [item["age_ms"] for item in output.fields["items"]] == [None, None]
    _roundtrip(first)


def test_projects_pages_exact_counts(snapshot: LedgerSnapshot) -> None:
    one = projects_result(snapshot, _request(Operation.PROJECTS, _ADMIN, limit=1))
    assert one.fields == {"domain_id": _DOMAIN, "items": ({"project_id": "project-a", "cap": 4,
                         "queue_limit": 3, "active": 3, "queued": 2, "uncertain": 1, "slots": 2},),
                          "next_after": 1}
    two = projects_result(snapshot, _request(Operation.PROJECTS, _ADMIN, after=1, limit=1))
    assert two.fields == {"domain_id": _DOMAIN, "items": ({"project_id": "project-b", "cap": 4,
                         "queue_limit": 2, "active": 0, "queued": 0, "uncertain": 0, "slots": 2},),
                          "next_after": None}
    empty = projects_result(snapshot, _request(Operation.PROJECTS, _ADMIN, after=16))
    assert empty.fields["items"] == () and empty.fields["next_after"] is None
    _roundtrip(one)
    _roundtrip(two)


def test_scope_denials(snapshot: LedgerSnapshot) -> None:
    for request in (
        _request(Operation.STATUS, slot_id="slot-b"),
        _request(Operation.STATUS, slot_id="slot-c"),
        _request(Operation.STATUS, slot_id="missing"),
        _request(Operation.STATUS, _ADMIN, slot_id="missing"),
        _request(Operation.STATUS, Principal("slot-a", "project-b", "slot-a")),
        _request(Operation.STATUS, domain_id="f" * 32),
    ):
        with pytest.raises(WireError, match="DENIED") as exc:
            status_result(snapshot, request)
        assert exc.value.code == ErrorCode.DENIED
    with pytest.raises(WireError, match="DENIED"):
        projects_result(snapshot, _request(Operation.PROJECTS))
    with pytest.raises(WireError, match="DENIED"):
        registration_result(snapshot, _request(Operation.REGISTRATION_STATUS, _ADMIN))
    # A mismatched operation cannot return an otherwise valid result.
    with pytest.raises(WireError, match="UNKNOWN_OPERATION"):
        status_result(snapshot, _request(Operation.REGISTRATION_STATUS))


def test_maximum_owner_page_bounds() -> None:
    # Deliberately use largest identity/counter widths and all final-page edges.
    projects = tuple(ProjectRow(f"p{i:02d}" + "x" * 29, 64, 64) for i in range(16))
    slots = tuple(SlotRow(f"s{i:02d}" + "y" * 29, project.project_id, 64, 64,
                          f"s{i:02d}" + "y" * 29, MAX_COUNTER, _NONCE, "CLOSED")
                  for i, project in enumerate(projects))
    lanes = tuple(_lane(slot, i, "SETTLED", seq=MAX_COUNTER, wait=30000,
                        reason="GENERATION_TERMINATED", origin="CLIENT")
                  for slot in slots for i in range(1, 65))
    snapshot = LedgerSnapshot(DomainRow(1, 1, _DOMAIN, "0" * 64, 1024, 1024,
                                        projects[0].project_id), projects, slots, lanes, ())
    first = slots[0]
    principal = Principal(first.slot_id, first.project_id, first.slot_id)
    for after in range(0, 64, 8):
        result = status_result(snapshot, _request(Operation.STATUS, principal, after_lane=after))
        assert len(result.fields["items"]) == 8
        assert result.fields["next_after"] == (after + 8 if after + 8 < 64 else None)
        assert result.fields["active"] == result.fields["queued"] == result.fields["uncertain"] == 0
        assert [item["lane"] for item in result.fields["items"]] == list(range(after + 1, after + 9))
        _roundtrip(result)
    for after in (0, 8):
        result = projects_result(snapshot, _request(Operation.PROJECTS, _ADMIN, after=after))
        assert len(result.fields["items"]) == 8
        assert result.fields["next_after"] == (8 if after == 0 else None)
        assert [item["project_id"] for item in result.fields["items"]] == [p.project_id for p in projects[after:after + 8]]
        _roundtrip(result)
