"""Pure, bounded wire projections from an owner-verified ledger snapshot.

The single owner selects a committed linearization point and determines whether
an operation may return success (including exact replay, recovery fingerprint,
incarnation and transition checks). These functions do not authenticate, read
storage, mutate a lane, authorize a grant, or decide whether a new sequence is
legal. Never supply a cached snapshot after its committed provenance is lost.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TypeAlias, cast

from ._coordinator_dispatch import AuthenticatedRequest
from ._coordinator_protocol import (
    MAX_COUNTER, ROUTES, ErrorCode, Operation, ProtocolError, Result, Role,
    WireError, build_result, check_request_scope, check_response_identity,
)
from ._coordinator_schema import MAX_RANK, MIN_CLOCK, LaneRow, LedgerSnapshot, SlotRow

_NS_PER_MS = 1_000_000


class Readiness(StrEnum):
    READY = "READY"
    DRAINING = "DRAINING"
    UNAVAILABLE = "UNAVAILABLE"


class RecoveryHint(StrEnum):
    NONE = "NONE"
    RETAIN_RECONCILE = "RETAIN_RECONCILE"
    VERIFY_CONTAINMENT = "VERIFY_CONTAINMENT"
    FULL_DOMAIN_RECOVERY = "FULL_DOMAIN_RECOVERY"


# The full incarnation/lane/sequence identity prevents reusing a stale entry
# after completion, sequence advance or generation rollover. A cache belongs
# to one domain and the current owner's clock epoch only.
GrantKey: TypeAlias = tuple[str, int, int, int]


@dataclass(frozen=True, slots=True)
class AgeContext:
    """Optional current-epoch owner diagnostic times, in signed ns.

    Omit this context when the monotonic epoch is unverified (e.g. reopen).
    The owner samples the current clock and discards invalid/old cache entries;
    only matching live grant identities may produce known grant durations.
    No age, including a known age, has any effect on entitlement.
    """

    now_ns: int
    grant_started_ns: Mapping[GrantKey, int] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "grant_started_ns", MappingProxyType(dict(self.grant_started_ns)))


_REG_OPS = frozenset({Operation.REGISTRATION_STATUS, Operation.REGISTER, Operation.CLOSE,
                      Operation.FENCE, Operation.RECOVER})
_LANE_OPS = frozenset({Operation.ACQUIRE, Operation.READ, Operation.CANCEL, Operation.COMPLETE})


def _scope(snapshot: LedgerSnapshot, admitted: AuthenticatedRequest) -> SlotRow | None:
    """Use the principal's immutable enrollment, not a slot-supplied label."""
    request, principal = admitted.request, admitted.principal
    if admitted.listener != ROUTES[request.operation].listener:
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    role = Role.ADMIN if principal.is_admin else Role.SLOT
    if principal.is_admin:
        check_request_scope(request, role=role, domain_id=snapshot.domain.domain_id)
        target = request.fields.get("slot_id")
        if target is None:
            return None
        return _find_slot(snapshot, target)
    slot = _find_slot(snapshot, principal.slot_id)
    if slot.project_id != principal.project_id or slot.principal_id != principal.principal_id:
        raise WireError(ErrorCode.DENIED)
    check_request_scope(request, role=role, domain_id=snapshot.domain.domain_id,
                        slot_id=slot.slot_id, lanes=slot.lanes)
    return slot


def _find_slot(snapshot: LedgerSnapshot, target: object) -> SlotRow:
    for slot in snapshot.slots:
        if slot.slot_id == target:
            return slot
    raise WireError(ErrorCode.DENIED)


def _verified(snapshot: LedgerSnapshot | None) -> LedgerSnapshot:
    if snapshot is None:
        # Without trustworthy committed state there is no safe normal result.
        raise WireError(ErrorCode.UNAVAILABLE)
    return snapshot


def _result(admitted: AuthenticatedRequest, fields: Mapping[str, object],
            slot: SlotRow | None) -> Result:
    result = build_result(admitted.request.operation, fields)
    # Defense against projecting an unrelated committed identity. This does
    # not replace owner replay, legality or recovery fingerprint checks.
    try:
        check_response_identity(
            admitted.request, result,
            role=Role.ADMIN if admitted.principal.is_admin else Role.SLOT,
            slot_id=slot.slot_id if slot is not None else None,
            project_id=slot.project_id if slot is not None else None,
            lanes=slot.lanes if slot is not None else None,
        )
    except ProtocolError:
        raise WireError(ErrorCode.CONFLICT) from None
    return result


def registration_result(snapshot: LedgerSnapshot, admitted: AuthenticatedRequest) -> Result:
    """Project current registration (owner checked operation/replay legality).

    RECOVER requires the owner to have matched its persisted fingerprint; this
    projection reads the matching generation's original receipt count only.
    """
    operation = admitted.request.operation
    if operation not in _REG_OPS:
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    slot = _scope(snapshot, admitted)
    if slot is None:
        raise WireError(ErrorCode.DENIED)
    fields: dict[str, object] = {
        "domain_id": snapshot.domain.domain_id, "project_id": slot.project_id,
        "slot_id": slot.slot_id, "generation": slot.generation, "status": slot.status,
        "lanes": slot.lanes,
    }
    if not admitted.principal.is_admin:
        fields["boot_nonce"] = slot.boot_nonce
    if operation == Operation.RECOVER:
        for receipt in snapshot.recoveries:
            if (receipt.slot_id == slot.slot_id and receipt.generation == slot.generation
                    and receipt.operator_id == admitted.principal.principal_id):
                fields["settled_count"] = receipt.settled_count
                break
        else:
            raise WireError(ErrorCode.CONFLICT)
    return _result(admitted, fields, slot)


def _row_fields(row: LaneRow) -> dict[str, object]:
    return {"seq": row.seq, "state": row.state, "wait_ms": row.wait_ms,
            "reason": row.reason, "uncertain": bool(row.uncertain),
            "origin": row.completion_origin}


def lane_result(snapshot: LedgerSnapshot, admitted: AuthenticatedRequest, *,
                unseen_next: bool = False) -> Result:
    """Project a committed exact-sequence row or owner-approved UNSEEN_NEXT.

    A read of the legal next sequence is observational, without mutation or
    terminal acknowledgment. The owner determines legal observation before
    requesting this projection; the wire validator checks snapshot shape.
    """
    operation = admitted.request.operation
    if operation not in _LANE_OPS:
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    slot = _scope(snapshot, admitted)
    if slot is None:
        raise WireError(ErrorCode.DENIED)
    q = admitted.request.fields
    for row in snapshot.lanes:
        if row.slot_id == slot.slot_id and row.lane == q["lane"]:
            break
    else:
        raise WireError(ErrorCode.UNAVAILABLE)
    fields: dict[str, object] = {
        "domain_id": snapshot.domain.domain_id, "slot_id": slot.slot_id,
        "generation": slot.generation, "boot_nonce": slot.boot_nonce,
        "registration_status": slot.status, "lane": row.lane,
    }
    if unseen_next:
        if operation != Operation.READ or q["seq"] != row.seq + 1 or row.state in ("QUEUED", "GRANTED"):
            raise WireError(ErrorCode.CONFLICT)
        fields.update(seq=q["seq"], state="UNSEEN_NEXT", wait_ms=None, reason=None,
                      uncertain=False, origin=None, prior=_row_fields(row))
    else:
        if q["seq"] != row.seq or row.seq == 0:
            raise WireError(ErrorCode.CONFLICT)
        fields.update(_row_fields(row))
    return _result(admitted, fields, slot)


def _clock(value: object) -> bool:
    return type(value) is int and MIN_CLOCK <= value <= MAX_RANK


def _age_ms(row: LaneRow, context: AgeContext | None) -> int | None:
    if context is None or not _clock(context.now_ns):
        return None
    started: int | None

    if row.state == "QUEUED":
        if row.deadline_ns is None or row.wait_ms is None:
            return None
        started = row.deadline_ns - row.wait_ms * _NS_PER_MS
    elif row.state == "GRANTED":
        started = context.grant_started_ns.get((row.slot_id, row.generation, row.lane, row.seq))
    else:
        return None
    if started is None or not _clock(started) or started > context.now_ns:
        return None
    age = (context.now_ns - started) // _NS_PER_MS
    return age if age <= MAX_COUNTER else None


def _oldest(ages: Sequence[int | None]) -> int | None:
    # An unknown timestamp could belong to the oldest row, so partial
    # knowledge of one live row's age does not establish this scope's oldest.
    if not ages or any(age is None for age in ages):
        return None
    return max(age for age in ages if age is not None)


@dataclass(frozen=True, slots=True)
class _Counts:
    active: int
    queued: int
    uncertain: int

    def fields(self) -> dict[str, object]:
        return {"active": self.active, "queued": self.queued, "uncertain": self.uncertain}


def _counts(rows: Sequence[LaneRow]) -> _Counts:
    return _Counts(sum(row.state == "GRANTED" for row in rows),
                   sum(row.state == "QUEUED" for row in rows),
                   sum(row.uncertain for row in rows if row.state == "GRANTED"))


def _hint(readiness: Readiness, counts: _Counts, slots: Sequence[SlotRow]) -> RecoveryHint:
    if counts.uncertain or any(slot.status == "FENCED" for slot in slots):
        return RecoveryHint.VERIFY_CONTAINMENT
    if readiness != Readiness.READY:
        return RecoveryHint.RETAIN_RECONCILE
    return RecoveryHint.NONE


def status_result(snapshot: LedgerSnapshot | None, admitted: AuthenticatedRequest, *,
                  readiness: Readiness = Readiness.READY, ages: AgeContext | None = None,
                  recovery_hint: RecoveryHint | None = None) -> Result:
    """Exact counts over the committed scope; lane pagination is presentation only.

    A scope with no trustworthy committed snapshot raises UNAVAILABLE. An
    owner supplying a verified snapshot may report known counts even while
    DRAINING/UNAVAILABLE. Explicit hints must be safe for the requested scope.
    """
    if admitted.request.operation != Operation.STATUS:
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    snapshot = _verified(snapshot)
    slot = _scope(snapshot, admitted)
    rows = tuple(row for row in snapshot.lanes if slot is None or row.slot_id == slot.slot_id)
    counts = _counts(rows)
    row_ages = tuple((row, _age_ms(row, ages)) for row in rows)
    hint = recovery_hint if recovery_hint is not None else _hint(
        readiness, counts, snapshot.slots if slot is None else (slot,))
    fields: dict[str, object] = {
        "domain_id": snapshot.domain.domain_id, "scope": "aggregate" if slot is None else "slot",
        "readiness": readiness.value, "budget_source": "OPERATOR_EXPLICIT",
        "global_limit": snapshot.domain.global_limit if slot is None else None,
        "project_id": slot.project_id if slot is not None else None,
        "slot_id": slot.slot_id if slot is not None else None,
        "generation": slot.generation if slot is not None else None,
        "registration_status": slot.status if slot is not None else None,
        "lanes": slot.lanes if slot is not None else None,
        **counts.fields(),
        "oldest_queue_age_ms": _oldest([age for row, age in row_ages if row.state == "QUEUED"]),
        "oldest_grant_age_ms": _oldest([age for row, age in row_ages if row.state == "GRANTED"]),
        "recovery_hint": hint.value, "items": [], "next_after": None,
    }
    if slot is not None:
        after = cast(int, admitted.request.fields["after_lane"])
        limit = cast(int, admitted.request.fields["limit"])
        page = sorted(((row, age) for row, age in row_ages if row.lane > after),
                      key=lambda pair: pair[0].lane)[:limit]
        fields["items"] = [{"lane": row.lane, "age_ms": age, **_row_fields(row)} for row, age in page]
        if page and page[-1][0].lane < slot.lanes:
            fields["next_after"] = page[-1][0].lane
    return _result(admitted, fields, slot)


def projects_result(snapshot: LedgerSnapshot | None, admitted: AuthenticatedRequest) -> Result:
    """Admin-only page in fixed sorted project order; no per-slot data."""
    if admitted.request.operation != Operation.PROJECTS:
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    snapshot = _verified(snapshot)
    _scope(snapshot, admitted)
    after = cast(int, admitted.request.fields["after"])
    limit = cast(int, admitted.request.fields["limit"])
    projects = sorted(snapshot.projects, key=lambda project: project.project_id)
    slot_counts = Counter(slot.project_id for slot in snapshot.slots)
    active = Counter(row.project_id for row in snapshot.lanes if row.state == "GRANTED")
    queued = Counter(row.project_id for row in snapshot.lanes if row.state == "QUEUED")
    uncertain = Counter(row.project_id for row in snapshot.lanes if row.state == "GRANTED" and row.uncertain)
    page = projects[after:after + limit]
    items = [{"project_id": project.project_id, "cap": project.cap,
              "queue_limit": project.queue_limit, "slots": slot_counts[project.project_id],
              "active": active[project.project_id], "queued": queued[project.project_id],
              "uncertain": uncertain[project.project_id]} for project in page]
    cursor = after + len(page)
    return _result(admitted, {"domain_id": snapshot.domain.domain_id, "items": items,
                             "next_after": cursor if page and cursor < len(projects) else None}, None)
