"""Private Phase 2 v1 wire schema, independent of I/O and the state owner.

Successful decoding means schema validity only. Authenticated identity, matching
attempts, monotone observations, durable transitions and local dispatch or
retirement proof must still be checked by their respective owners.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import TypeAlias, cast

MAX_BODY_BYTES = 4096
MAX_COUNTER = 2**53 - 1
VERSION = 1


class Operation(StrEnum):
    REGISTRATION_STATUS = "/v1/registration/status"
    REGISTER = "/v1/register"
    ACQUIRE = "/v1/acquire"
    READ = "/v1/read"
    CANCEL = "/v1/cancel"
    COMPLETE = "/v1/complete"
    CLOSE = "/v1/close"
    STATUS = "/v1/status"
    PROJECTS = "/v1/projects"
    FENCE = "/v1/admin/fence"
    RECOVER = "/v1/admin/recover"


class Listener(StrEnum):
    ACQUIRE = "acquire"
    OBSERVE = "observe"
    SETTLEMENT = "settlement"


class Role(StrEnum):
    SLOT = "slot"
    ADMIN = "admin"


class ErrorCode(StrEnum):
    INVALID_REQUEST = "INVALID_REQUEST"
    UNAUTHENTICATED = "UNAUTHENTICATED"
    DENIED = "DENIED"
    UNKNOWN_OPERATION = "UNKNOWN_OPERATION"
    METHOD_NOT_ALLOWED = "METHOD_NOT_ALLOWED"
    CONFLICT = "CONFLICT"
    STALE = "STALE"
    BODY_TOO_LARGE = "BODY_TOO_LARGE"
    HEADERS_TOO_LARGE = "HEADERS_TOO_LARGE"
    UNSUPPORTED_MEDIA = "UNSUPPORTED_MEDIA"
    RATE_LIMITED = "RATE_LIMITED"
    UNAVAILABLE = "UNAVAILABLE"


ERROR_STATUS: Mapping[ErrorCode, int] = MappingProxyType({
    ErrorCode.INVALID_REQUEST: 400,
    ErrorCode.UNAUTHENTICATED: 401,
    ErrorCode.DENIED: 403,
    ErrorCode.UNKNOWN_OPERATION: 404,
    ErrorCode.METHOD_NOT_ALLOWED: 405,
    ErrorCode.CONFLICT: 409,
    ErrorCode.STALE: 409,
    ErrorCode.BODY_TOO_LARGE: 413,
    ErrorCode.HEADERS_TOO_LARGE: 431,
    ErrorCode.UNSUPPORTED_MEDIA: 415,
    ErrorCode.RATE_LIMITED: 429,
    ErrorCode.UNAVAILABLE: 503,
})


class WireError(ValueError):
    """Sanitized local request/schema failure, not a ledger observation."""

    def __init__(self, code: ErrorCode = ErrorCode.INVALID_REQUEST) -> None:
        self.code = code
        super().__init__(code.value)


class ProtocolError(ValueError):
    """Invalid response; never an authoritative denial or terminal state."""

    def __init__(self) -> None:
        super().__init__("PROTOCOL_ERROR")


@dataclass(frozen=True, slots=True)
class Route:
    listener: Listener
    roles: frozenset[Role]


_SLOT = frozenset({Role.SLOT})
_ADMIN = frozenset({Role.ADMIN})
ROUTES: Mapping[Operation, Route] = MappingProxyType({
    Operation.REGISTRATION_STATUS: Route(Listener.OBSERVE, _SLOT),
    Operation.REGISTER: Route(Listener.OBSERVE, _SLOT),
    Operation.ACQUIRE: Route(Listener.ACQUIRE, _SLOT),
    Operation.READ: Route(Listener.OBSERVE, _SLOT),
    Operation.CANCEL: Route(Listener.SETTLEMENT, _SLOT),
    Operation.COMPLETE: Route(Listener.SETTLEMENT, _SLOT),
    Operation.CLOSE: Route(Listener.SETTLEMENT, _SLOT),
    Operation.STATUS: Route(Listener.OBSERVE, _SLOT | _ADMIN),
    Operation.PROJECTS: Route(Listener.OBSERVE, _ADMIN),
    Operation.FENCE: Route(Listener.SETTLEMENT, _ADMIN),
    Operation.RECOVER: Route(Listener.SETTLEMENT, _ADMIN),
})


def resolve_route(listener: Listener, method: str, target: str) -> Operation:
    """Match exact path and listener, with no aliases or forwarding."""
    for operation, route in ROUTES.items():
        if target == operation.value and listener == route.listener:
            if method != "POST":
                raise WireError(ErrorCode.METHOD_NOT_ALLOWED)
            return operation
    raise WireError(ErrorCode.UNKNOWN_OPERATION)


def authorize_route(operation: Operation, role: Role) -> None:
    """Check a role already derived from authentication (before body parsing)."""
    if not isinstance(operation, Operation):
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    if not isinstance(role, Role) or role not in ROUTES[operation].roles:
        raise WireError(ErrorCode.DENIED)


# Validated values are recursively immutable. The operation determines the
# exact field set, as enforced by the validators below, not by caller coercion.
WireValue: TypeAlias = 'str | int | bool | None | tuple[WireValue, ...] | Mapping[str, WireValue]'


@dataclass(frozen=True, slots=True, init=False)
class Request:
    operation: Operation
    fields: Mapping[str, WireValue] = field(repr=False)

    def __init__(self, operation: Operation, fields: Mapping[str, object]) -> None:
        object.__setattr__(self, "operation", operation)
        object.__setattr__(self, "fields", _request_fields(operation, fields))


@dataclass(frozen=True, slots=True, init=False)
class Result:
    operation: Operation
    fields: Mapping[str, WireValue] = field(repr=False)

    def __init__(self, operation: Operation, fields: Mapping[str, object]) -> None:
        object.__setattr__(self, "operation", operation)
        object.__setattr__(self, "fields", _result_fields(operation, fields))


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise WireError()
        result[key] = value
    return result


def _parse_int(value: str) -> int:
    if len(value.removeprefix("-")) > 16:
        raise WireError()
    return int(value)


def _reject_number(value: str) -> object:
    raise WireError()


def _check_depth(value: object, depth: int = 0) -> None:
    # Depth counts containers only, including the root object.
    if isinstance(value, dict):
        if depth >= 4:
            raise WireError()
        for child in value.values():
            _check_depth(child, depth + 1)
    elif isinstance(value, list):
        if depth >= 4:
            raise WireError()
        for child in value:
            _check_depth(child, depth + 1)


def _load(body: bytes) -> Mapping[str, object]:
    if type(body) is not bytes:
        raise WireError()
    if len(body) > MAX_BODY_BYTES:
        raise WireError(ErrorCode.BODY_TOO_LARGE)
    try:
        value: object = json.loads(
            body.decode("utf-8", errors="strict"),
            object_pairs_hook=_pairs,
            parse_int=_parse_int,
            parse_float=_reject_number,
            parse_constant=_reject_number,
        )
        _check_depth(value)
    except (ValueError, RecursionError, OverflowError):
        raise WireError() from None
    if not isinstance(value, dict):
        raise WireError()
    return cast(dict[str, object], value)


def _object(value: object, keys: str) -> Mapping[str, object]:
    expected = frozenset(keys.split())
    if not isinstance(value, Mapping) or len(value) != len(expected):
        raise WireError()
    if value.keys() != expected:
        raise WireError()
    return cast(Mapping[str, object], value)


def _array(value: object, cap: int) -> tuple[object, ...]:
    if not isinstance(value, (tuple, list)) or len(value) > cap:
        raise WireError()
    return tuple(value)


def _integer(value: object, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise WireError()
    return value


def _nullable_integer(value: object, low: int, high: int) -> int | None:
    return None if value is None else _integer(value, low, high)


def _text(value: object, pattern: str) -> str:
    if type(value) is not str or re.fullmatch(pattern, value) is None:
        raise WireError()
    return value


def _domain(value: object) -> str:
    return _text(value, r"[0-9a-f]{32}")


def _id(value: object) -> str:
    return _text(value, r"[a-z0-9][a-z0-9_-]{0,31}")


def _enum(value: object, choices: str) -> str:
    if type(value) is not str or value not in choices.split():
        raise WireError()
    return value


def _bool(value: object) -> bool:
    if type(value) is not bool:
        raise WireError()
    return value


def _freeze(value: object) -> WireValue:
    # Called only after the operation-specific validators bounded all fields.
    if value is None or type(value) in (str, int, bool):
        return cast(WireValue, value)
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(child) for key, child in value.items()})
    if isinstance(value, (tuple, list)):
        return tuple(_freeze(child) for child in value)
    raise WireError()


def _frozen_object(value: Mapping[str, object]) -> Mapping[str, WireValue]:
    return MappingProxyType({key: _freeze(child) for key, child in value.items()})


def _json_value(value: WireValue) -> object:
    if isinstance(value, Mapping):
        return {key: _json_value(child) for key, child in value.items()}
    if isinstance(value, tuple):
        return [_json_value(child) for child in value]
    return value


def _dump(value: Mapping[str, WireValue]) -> bytes:
    data = json.dumps(
        _json_value(value), ensure_ascii=True, allow_nan=False,
        separators=(",", ":"), sort_keys=True,
    ).encode("ascii")
    if len(data) > MAX_BODY_BYTES:
        raise WireError(ErrorCode.BODY_TOO_LARGE)
    return data


_SESSION = "generation boot_nonce"
_LANE = _SESSION + " lane seq"
_REQUEST_KEYS: Mapping[Operation, str] = MappingProxyType({
    Operation.REGISTRATION_STATUS: "",
    Operation.REGISTER: "expected_generation boot_nonce",
    Operation.ACQUIRE: _LANE + " wait_ms",
    Operation.READ: _LANE,
    Operation.CANCEL: _LANE,
    Operation.COMPLETE: _LANE + " reason",
    Operation.CLOSE: _SESSION,
    Operation.STATUS: "slot_id after_lane limit",
    Operation.PROJECTS: "after limit",
    Operation.FENCE: "slot_id generation",
    Operation.RECOVER: "slot_id generation charged evidence_ref",
})
_LANE_OPERATIONS = frozenset({
    Operation.ACQUIRE, Operation.READ, Operation.CANCEL, Operation.COMPLETE,
})
_ADMIN_OPERATIONS = frozenset({Operation.FENCE, Operation.RECOVER})
_COMPLETE_REASONS = "NOT_SUBMITTED RETIRED GENERATION_TERMINATED"


def _request_fields(operation: Operation, fields: Mapping[str, object]) -> Mapping[str, WireValue]:
    if not isinstance(operation, Operation):
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    f = _object(fields, "domain_id " + _REQUEST_KEYS[operation])
    _domain(f["domain_id"])
    if operation == Operation.REGISTER:
        _integer(f["expected_generation"], 0, MAX_COUNTER)
        _domain(f["boot_nonce"])
    if operation in _LANE_OPERATIONS or operation == Operation.CLOSE:
        _integer(f["generation"], 1, MAX_COUNTER)
        _domain(f["boot_nonce"])
    if operation in _LANE_OPERATIONS:
        _integer(f["lane"], 1, 64)
        _integer(f["seq"], 1, MAX_COUNTER)
    if operation == Operation.ACQUIRE:
        _integer(f["wait_ms"], 0, 30000)
    if operation == Operation.COMPLETE:
        _enum(f["reason"], _COMPLETE_REASONS)
    if operation == Operation.STATUS:
        if f["slot_id"] is not None:
            _id(f["slot_id"])
        _integer(f["after_lane"], 0, 64)
        _integer(f["limit"], 1, 8)
    if operation == Operation.PROJECTS:
        _integer(f["after"], 0, 16)
        _integer(f["limit"], 1, 8)
    if operation in _ADMIN_OPERATIONS:
        _id(f["slot_id"])
        _integer(f["generation"], 1, MAX_COUNTER)
    if operation == Operation.RECOVER:
        _text(f["evidence_ref"], r"[a-zA-Z0-9_.:-]{1,128}")
        previous = 0
        for item in _array(f["charged"], 64):
            entry = _object(item, "lane seq")
            lane = _integer(entry["lane"], 1, 64)
            _integer(entry["seq"], 1, MAX_COUNTER)
            if lane <= previous:
                raise WireError()
            previous = lane
    return _frozen_object(f)


def build_request(operation: Operation, fields: Mapping[str, object]) -> Request:
    """Validate and copy schema fields into an immutable request."""
    return Request(operation, fields)


def parse_request(operation: Operation, body: bytes) -> Request:
    return build_request(operation, _load(body))


def encode_request(request: Request) -> bytes:
    return _dump(request.fields)


def check_request_scope(
    request: Request, *, role: Role, domain_id: str,
    slot_id: str | None = None, lanes: int | None = None,
) -> None:
    """Check supplied authenticated scope; not a generation/ledger check.

    Role/identity/lanes must come from the caller's trusted enrollment mapping,
    not the request body.
    """
    authorize_route(request.operation, role)
    f = request.fields
    if f["domain_id"] != domain_id:
        raise WireError(ErrorCode.DENIED)
    if role == Role.SLOT:
        if slot_id is None:
            raise WireError(ErrorCode.DENIED)
        if request.operation == Operation.STATUS and f["slot_id"] not in (None, slot_id):
            raise WireError(ErrorCode.DENIED)
        if request.operation in _LANE_OPERATIONS:
            if lanes is None:
                raise WireError(ErrorCode.DENIED)
            _integer(f["lane"], 1, _integer(lanes, 1, 64))
    elif request.operation == Operation.STATUS and f["slot_id"] is None:
        if f["after_lane"] != 0:
            raise WireError()


_REGISTRATION_STATES = "NEVER ACTIVE FENCED CLOSED"
_ROW_STATES = "INITIAL QUEUED GRANTED REJECTED CANCELLED EXPIRED SETTLED"
_TERMINAL = frozenset({"REJECTED", "CANCELLED", "EXPIRED", "SETTLED"})
_ROW_FIELDS = "seq state wait_ms reason uncertain origin"
_REG_FIELDS = "domain_id project_id slot_id generation status lanes"
_LANE_FIELDS = "domain_id slot_id generation boot_nonce registration_status lane " + _ROW_FIELDS


def _registration(
    f: Mapping[str, object], status_key: str, *, nonce: bool,
) -> str:
    status = _enum(f[status_key], _REGISTRATION_STATES)
    _integer(f["generation"], 0 if status == "NEVER" else 1,
             0 if status == "NEVER" else MAX_COUNTER)
    if nonce:
        if status == "NEVER":
            if f["boot_nonce"] is not None:
                raise WireError()
        else:
            _domain(f["boot_nonce"])
    return status


def _row(
    f: Mapping[str, object], registration: str, *,
    initial: bool = False, unseen: bool = False,
) -> str:
    choices = _ROW_STATES if initial else _ROW_STATES.removeprefix("INITIAL ")
    if unseen:
        choices += " UNSEEN_NEXT"
    state = _enum(f["state"], choices)
    _integer(f["seq"], 0 if state == "INITIAL" else 1,
             0 if state == "INITIAL" else MAX_COUNTER)
    uncertain = _bool(f["uncertain"])
    if uncertain and state != "GRANTED":
        raise WireError()
    reason, origin, wait = f["reason"], f["origin"], f["wait_ms"]
    if state == "SETTLED":
        _enum(reason, _COMPLETE_REASONS)
        _enum(origin, "CLIENT ADMIN")
        if origin == "ADMIN" and (reason != "GENERATION_TERMINATED" or registration != "CLOSED"):
            raise WireError()
    elif origin is not None:
        raise WireError()
    if state == "REJECTED":
        _enum(reason, "CAPACITY QUEUE_FULL")
    elif state == "CANCELLED":
        _enum(reason, "SEALED_UNSEEN CLIENT_CANCELLED FENCED RESTART SHUTDOWN")
    elif state == "EXPIRED":
        _enum(reason, "QUEUE_DEADLINE")
    elif state != "SETTLED" and reason is not None:
        raise WireError()
    if state in ("INITIAL", "UNSEEN_NEXT") or reason == "SEALED_UNSEEN":
        if wait is not None:
            raise WireError()
    elif state == "REJECTED" and reason == "CAPACITY":
        _integer(wait, 0, 0)
    elif state in ("GRANTED", "SETTLED"):
        _integer(wait, 0, 30000)
    else:
        _integer(wait, 1, 30000)

    # These are same-linearization snapshot invariants, not history checking.
    if registration == "NEVER" and state != "INITIAL":
        raise WireError()
    if registration in ("FENCED", "CLOSED") and state == "QUEUED":
        raise WireError()
    if registration == "CLOSED" and state == "GRANTED":
        raise WireError()
    if registration == "ACTIVE" and reason == "FENCED":
        raise WireError()
    if registration == "FENCED" and state == "GRANTED" and not uncertain:
        raise WireError()
    return state


def _registration_result(operation: Operation, value: object) -> Mapping[str, object]:
    keys = _REG_FIELDS
    admin = operation in _ADMIN_OPERATIONS
    if not admin:
        keys += " boot_nonce"
    if operation == Operation.RECOVER:
        keys += " settled_count"
    f = _object(value, keys)
    _domain(f["domain_id"])
    _id(f["project_id"])
    _id(f["slot_id"])
    lanes = _integer(f["lanes"], 1, 64)
    status = _registration(f, "status", nonce=not admin)
    if operation == Operation.REGISTER and status == "NEVER":
        raise WireError()
    if operation == Operation.FENCE and status != "FENCED":
        raise WireError()
    if operation in (Operation.CLOSE, Operation.RECOVER) and status != "CLOSED":
        raise WireError()
    if operation == Operation.RECOVER:
        _integer(f["settled_count"], 0, lanes)
    return f


def _lane_result(operation: Operation, value: object) -> Mapping[str, object]:
    has_prior = isinstance(value, Mapping) and value.get("state") == "UNSEEN_NEXT"
    f = _object(value, _LANE_FIELDS + (" prior" if has_prior else ""))
    _domain(f["domain_id"])
    _id(f["slot_id"])
    _integer(f["lane"], 1, 64)
    registration = _registration(f, "registration_status", nonce=True)
    if registration == "NEVER":
        raise WireError()
    state = _row(f, registration, unseen=operation == Operation.READ)
    if operation == Operation.CANCEL and state == "QUEUED":
        raise WireError()
    if operation == Operation.COMPLETE and (state != "SETTLED" or f["origin"] != "CLIENT"):
        raise WireError()
    if state == "UNSEEN_NEXT":
        prior = _object(f["prior"], _ROW_FIELDS)
        ps = _row(prior, registration, initial=True)
        if ps not in _TERMINAL and ps != "INITIAL":
            raise WireError()
        if _integer(prior["seq"], 0, MAX_COUNTER) + 1 != f["seq"]:
            raise WireError()
    return f


def _counts(f: Mapping[str, object], cap: int, *, nullable: bool) -> None:
    values = [f["active"], f["queued"], f["uncertain"]]
    if nullable and all(v is None for v in values):
        return
    active, queued, uncertain = [_integer(v, 0, cap) for v in values]
    if uncertain > active or active + queued > cap:
        raise WireError()


_STATUS_FIELDS = (
    "domain_id scope readiness budget_source global_limit project_id slot_id "
    "generation registration_status lanes active queued uncertain oldest_queue_age_ms "
    "oldest_grant_age_ms recovery_hint items next_after"
)


def _status_result(value: object) -> Mapping[str, object]:
    f = _object(value, _STATUS_FIELDS)
    _domain(f["domain_id"])
    scope = _enum(f["scope"], "aggregate slot")
    readiness = _enum(f["readiness"], "READY DRAINING UNAVAILABLE")
    _enum(f["budget_source"], "OPERATOR_EXPLICIT")
    _enum(f["recovery_hint"], "NONE RETAIN_RECONCILE VERIFY_CONTAINMENT FULL_DOMAIN_RECOVERY")
    _nullable_integer(f["oldest_queue_age_ms"], 0, MAX_COUNTER)
    _nullable_integer(f["oldest_grant_age_ms"], 0, MAX_COUNTER)
    items = _array(f["items"], 8)
    if scope == "aggregate":
        global_limit = _integer(f["global_limit"], 1, 16384)
        if any(f[key] is not None for key in (
            "project_id", "slot_id", "generation", "registration_status", "lanes", "next_after",
        )) or items:
            raise WireError()
        _counts(f, 16384, nullable=readiness == "UNAVAILABLE")
        if f["active"] is not None and _integer(f["active"], 0, 16384) > global_limit:
            raise WireError()
    else:
        if f["global_limit"] is not None:
            raise WireError()
        _id(f["project_id"])
        _id(f["slot_id"])
        registration = _registration(f, "registration_status", nonce=False)
        lanes = _integer(f["lanes"], 1, 64)
        _counts(f, lanes, nullable=readiness == "UNAVAILABLE")
        if registration in ("NEVER", "CLOSED") and (
            f["active"] not in (0, None) or f["queued"] not in (0, None)
        ):
            raise WireError()
        if registration == "FENCED" and f["queued"] not in (0, None):
            raise WireError()
        if registration == "FENCED" and f["active"] != f["uncertain"]:
            raise WireError()
        previous = 0
        for item in items:
            row = _object(item, "lane age_ms " + _ROW_FIELDS)
            lane = _integer(row["lane"], 1, lanes)
            if lane <= previous:
                raise WireError()
            previous = lane
            _row(row, registration, initial=True)
            _nullable_integer(row["age_ms"], 0, MAX_COUNTER)
        cursor = _nullable_integer(f["next_after"], 1, lanes)
        if cursor is not None and (not items or cursor != previous or cursor == lanes):
            raise WireError()
    return f


def _projects_result(value: object) -> Mapping[str, object]:
    f = _object(value, "domain_id items next_after")
    _domain(f["domain_id"])
    items = _array(f["items"], 8)
    previous = ""
    for item in items:
        p = _object(item, "project_id cap queue_limit active queued uncertain slots")
        project = _id(p["project_id"])
        if project <= previous:
            raise WireError()
        previous = project
        cap = _integer(p["cap"], 1, 16384)
        queue = _integer(p["queue_limit"], 0, 1024)
        slots = _integer(p["slots"], 1, 16)
        _counts(p, slots * 64, nullable=False)
        _integer(p["active"], 0, cap)
        _integer(p["queued"], 0, queue)
    cursor = _nullable_integer(f["next_after"], 1, 15)
    if cursor is not None and (not items or cursor < len(items)):
        raise WireError()
    return f


def _result_fields(operation: Operation, fields: Mapping[str, object]) -> Mapping[str, WireValue]:
    if not isinstance(operation, Operation):
        raise WireError(ErrorCode.UNKNOWN_OPERATION)
    if operation in _LANE_OPERATIONS:
        f = _lane_result(operation, fields)
    elif operation == Operation.STATUS:
        f = _status_result(fields)
    elif operation == Operation.PROJECTS:
        f = _projects_result(fields)
    else:
        f = _registration_result(operation, fields)
    return _frozen_object(f)


def build_result(operation: Operation, fields: Mapping[str, object]) -> Result:
    """Validate a success schema, not the provenance of that observation."""
    return Result(operation, fields)


def encode_response(response: Result | ErrorCode) -> tuple[int, bytes]:
    if isinstance(response, ErrorCode):
        return ERROR_STATUS[response], _dump({"version": VERSION, "error": {"code": response.value}})
    return 200, _dump({"version": VERSION, "result": response.fields})


def parse_response(operation: Operation, status: int, body: bytes) -> Result | ErrorCode:
    """Decode exact envelope/status pairing; no implied authoritative match."""
    try:
        f = _load(body)
        if not isinstance(operation, Operation) or type(status) is not int:
            raise WireError()
        if status == 200:
            _object(f, "version result")
            _integer(f["version"], VERSION, VERSION)
            result = f["result"]
            if not isinstance(result, Mapping):
                raise WireError()
            return build_result(operation, result)
        _object(f, "version error")
        _integer(f["version"], VERSION, VERSION)
        error = _object(f["error"], "code")
        for code, expected in ERROR_STATUS.items():
            if status == expected and error["code"] == code.value:
                return code
        raise WireError()
    except WireError:
        raise ProtocolError() from None


def check_response_identity(
    request: Request, result: Result, *, role: Role,
    slot_id: str | None = None, project_id: str | None = None,
    lanes: int | None = None,
) -> None:
    """Compare explicit expected identity and single-attempt parameters.

    The caller supplies independently trusted enrollment data where known.
    Passing this check does not establish whether a reply is superseded,
    legally transitioned from a prior observation, or eligible for dispatch
    or release.
    """
    try:
        if request.operation != result.operation:
            raise WireError()
        operation = request.operation
        q = request.fields
        r = result.fields
        check_request_scope(request, role=role, domain_id=_domain(q["domain_id"]),
                            slot_id=slot_id, lanes=lanes)
        if r["domain_id"] != q["domain_id"]:
            raise WireError()
        expected_slot = slot_id
        if operation in _ADMIN_OPERATIONS:
            expected_slot = _id(q["slot_id"])
        elif operation == Operation.STATUS:
            if role == Role.ADMIN:
                expected_slot = None if q["slot_id"] is None else _id(q["slot_id"])
            if expected_slot is None:
                if r["scope"] != "aggregate":
                    raise WireError()
            elif r["scope"] != "slot":
                raise WireError()
        if "slot_id" in r and r["slot_id"] != expected_slot:
            raise WireError()
        if project_id is not None and "project_id" in r and r["project_id"] != project_id:
            raise WireError()
        if lanes is not None and "lanes" in r and r["lanes"] != lanes:
            raise WireError()
        for field in ("generation", "boot_nonce", "lane", "seq"):
            if field in q and r[field] != q[field]:
                raise WireError()
        if operation == Operation.REGISTER:
            if r["generation"] != _integer(q["expected_generation"], 0, MAX_COUNTER) + 1:
                raise WireError()
        if operation == Operation.ACQUIRE:
            if r["reason"] != "SEALED_UNSEEN" and r["wait_ms"] != q["wait_ms"]:
                raise WireError()
        if operation == Operation.COMPLETE and r["reason"] != q["reason"]:
            raise WireError()
        if operation == Operation.RECOVER and r["settled_count"] != len(_array(q["charged"], 64)):
            raise WireError()
        if operation in (Operation.STATUS, Operation.PROJECTS):
            limit = _integer(q["limit"], 1, 8)
            items = _array(r["items"], limit)
            if operation == Operation.STATUS:
                after = _integer(q["after_lane"], 0, 64)
                for item in items:
                    row = _object(item, "lane age_ms " + _ROW_FIELDS)
                    if _integer(row["lane"], 1, 64) <= after:
                        raise WireError()
            else:
                after = _integer(q["after"], 0, 16)
                if after + len(items) > 16:
                    raise WireError()
                if r["next_after"] is not None and r["next_after"] != after + len(items):
                    raise WireError()
    except WireError:
        raise ProtocolError() from None


def parse_recovery_request_file(domain_id: str, body: bytes) -> Request:
    """A bounded operator request file is exactly the recovery fields, no domain."""
    fields = _object(_load(body), _REQUEST_KEYS[Operation.RECOVER])
    return build_request(Operation.RECOVER, {"domain_id": domain_id, **fields})


def _check_diagnostic_response_identity(request: Request, result: Result) -> None:
    """Correlate one typed CLI result, without assigning the token a local role.

    For an omitted status target the trusted authenticated server determines
    the only legal scope (own slot for slot credentials, aggregate for admin).
    No controller or guard may use this weaker identity binding for admission.
    """
    try:
        operation = request.operation
        q, r = request.fields, result.fields
        if operation != result.operation or r["domain_id"] != q["domain_id"]:
            raise WireError()
        if operation == Operation.STATUS:
            after = _integer(q["after_lane"], 0, 64)
            if q["slot_id"] is not None:
                if r["scope"] != "slot" or r["slot_id"] != q["slot_id"]:
                    raise WireError()
            elif r["scope"] == "aggregate" and after != 0:
                raise WireError()
            for item in _array(r["items"], _integer(q["limit"], 1, 8)):
                row = _object(item, "lane age_ms " + _ROW_FIELDS)
                if _integer(row["lane"], 1, 64) <= after:
                    raise WireError()
        elif operation == Operation.PROJECTS:
            items = _array(r["items"], _integer(q["limit"], 1, 8))
            after = _integer(q["after"], 0, 16)
            if after + len(items) > 16:
                raise WireError()
            if r["next_after"] is not None and r["next_after"] != after + len(items):
                raise WireError()
        elif operation in _ADMIN_OPERATIONS:
            if r["slot_id"] != q["slot_id"] or r["generation"] != q["generation"]:
                raise WireError()
            if operation == Operation.RECOVER and r["settled_count"] != len(_array(q["charged"], 64)):
                raise WireError()
        else:
            raise WireError()
    except WireError:
        raise ProtocolError() from None
