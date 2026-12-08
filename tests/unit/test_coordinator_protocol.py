"""Canonical v1 schema examples and finite validation boundaries (no I/O)."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

from pycompute_guard._coordinator_protocol import (
    ERROR_STATUS,
    MAX_BODY_BYTES,
    MAX_COUNTER,
    ROUTES,
    ErrorCode,
    Listener,
    Operation,
    ProtocolError,
    Role,
    WireError,
    authorize_route,
    build_request,
    build_result,
    check_request_scope,
    check_response_identity,
    encode_request,
    encode_response,
    parse_request,
    parse_response,
    resolve_route,
)

DOMAIN = "0123456789abcdef" * 2
NONCE = "fedcba9876543210" * 2
SESSION = {"domain_id": DOMAIN, "generation": MAX_COUNTER, "boot_nonce": NONCE}
LANE = {**SESSION, "lane": 64, "seq": MAX_COUNTER}
REG = {
    **SESSION, "project_id": "p", "slot_id": "s", "lanes": 64,
    "status": "ACTIVE",
}
ROW = {"state": "GRANTED", "wait_ms": 0, "reason": None,
       "uncertain": False, "origin": None}
LANE_RESULT = {**LANE, **ROW, "slot_id": "s", "registration_status": "ACTIVE"}
AGGREGATE = {
    "domain_id": DOMAIN, "scope": "aggregate", "readiness": "READY",
    "budget_source": "OPERATOR_EXPLICIT", "global_limit": 16384,
    "project_id": None, "slot_id": None, "generation": None,
    "registration_status": None, "lanes": None,
    "active": 5, "queued": 11, "uncertain": 3,
    "oldest_queue_age_ms": 5, "oldest_grant_age_ms": MAX_COUNTER,
    "recovery_hint": "RETAIN_RECONCILE", "items": [], "next_after": None,
}
PROJECT = {
    "project_id": "p", "cap": 64, "queue_limit": 32,
    "active": 5, "queued": 7, "uncertain": 3, "slots": 1,
}
INITIAL = {
    "seq": 0, "state": "INITIAL", "wait_ms": None,
    "reason": None, "uncertain": False, "origin": None,
}


def _body(value: object) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


REQUESTS: dict[Operation, dict[str, Any]] = {
    Operation.REGISTRATION_STATUS: {"domain_id": DOMAIN},
    Operation.REGISTER: {"domain_id": DOMAIN, "expected_generation": 0, "boot_nonce": NONCE},
    Operation.ACQUIRE: {**LANE, "wait_ms": 30000},
    Operation.READ: LANE,
    Operation.CANCEL: LANE,
    Operation.COMPLETE: {**LANE, "reason": "RETIRED"},
    Operation.CLOSE: SESSION,
    Operation.STATUS: {"domain_id": DOMAIN, "slot_id": None, "after_lane": 64, "limit": 8},
    Operation.PROJECTS: {"domain_id": DOMAIN, "after": 16, "limit": 1},
    Operation.FENCE: {"domain_id": DOMAIN, "slot_id": "s", "generation": 1},
    Operation.RECOVER: {"domain_id": DOMAIN, "slot_id": "s", "generation": MAX_COUNTER,
                        "charged": [{"lane": n, "seq": MAX_COUNTER} for n in range(1, 65)],
                        "evidence_ref": "a" * 128},
}


@pytest.mark.parametrize("operation", list(Operation))
def test_request_roundtrip_and_exact_fields(operation: Operation) -> None:
    fields = REQUESTS[operation]
    parsed = parse_request(operation, _body(fields))
    assert parsed == build_request(operation, fields)
    assert parse_request(operation, encode_request(parsed)) == parsed
    with pytest.raises(WireError, match="^INVALID_REQUEST$"):
        parse_request(operation, _body({**fields, "extra": None}))
    for required in fields:
        omitted = {k: v for k, v in fields.items() if k != required}
        with pytest.raises(WireError):
            parse_request(operation, _body(omitted))


def test_routes() -> None:
    for op, route in ROUTES.items():
        assert resolve_route(route.listener, "POST", op.value) == op
        with pytest.raises(WireError) as exc:
            resolve_route(route.listener, "GET", op.value)
        assert exc.value.code == ErrorCode.METHOD_NOT_ALLOWED
        for listener in Listener:
            if listener != route.listener:
                with pytest.raises(WireError) as exc:
                    resolve_route(listener, "POST", op.value)
                assert exc.value.code == ErrorCode.UNKNOWN_OPERATION
        with pytest.raises(WireError):
            resolve_route(route.listener, "POST", op.value + "/")
        for role in Role:
            if role in route.roles:
                authorize_route(op, role)
            else:
                with pytest.raises(WireError, match="^DENIED$"):
                    authorize_route(op, role)
    assert ROUTES[Operation.ACQUIRE].listener == Listener.ACQUIRE
    assert ROUTES[Operation.RECOVER].roles == {Role.ADMIN}


@pytest.mark.parametrize("body", [
    b"", b"[]", b"null", b"{}", b"{", b"{}{}", b"\xef\xbb\xbf{}",
    b'{"domain_id":"\xff"}',
    b'{"domain_id":"0123456789abcdef0123456789abcdef","domain_id":"0123456789abcdef0123456789abcdef"}',
    b'{"domain_id": NaN}', b'{"domain_id": Infinity}', b'{"domain_id": 1.0}',
    b'{"domain_id":"0123456789abcdef0123456789abcdef","x":{"a":{"b":{"c":{"d":0}}}}}',
])
def test_invalid_json_or_object_has_fixed_error(body: bytes) -> None:
    with pytest.raises(WireError, match="^INVALID_REQUEST$"):
        parse_request(Operation.REGISTRATION_STATUS, body)


def test_body_limit_including_whitespace() -> None:
    body = _body(REQUESTS[Operation.REGISTRATION_STATUS])
    padded = body + b" " * (MAX_BODY_BYTES - len(body))
    parse_request(Operation.REGISTRATION_STATUS, padded)
    with pytest.raises(WireError, match="^BODY_TOO_LARGE$"):
        parse_request(Operation.REGISTRATION_STATUS, padded + b" ")


@pytest.mark.parametrize(("field", "bad"), [
    ("domain_id", "A" * 32), ("boot_nonce", "0" * 31),
    ("seq", 0), ("seq", MAX_COUNTER + 1), ("seq", 10**16), ("seq", True),
    ("generation", 0), ("generation", 1.0), ("generation", "1"),
    ("lane", 65), ("lane", -1), ("lane", False),
    ("wait_ms", None), ("wait_ms", -1), ("wait_ms", 30001),
])
def test_request_field_bounds(field: str, bad: Any) -> None:
    with pytest.raises(WireError):
        parse_request(Operation.ACQUIRE, _body({**LANE, "wait_ms": 0, field: bad}))


def test_recovery_set_order_and_immutable_nested_values() -> None:
    fields = dict(REQUESTS[Operation.RECOVER])
    c = [{"lane": 1, "seq": 1}]
    fields["charged"] = c
    result = build_request(Operation.RECOVER, fields)
    c[0]["seq"] = 2
    assert result.fields["charged"] == ({"lane": 1, "seq": 1},)
    with pytest.raises(TypeError):
        cast(dict[str, object], result.fields)["generation"] = 1
    with pytest.raises(TypeError):
        cast(tuple[dict[str, object], ...], result.fields["charged"])[0]["seq"] = 2
    for charged in (
        [{"lane": 1, "seq": 1}, {"lane": 1, "seq": 2}],
        [{"lane": 2, "seq": 1}, {"lane": 1, "seq": 1}],
        [{"lane": n, "seq": 1} for n in range(65)],
        [{"lane": 1, "seq": 1, "other": None}],
    ):
        with pytest.raises(WireError):
            build_request(Operation.RECOVER, {**fields, "charged": charged})
    duplicate = _body(fields).replace(b'"lane":1', b'"lane":1,"lane":1')
    with pytest.raises(WireError):
        parse_request(Operation.RECOVER, duplicate)


@pytest.mark.parametrize("code", list(ErrorCode))
def test_error_envelope_status_pair(code: ErrorCode) -> None:
    status, body = encode_response(code)
    assert status == ERROR_STATUS[code]
    assert json.loads(body) == {"version": 1, "error": {"code": code.value}}
    assert parse_response(Operation.ACQUIRE, status, body) == code
    for wrong in (200, 418, 500):
        with pytest.raises(ProtocolError, match="^PROTOCOL_ERROR$"):
            parse_response(Operation.ACQUIRE, wrong, body)


def _roundtrip(operation: Operation, fields: dict[str, Any]) -> None:
    value = build_result(operation, fields)
    status, body = encode_response(value)
    assert status == 200 and parse_response(operation, status, body) == value


def test_registration_and_administrative_results() -> None:
    _roundtrip(Operation.REGISTRATION_STATUS, {**REG, "generation": 0, "boot_nonce": None,
                                                "status": "NEVER"})
    _roundtrip(Operation.REGISTER, REG)
    _roundtrip(Operation.CLOSE, {**REG, "status": "CLOSED"})
    admin = {k: v for k, v in REG.items() if k != "boot_nonce"}
    _roundtrip(Operation.FENCE, {**admin, "status": "FENCED"})
    _roundtrip(Operation.RECOVER, {**admin, "status": "CLOSED", "settled_count": 64})
    for bad in (
        {**REG, "generation": 0},
        {**REG, "boot_nonce": None},
        {**REG, "status": "NEVER"},
        {**REG, "lanes": True},
    ):
        with pytest.raises(WireError):
            build_result(Operation.REGISTRATION_STATUS, bad)
    with pytest.raises(WireError):
        build_result(Operation.FENCE, {**REG, "status": "FENCED"})
    with pytest.raises(WireError):
        build_result(Operation.RECOVER, {**admin, "status": "CLOSED", "settled_count": 65})


@pytest.mark.parametrize(("state", "reason", "wait", "origin"), [
    ("QUEUED", None, 1, None), ("GRANTED", None, 0, None),
    ("REJECTED", "CAPACITY", 0, None), ("REJECTED", "QUEUE_FULL", 1, None),
    ("CANCELLED", "SEALED_UNSEEN", None, None),
    ("CANCELLED", "CLIENT_CANCELLED", 1, None),
    ("CANCELLED", "RESTART", 1, None), ("CANCELLED", "SHUTDOWN", 1, None),
    ("EXPIRED", "QUEUE_DEADLINE", 1, None),
    ("SETTLED", "NOT_SUBMITTED", 0, "CLIENT"),
    ("SETTLED", "RETIRED", 30000, "CLIENT"),
    ("SETTLED", "GENERATION_TERMINATED", 30000, "CLIENT"),
])
def test_row_combinations(state: str, reason: str | None, wait: int | None,
                          origin: str | None) -> None:
    _roundtrip(Operation.READ, {**LANE_RESULT, "state": state, "reason": reason,
                                "wait_ms": wait, "origin": origin})


@pytest.mark.parametrize("change", [
    {"registration_status": "FENCED"},
    {"registration_status": "CLOSED"},
    {"registration_status": "NEVER"},
    {"state": "INITIAL", "seq": 0, "wait_ms": None},
    {"state": "QUEUED", "wait_ms": 0},
    {"state": "REJECTED", "reason": "CAPACITY", "wait_ms": 1},
    {"state": "REJECTED", "reason": "QUEUE_FULL", "wait_ms": 0},
    {"state": "CANCELLED", "reason": "SEALED_UNSEEN"},
    {"state": "CANCELLED", "reason": "FENCED", "wait_ms": 1},
    {"state": "SETTLED", "reason": "RETIRED", "origin": "ADMIN"},
    {"origin": "CLIENT"}, {"wait_ms": None},
    {"uncertain": 1}, {"state": "EXPIRED", "wait_ms": 1, "reason": "QUEUE_DEADLINE",
                      "uncertain": True},
])
def test_invalid_row_combinations(change: dict[str, Any]) -> None:
    with pytest.raises(WireError):
        build_result(Operation.READ, {**LANE_RESULT, **change})


def test_unseen_read_prior_is_not_terminal() -> None:
    result = {**LANE_RESULT, "seq": 1, "state": "UNSEEN_NEXT", "wait_ms": None,
              "prior": INITIAL}
    _roundtrip(Operation.READ, result)
    _roundtrip(Operation.READ, {**result, "seq": MAX_COUNTER,
                                "prior": {**ROW, "seq": MAX_COUNTER - 1,
                                          "state": "REJECTED", "reason": "CAPACITY"}})
    with pytest.raises(WireError):
        build_result(Operation.ACQUIRE, result)
    for prior in ({**INITIAL, "seq": 1}, {**INITIAL, "wait_ms": 0},
                  {**ROW, "seq": 0}, {**INITIAL, "state": "UNSEEN_NEXT"}):
        with pytest.raises(WireError):
            build_result(Operation.READ, {**result, "prior": prior})
    _roundtrip(Operation.READ, {**result, "registration_status": "CLOSED"})
    _roundtrip(Operation.READ, {**LANE_RESULT, "registration_status": "FENCED",
                                "uncertain": True})
    _roundtrip(Operation.READ, {**LANE_RESULT, "registration_status": "CLOSED",
                                "state": "SETTLED", "reason": "GENERATION_TERMINATED",
                                "origin": "ADMIN"})


def test_page_shapes() -> None:
    _roundtrip(Operation.STATUS, AGGREGATE)
    slot: dict[str, Any] = {**AGGREGATE, "scope": "slot", "global_limit": None, "project_id": "p",
            "slot_id": "s", "lanes": 64, "generation": 0, "registration_status": "NEVER",
            "active": 0, "queued": 0, "uncertain": 0, "oldest_queue_age_ms": None,
            "oldest_grant_age_ms": None,
            "items": [{**INITIAL, "lane": i, "age_ms": None} for i in range(1, 9)],
            "next_after": 8}
    _roundtrip(Operation.STATUS, slot)
    for change in ({"items": slot["items"] + slot["items"]},
                   {"items": list(reversed(slot["items"]))},
                   {"next_after": 7}, {"active": 1}, {"registration_status": "ACTIVE"},
                   {"global_limit": 64}):
        with pytest.raises(WireError):
            build_result(Operation.STATUS, {**slot, **change})
    with pytest.raises(WireError):
        build_result(Operation.STATUS, {**AGGREGATE, "next_after": 1})
    _roundtrip(Operation.PROJECTS, {"domain_id": DOMAIN, "items": [PROJECT],
                                   "next_after": 1})
    for items in ([PROJECT, PROJECT], [{**PROJECT, "uncertain": 6}],
                  [{**PROJECT, "queued": 33}]):
        with pytest.raises(WireError):
            build_result(Operation.PROJECTS, {"domain_id": DOMAIN, "items": items,
                                             "next_after": None})


def test_explicit_scope_and_identity_checks() -> None:
    request = build_request(Operation.ACQUIRE, {**LANE, "wait_ms": 0})
    check_request_scope(request, role=Role.SLOT, domain_id=DOMAIN, slot_id="s", lanes=64)
    with pytest.raises(WireError, match="^DENIED$"):
        check_request_scope(request, role=Role.SLOT, domain_id=NONCE, slot_id="s", lanes=64)
    with pytest.raises(WireError):
        check_request_scope(request, role=Role.SLOT, domain_id=DOMAIN, slot_id="s", lanes=63)
    good = build_result(Operation.ACQUIRE, LANE_RESULT)
    check_response_identity(request, good, role=Role.SLOT, slot_id="s", lanes=64)
    for change in ({"slot_id": "other"}, {"seq": 1}, {"boot_nonce": DOMAIN}, {"wait_ms": 1}):
        bad = build_result(Operation.ACQUIRE, {**LANE_RESULT, **change})
        with pytest.raises(ProtocolError):
            check_response_identity(request, bad, role=Role.SLOT, slot_id="s", lanes=64)
    status = build_request(Operation.STATUS, {"domain_id": DOMAIN, "slot_id": None,
                                             "after_lane": 1, "limit": 1})
    with pytest.raises(WireError):
        check_request_scope(status, role=Role.ADMIN, domain_id=DOMAIN)


@pytest.mark.parametrize("value", [
    {"version": True, "result": LANE_RESULT},
    {"version": 2, "result": LANE_RESULT},
    {"version": 1, "error": {"code": "STALE"}},
    {"version": 1, "result": {**LANE_RESULT, "extra": None}},
    {"version": 1, "result": LANE_RESULT, "extra": None},
])
def test_invalid_success_envelopes(value: object) -> None:
    with pytest.raises(ProtocolError, match="^PROTOCOL_ERROR$"):
        parse_response(Operation.ACQUIRE, 200, _body(value))


def test_response_body_ceiling() -> None:
    _, body = encode_response(build_result(Operation.READ, LANE_RESULT))
    padded = body + b" " * (MAX_BODY_BYTES - len(body))
    assert parse_response(Operation.READ, 200, padded) == build_result(Operation.READ, LANE_RESULT)
    with pytest.raises(ProtocolError):
        parse_response(Operation.READ, 200, padded + b" ")


def test_identity_checks_registration_recovery_and_pages() -> None:
    register = build_request(Operation.REGISTER, {
        "domain_id": DOMAIN, "boot_nonce": NONCE, "expected_generation": MAX_COUNTER - 1,
    })
    check_response_identity(register, build_result(Operation.REGISTER, REG),
                            role=Role.SLOT, slot_id="s", project_id="p", lanes=64)
    with pytest.raises(ProtocolError):
        check_response_identity(register, build_result(Operation.REGISTER, {**REG, "generation": 1}),
                                role=Role.SLOT, slot_id="s")
    recover = build_request(Operation.RECOVER, REQUESTS[Operation.RECOVER])
    admin = {k: v for k, v in REG.items() if k != "boot_nonce"}
    receipt = {**admin, "status": "CLOSED", "settled_count": 64}
    check_response_identity(recover, build_result(Operation.RECOVER, receipt), role=Role.ADMIN)
    with pytest.raises(ProtocolError):
        check_response_identity(recover, build_result(Operation.RECOVER, {**receipt, "settled_count": 0}),
                                role=Role.ADMIN)
    projects = build_request(Operation.PROJECTS, {"domain_id": DOMAIN, "after": 4, "limit": 1})
    page = {"domain_id": DOMAIN, "items": [PROJECT], "next_after": 5}
    check_response_identity(projects, build_result(Operation.PROJECTS, page), role=Role.ADMIN)
    with pytest.raises(ProtocolError):
        check_response_identity(projects, build_result(Operation.PROJECTS, {**page, "next_after": 6}),
                                role=Role.ADMIN)
    status = build_request(Operation.STATUS, {"domain_id": DOMAIN, "slot_id": None,
                                             "after_lane": 0, "limit": 8})
    aggregate = build_result(Operation.STATUS, AGGREGATE)
    check_response_identity(status, aggregate, role=Role.ADMIN)
    with pytest.raises(ProtocolError):
        check_response_identity(status, aggregate, role=Role.SLOT, slot_id="s")


def test_result_contract_is_immutable_and_repr_omits_fields() -> None:
    fields = {**LANE_RESULT}
    result = build_result(Operation.READ, fields)
    fields["state"] = "CANCELLED"
    assert result.fields["state"] == "GRANTED"
    with pytest.raises(TypeError):
        cast(dict[str, object], result.fields)["seq"] = 2
    assert NONCE not in repr(result)
    assert DOMAIN not in repr(build_request(Operation.RECOVER, REQUESTS[Operation.RECOVER]))
