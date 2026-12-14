"""Pure admission fixtures with synthetic credentials; no transport or ledger."""
from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, replace
from unittest.mock import Mock, patch

import pytest

from pycompute_guard._coordinator_config import (
    AdminConfig,
    CoordinatorConfig,
    ProjectConfig,
    SlotConfig,
    TransportConfig,
)
from pycompute_guard._coordinator_dispatch import AuthenticatedRequest, DispatchAdmission
from pycompute_guard._coordinator_files import Principal, PrincipalRegistry
from pycompute_guard._coordinator_http import FramedRequest
from pycompute_guard._coordinator_protocol import (
    ROUTES,
    ErrorCode,
    Listener,
    Operation,
    WireError,
)
from pycompute_guard.errors import ConfigurationError

_DOMAIN = "a" * 32
_NONCE = "b" * 32
_AUTHORITY = {listener: f"test.example:{port}" for listener, port in zip(Listener, (8743, 8744, 8745))}
_ADMIN = Principal("admin")
_SLOT1 = Principal("slot1", "project1", "slot1")
_SLOT2 = Principal("slot2", "project2", "slot2")
_TOKENS = {principal: f"{i:064x}".encode("ascii") for i, principal in enumerate((_ADMIN, _SLOT1, _SLOT2), 1)}
_LANE = {"generation": 1, "boot_nonce": _NONCE, "lane": 1, "seq": 1}
_SESSION = {"generation": 1, "boot_nonce": _NONCE}
_STATUS = {"slot_id": None, "after_lane": 0, "limit": 8}
_FENCE = {"slot_id": _SLOT1.slot_id, "generation": 1}
_RECOVER = {**_FENCE, "charged": [{"lane": 1, "seq": 1}], "evidence_ref": "benign-reference"}
_FIELDS = {
    Operation.REGISTRATION_STATUS: {},
    Operation.REGISTER: {"expected_generation": 0, "boot_nonce": _NONCE},
    Operation.ACQUIRE: {**_LANE, "wait_ms": 0},
    Operation.READ: _LANE,
    Operation.CANCEL: _LANE,
    Operation.COMPLETE: {**_LANE, "reason": "RETIRED"},
    Operation.CLOSE: _SESSION,
    Operation.STATUS: _STATUS,
    Operation.PROJECTS: {"after": 0, "limit": 8},
    Operation.FENCE: _FENCE,
    Operation.RECOVER: _RECOVER,
}


def _config(projects: tuple[ProjectConfig, ...] | None = None) -> CoordinatorConfig:
    return CoordinatorConfig(
        schema_version=1, domain_id=_DOMAIN, state_dir="/example/state", global_limit=1024,
        admin=AdminConfig(id=_ADMIN.principal_id, credential_file="/example/admin"),
        projects=projects or (
            ProjectConfig(id="project1", cap=1024, slots=(
                SlotConfig(id="slot1", lanes=1, credential_file="/example/slot1"),
            )),
            ProjectConfig(id="project2", cap=1024, slots=(
                SlotConfig(id="slot2", lanes=2, credential_file="/example/slot2"),
            )),
        ),
        transport=TransportConfig(
            tls_cert_file="/example/cert", tls_key_file="/example/key",
            acquire_authorities=(_AUTHORITY[Listener.ACQUIRE],),
            observe_authorities=(_AUTHORITY[Listener.OBSERVE],),
            settlement_authorities=(_AUTHORITY[Listener.SETTLEMENT],),
        ),
    )


def _frame(operation: Operation, principal: Principal = _SLOT1, *,
           authorization: bytes | None = None, body: bytes | None = None,
           authority: str | None = None, **fields: object) -> FramedRequest:
    return FramedRequest(
        operation, authority or _AUTHORITY[ROUTES[operation].listener],
        b"Bearer " + _TOKENS[principal] if authorization is None else authorization,
        json.dumps({"domain_id": _DOMAIN, **_FIELDS[operation], **fields}).encode()
        if body is None else body,
    )


@pytest.fixture
def admission() -> tuple[DispatchAdmission, Mock]:
    clock = Mock(return_value=0)
    return DispatchAdmission(_config(), PrincipalRegistry(tuple(_TOKENS.items())), clock_ns=clock), clock


def _admit(dispatch: DispatchAdmission, operation: Operation, principal: Principal = _SLOT1,
           **fields: object) -> AuthenticatedRequest:
    return dispatch.admit(ROUTES[operation].listener, _frame(operation, principal, **fields))


def _assert_error(dispatch: DispatchAdmission, code: ErrorCode, operation: Operation,
                  principal: Principal = _SLOT1, **fields: object) -> None:
    with pytest.raises(WireError) as result:
        _admit(dispatch, operation, principal, **fields)
    assert result.value.code == code
    assert str(result.value) == code.value


def test_designated_dns_slot_is_authorized_only_at_hostname_authorities():
    config = _config()
    transport = replace(
        config.transport, bind_host="0.0.0.0",
        acquire_authorities=(_AUTHORITY[Listener.ACQUIRE], "127.0.0.1:8743"),
        observe_authorities=(_AUTHORITY[Listener.OBSERVE], "127.0.0.1:8744"),
        settlement_authorities=(_AUTHORITY[Listener.SETTLEMENT], "127.0.0.1:8745"),
    )
    with pytest.raises(ConfigurationError):
        replace(config, transport=transport, dns_slot_id="slot2")
    with pytest.raises(ConfigurationError):
        replace(config, dns_slot_id="slot1")  # No numeric authority for admin/peer.
    unqualified = replace(transport,
        acquire_authorities=("coordinator:8743", "127.0.0.1:8743"),
        observe_authorities=("coordinator:8744", "127.0.0.1:8744"),
        settlement_authorities=("coordinator:8745", "127.0.0.1:8745"),
    )
    with pytest.raises(ConfigurationError, match="qualified coordinator DNS hostname"):
        replace(config, transport=unqualified, dns_slot_id="slot1")
    limited = replace(config, transport=transport, dns_slot_id="slot1")
    dispatch = DispatchAdmission(limited, PrincipalRegistry(tuple(_TOKENS.items())))
    status = Operation.REGISTRATION_STATUS
    assert _admit(dispatch, status).principal == _SLOT1
    _assert_error(dispatch, ErrorCode.DENIED, status, _SLOT2)
    _assert_error(dispatch, ErrorCode.DENIED, Operation.STATUS, _ADMIN)
    _assert_error(dispatch, ErrorCode.DENIED, status, _SLOT1, authority="127.0.0.1:8744")
    assert _admit(dispatch, status, _SLOT2, authority="127.0.0.1:8744").principal == _SLOT2
    assert _admit(dispatch, Operation.STATUS, _ADMIN, authority="127.0.0.1:8744").principal == _ADMIN


@pytest.mark.parametrize("operation", list(Operation))
def test_envelope_and_role(operation: Operation, admission: tuple[DispatchAdmission, Mock]) -> None:
    dispatch, _ = admission
    principal = _ADMIN if operation in (Operation.PROJECTS, Operation.FENCE, Operation.RECOVER) else _SLOT1
    envelope = _admit(dispatch, operation, principal)
    assert envelope.principal == principal
    assert envelope.listener == ROUTES[operation].listener
    assert envelope.request.operation == operation
    expected_fields = {"domain_id": _DOMAIN, **_FIELDS[operation]}
    if operation == Operation.RECOVER:
        expected_fields["charged"] = ({"lane": 1, "seq": 1},)
    assert envelope.request.fields == expected_fields
    assert "Bearer " not in repr(envelope)
    assert _TOKENS[principal].decode() not in repr(envelope)
    assert "benign-reference" not in repr(envelope)
    with pytest.raises(FrozenInstanceError):
        envelope.listener = Listener.OBSERVE  # type: ignore[misc]
    with pytest.raises(TypeError):
        envelope.request.fields["domain_id"] = "other"  # type: ignore[index]


def test_auth_route_scope_and_schema_before_accounting(admission: tuple[DispatchAdmission, Mock]) -> None:
    dispatch, clock = admission
    with patch("pycompute_guard._coordinator_dispatch.parse_request") as parse:
        _assert_error(dispatch, ErrorCode.UNAUTHENTICATED, Operation.ACQUIRE, authorization=b"Bearer invalid", body=b"not-json")
        _assert_error(dispatch, ErrorCode.UNAUTHENTICATED, Operation.ACQUIRE, authorization=b"Bearer " + b"f" * 64, body=b"not-json")
        _assert_error(dispatch, ErrorCode.DENIED, Operation.ACQUIRE, _ADMIN, body=b"not-json")
        _assert_error(dispatch, ErrorCode.DENIED, Operation.PROJECTS, body=b"not-json")
        with pytest.raises(WireError) as result:
            dispatch.admit(Listener.OBSERVE, _frame(Operation.ACQUIRE))
        assert result.value.code == ErrorCode.UNKNOWN_OPERATION
        parse.assert_not_called()
    _assert_error(dispatch, ErrorCode.INVALID_REQUEST, Operation.READ, authority="other.example:8744")
    _assert_error(dispatch, ErrorCode.INVALID_REQUEST, Operation.READ, body=b"not-json")
    _assert_error(dispatch, ErrorCode.INVALID_REQUEST, Operation.READ, project_id="project2")
    _assert_error(dispatch, ErrorCode.DENIED, Operation.READ, domain_id="c" * 32)
    _assert_error(dispatch, ErrorCode.INVALID_REQUEST, Operation.READ, lane=2)
    _assert_error(dispatch, ErrorCode.DENIED, Operation.STATUS, slot_id="slot2")
    _assert_error(dispatch, ErrorCode.DENIED, Operation.STATUS, slot_id="missing")
    for operation in (Operation.FENCE, Operation.RECOVER, Operation.STATUS):
        _assert_error(dispatch, ErrorCode.DENIED, operation, _ADMIN, slot_id="missing")
        _assert_error(dispatch, ErrorCode.DENIED, operation, _ADMIN, slot_id="admin")
    _assert_error(dispatch, ErrorCode.INVALID_REQUEST, Operation.STATUS, _ADMIN, after_lane=1)
    _assert_error(dispatch, ErrorCode.INVALID_REQUEST, Operation.RECOVER, _ADMIN, charged=[{"lane": 2, "seq": 1}])
    clock.assert_not_called()
    # The prior rejected requests spend no tokens; known scopes work normally.
    assert _admit(dispatch, Operation.STATUS, slot_id="slot1").principal == _SLOT1
    assert _admit(dispatch, Operation.STATUS, _ADMIN, slot_id="slot2").principal == _ADMIN
    assert _admit(dispatch, Operation.READ, _SLOT2, lane=2).principal == _SLOT2
    _admit(dispatch, Operation.RECOVER, _ADMIN, slot_id="slot2", charged=[{"lane": 2, "seq": 1}])
    _admit(dispatch, Operation.ACQUIRE)
    _admit(dispatch, Operation.ACQUIRE)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE)


def test_constructor_rejects_registry_mismatch() -> None:
    for entries in (
        ((_ADMIN, _TOKENS[_ADMIN]), (_SLOT1, _TOKENS[_SLOT1])),
        (*_TOKENS.items(), (_SLOT1, _TOKENS[_SLOT1])),
        ((_ADMIN, _TOKENS[_ADMIN]), (Principal("slot1", "project2", "slot1"), _TOKENS[_SLOT1]), (_SLOT2, _TOKENS[_SLOT2])),
    ):
        with pytest.raises(ConfigurationError, match="Invalid dispatch enrollment"):
            DispatchAdmission(_config(), PrincipalRegistry(entries))


def test_slot_rates_and_class_independence(admission: tuple[DispatchAdmission, Mock]) -> None:
    dispatch, clock = admission
    for principal, burst in ((_SLOT1, 2), (_SLOT2, 4)):
        for operation in (Operation.ACQUIRE, Operation.READ, Operation.COMPLETE):
            for _ in range(burst):
                _admit(dispatch, operation, principal)
            _assert_error(dispatch, ErrorCode.RATE_LIMITED, operation, principal)
    # Operations in the same class share its bucket.
    for operation in (Operation.REGISTER, Operation.STATUS, Operation.CANCEL, Operation.CLOSE):
        _assert_error(dispatch, ErrorCode.RATE_LIMITED, operation)
    # Fractional replenishment: 10/s lane1, 20/s lane2.
    clock.return_value = 49_999_999
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE, _SLOT2)
    clock.return_value = 50_000_000
    _admit(dispatch, Operation.ACQUIRE, _SLOT2)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE, _SLOT2)
    clock.return_value = 99_999_999
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE)
    clock.return_value = 100_000_000
    _admit(dispatch, Operation.ACQUIRE)
    _admit(dispatch, Operation.ACQUIRE, _SLOT2)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE)
    clock.return_value = 6_000_000_000_000
    for _ in range(2):
        _admit(dispatch, Operation.ACQUIRE)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE)


def test_admin_rates_and_slot_independence(admission: tuple[DispatchAdmission, Mock]) -> None:
    dispatch, clock = admission
    for _ in range(8):
        _admit(dispatch, Operation.PROJECTS, _ADMIN)
        _admit(dispatch, Operation.FENCE, _ADMIN)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.STATUS, _ADMIN)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.RECOVER, _ADMIN)
    _admit(dispatch, Operation.STATUS)
    _admit(dispatch, Operation.COMPLETE)
    clock.return_value = 249_999_999
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.STATUS, _ADMIN)
    clock.return_value = 250_000_000
    _admit(dispatch, Operation.STATUS, _ADMIN)
    _admit(dispatch, Operation.RECOVER, _ADMIN)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.STATUS, _ADMIN)


@pytest.mark.parametrize("bad", [True, -1, 1.0, float("nan"), float("inf"), 2**63, "100", None])
def test_invalid_clock_does_not_admit_or_change_accounting(admission: tuple[DispatchAdmission, Mock], bad: object) -> None:
    dispatch, clock = admission
    clock.return_value = 100
    _admit(dispatch, Operation.ACQUIRE)
    clock.return_value = bad
    _assert_error(dispatch, ErrorCode.UNAVAILABLE, Operation.ACQUIRE)
    clock.return_value = 99  # Regresses even on another principal/class.
    _assert_error(dispatch, ErrorCode.UNAVAILABLE, Operation.CANCEL, _SLOT2)
    clock.return_value = 100
    _admit(dispatch, Operation.ACQUIRE)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.ACQUIRE)
    for _ in range(4):
        _admit(dispatch, Operation.CANCEL, _SLOT2)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.CANCEL, _SLOT2)


def test_clock_exception_is_sanitized(admission: tuple[DispatchAdmission, Mock]) -> None:
    dispatch, clock = admission
    clock.side_effect = RuntimeError("private-marker")
    with pytest.raises(WireError) as result:
        _admit(dispatch, Operation.READ)
    assert result.value.code == ErrorCode.UNAVAILABLE
    assert result.value.__context__ is None
    clock.side_effect = None
    _admit(dispatch, Operation.READ)
    _admit(dispatch, Operation.READ)
    _assert_error(dispatch, ErrorCode.RATE_LIMITED, Operation.READ)


def test_concurrent_admission_atomic_per_principal_and_class(admission: tuple[DispatchAdmission, Mock]) -> None:
    dispatch, _ = admission

    def attempt(params: tuple[Principal, Operation]) -> tuple[Principal, Operation, bool]:
        principal, operation = params
        try:
            _admit(dispatch, operation, principal)
        except WireError as exc:
            assert exc.code == ErrorCode.RATE_LIMITED
            return principal, operation, False
        return principal, operation, True

    pairs = [(principal, operation) for principal in (_SLOT1, _SLOT2)
             for operation in (Operation.ACQUIRE, Operation.READ, Operation.COMPLETE)]
    pairs += [(_ADMIN, Operation.STATUS), (_ADMIN, Operation.FENCE)]
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(attempt, pairs * 32))
    for principal, operation in pairs:
        expected = 8 if principal == _ADMIN else 2 if principal == _SLOT1 else 4
        assert results.count((principal, operation, True)) == expected


def test_capacity_fixed_by_maximum_declared_enrollment() -> None:
    projects = tuple(ProjectConfig(id=f"p{i}", cap=1024, slots=tuple(
        SlotConfig(id=f"s{i}-{j}", lanes=64, credential_file=f"/example/s{i}-{j}")
        for j in range(16))) for i in range(16))
    config = _config(projects)
    principals = [_ADMIN, *(Principal(s.id, p.id, s.id) for p in projects for s in p.slots)]
    entries = tuple((principal, f"{i:064x}".encode()) for i, principal in enumerate(principals, 1))
    dispatch = DispatchAdmission(config, PrincipalRegistry(entries), clock_ns=lambda: 0)
    initial_keys = frozenset(dispatch._buckets)
    assert len(initial_keys) == 256 * 3 + 2
    for principal, token in entries[1:]:
        frame = _frame(Operation.READ, authorization=b"Bearer " + token, lane=64)
        for _ in range(128):
            assert dispatch.admit(Listener.OBSERVE, frame).principal == principal
        with pytest.raises(WireError) as result:
            dispatch.admit(Listener.OBSERVE, frame)
        assert result.value.code == ErrorCode.RATE_LIMITED
    # Unknown auth does not create rate buckets or spend a provisioned token.
    _assert_error(dispatch, ErrorCode.UNAUTHENTICATED, Operation.READ, authorization=b"Bearer " + b"f" * 64)
    assert frozenset(dispatch._buckets) == initial_keys
