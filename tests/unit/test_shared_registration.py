"""Owner-only registration lifecycle; no network, retries or sleeps."""
from __future__ import annotations

import pytest

from pycompute_guard._coordinator_protocol import (
    MAX_COUNTER,
    ErrorCode,
    Operation,
    Request,
    Result,
    build_result,
)
from pycompute_guard._shared_registration import (
    RegistrationClosure,
    RegistrationIdentity,
    RegistrationLifecycle,
)

_DOMAIN = "a" * 32
_NONCE = "b" * 32
_OLD_NONCE = "c" * 32


def owner() -> RegistrationLifecycle:
    return RegistrationLifecycle(
        domain_id=_DOMAIN, project_id="project", slot_id="slot", boot_nonce=_NONCE,
    )


def take(state: RegistrationLifecycle, operation: Operation) -> Request:
    request = state.next_request()
    assert request is not None and request.operation == operation
    assert state.next_request() is None  # physical reservation exclusive
    return request


def response(
    request: Request, *, status: str = "ACTIVE", generation: int = 1,
    nonce: str | None = _NONCE, **overrides: object,
) -> Result:
    return build_result(request.operation, {
        "domain_id": _DOMAIN, "project_id": "project", "slot_id": "slot",
        "status": status, "generation": generation, "boot_nonce": nonce,
        "lanes": 4,
    } | overrides)


def deliver(
    state: RegistrationLifecycle, request: Request, reply: Result | ErrorCode | None,
) -> None:
    state.apply(request, reply)
    assert state.next_request() is None
    state.joined(request, cleanup_joined=True)


def predecessor(state: RegistrationLifecycle, *, closed: bool = False) -> Result:
    query = take(state, Operation.REGISTRATION_STATUS)
    reply = response(
        query, status="CLOSED" if closed else "NEVER",
        generation=19 if closed else 0, nonce=_OLD_NONCE if closed else None,
    )
    deliver(state, query, reply)
    return reply


def register(state: RegistrationLifecycle, *, closed: bool = False) -> Request:
    predecessor(state, closed=closed)
    request = take(state, Operation.REGISTER)
    assert request.fields == {
        "domain_id": _DOMAIN, "expected_generation": 19 if closed else 0, "boot_nonce": _NONCE,
    }
    return request


def enrolled(state: RegistrationLifecycle) -> RegistrationIdentity:
    request = register(state)
    deliver(state, request, response(request))
    identity = state.identity
    assert identity == RegistrationIdentity(_DOMAIN, "project", "slot", 1, _NONCE, 4)
    assert state.registration_active
    assert state.next_request() is None
    return identity


def check_closure(state: RegistrationLifecycle, expected: RegistrationClosure) -> None:
    assert state.closure == expected


def prove_close(state: RegistrationLifecycle) -> None:
    state.begin_close()
    state.attest_close(submissions_stopped=True, lanes_settled=True)


@pytest.mark.parametrize("closed", [False, True])
def test_cas_uses_only_pinned_predecessor_and_one_nonce(closed: bool) -> None:
    state = owner()
    request = register(state, closed=closed)
    deliver(state, request, response(request, generation=20 if closed else 1))
    assert state.identity == RegistrationIdentity(
        _DOMAIN, "project", "slot", 20 if closed else 1, _NONCE, 4,
    )
    assert state.registration_active
    assert state.next_request() is None
    check_closure(state, RegistrationClosure.UNRESOLVED)


@pytest.mark.parametrize(("status", "generation", "nonce"), [
    ("ACTIVE", 1, _OLD_NONCE),
    ("ACTIVE", 1, _NONCE),  # not authorization to adopt even matching nonce
    ("FENCED", 1, _OLD_NONCE),
    ("CLOSED", 1, _NONCE),  # cannot reuse nonce
    ("CLOSED", MAX_COUNTER, _OLD_NONCE),
])
def test_never_adopts_existing_incarnation(status: str, generation: int, nonce: str) -> None:
    state = owner()
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, status=status, generation=generation, nonce=nonce))
    assert state.failed and state.closing and not state.registration_active
    assert state.identity is None and state.next_request() is None
    prove_close(state)
    # This incarnation never issued REGISTER; nothing here implies slot free.
    check_closure(state, RegistrationClosure.NEVER_ENROLLED)


@pytest.mark.parametrize("override", [
    {"domain_id": "d" * 32}, {"project_id": "other"}, {"slot_id": "other"},
])
def test_initial_status_requires_trusted_enrollment(override: dict[str, object]) -> None:
    state = owner()
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, status="NEVER", generation=0, nonce=None, **override))
    assert state.failed and state.identity is None and state.next_request() is None


def test_ambiguous_register_status_recovers_only_exact_own_identity() -> None:
    state = owner()
    request = register(state, closed=True)
    deliver(state, request, None)
    assert not state.registration_active and state.identity is None
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, generation=20))
    assert state.registration_active
    assert state.identity == RegistrationIdentity(_DOMAIN, "project", "slot", 20, _NONCE, 4)
    assert state.next_request() is None


def test_ambiguous_register_predecessor_cannot_prove_absence_even_during_close() -> None:
    state = owner()
    request = register(state)
    deliver(state, request, None)
    prove_close(state)
    for _ in range(100):
        query = take(state, Operation.REGISTRATION_STATUS)
        deliver(state, query, response(query, status="NEVER", generation=0, nonce=None))
        check_closure(state, RegistrationClosure.UNRESOLVED)
        retry = take(state, Operation.REGISTER)
        assert retry is not request and retry.fields == request.fields
        # A late callback of any superseded request cannot authorize or release
        # the current retry.
        state.apply(request, response(request))
        state.joined(request, cleanup_joined=True)
        assert state.next_request() is None and state.identity is None
        deliver(state, retry, ErrorCode.UNAVAILABLE)
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query))
    assert state.identity is not None and not state.registration_active
    close = take(state, Operation.CLOSE)
    assert close.fields == {"domain_id": _DOMAIN, "generation": 1, "boot_nonce": _NONCE}
    deliver(state, close, response(close, status="CLOSED"))
    check_closure(state, RegistrationClosure.CLOSED)


@pytest.mark.parametrize("override", [
    {"generation": 2}, {"nonce": _OLD_NONCE}, {"lanes": 3},
    {"status": "CLOSED"},
])
def test_ambiguous_register_incompatible_current_status_fails_closed(
    override: dict[str, object],
) -> None:
    state = owner()
    request = register(state)
    deliver(state, request, None)
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, **override))  # type: ignore[arg-type]
    prove_close(state)
    assert state.failed and not state.registration_active
    assert state.next_request() is None and state.closure == RegistrationClosure.UNRESOLVED


@pytest.mark.parametrize("override", [
    {"generation": 2}, {"nonce": _OLD_NONCE}, {"lanes": 3},
    {"project_id": "other"}, {"status": "CLOSED"},
])
def test_direct_register_rejects_identity_mismatch_or_unexplained_closed(
    override: dict[str, object],
) -> None:
    state = owner()
    request = register(state)
    deliver(state, request, response(request, **override))  # type: ignore[arg-type]
    prove_close(state)
    assert state.failed and not state.registration_active
    assert state.next_request() is None and state.closure == RegistrationClosure.UNRESOLVED


def test_startup_close_without_register_needs_no_remote_close() -> None:
    state = owner()
    query = take(state, Operation.REGISTRATION_STATUS)
    prove_close(state)
    check_closure(state, RegistrationClosure.UNRESOLVED)
    state.apply(query, None)
    check_closure(state, RegistrationClosure.UNRESOLVED)
    state.joined(query, cleanup_joined=True)
    check_closure(state, RegistrationClosure.NEVER_ENROLLED)
    assert state.identity is None and state.next_request() is None
    state = owner()
    predecessor(state)
    prove_close(state)
    check_closure(state, RegistrationClosure.NEVER_ENROLLED)
    assert state.next_request() is None


def test_fenced_identity_remains_cleanup_only() -> None:
    state = owner()
    request = register(state)
    deliver(state, request, response(request, status="FENCED"))
    assert state.identity is not None and state.closing and not state.registration_active
    assert state.next_request() is None
    state.require_status()
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, status="FENCED"))
    assert not state.registration_active
    prove_close(state)
    close = take(state, Operation.CLOSE)
    deliver(state, close, response(close, status="CLOSED"))
    check_closure(state, RegistrationClosure.CLOSED)


def test_status_invalidation_requires_fresh_observation() -> None:
    state = owner()
    enrolled(state)
    state.require_status()
    query = take(state, Operation.REGISTRATION_STATUS)
    assert not state.registration_active
    state.require_status()
    deliver(state, query, response(query))
    assert not state.registration_active
    fresh = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, fresh, response(fresh))
    assert state.registration_active
    state.require_status()
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, None)
    assert not state.registration_active
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query))
    assert state.registration_active


@pytest.mark.parametrize("status", ["FENCED", "CLOSED"])
def test_late_active_reply_cannot_reopen_after_fence_or_closed(status: str) -> None:
    state = owner()
    enrolled(state)
    state.require_status()
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, status=status))
    assert state.closing and not state.registration_active
    state.apply(query, response(query))
    assert not state.registration_active
    state.require_status()
    if status == "CLOSED":
        assert state.failed and state.next_request() is None
    else:
        fresh = take(state, Operation.REGISTRATION_STATUS)
        deliver(state, fresh, response(fresh))
        assert not state.registration_active and state.failed


def test_close_needs_both_local_proofs_matching_ack_and_physical_join() -> None:
    state = owner()
    enrolled(state)
    state.attest_close(submissions_stopped=True, lanes_settled=True)  # not closing
    state.begin_close()
    for submissions, lanes in [(False, False), (True, False), (False, True)]:
        state.attest_close(submissions_stopped=submissions, lanes_settled=lanes)
        assert state.next_request() is None
    prove_close(state)
    close = take(state, Operation.CLOSE)
    deliver(state, close, None)
    check_closure(state, RegistrationClosure.UNRESOLVED)
    retry = take(state, Operation.CLOSE)
    assert retry.fields == close.fields and retry is not close
    state.apply(close, response(close, status="CLOSED"))
    state.joined(close, cleanup_joined=True)
    check_closure(state, RegistrationClosure.UNRESOLVED)
    state.apply(retry, response(retry, status="CLOSED"))
    check_closure(state, RegistrationClosure.UNRESOLVED)
    state.joined(retry, cleanup_joined=True)
    check_closure(state, RegistrationClosure.CLOSED)
    state.require_status()
    assert state.closing and not state.registration_active and state.next_request() is None


@pytest.mark.parametrize("override", [{"generation": 2}, {"nonce": _OLD_NONCE}, {"lanes": 3}])
def test_close_identity_mismatch_does_not_prove_closed(override: dict[str, object]) -> None:
    state = owner()
    enrolled(state)
    prove_close(state)
    close = take(state, Operation.CLOSE)
    deliver(state, close, response(close, status="CLOSED", **override))  # type: ignore[arg-type]
    assert state.failed and state.closure == RegistrationClosure.UNRESOLVED


def test_cleanup_unconfirmed_even_with_close_ack_poisons_reservation() -> None:
    state = owner()
    enrolled(state)
    prove_close(state)
    close = take(state, Operation.CLOSE)
    state.apply(close, response(close, status="CLOSED"))
    state.joined(close, cleanup_joined=False)
    assert state.failed and state.closure == RegistrationClosure.UNRESOLVED
    assert state.next_request() is None
    state.joined(close, cleanup_joined=True)  # cannot overwrite definitive poison
    check_closure(state, RegistrationClosure.UNRESOLVED)


def test_no_join_no_retry_and_first_logical_outcome_wins() -> None:
    state = owner()
    request = register(state)
    state.apply(request, None)
    state.apply(request, response(request))
    assert state.identity is None and state.next_request() is None
    state.joined(request, cleanup_joined=True)
    query = take(state, Operation.REGISTRATION_STATUS)
    assert query is not request


def test_authoritative_error_is_not_a_registration_or_close_receipt() -> None:
    state = owner()
    request = register(state)
    deliver(state, request, None)
    query = take(state, Operation.REGISTRATION_STATUS)
    deliver(state, query, response(query, status="NEVER", generation=0, nonce=None))
    retry = take(state, Operation.REGISTER)
    deliver(state, retry, ErrorCode.CONFLICT)
    prove_close(state)
    assert state.failed and state.closure == RegistrationClosure.UNRESOLVED
    state = owner()
    enrolled(state)
    prove_close(state)
    close = take(state, Operation.CLOSE)
    deliver(state, close, ErrorCode.STALE)
    assert state.failed and state.closure == RegistrationClosure.UNRESOLVED


@pytest.mark.parametrize("error", [ErrorCode.CONFLICT, ErrorCode.DENIED, ErrorCode.RATE_LIMITED])
def test_first_proven_nonmutating_register_error_needs_no_remote_close(error: ErrorCode) -> None:
    state = owner()
    request = register(state)
    state.apply(request, error)
    prove_close(state)
    check_closure(state, RegistrationClosure.UNRESOLVED)
    state.joined(request, cleanup_joined=True)
    check_closure(state, RegistrationClosure.NEVER_ENROLLED)
    assert state.identity is None and state.next_request() is None
