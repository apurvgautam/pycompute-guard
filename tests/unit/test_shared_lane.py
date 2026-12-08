"""Deterministic owner history checks, no transport or real backend involved."""

from __future__ import annotations

import pytest

from pycompute_guard._coordinator_protocol import (
    MAX_COUNTER,
    ErrorCode,
    Operation,
    ProtocolError,
    Result,
    WireError,
    build_result,
)
from pycompute_guard._scheduler import _RetirementProof as Proof
from pycompute_guard._shared_lane import (
    _LaneAttempt,
    _LaneHistory,
    _LaneObservation as Observation,
    _LaneRow,
)


REG = {
    "domain_id": "0123456789abcdef" * 2,
    "boot_nonce": "fedcba9876543210" * 2,
    "generation": 4,
    "slot_id": "s",
    "project_id": "p",
    "lanes": 2,
    "status": "ACTIVE",
}


def _lane() -> _LaneHistory:
    return _LaneHistory(build_result(Operation.REGISTER, REG), 1)


def _fields(row: _LaneRow) -> dict[str, object]:
    return {
        "seq": row.seq, "state": row.state, "wait_ms": row.wait_ms,
        "reason": row.reason, "uncertain": row.uncertain, "origin": row.origin,
    }


def _result(attempt: _LaneAttempt, row: _LaneRow, *, status: str = "ACTIVE",
            prior: _LaneRow | None = None, **overrides: object) -> Result:
    fields = {
        **{key: attempt.request.fields[key] for key in
           ("domain_id", "boot_nonce", "generation", "lane")},
        "slot_id": "s", "registration_status": status, **_fields(row),
        **overrides,
    }
    if prior is not None:
        fields["prior"] = _fields(prior)
    return build_result(attempt.request.operation, fields)


def _observe(lane: _LaneHistory, op: Operation, row: _LaneRow, *,
             eligible: bool = True, status: str = "ACTIVE",
             prior: _LaneRow | None = None) -> tuple[Observation, bool]:
    attempt = lane.issue(op)
    disposition = lane.apply(attempt, _result(attempt, row, status=status, prior=prior),
                             eligible=eligible)
    return disposition, lane.finish_attempt(attempt)


def test_queue_grant_one_shot_retire_and_join_before_reuse() -> None:
    lane = _lane()
    assert lane.available and lane.prior == _LaneRow(0, "INITIAL")
    assert _observe(lane, Operation.READ, _LaneRow(1, "UNSEEN_NEXT"),
                    prior=lane.prior, eligible=False) == (Observation.OBSERVED, False)
    assert lane.allocate(100) == 1
    assert lane.wait_ms == 100 and not lane.available
    with pytest.raises(ProtocolError):
        lane.allocate(100)
    row = _LaneRow(1, "QUEUED", 100)
    assert _observe(lane, Operation.ACQUIRE, row) == (Observation.OBSERVED, False)
    grant = _LaneRow(1, "GRANTED", 100)
    assert _observe(lane, Operation.READ, grant) == (Observation.AUTHORIZED, False)
    assert _observe(lane, Operation.READ, grant) == (Observation.OBSERVED, False)
    lane.record_retirement(Proof.RETIRED)
    attempt = lane.issue(Operation.COMPLETE)
    assert attempt.request.fields["reason"] == "RETIRED"
    settled = _LaneRow(1, "SETTLED", 100, "RETIRED", origin="CLIENT")
    reply = _result(attempt, settled)
    assert lane.apply(attempt, reply, eligible=False) is Observation.TERMINAL_ACK
    assert lane.prior.seq == 0 and lane.sequence == 1
    assert not lane.available
    with pytest.raises(ProtocolError):
        lane.issue(Operation.READ)
    assert lane.apply(attempt, reply, eligible=True) is Observation.DISCARDED
    assert lane.finish_attempt(attempt)
    assert not lane.finish_attempt(attempt)
    assert lane.prior == settled and lane.available
    assert _observe(lane, Operation.READ, settled,
                    eligible=False) == (Observation.OBSERVED, False)
    assert lane.allocate(0) == 2
    assert lane.apply(attempt, reply, eligible=True) is Observation.DISCARDED
    assert not lane.finish_attempt(attempt)
    assert lane.sequence == 2 and lane.proof is None


def test_unseen_never_releases_and_late_grant_after_abandon() -> None:
    lane = _lane()
    assert lane.allocate(0) == 1
    acquire = lane.issue(Operation.ACQUIRE)
    # Outcome unknown; cleanup joined. Owner can only reconcile this identity.
    assert not lane.finish_attempt(acquire)
    assert lane.proof is Proof.NOT_SUBMITTED
    assert _observe(lane, Operation.READ, _LaneRow(1, "UNSEEN_NEXT"),
                    prior=lane.prior, eligible=False) == (Observation.RECONCILE, False)
    assert not lane.available
    with pytest.raises(ProtocolError):
        lane.issue(Operation.ACQUIRE)
    grant = _LaneRow(1, "GRANTED", 0)
    assert _observe(lane, Operation.CANCEL, grant) == (Observation.RECONCILE, False)
    assert lane.observed == grant
    with pytest.raises(ProtocolError):
        lane.record_retirement(Proof.RETIRED)
    lost = lane.issue(Operation.COMPLETE)
    assert lost.request.fields["reason"] == "NOT_SUBMITTED"
    assert not lane.finish_attempt(lost)
    retry = lane.issue(Operation.COMPLETE)
    assert retry.request == lost.request
    assert lane.apply(lost, _result(lost, _LaneRow(
        1, "SETTLED", 0, "NOT_SUBMITTED", origin="CLIENT"
    )), eligible=True) is Observation.DISCARDED
    assert lane.apply(retry, _result(retry, _LaneRow(
        1, "SETTLED", 0, "NOT_SUBMITTED", origin="CLIENT"
    )), eligible=False) is Observation.TERMINAL_ACK
    assert lane.finish_attempt(retry)
    assert lane.available


def test_seal_unsent_identity_while_fenced_and_terminal_highwater() -> None:
    lane = _lane()
    lane.allocate(30000)
    lane.note_registration_status("FENCED")
    assert lane.proof is Proof.NOT_SUBMITTED
    sealed = _LaneRow(1, "CANCELLED", reason="SEALED_UNSEEN")
    assert _observe(lane, Operation.CANCEL, sealed, status="FENCED") == (
        Observation.TERMINAL_ACK, True,
    )
    assert lane.prior == sealed and lane.sequence is None and not lane.available
    assert _observe(lane, Operation.READ, sealed, status="CLOSED") == (
        Observation.RECONCILE, False,
    )
    lane.note_registration_status("ACTIVE")  # old cross-lane callback
    assert lane.registration_status == "CLOSED"
    assert not lane.available


@pytest.mark.parametrize("row", [
    _LaneRow(1, "REJECTED", 100, "QUEUE_FULL"),
    _LaneRow(1, "CANCELLED", 100, "RESTART"),
    _LaneRow(1, "EXPIRED", 100, "QUEUE_DEADLINE"),
])
def test_terminal_without_grant_allows_reuse(row: _LaneRow) -> None:
    lane = _lane()
    lane.allocate(100)
    assert _observe(lane, Operation.ACQUIRE, row) == (Observation.TERMINAL_ACK, True)
    assert lane.prior == row and lane.available


def test_unseen_with_exact_previous_terminal_and_immutable_wait() -> None:
    lane = _lane()
    lane.allocate(0)
    terminal = _LaneRow(1, "REJECTED", 0, "CAPACITY")
    assert _observe(lane, Operation.ACQUIRE, terminal) == (Observation.TERMINAL_ACK, True)
    lane.allocate(7)
    assert _observe(lane, Operation.READ, _LaneRow(2, "UNSEEN_NEXT"), prior=terminal) == (
        Observation.OBSERVED, False,
    )
    # READ is observational; an identical eligible ACQUIRE remains possible.
    attempt = lane.issue(Operation.ACQUIRE)
    assert attempt.request.fields["wait_ms"] == 7
    assert lane.apply(attempt, _result(attempt, _LaneRow(2, "GRANTED", 7)),
                      eligible=True) is Observation.AUTHORIZED
    assert not lane.finish_attempt(attempt)


def test_monotone_uncertainty_and_late_active_reply_after_fence() -> None:
    lane = _lane()
    lane.allocate(0)
    attempt = lane.issue(Operation.ACQUIRE)
    # Fence from a concurrent lane/lifecycle attempt after this issue.
    lane.note_registration_status("FENCED")
    grant = _LaneRow(1, "GRANTED", 0)
    assert lane.apply(attempt, _result(attempt, grant),
                      eligible=True) is Observation.RECONCILE
    assert lane.registration_status == "FENCED" and lane.proof is Proof.NOT_SUBMITTED
    assert not lane.finish_attempt(attempt)
    uncertain = _LaneRow(1, "GRANTED", 0, uncertain=True)
    assert _observe(lane, Operation.READ, uncertain, status="FENCED") == (
        Observation.RECONCILE, False,
    )
    current = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(current, _result(current, grant), eligible=True)
    assert lane.failed and lane.observed == uncertain and not lane.finish_attempt(current)
    assert not lane.available


@pytest.mark.parametrize("row,prior", [
    (_LaneRow(1, "UNSEEN_NEXT"), _LaneRow(0, "INITIAL")),
    (_LaneRow(1, "REJECTED", 11, "QUEUE_FULL"), None),
    (_LaneRow(1, "GRANTED", 12), None),
    (_LaneRow(1, "CANCELLED", reason="SEALED_UNSEEN"), None),
    (_LaneRow(1, "SETTLED", 11, "RETIRED", origin="CLIENT"), None),
])
def test_current_read_cannot_erase_or_incompatibly_replace_queued(
    row: _LaneRow, prior: _LaneRow | None
) -> None:
    lane = _lane()
    lane.allocate(11)
    queued = _LaneRow(1, "QUEUED", 11)
    _observe(lane, Operation.ACQUIRE, queued)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, row, prior=prior), eligible=True)
    assert lane.failed and lane.observed == queued and not lane.finish_attempt(read)


@pytest.mark.parametrize("row,status", [
    (_LaneRow(1, "SETTLED", 6, "RETIRED", origin="CLIENT"), "ACTIVE"),
    (_LaneRow(1, "SETTLED", 6, "GENERATION_TERMINATED", origin="ADMIN"), "CLOSED"),
    (_LaneRow(1, "CANCELLED", 6, "RESTART"), "ACTIVE"),
    (_LaneRow(1, "QUEUED", 6), "ACTIVE"),
])
def test_unretired_grant_cannot_be_released_by_current_read(
    row: _LaneRow, status: str,
) -> None:
    lane = _lane()
    lane.allocate(6)
    grant = _LaneRow(1, "GRANTED", 6)
    _observe(lane, Operation.ACQUIRE, grant)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, row, status=status), eligible=False)
    assert lane.failed and lane.proof is None
    assert lane.observed == grant and not lane.finish_attempt(read)


def test_reason_fixed_on_lost_reply_and_read_reconciles_exact_reason() -> None:
    lane = _lane()
    lane.allocate(0)
    _observe(lane, Operation.ACQUIRE, _LaneRow(1, "GRANTED", 0))
    lane.record_retirement(Proof.GENERATION_TERMINATED)
    with pytest.raises(ProtocolError):
        lane.record_retirement(Proof.RETIRED)
    complete = lane.issue(Operation.COMPLETE)
    assert complete.request.fields["reason"] == "GENERATION_TERMINATED"
    assert not lane.finish_attempt(complete)
    read = lane.issue(Operation.READ)
    wrong = _LaneRow(1, "SETTLED", 0, "RETIRED", origin="CLIENT")
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, wrong), eligible=False)
    assert not lane.finish_attempt(read)
    expected = _LaneRow(1, "SETTLED", 0, "GENERATION_TERMINATED", origin="CLIENT")
    assert _observe(lane, Operation.READ, expected, eligible=False) == (
        Observation.TERMINAL_ACK, True,
    )
    assert lane.failed and not lane.available


@pytest.mark.parametrize("field,value", [
    ("domain_id", "0" * 32), ("boot_nonce", "0" * 32),
    ("slot_id", "other"), ("generation", 5), ("lane", 2), ("seq", 2),
])
def test_current_identity_mismatch_fails_closed(field: str, value: object) -> None:
    lane = _lane()
    lane.allocate(0)
    attempt = lane.issue(Operation.ACQUIRE)
    result = _result(attempt, _LaneRow(1, "GRANTED", 0), **{field: value})
    with pytest.raises(ProtocolError):
        lane.apply(attempt, result, eligible=True)
    assert lane.failed and lane.proof is Proof.NOT_SUBMITTED
    assert lane.observed is None and not lane.finish_attempt(attempt)


@pytest.mark.parametrize("error", [ErrorCode.STALE, ErrorCode.CONFLICT])
def test_current_conflict_is_not_terminal_proof(error: ErrorCode) -> None:
    lane = _lane()
    lane.allocate(0)
    attempt = lane.issue(Operation.ACQUIRE)
    with pytest.raises(ProtocolError):
        lane.apply(attempt, error, eligible=True)
    assert lane.failed and not lane.finish_attempt(attempt)
    assert lane.sequence == 1


@pytest.mark.parametrize("error", [ErrorCode.UNAVAILABLE, ErrorCode.RATE_LIMITED])
def test_transient_reply_neither_releases_nor_permanently_fails(error: ErrorCode) -> None:
    lane = _lane()
    lane.allocate(0)
    attempt = lane.issue(Operation.ACQUIRE)
    assert lane.apply(attempt, error, eligible=True) is Observation.UNAVAILABLE
    assert lane.proof is Proof.NOT_SUBMITTED and not lane.failed
    assert not lane.finish_attempt(attempt)
    assert lane.sequence == 1


def test_idle_reconciliation_checks_exact_previous_row() -> None:
    lane = _lane()
    lane.allocate(0)
    actual = _LaneRow(1, "REJECTED", 0, "CAPACITY")
    _observe(lane, Operation.ACQUIRE, actual)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, _LaneRow(1, "GRANTED", 0)), eligible=False)
    assert lane.failed and lane.prior == actual and not lane.finish_attempt(read)


def test_current_unseen_checks_previous_row() -> None:
    lane = _lane()
    lane.allocate(0)
    actual = _LaneRow(1, "REJECTED", 0, "CAPACITY")
    _observe(lane, Operation.ACQUIRE, actual)
    lane.allocate(0)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, _LaneRow(2, "UNSEEN_NEXT"),
                                prior=_LaneRow(1, "CANCELLED", reason="SEALED_UNSEEN")),
                   eligible=True)
    assert lane.failed and lane.prior == actual and not lane.finish_attempt(read)


def test_exhaustion_does_not_wrap(monkeypatch: pytest.MonkeyPatch) -> None:
    lane = _lane()
    # Seed a bounded terminal high-water rather than iterate 2**53 times.
    monkeypatch.setattr(lane, "_prior", _LaneRow(MAX_COUNTER - 1, "REJECTED", 0, "CAPACITY"))
    assert lane.allocate(0) == MAX_COUNTER
    assert lane.exhausted
    terminal = _LaneRow(MAX_COUNTER, "REJECTED", 0, "CAPACITY")
    _observe(lane, Operation.ACQUIRE, terminal)
    assert lane.prior == terminal and lane.exhausted and not lane.available
    with pytest.raises(ProtocolError):
        lane.allocate(0)
    assert _observe(lane, Operation.READ, terminal, eligible=False) == (
        Observation.OBSERVED, False,
    )


@pytest.mark.parametrize("wait", [-1, 30001, True])
def test_allocate_validates_wait_without_consuming_identity(wait: int) -> None:
    lane = _lane()
    with pytest.raises(WireError):
        lane.allocate(wait)
    assert lane.available and lane.allocate(0) == 1


def test_one_record_retained_across_many_sequences() -> None:
    lane = _lane()
    for seq in range(1, 1001):
        assert lane.allocate(0) == seq
        terminal = _LaneRow(seq, "REJECTED", 0, "CAPACITY")
        assert _observe(lane, Operation.ACQUIRE, terminal) == (Observation.TERMINAL_ACK, True)
        assert lane.prior == terminal and lane.observed is None
        assert lane.sequence is None and lane.available


def test_delayed_callback_same_sequence_cannot_roll_back_current_history() -> None:
    lane = _lane()
    lane.allocate(1000)
    acquire = lane.issue(Operation.ACQUIRE)
    queue_result = _result(acquire, _LaneRow(1, "QUEUED", 1000))
    assert lane.apply(acquire, queue_result, eligible=True) is Observation.OBSERVED
    assert not lane.finish_attempt(acquire)
    read = lane.issue(Operation.READ)
    grant = _LaneRow(1, "GRANTED", 1000)
    assert lane.apply(read, _result(read, grant), eligible=True) is Observation.AUTHORIZED
    assert lane.apply(acquire, queue_result, eligible=True) is Observation.DISCARDED
    assert not lane.finish_attempt(acquire)
    assert lane.observed == grant
    assert not lane.finish_attempt(read)
    assert not lane.failed


def test_local_abandon_before_grant_application_never_rearms() -> None:
    lane = _lane()
    lane.allocate(1000)
    queued = _LaneRow(1, "QUEUED", 1000)
    assert _observe(lane, Operation.ACQUIRE, queued, eligible=False) == (
        Observation.RECONCILE, False,
    )
    assert lane.proof is Proof.NOT_SUBMITTED
    grant = _LaneRow(1, "GRANTED", 1000)
    assert _observe(lane, Operation.READ, grant, eligible=True) == (
        Observation.RECONCILE, False,
    )
    assert lane.proof is Proof.NOT_SUBMITTED


def test_existing_authorization_survives_fence_but_needs_real_proof() -> None:
    lane = _lane()
    lane.allocate(0)
    _observe(lane, Operation.ACQUIRE, _LaneRow(1, "GRANTED", 0))
    lane.note_registration_status("FENCED")
    assert lane.proof is None
    with pytest.raises(ProtocolError):
        lane.issue(Operation.CANCEL)
    with pytest.raises(ProtocolError):
        lane.issue(Operation.COMPLETE)
    _observe(lane, Operation.READ, _LaneRow(1, "GRANTED", 0, uncertain=True),
             status="FENCED", eligible=False)
    lane.record_retirement(Proof.RETIRED)
    retired = _LaneRow(1, "SETTLED", 0, "RETIRED", origin="CLIENT")
    assert _observe(lane, Operation.COMPLETE, retired, status="FENCED", eligible=False) == (
        Observation.TERMINAL_ACK, True,
    )
    assert not lane.available


def test_uncertain_grant_does_not_regress_on_current_active_read() -> None:
    lane = _lane()
    lane.allocate(0)
    _observe(lane, Operation.ACQUIRE, _LaneRow(1, "GRANTED", 0))
    uncertain = _LaneRow(1, "GRANTED", 0, uncertain=True)
    assert _observe(lane, Operation.READ, uncertain) == (Observation.OBSERVED, False)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, _LaneRow(1, "GRANTED", 0)), eligible=False)
    assert lane.observed == uncertain and lane.failed and not lane.finish_attempt(read)


def test_cancel_after_queue_commits_matching_terminal() -> None:
    lane = _lane()
    lane.allocate(110)
    _observe(lane, Operation.ACQUIRE, _LaneRow(1, "QUEUED", 110))
    lane.record_retirement(Proof.NOT_SUBMITTED)
    assert _observe(lane, Operation.CANCEL, _LaneRow(
        1, "CANCELLED", 110, "CLIENT_CANCELLED"
    ), eligible=False) == (Observation.TERMINAL_ACK, True)


def test_no_acquire_issued_cannot_authorize_grant() -> None:
    lane = _lane()
    lane.allocate(0)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, _LaneRow(1, "GRANTED", 0)), eligible=True)
    assert lane.failed and not lane.finish_attempt(read)


def test_client_settled_without_complete_attempt_retains_proof_and_claim() -> None:
    lane = _lane()
    lane.allocate(0)
    _observe(lane, Operation.ACQUIRE, _LaneRow(1, "GRANTED", 0))
    lane.record_retirement(Proof.RETIRED)
    read = lane.issue(Operation.READ)
    with pytest.raises(ProtocolError):
        lane.apply(read, _result(read, _LaneRow(1, "SETTLED", 0, "RETIRED", origin="CLIENT")),
                   eligible=False)
    assert lane.proof is Proof.RETIRED and lane.failed and not lane.finish_attempt(read)
