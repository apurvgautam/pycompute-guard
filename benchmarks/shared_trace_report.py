"""Offline C11 timing accounting, not a collector or a ledger.

Supply entire finalized owner epochs (all warmup, measurement and drain records).
Client attempt/RPC IDs are local to one epoch; join clients to coordinator
changes by slot/generation/lane/seq only. An ACQUIRE or COMPLETE may commit
a different lane's grant. READs and idempotent replies have no commit event.
No subtraction between owner clock domains is performed.
"""
from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from benchmarks.shared_weighted_report import summarize_weighted
from pycompute_guard._coordinator_protocol import ErrorCode, Operation
from pycompute_guard._coordinator_trace import LaneTraceState, TraceOutcome, TransactionTrace
from pycompute_guard._shared_trace import _SharedClientEvent

Identity = tuple[str, int, int, int]
LANE_OPS = ("ACQUIRE", "READ", "CANCEL", "COMPLETE")
STATES = {"INITIAL", "QUEUED", "GRANTED", "REJECTED", "CANCELLED", "EXPIRED", "SETTLED"}
TERMINAL = {"REJECTED", "CANCELLED", "EXPIRED", "SETTLED"}
MODES = {"ordinary", "explicit_nowait", "forced_nowait"}
EVENTS = {
    "state", "session_attached", "admission_stopped", "admission_reopened",
    "admit", "reject", "claim", "queue_removed", "grant_applied", "dispatch",
    "handoff", "dispatch_failed", "submit_ack", "backend_observed", "deliver",
    "abandon", "caller_resumed", "uncertain", "shutdown_proven", "shutdown_unproven",
    "local_proof", "terminal_ack", "claim_release",
    "rpc_issue", "rpc_http_send", "rpc_validated_receipt", "rpc_logical_emit",
    "rpc_apply", "rpc_deadline", "rpc_uncertainty", "rpc_join",
}
GENERATION_EVENTS = {"state", "session_attached", "admission_stopped", "admission_reopened",
                     "shutdown_proven", "shutdown_unproven"}
ATTEMPT_METRICS = (
    "ordinary_local_wait_ms", "ordinary_permit_wait_ms", "ordinary_total_admission_wait_ms",
    "ordinary_policy_queue_ms", "nowait_handshake_ms", "nowait_permit_wait_ms",
    "nowait_policy_queue_ms", "grant_receipt_to_application_ms",
    "admission_to_non_grant_decision_ms", "decision_to_reconciliation_ack_ms",
    "local_proof_to_terminal_ack_ms", "local_proof_to_claim_release_ms",
    "terminal_ack_to_claim_release_ms", "dispatch_to_lane_take_ms",
    "dispatch_to_submit_ack_ms", "lane_take_to_submit_observation_ms",
    "backend_observation_to_delivery_ms", "backend_observation_to_local_proof_ms",
)
SERVER_METRICS = ("framed_receipt_to_owner_ms", "owner_to_confirmed_commit_ms",
                  "framed_receipt_to_confirmed_commit_ms",
                  "acquire_receipt_to_grant_commit_ms")


@dataclass(frozen=True)
class ClientTraceBatch:
    events: Sequence[_SharedClientEvent]
    dropped: int
    finalized: bool
    written_events: int
    # Independently witnessed trace-request IDs, if available. Must include
    # only requests which actually called guard.run[_with], both phases.
    expected_request_ids: Sequence[int] | None = None


@dataclass(frozen=True)
class CoordinatorTraceBatch:
    events: Sequence[TransactionTrace]
    dropped: int
    finalized: bool
    written_events: int


def _int(x: Any, minimum: int = 0) -> bool:
    return type(x) is int and minimum <= x < 2**63


def _clock(x: Any) -> bool:
    return type(x) in (int, float) and -1e30 < x < 1e30


def _identity(e: _SharedClientEvent | TransactionTrace) -> Identity | None:
    if (isinstance(e.slot_id, str) and e.slot_id
            and _int(e.generation, 1) and _int(e.lane, 1) and _int(e.seq)):
        return e.slot_id, e.generation, e.lane, e.seq  # type: ignore[return-value]
    return None


def _distribution(values: list[float]) -> dict[str, Any]:
    values = sorted(values)
    return {"n": len(values), **{
        f"p{p}": values[math.ceil(len(values) * p / 100) - 1] if values else None
        for p in (50, 95, 99)
    }}


def _one(history: Sequence[_SharedClientEvent], kind: str, flag: Any) -> _SharedClientEvent | None:
    matches = [e for e in history if e.event == kind]
    if len(matches) > 1:
        flag("duplicate_" + kind)
        return None
    return matches[0] if matches else None


def _ordered(*events: _SharedClientEvent) -> bool:
    return all(a.sequence < b.sequence and a.time <= b.time
               for a, b in zip(events, events[1:]))


def _interval(start: float, end: float, flag: Any) -> float | None:
    if end < start:
        flag("negative_interval")
        return None
    return (end - start) * 1000


def _metadata(batch: ClientTraceBatch | CoordinatorTraceBatch, flag: Any) -> None:
    if batch.finalized is not True:
        flag("not_finalized")
    if not _int(batch.dropped) or batch.dropped != 0:
        flag("missing_or_dropped_trace")
    if not _int(batch.written_events) or batch.written_events != len(batch.events):
        flag("written_count_mismatch")
    if not batch.events:
        flag("empty_trace")


def _rpc_summary(history: list[_SharedClientEvent], flag: Any) -> dict[str, Any]:
    points = {kind: _one(history, kind, flag) for kind in (
        "rpc_issue", "rpc_http_send", "rpc_validated_receipt", "rpc_logical_emit",
        "rpc_apply", "rpc_join", "rpc_uncertainty",
    )}
    issue, send, receipt, emit, apply, joined, uncertain = points.values()
    first = history[0]
    result: dict[str, Any] = {
        "rpc_attempt": first.rpc_attempt, "attempt": first.attempt,
        "identity": _identity(first), "operation": first.operation,
        "outcome": "unknown", "receipt_category": receipt.reason if receipt else None,
        "owner_observation": apply.reason if apply else None,
        "owner_row_state": apply.row_state if apply else None,
        "validated_joined_result": False,
        "successful_send_to_receipt_ms": None, "receipt_to_owner_application_ms": None,
        "failure_issue_to_observation_ms": None, "failure_send_to_observation_ms": None,
        "issue_sequence": issue.sequence if issue else None,
        "send_sequence": send.sequence if send else None,
        "validated_receipt_sequence": receipt.sequence if receipt else None,
        "owner_application_sequence": apply.sequence if apply else None,
        "join_sequence": joined.sequence if joined else None,
    }
    # Terminal acknowledgement, authorization and release also carry the
    # RPC attempt ID; their order is checked in the claim replay below.
    if (first.operation not in LANE_OPS or _identity(first) is None
            or any((e.slot_id, e.generation, e.lane, e.seq, e.wait_ms, e.operation,
                    e.attempt, e.request_id) !=
                   (first.slot_id, first.generation, first.lane, first.seq, first.wait_ms,
                    first.operation, first.attempt, first.request_id) for e in history)):
        flag("rpc_identity_mismatch")
        return result
    if not issue or not apply or not joined:
        flag("incomplete_rpc")
        return result
    if (issue is not first or not _ordered(issue, apply) or not _ordered(issue, joined)
            or (send and not _ordered(issue, send))
            or (receipt and (not send or not _ordered(send, receipt)))
            or (emit and not _ordered(issue, emit))
            or (uncertain and not _ordered(apply, uncertain))):
        flag("rpc_event_order")
        return result

    deadlines = [e for e in history if e.event == "rpc_deadline"]
    if any(not _ordered(issue, e) or e.reason not in ("cleanup_overdue", "logical_expiry") for e in deadlines):
        flag("rpc_deadline_order")
        return result
    if joined.reason not in ("joined", "unconfirmed") or apply.reason not in (
        "DISCARDED", "OBSERVED", "AUTHORIZED", "TERMINAL_ACK", "RECONCILE",
        "UNAVAILABLE", "protocol_error",
    ):
        flag("unknown_rpc_outcome")
        return result
    if receipt and (not isinstance(receipt.reason, str) or receipt.reason not in
                    {*("result:" + state for state in STATES | {"UNSEEN_NEXT"}),
                     *("error:" + code.name for code in ErrorCode)}):
        flag("invalid_validated_receipt")
        return result
    if emit and emit.reason in ("fake_typed_result", "fake_typed_error"):
        # Fake emission is not transport evidence, even if the owner applied it.
        flag("fake_transport_evidence")
        return result
    if emit and emit.reason not in ("validated_reply", "uncertainty"):
        flag("unknown_rpc_emission")
        return result
    if emit and emit.reason == "validated_reply" and (
            not receipt or not _ordered(receipt, emit)):
        flag("validated_emission_without_receipt")
        return result
    if (receipt and emit and emit.reason == "validated_reply" and not uncertain
            and apply.reason not in ("UNAVAILABLE", "DISCARDED", "protocol_error")
            and not _ordered(emit, apply)):
        flag("rpc_apply_before_emission")
        return result
    if receipt and emit and emit.reason == "validated_reply" and not uncertain and (
            receipt.reason is not None and receipt.reason.startswith("result:")
            and apply.row_state != receipt.reason.removeprefix("result:")):
        flag("rpc_receipt_row_mismatch")
        return result

    # Positive physical join and a validated owner application establish
    # authoritative evidence even if cleanup exceeded the RPC time limit.
    # The timer and the join callback may both report cleanup_overdue, with
    # the latter report following rpc_join. Neither revokes an earlier owner
    # decision; logical expiry, however, cannot establish that decision.
    if any(e.reason == "cleanup_overdue" and not _ordered(apply, e) for e in deadlines):
        flag("cleanup_deadline_before_application")
        return result
    validated_joined_result = (
        receipt is not None and send is not None and emit is not None
        and receipt.reason is not None and receipt.reason.startswith("result:")
        and emit.reason == "validated_reply" and not uncertain
        and all(e.reason == "cleanup_overdue" for e in deadlines)
        and joined.reason == "joined"
        and apply.reason in ("OBSERVED", "AUTHORIZED", "TERMINAL_ACK", "RECONCILE")
        and _ordered(send, receipt, emit, apply, joined)
    )

    # These observations represent successful synchronous owner changes, not
    # merely receipt categories. Require their matching effect in the same
    # RPC history even when no downstream dispatch or success is observed.
    grant = _one(history, "grant_applied", flag)
    ack = _one(history, "terminal_ack", flag)
    release = _one(history, "claim_release", flag)
    if apply.reason == "AUTHORIZED":
        if (first.attempt is None or first.operation not in ("ACQUIRE", "READ")
                or not validated_joined_result or apply.row_state != "GRANTED"
                or not grant or grant.row_state != "GRANTED"
                or not _ordered(apply, grant, joined)
                or any(not _ordered(grant, e) for e in deadlines)):
            flag("authorization_without_matching_grant_application")
            return result
    elif grant:
        flag("grant_application_without_authorization")
        return result
    if apply.reason == "TERMINAL_ACK":
        if (first.attempt is None or not validated_joined_result
                or apply.row_state not in TERMINAL or not ack or not release
                or ack.row_state != apply.row_state
                or not _ordered(apply, ack, joined, release)
                or any(not _ordered(ack, e, release) for e in deadlines)):
            flag("terminal_application_without_matching_ack_and_release")
            return result
    elif ack or release:
        flag("ack_or_release_without_terminal_application")
        return result

    result["validated_joined_result"] = validated_joined_result
    # A completed validated error is a failed RPC; overdue cleanup is also
    # a failed RPC for latency accounting, even for an authoritative result.
    # A GRANTED receipt abandoned at the owner is separately accounted by
    # claim replay; a timely valid reconciliation RPC can itself succeed.
    if validated_joined_result and not deadlines:
        assert send is not None and receipt is not None
        result.update(
            outcome="success",
            successful_send_to_receipt_ms=_interval(send.time, receipt.time, flag),
            receipt_to_owner_application_ms=_interval(receipt.time, apply.time, flag),
        )
    else:
        failure: _SharedClientEvent | None
        if deadlines or (uncertain and uncertain.reason == "owner_deadline"):
            result["outcome"] = "deadline"
            failure = min([*deadlines, *([apply] if uncertain and uncertain.reason == "owner_deadline" else [])],
                          key=lambda e: e.sequence)
        elif receipt and receipt.reason and receipt.reason.startswith("error:") and emit and emit.reason == "validated_reply":
            result["outcome"], failure = receipt.reason, receipt
        elif emit and emit.reason == "uncertainty":
            result["outcome"], failure = "uncertainty", emit
        elif uncertain:
            result["outcome"], failure = "uncertainty:" + str(uncertain.reason), apply
        elif joined.reason == "unconfirmed":
            result["outcome"], failure = "cleanup_unconfirmed", joined
        elif apply.reason in ("DISCARDED", "UNAVAILABLE", "protocol_error"):
            result["outcome"], failure = "owner:" + str(apply.reason), apply
        else:
            flag("missing_rpc_transport_evidence")
            return result
        result["failure_issue_to_observation_ms"] = _interval(issue.time, failure.time, flag)
        if send and send.sequence < failure.sequence:
            result["failure_send_to_observation_ms"] = _interval(send.time, failure.time, flag)
    return result


def _lane_state_valid(state: LaneTraceState) -> bool:
    return (isinstance(state, LaneTraceState) and _int(state.generation) and _int(state.seq)
            and state.state in STATES and ((state.seq == 0) == (state.state == "INITIAL"))
            and (state.generation > 0 or state.state == "INITIAL")
            and type(state.uncertain) is bool and (not state.uncertain or state.state == "GRANTED")
            and ((_int(state.rank, 1)) if state.state == "QUEUED" else state.rank is None))


def _server(batch: CoordinatorTraceBatch, issues: list[str]) -> tuple[
        list[dict[str, Any]], dict[Identity, TransactionTrace],
        dict[Identity, TransactionTrace], dict[tuple[Identity, str], TransactionTrace]]:
    def flag(reason: str) -> None:
        issues.append("coordinator:" + reason)

    _metadata(batch, flag)
    records: list[dict[str, Any]] = []
    grants: dict[Identity, TransactionTrace] = {}
    acquires: dict[Identity, TransactionTrace] = {}
    terminal: dict[tuple[Identity, str], TransactionTrace] = {}
    history: dict[tuple[str, int], LaneTraceState] = {}
    last_confirmed: int | None = None
    for sequence, e in enumerate(batch.events, 1):
        def at(reason: str) -> None:
            flag(f"{sequence}:{reason}")

        if not isinstance(e, TransactionTrace):
            at("bad_event_type")
            continue
        if e.sequence != sequence or not _int(e.sequence, 1):
            at("sequence_gap_or_duplicate")
        op = next((op.name for op in Operation if op.value == e.operation), e.operation)
        if op not in ("STARTUP", "TICK", "SHUTDOWN", "REGISTER", "ACQUIRE", "CANCEL",
                      "COMPLETE", "CLOSE", "FENCE", "RECOVER"):
            at("unexpected_transaction_operation")
        identity = _identity(e)
        record = {
            "sequence": e.sequence, "identity": identity, "operation": op,
            "outcome": str(e.outcome), "framed_receipt_to_owner_ms": None,
            "owner_to_confirmed_commit_ms": None, "framed_receipt_to_confirmed_commit_ms": None,
        }
        records.append(record)
        clock = (e.framed_receipt_ns, e.owner_entry_ns, e.commit_confirmed_ns)
        if any(t is not None and not _int(t, -(2**63)) for t in clock):
            at("bad_clock")
            continue
        receipt, owner, commit = clock
        observed = [t for t in clock if t is not None]
        if observed != sorted(observed) or (
                commit is not None and last_confirmed is not None and commit < last_confirmed):
            at("clock_order")
            continue
        if owner is not None and last_confirmed is not None and owner < last_confirmed:
            at("owner_entry_before_previous_commit")
        if e.outcome not in tuple(TraceOutcome):
            at("unknown_transaction_outcome")
            continue
        if e.outcome != TraceOutcome.COMMITTED:
            if commit is not None or e.changes:
                at("failed_transaction_has_commit_evidence")
            if e.outcome in (TraceOutcome.COMMIT_UNCERTAIN, TraceOutcome.ROLLBACK_UNCERTAIN):
                at("unresolved_transaction_outcome")
            continue
        if commit is not None:
            last_confirmed = commit
        # Internal owner mutations have no framed request. Missing samples
        # stay null, even for a confirmed mutation.
        if e.slot_id is not None and receipt is None:
            at("missing_framed_receipt")
        if owner is None or commit is None:
            at("missing_commit_clock")
        if receipt is not None and owner is not None:
            record["framed_receipt_to_owner_ms"] = (owner - receipt) / 1e6
        if owner is not None and commit is not None:
            record["owner_to_confirmed_commit_ms"] = (commit - owner) / 1e6
        if receipt is not None and commit is not None:
            record["framed_receipt_to_confirmed_commit_ms"] = (commit - receipt) / 1e6
        if op in LANE_OPS and (identity is None or identity[-1] == 0):
            at("missing_transaction_identity")
        if op == "ACQUIRE" and identity is not None:
            if identity in acquires:
                at("ambiguous_acquire_commit")
            acquires[identity] = e

        seen: set[tuple[str, int]] = set()
        target_seen = False
        for change in e.changes:
            key = (change.slot_id, change.lane)
            if (not isinstance(change.slot_id, str) or not change.slot_id
                    or not isinstance(change.project_id, str) or not change.project_id
                    or not _int(change.lane, 1) or not _lane_state_valid(change.before)
                    or not _lane_state_valid(change.after) or key in seen):
                at("invalid_or_duplicate_lane_delta")
                continue
            seen.add(key)
            if key in history and change.before != history[key]:
                at("lane_delta_discontinuity")
            history[key] = change.after
            before, after = change.before, change.after
            cid = (change.slot_id, after.generation, change.lane, after.seq)
            new_identity = (before.generation, before.seq) != (after.generation, after.seq)
            if after.generation < before.generation or (
                    after.generation == before.generation and after.seq not in (before.seq, before.seq + 1)):
                at("lane_delta_identity_regression_or_gap")
            if after.generation > before.generation and (op != "REGISTER" or after.seq != 0):
                at("unexpected_lane_generation_change")
            if cid == identity:
                target_seen = True
                if op == "ACQUIRE" and (not new_identity or after.state not in
                                         ("QUEUED", "GRANTED", "REJECTED", "EXPIRED")):
                    at("invalid_acquire_target_delta")
                if op == "CANCEL" and after.state != "CANCELLED":
                    at("invalid_cancel_target_delta")
                if op == "COMPLETE" and after.state != "SETTLED":
                    at("invalid_complete_target_delta")
            if after.state == "GRANTED" and (new_identity or before.state != "GRANTED"):
                if cid in grants or after.uncertain:
                    at("ambiguous_or_uncertain_grant_transition")
                else:
                    grants[cid] = e
            if after.state in TERMINAL and (new_identity or before.state != after.state):
                if (cid, after.state) in terminal:
                    at("ambiguous_terminal_transition")
                terminal[cid, after.state] = e
        if op in LANE_OPS and not target_seen:
            at("missing_command_target_delta")
    return records, grants, acquires, terminal


def _client(batch: ClientTraceBatch, index: int, issues: list[str],
            grants: dict[Identity, TransactionTrace], acquires: dict[Identity, TransactionTrace],
            terminal: dict[tuple[Identity, str], TransactionTrace],
            seen_claims: set[Identity]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    def flag(reason: str) -> None:
        issues.append(f"client[{index}]:" + reason)

    _metadata(batch, flag)
    histories: dict[int, list[_SharedClientEvent]] = defaultdict(list)
    rpc_histories: dict[int, list[_SharedClientEvent]] = defaultdict(list)
    last_time: float | None = None
    last: _SharedClientEvent | None = None
    slots: set[str] = set()
    for sequence, e in enumerate(batch.events, 1):
        def at(reason: str) -> None:
            flag(f"{sequence}:{reason}")
        if not isinstance(e, _SharedClientEvent):
            at("bad_event_type")
            continue
        if e.sequence != sequence or not _int(e.sequence, 1):
            at("sequence_gap_or_duplicate")
        if (not _clock(e.time) or any(not _clock(t) for t in (
                e.observed_at, e.lane_taken_at, e.backend_at,
                e.queue_deadline, e.response_deadline) if t is not None)):
            at("bad_clock")
            continue
        if last_time is not None and e.time < last_time:
            at("clock_order")
        if e.observed_at is not None and e.observed_at > e.time:
            at("future_observation")
        last_time = e.time
        last = e
        if e.event not in EVENTS or e.state not in ("new", "starting", "ready", "closing", "failed", "closed"):
            at("unknown_event_or_state")
            continue
        if not all(_int(n) for n in (e.waiting, e.active, e.pending)) or e.pending > e.active:
            at("invalid_occupancy")
        if not isinstance(e.slot_id, str) or not e.slot_id:
            at("missing_slot_identity")
        else:
            slots.add(e.slot_id)
        if e.attempt is not None:
            if not _int(e.attempt, 1) or (e.request_id is not None and not _int(e.request_id)):
                at("bad_attempt_identity")
                continue
            histories[e.attempt].append(e)
        elif e.request_id is not None or (e.event not in GENERATION_EVENTS and not e.event.startswith("rpc_")):
            at("missing_attempt_identity")
        if e.rpc_attempt is not None:
            if not _int(e.rpc_attempt, 1):
                at("bad_rpc_identity")
                continue
            rpc_histories[e.rpc_attempt].append(e)
        elif e.event.startswith("rpc_") or e.event in ("grant_applied", "terminal_ack", "claim_release"):
            at("missing_rpc_identity")

    if len(slots) != 1:
        flag("mixed_or_missing_client_slot")
    if last is None or last.state != "closed" or any((last.waiting, last.active, last.pending)):
        flag("unconfirmed_or_unreconciled_close")
    if not any(e.event == "shutdown_proven" for e in batch.events if isinstance(e, _SharedClientEvent)):
        flag("missing_shutdown_proof")
    if sorted(histories) != list(range(1, len(histories) + 1)):
        flag("missing_attempt_ids")
    if sorted(rpc_histories) != list(range(1, len(rpc_histories) + 1)):
        flag("missing_rpc_attempt_ids")

    rpc_records: dict[int, dict[str, Any]] = {}
    for rid, events in sorted(rpc_histories.items()):
        def rpc_flag(reason: str) -> None:
            flag(f"rpc[{rid}]:{reason}")
        rpc_records[rid] = {"client": index, **_rpc_summary(events, rpc_flag)}

    rpcs_by_attempt: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for record in rpc_records.values():
        if record["attempt"] is not None:
            rpcs_by_attempt[record["attempt"]].append(record)

    attempt_records = []
    request_ids = []
    for aid, events in sorted(histories.items()):
        def at(reason: str) -> None:
            flag(f"attempt[{aid}]:{reason}")
        first = events[0]
        keys = ("admit", "reject", "claim", "grant_applied", "local_proof", "terminal_ack",
                "claim_release", "deliver", "caller_resumed", "abandon", "dispatch", "queue_removed")
        h = {k: _one(events, k, at) for k in keys}
        admit, reject, claim, grant, proof, ack, release, deliver, resumed, abandon, dispatch, removed = h.values()
        if first.request_id is not None:
            request_ids.append(first.request_id)
        if any(e.request_id != first.request_id for e in events):
            at("request_identity_changed")
        if (admit or reject) is not first or bool(admit) == bool(reject):
            at("missing_or_conflicting_admission")
        identity = _identity(claim) if claim else None
        if claim and (identity is None or identity[-1] == 0 or not _int(claim.wait_ms) or claim.wait_ms > 30000):
            at("invalid_claim_identity")
        if identity is not None:
            if identity in seen_claims:
                at("duplicate_claim_identity")
            seen_claims.add(identity)
        if any(e.lane is not None and (_identity(e) != identity or not claim
                                       or e.wait_ms != claim.wait_ms) for e in events):
            at("claim_identity_changed")
        if any((e.queue_deadline, e.response_deadline) !=
               (first.queue_deadline, first.response_deadline)
               for e in events if e.event != "handoff"):
            at("deadline_changed")
        metrics: dict[str, float | None] = dict.fromkeys((*ATTEMPT_METRICS, "acquire_receipt_to_grant_commit_ms"))
        grant_commit = grants.get(identity) if identity else None
        acquire_commit = acquires.get(identity) if identity else None
        terminal_commit: TransactionTrace | None = None
        mode = admit.reason if admit else None
        outcome = "rejected:" + str(reject.reason) if reject else "unknown"
        handoff, submit, backend = (_one(events, kind, at) for kind in
                                    ("handoff", "submit_ack", "backend_observed"))
        if handoff:
            if (not dispatch or not _ordered(dispatch, handoff) or handoff.lane_taken_at is None
                    or not dispatch.time <= handoff.lane_taken_at <= handoff.time):
                at("invalid_handoff")
            else:
                metrics["dispatch_to_lane_take_ms"] = _interval(dispatch.time, handoff.lane_taken_at, at)
        if submit:
            if not dispatch or not _ordered(dispatch, submit):
                at("ack_without_dispatch")
            else:
                metrics["dispatch_to_submit_ack_ms"] = _interval(dispatch.time, submit.time, at)
            if submit.reason != "withdrawn":
                if (not handoff or submit.lane_taken_at is None or submit.backend_at is None
                        or submit.lane_taken_at != handoff.lane_taken_at
                        or not submit.lane_taken_at <= submit.backend_at <= submit.time):
                    at("invalid_submit_observation")
                else:
                    metrics["lane_take_to_submit_observation_ms"] = _interval(
                        submit.lane_taken_at, submit.backend_at, at)
        if backend:
            if (not submit or submit.reason != "accepted" or submit.backend_at is None
                    or backend.backend_at is None or not _ordered(submit, backend)
                    or not submit.backend_at <= backend.backend_at <= backend.time):
                at("invalid_backend_observation")
            else:
                if deliver and _ordered(backend, deliver):
                    metrics["backend_observation_to_delivery_ms"] = _interval(
                        backend.backend_at, deliver.time, at)
                if proof and _ordered(backend, proof):
                    metrics["backend_observation_to_local_proof_ms"] = _interval(
                        backend.backend_at, proof.time, at)
        if proof and proof.reason == "RETIRED" and (not backend or not _ordered(backend, proof)):
            at("retirement_without_backend_observation")
        if deliver and deliver.reason == "success" and (
                not backend or backend.reason != "success" or not proof
                or proof.reason != "RETIRED" or not _ordered(backend, proof, deliver)):
            at("success_without_local_retirement_evidence")
        if reject and len(events) != 1:
            at("rejected_attempt_has_other_events")
        if admit:
            if mode not in MODES or not deliver or not resumed or not _ordered(admit, deliver, resumed):
                at("incomplete_admitted_attempt")
            else:
                outcome = str(deliver.reason)
                if resumed.reason != deliver.reason and not (resumed.reason == "cancelled" and abandon):
                    at("caller_outcome_mismatch")
            if claim:
                if mode != claim.reason or not _ordered(admit, claim):
                    at("claim_admission_mismatch")
                if mode == "ordinary":
                    if not _int(claim.wait_ms, 1):
                        at("ordinary_claim_not_waiting")
                else:
                    if claim.wait_ms != 0 or claim.time != admit.time or claim.waiting != admit.waiting:
                        at("nowait_claim_not_immediate")
                    # Policy definition, not a missing elapsed measurement.
                    metrics["nowait_policy_queue_ms"] = 0.0
                if acquire_commit and not any(
                        e.event == "rpc_issue" and e.operation == "ACQUIRE"
                        and _identity(e) == identity and _ordered(claim, e) for e in events):
                    at("committed_acquire_without_matching_client_issue")
                if grant_commit and (not acquire_commit or grant_commit.sequence < acquire_commit.sequence):
                    at("committed_grant_without_prior_acquire")
                if mode != "ordinary" and (any(e.row_state == "QUEUED" for e in events)
                        or (acquire_commit and any(c.after.state == "QUEUED" and
                            (c.slot_id, c.after.generation, c.lane, c.after.seq) == identity
                            for c in acquire_commit.changes))):
                    at("nowait_remote_queue_fallback")
                if not (proof and ack and release and _ordered(claim, proof, release)
                        and _ordered(claim, ack, release)):
                    at("incomplete_claim_retirement")
                else:
                    rpc = rpc_records.get(ack.rpc_attempt) if ack.rpc_attempt else None
                    rpc_events = rpc_histories.get(ack.rpc_attempt, []) if ack.rpc_attempt else []
                    applied = _one(rpc_events, "rpc_apply", at)
                    joined = _one(rpc_events, "rpc_join", at)
                    if (proof.reason not in ("NOT_SUBMITTED", "RETIRED", "GENERATION_TERMINATED")
                            or release.reason != "ledger_ack" or ack.row_state not in TERMINAL
                            or (ack.row_state == "SETTLED" and (ack.reason != proof.reason or
                                                               not _ordered(proof, ack)))
                            or (ack.row_state != "SETTLED" and proof.reason != "NOT_SUBMITTED")
                            or not rpc or not rpc["validated_joined_result"] or not applied or not joined
                            or applied.reason != "TERMINAL_ACK" or applied.row_state != ack.row_state
                            or ack.rpc_attempt != release.rpc_attempt
                            or not _ordered(applied, ack, joined, release)):
                        at("invalid_terminal_ack_or_release")
                    terminal_commit = terminal.get((identity, str(ack.row_state))) if identity else None
                    if terminal_commit is None:
                        at("missing_matching_terminal_commit")
                    if grant_commit and terminal_commit and terminal_commit.sequence <= grant_commit.sequence:
                        at("terminal_commit_before_grant")
                    if proof.sequence < ack.sequence:
                        metrics["local_proof_to_terminal_ack_ms"] = _interval(proof.time, ack.time, at)
                    metrics["local_proof_to_claim_release_ms"] = _interval(proof.time, release.time, at)
                    metrics["terminal_ack_to_claim_release_ms"] = _interval(ack.time, release.time, at)
            elif (mode != "ordinary" or not removed or not deliver
                    or any(e.rpc_attempt is not None for e in events)):
                at("incomplete_unclaimed_admission")
            if grant:
                rpc = rpc_records.get(grant.rpc_attempt) if grant.rpc_attempt else None
                rpc_events = rpc_histories.get(grant.rpc_attempt, []) if grant.rpc_attempt else []
                apply = _one(rpc_events, "rpc_apply", at)
                receipt = _one(rpc_events, "rpc_validated_receipt", at)
                # observed_at is the exact owner decision's deadline sample;
                # use actual owner append time for measured endpoints.
                decision_at = grant.observed_at
                authorized = (claim and rpc and rpc["validated_joined_result"]
                              and rpc["operation"] in ("ACQUIRE", "READ")
                              and apply and apply.reason == "AUTHORIZED" and receipt
                              and receipt.reason == "result:GRANTED" and grant.row_state == "GRANTED"
                              and _ordered(claim, receipt, apply, grant)
                              and decision_at is not None and receipt.time <= decision_at <= grant.time
                              and apply.observed_at == decision_at
                              and (deliver is None or grant.sequence < deliver.sequence)
                              and (abandon is None or grant.sequence < abandon.sequence)
                              and all(deadline is None or decision_at < deadline for deadline in (
                                  None if mode == "explicit_nowait" else admit.queue_deadline,
                                  admit.response_deadline)))
                if mode == "ordinary" and (not claim or not removed or removed.reason != "grant_applied"
                                             or not _ordered(claim, removed, grant)):
                    at("ordinary_grant_without_queue_removal")
                if not authorized:
                    at("ineligible_or_unvalidated_applied_grant")
                if not grant_commit or not acquire_commit:
                    at("missing_matching_acquire_or_grant_commit")
                elif acquire_commit.sequence > grant_commit.sequence:
                    at("grant_commit_before_acquire")
                elif mode != "ordinary" and grant_commit is not acquire_commit:
                    at("nowait_grant_not_committed_by_acquire")
                if authorized and claim and receipt:
                    local = _interval(admit.time, claim.time, at)
                    permit = _interval(claim.time, grant.time, at)
                    total = _interval(admit.time, grant.time, at)
                    if mode == "ordinary":
                        metrics.update(ordinary_local_wait_ms=local, ordinary_permit_wait_ms=permit,
                                       ordinary_total_admission_wait_ms=total, ordinary_policy_queue_ms=total)
                    else:
                        metrics.update(nowait_handshake_ms=total, nowait_permit_wait_ms=permit)
                    metrics["grant_receipt_to_application_ms"] = _interval(receipt.time, grant.time, at)
                    if acquire_commit and grant_commit and (
                            acquire_commit.framed_receipt_ns is not None
                            and grant_commit.commit_confirmed_ns is not None):
                        # May include service-side queue time through promotion
                        # in an unrelated command; same coordinator clock only.
                        delta = grant_commit.commit_confirmed_ns - acquire_commit.framed_receipt_ns
                        if delta < 0:
                            at("negative_server_acquire_to_grant_interval")
                        else:
                            metrics["acquire_receipt_to_grant_commit_ms"] = delta / 1e6
            elif deliver:
                decision = min([deliver, *([abandon] if abandon and abandon.reason == "cancelled" else [])],
                               key=lambda e: e.sequence)
                metrics["admission_to_non_grant_decision_ms"] = _interval(admit.time, decision.time, at)
                if ack and decision.sequence < ack.sequence:
                    metrics["decision_to_reconciliation_ack_ms"] = _interval(decision.time, ack.time, at)
                if dispatch or deliver.reason == "success":
                    at("dispatch_or_success_without_grant")
            if dispatch and (not grant or not _ordered(grant, dispatch)):
                at("dispatch_without_prior_grant")
        # Retries are repeat attempts on immutable operation/claim identity;
        # READ polls aren't inferred to be retries of a failed ACQUIRE.
        rpcs = rpcs_by_attempt[aid]
        occurrences = Counter(r["operation"] for r in rpcs)
        repeats_after_failure: Counter[str] = Counter()
        previous_by_op = {}
        for rpc in rpcs:
            op = rpc["operation"]
            if op in previous_by_op and previous_by_op[op] != "success":
                repeats_after_failure[op] += 1
            previous_by_op[op] = rpc["outcome"]
        attempt_records.append({
            "client": index, "attempt": aid, "request_id": first.request_id,
            "identity": identity, "admission_mode": mode, "caller_outcome": outcome,
            "grant_application_observed": grant is not None,
            "confirmed_grant_application": None,
            "grant_commit_observed": grant_commit is not None,
            "reconciliation_only_grant_commit": grant is None and grant_commit is not None,
            "grant_commit_sequence": grant_commit.sequence if grant_commit else None,
            "grant_commit_operation": grant_commit.operation if grant_commit else None,
            "acquire_commit_sequence": acquire_commit.sequence if acquire_commit else None,
            "terminal_commit_sequence": terminal_commit.sequence if terminal_commit else None,
            "local_proof": proof.reason if proof else None, "terminal_ack": ack.row_state if ack else None,
            "release_observed": release is not None,
            "rpc_attempt_counts": dict(occurrences),
            "repeated_operation_attempt_counts": {op: n - 1 for op, n in occurrences.items()},
            "repeated_operation_after_failure_counts": dict(repeats_after_failure),
            "intervals_ms": metrics,
        })
    if len(set(request_ids)) != len(request_ids):
        flag("duplicate_synthetic_request_id")
    if batch.expected_request_ids is not None:
        if (any(not _int(i) for i in batch.expected_request_ids)
                or Counter(request_ids) != Counter(batch.expected_request_ids)):
            flag("missing_or_extra_expected_request")
    return attempt_records, list(rpc_records.values())


def summarize_shared_traces(clients: Sequence[ClientTraceBatch],
                            coordinator: CoordinatorTraceBatch, *,
                            weights: Mapping[str, int] | None = None) -> dict[str, Any]:
    """Return JSON-compatible accounting and nearest-rank p50/p95/p99 in ms.

    This validates bounded trace evidence, not full C11 acceptance or runtime
    safety. All distributions are for supplied complete epochs (not a
    measurement-phase filter). Use independent request/phase/worker witnesses
    in the runner. Invalid evidence suppresses every numerical distribution
    and per-record interval; raw observations don't establish proven grants.
    No trace tap exists for registration/diagnostic lifecycle RPCs yet.
    """
    issues: list[str] = []
    transaction_records, grants, acquires, terminal = _server(coordinator, issues)
    attempts: list[dict[str, Any]] = []
    rpcs: list[dict[str, Any]] = []
    identities: set[Identity] = set()
    if not clients:
        issues.append("missing_client_trace")
    for index, batch in enumerate(clients):
        a, r = _client(batch, index, issues, grants, acquires, terminal, identities)
        attempts.extend(a)
        rpcs.extend(r)
    if grants.keys() - identities:
        issues.append("coordinator:unmatched_committed_grant")
    if acquires.keys() - identities:
        issues.append("coordinator:unmatched_committed_acquire")
    if {identity for identity, _ in terminal} - identities:
        issues.append("coordinator:unmatched_committed_terminal")
    weighted: dict[str, Any] | None = None
    if not issues and weights is not None:
        try:
            weighted = summarize_weighted(coordinator.events, weights)
        except ValueError:
            issues.append("coordinator:invalid_weighted_grant_order")
    if issues:
        for record in attempts:
            record["intervals_ms"] = dict.fromkeys(record["intervals_ms"])
        for record in rpcs:
            record["validated_joined_result"] = None
        for record in (*rpcs, *transaction_records):
            for key in record:
                if key.endswith("_ms"):
                    record[key] = None
    valid = not issues
    if valid:
        for record in attempts:
            record["confirmed_grant_application"] = record["grant_application_observed"]
    return {
        "valid": valid, "invalid_reasons": issues,
        **({"weighted_fairness": weighted} if weights is not None else {}),
        "window": "entire finalized supplied epochs; no measurement-phase filtering",
        "expected_request_correlation_complete": valid and bool(clients) and all(
            b.expected_request_ids is not None for b in clients),
        "attempts": attempts, "rpc_attempts": rpcs, "coordinator_transactions": transaction_records,
        "grant_accounting": {
            "confirmed_owner_grants": sum(a["confirmed_grant_application"] for a in attempts),
            "committed_grants_without_owner_application": sum(a["reconciliation_only_grant_commit"] for a in attempts),
            "attempts_without_committed_grant": sum(not a["grant_commit_observed"] for a in attempts),
        } if valid else None,
        "attempt_outcome_counts": dict(Counter(a["caller_outcome"] for a in attempts)) if valid else None,
        "attempt_distributions_ms": {
            metric: _distribution([a["intervals_ms"][metric] for a in attempts
                                   if a["intervals_ms"][metric] is not None])
            for metric in (*ATTEMPT_METRICS, "acquire_receipt_to_grant_commit_ms")
        } if valid else None,
        "rpc_distributions_by_operation": {
            op: {
                "outcomes": dict(Counter(r["outcome"] for r in rpcs if r["operation"] == op)),
                "successful_send_to_receipt_ms": _distribution([
                    r["successful_send_to_receipt_ms"] for r in rpcs
                    if r["operation"] == op and r["successful_send_to_receipt_ms"] is not None]),
                "receipt_to_owner_application_ms": _distribution([
                    r["receipt_to_owner_application_ms"] for r in rpcs
                    if r["operation"] == op and r["receipt_to_owner_application_ms"] is not None]),
                "failure_elapsed_by_outcome": {
                    reason: {metric: _distribution([r[metric] for r in rpcs
                                if r["operation"] == op and r["outcome"] == reason and r[metric] is not None])
                             for metric in ("failure_issue_to_observation_ms", "failure_send_to_observation_ms")}
                    for reason in sorted({r["outcome"] for r in rpcs if r["operation"] == op and r["outcome"] != "success"})
                },
            } for op in LANE_OPS
        } if valid else None,
        "coordinator_distributions_by_operation": {
            op: {metric: _distribution([t[metric] for t in transaction_records
                        if t["operation"] == op and t[metric] is not None])
                 for metric in SERVER_METRICS[:-1]}
            for op in sorted({t["operation"] for t in transaction_records})
        } if valid else None,
        "coordinator_outcomes": dict(Counter(t["outcome"] for t in transaction_records)) if valid else None,
        "commit_to_client_receipt_one_way_ms": None,
        "unavailable": {
            "commit_to_client_receipt_one_way_ms": "independent clock correspondence not measured",
            "registration_and_diagnostic_client_rpc_ms": "lane-only client RPC trace",
            "coordinator_read_and_idempotent_replay_service_ms": "write transaction trace only",
            "physical_worker_retirement_ms": "requires independent worker/process witnesses",
        },
    }
