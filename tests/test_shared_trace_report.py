"""Synthetic offline accounting only: no server, workload or measured claim."""
from dataclasses import replace

import pytest

from benchmarks.shared_trace_report import (
    ClientTraceBatch, CoordinatorTraceBatch, summarize_shared_traces,
)
from pycompute_guard._coordinator_protocol import Operation
from pycompute_guard._coordinator_trace import LaneTraceChange, LaneTraceState, TraceOutcome, TransactionTrace
from pycompute_guard._shared_trace import _SharedClientEvent


class Client:
    def __init__(self, slot, offset, mode, *, deadline=10):
        self.slot, self.offset, self.mode, self.deadline = slot, offset, mode, deadline
        self.events = []
        self.wait_ms = 0 if mode != "ordinary" else 1000
        self.waiting = int(mode == "ordinary")

    def event(self, name, t, reason=None, *, lane=True, rpc=None, op=None, row=None,
              observed=None, active=1, waiting=None, attempt=1, state="ready",
              taken=None, backend=None):
        self.events.append(_SharedClientEvent(
            len(self.events) + 1, self.offset + t, attempt, 101 if attempt else None,
            name, reason, state, self.waiting if waiting is None else waiting, active, 0,
            self.slot, 1, 1 if lane else None, 1 if lane else None, self.wait_ms if lane else None,
            rpc, op, self.offset + self.deadline if attempt else None,
            self.offset + 20 if attempt else None,
            self.offset + observed if observed is not None else None,
            self.offset + taken if taken is not None else None,
            self.offset + backend if backend is not None else None, row,
        ))

    def start(self):
        self.event("admit", 0, self.mode, lane=False, active=0)
        self.event("claim", 0.125 if self.mode == "ordinary" else 0, self.mode)

    def rpc(self, rid, op, t, row, observation, *, grant=False, ack=None,
            release=False, deadline=False, duplicate_deadline=False):
        self.event("rpc_issue", t, rpc=rid, op=op)
        self.event("rpc_http_send", t + .125, rpc=rid, op=op)
        self.event("rpc_validated_receipt", t + .25, "result:" + row, rpc=rid, op=op)
        self.event("rpc_logical_emit", t + .375, "validated_reply", rpc=rid, op=op)
        self.event("rpc_apply", t + .5, observation, rpc=rid, op=op, row=row, observed=t + .5)
        if grant:
            if self.waiting:
                self.waiting = 0
                self.event("queue_removed", t + .5, "grant_applied")
            self.event("grant_applied", t + .625, rpc=rid, op=op, row="GRANTED", observed=t + .5)
        if ack:
            self.event("terminal_ack", t + .625, ack, rpc=rid, op=op, row=row)
        if deadline:
            self.event("rpc_deadline", t + .75, "cleanup_overdue", rpc=rid, op=op)
        self.event("rpc_join", t + .875, "joined", rpc=rid, op=op)
        if duplicate_deadline:
            self.event("rpc_deadline", t + .9375, "cleanup_overdue", rpc=rid, op=op)
        if release:
            self.event("claim_release", t + 1, "ledger_ack", rpc=rid, op=op, active=0)

    def retire_success(self, t, rid, *, deadline=False, duplicate_deadline=False):
        self.event("dispatch", t)
        self.event("handoff", t + .25, lane=False, taken=t + .125)
        self.event("submit_ack", t + .375, "accepted", taken=t + .125, backend=t + .25)
        self.event("backend_observed", t + .5, "success", backend=t + .5)
        self.event("local_proof", t + .625, "RETIRED")
        self.event("deliver", t + .75, "success")
        self.event("caller_resumed", t + .875, "success")
        self.rpc(rid, "COMPLETE", t + 1, "SETTLED", "TERMINAL_ACK", ack="RETIRED", release=True,
                 deadline=deadline, duplicate_deadline=duplicate_deadline)

    def finish(self, t):
        self.event("shutdown_proven", t, lane=False, attempt=None, active=0, state="closing")
        self.event("state", t + 1, lane=False, attempt=None, active=0, state="closed")
        return ClientTraceBatch(tuple(self.events), 0, True, len(self.events), (101,))


def state(kind, seq=1, uncertain=False):
    return LaneTraceState(1, seq, kind, uncertain, 1 if kind == "QUEUED" else None)


def delta(slot, before, after):
    return LaneTraceChange(slot, slot, 1, before, after)


def txn(n, op, slot, *changes, outcome=TraceOutcome.COMMITTED):
    # Intentionally unrelated coordinator clock and timescales.
    base = 900_000_000_000 + n * 50_000_000
    return TransactionTrace(n, str(op), slot, 1, None, 1, 1, base, base + 1_000_000,
                            base + 4_000_000 if outcome == TraceOutcome.COMMITTED else None,
                            outcome, changes)


def batch(*events):
    return CoordinatorTraceBatch(events, 0, True, len(events))


def ordinary():
    c = Client("b", 1_000_000, "ordinary")
    c.start()
    c.rpc(1, "ACQUIRE", .25, "QUEUED", "OBSERVED")
    c.rpc(2, "READ", 1.5, "GRANTED", "AUTHORIZED", grant=True)
    c.retire_success(3, 3)
    return c.finish(6)


def nowait(mode="explicit_nowait"):
    c = Client("a", 100, mode, deadline=0 if mode == "explicit_nowait" else 10)
    c.start()
    c.rpc(1, "ACQUIRE", .25, "GRANTED", "AUTHORIZED", grant=True)
    c.retire_success(2, 2)
    return c.finish(5)


def coordinator():
    initial, queued, granted, settled = state("INITIAL", 0), state("QUEUED"), state("GRANTED"), state("SETTLED")
    return batch(
        txn(1, Operation.ACQUIRE, "a", delta("a", initial, granted)),
        txn(2, Operation.ACQUIRE, "b", delta("b", initial, queued)),
        # COMPLETE a promotes b. READ b doesn't create a transaction.
        txn(3, Operation.COMPLETE, "a", delta("a", granted, settled), delta("b", queued, granted)),
        txn(4, Operation.COMPLETE, "b", delta("b", granted, settled)),
    )


def test_distinct_same_clock_boundaries_and_cross_lane_commit():
    result = summarize_shared_traces([nowait(), ordinary()], coordinator())
    assert result["valid"], result["invalid_reasons"]
    a, b = result["attempts"]
    assert a["intervals_ms"]["nowait_policy_queue_ms"] == 0
    assert a["intervals_ms"]["nowait_handshake_ms"] == 875
    assert a["intervals_ms"]["nowait_permit_wait_ms"] == 875
    assert a["intervals_ms"]["ordinary_policy_queue_ms"] is None
    bm = b["intervals_ms"]
    assert bm["ordinary_local_wait_ms"] == 125
    assert bm["ordinary_permit_wait_ms"] == 2000
    assert bm["ordinary_total_admission_wait_ms"] == bm["ordinary_policy_queue_ms"] == 2125
    assert bm["grant_receipt_to_application_ms"] == 375
    assert bm["local_proof_to_terminal_ack_ms"] == 1000
    assert bm["local_proof_to_claim_release_ms"] == 1375
    assert bm["acquire_receipt_to_grant_commit_ms"] == 54
    assert b["grant_commit_sequence"] == 3
    assert b["grant_commit_operation"] == Operation.COMPLETE
    assert b["acquire_commit_sequence"] == 2
    assert b["terminal_commit_sequence"] == 4
    assert result["commit_to_client_receipt_one_way_ms"] is None
    assert result["rpc_distributions_by_operation"]["ACQUIRE"]["successful_send_to_receipt_ms"] == {
        "n": 2, "p50": 125, "p95": 125, "p99": 125}
    assert result["rpc_distributions_by_operation"]["READ"]["successful_send_to_receipt_ms"]["n"] == 1
    assert result["coordinator_distributions_by_operation"]["ACQUIRE"]["framed_receipt_to_owner_ms"]["p95"] == 1
    assert result["coordinator_distributions_by_operation"]["ACQUIRE"]["owner_to_confirmed_commit_ms"]["p95"] == 3


def test_late_grant_reconciliation_is_not_admission_and_failed_rpc_not_success():
    c = Client("a", 1000, "forced_nowait", deadline=.375)
    c.start()
    c.event("rpc_issue", .125, rpc=1, op="ACQUIRE")
    c.event("rpc_http_send", .25, rpc=1, op="ACQUIRE")
    c.event("deliver", .375, "queue_timeout")
    c.event("local_proof", .375, "NOT_SUBMITTED")
    c.event("caller_resumed", .375, "queue_timeout")
    c.event("rpc_deadline", .5, "logical_expiry", rpc=1, op="ACQUIRE")
    c.event("rpc_apply", .5, "UNAVAILABLE", rpc=1, op="ACQUIRE")
    c.event("rpc_uncertainty", .5, "owner_deadline", rpc=1, op="ACQUIRE")
    c.event("rpc_validated_receipt", .625, "result:GRANTED", rpc=1, op="ACQUIRE")
    c.event("rpc_logical_emit", .75, "uncertainty", rpc=1, op="ACQUIRE")
    c.event("rpc_join", .875, "joined", rpc=1, op="ACQUIRE")
    c.rpc(2, "CANCEL", 1, "GRANTED", "RECONCILE")
    c.rpc(3, "COMPLETE", 2, "SETTLED", "TERMINAL_ACK", ack="NOT_SUBMITTED", release=True)
    result = summarize_shared_traces([c.finish(4)], batch(
        txn(1, Operation.ACQUIRE, "a", delta("a", state("INITIAL", 0), state("GRANTED"))),
        txn(2, Operation.COMPLETE, "a", delta("a", state("GRANTED"), state("SETTLED"))),
    ))
    assert result["valid"], result["invalid_reasons"]
    a, = result["attempts"]
    assert a["reconciliation_only_grant_commit"]
    assert a["intervals_ms"]["nowait_policy_queue_ms"] == 0
    assert a["intervals_ms"]["nowait_handshake_ms"] is None
    assert a["intervals_ms"]["admission_to_non_grant_decision_ms"] == 375
    assert a["intervals_ms"]["decision_to_reconciliation_ack_ms"] == 2250
    rpc = result["rpc_distributions_by_operation"]["ACQUIRE"]
    assert rpc["successful_send_to_receipt_ms"]["n"] == 0
    assert rpc["successful_send_to_receipt_ms"]["p95"] is None
    assert rpc["failure_elapsed_by_outcome"]["deadline"]["failure_send_to_observation_ms"]["p95"] == 250
    assert result["rpc_distributions_by_operation"]["CANCEL"]["successful_send_to_receipt_ms"]["n"] == 1


def test_server_denial_no_fabricated_grant():
    c = Client("a", 1000, "forced_nowait")
    c.start()
    c.event("rpc_issue", .125, rpc=1, op="ACQUIRE")
    c.event("rpc_http_send", .25, rpc=1, op="ACQUIRE")
    c.event("rpc_validated_receipt", .375, "result:REJECTED", rpc=1, op="ACQUIRE")
    c.event("rpc_logical_emit", .5, "validated_reply", rpc=1, op="ACQUIRE")
    c.event("rpc_apply", .625, "TERMINAL_ACK", rpc=1, op="ACQUIRE", row="REJECTED")
    c.event("terminal_ack", .75, "CAPACITY", rpc=1, op="ACQUIRE", row="REJECTED")
    c.event("deliver", .875, "overloaded")
    c.event("local_proof", 1, "NOT_SUBMITTED")
    c.event("rpc_join", 1.125, "joined", rpc=1, op="ACQUIRE")
    c.event("claim_release", 1.25, "ledger_ack", rpc=1, op="ACQUIRE", active=0)
    c.event("caller_resumed", 1.375, "overloaded", active=0)
    result = summarize_shared_traces([c.finish(2)], batch(
        txn(1, Operation.ACQUIRE, "a", delta("a", state("INITIAL", 0), state("REJECTED"))),
    ))
    assert result["valid"], result["invalid_reasons"]
    a, = result["attempts"]
    assert not a["grant_commit_observed"]
    assert a["intervals_ms"]["local_proof_to_terminal_ack_ms"] is None
    assert a["intervals_ms"]["nowait_handshake_ms"] is None
    # Successful RPC processing is distinct from a capacity denial.
    assert result["rpc_distributions_by_operation"]["ACQUIRE"]["successful_send_to_receipt_ms"]["n"] == 1


def update_event(b, kind, **changes):
    events = tuple(replace(e, **changes) if e.event == kind else e for e in b.events)
    return replace(b, events=events)


@pytest.mark.parametrize("fault", [
    "client_dropped", "server_dropped", "unfinalized", "missing_receipt", "wrong_identity",
    "late_deadline", "unconfirmed_join", "wrong_receipt_state", "fake_emit", "missing_commit",
    "uncertain_commit", "negative_server_clock", "unmatched_expected", "duplicate_grant",
])
def test_bad_evidence_suppresses_distributions(fault):
    a, b, server = nowait(), ordinary(), coordinator()
    if fault == "client_dropped":
        a = replace(a, dropped=1)
    elif fault == "server_dropped":
        server = replace(server, dropped=1)
    elif fault == "unfinalized":
        a = replace(a, finalized=False)
    elif fault == "missing_receipt":
        a = replace(a, events=tuple(e for e in a.events if e.event != "rpc_validated_receipt"))
    elif fault == "wrong_identity":
        a = update_event(a, "grant_applied", seq=2)
    elif fault == "late_deadline":
        b = replace(b, events=tuple(replace(e, queue_deadline=e.time if e.event == "admit" else b.events[0].time)
                                    if e.attempt and e.event != "handoff" else e for e in b.events))
    elif fault == "unconfirmed_join":
        a = update_event(a, "rpc_join", reason="unconfirmed")
    elif fault == "wrong_receipt_state":
        a = update_event(a, "rpc_validated_receipt", reason="result:QUEUED")
    elif fault == "fake_emit":
        a = update_event(a, "rpc_logical_emit", reason="fake_typed_result")
    elif fault == "missing_commit":
        server = replace(server, events=(replace(server.events[0], changes=()), *server.events[1:]))
    elif fault == "uncertain_commit":
        server = replace(server, events=(replace(server.events[0], outcome=TraceOutcome.COMMIT_UNCERTAIN,
                                                 commit_confirmed_ns=None, changes=()), *server.events[1:]))
    elif fault == "negative_server_clock":
        server = replace(server, events=(replace(server.events[0], commit_confirmed_ns=0), *server.events[1:]))
    elif fault == "unmatched_expected":
        a = replace(a, expected_request_ids=(101, 102))
    elif fault == "duplicate_grant":
        server = replace(server, events=(replace(server.events[0], changes=server.events[0].changes * 2),
                                         *server.events[1:]))
    result = summarize_shared_traces([a, b], server)
    assert not result["valid"]
    assert result["invalid_reasons"]
    assert result["attempt_distributions_ms"] is None
    assert result["rpc_distributions_by_operation"] is None
    assert all(v is None for r in result["attempts"] for v in r["intervals_ms"].values())


def test_capacity_forced_nowait_with_positive_deadline_and_local_rejection():
    a = nowait("forced_nowait")
    result = summarize_shared_traces([a, ordinary()], coordinator())
    assert result["valid"], result["invalid_reasons"]
    assert result["attempts"][0]["intervals_ms"]["nowait_handshake_ms"] == 875
    assert result["attempts"][0]["intervals_ms"]["nowait_policy_queue_ms"] == 0

    c = Client("c", 3000, "ordinary")
    c.waiting = 0
    c.event("reject", 0, "overloaded", lane=False, active=0)
    result = summarize_shared_traces([a, ordinary(), c.finish(1)], coordinator())
    assert result["valid"], result["invalid_reasons"]
    reject = result["attempts"][2]
    assert reject["caller_outcome"] == "rejected:overloaded"
    assert all(v is None for v in reject["intervals_ms"].values())


def test_missing_commit_clock_does_not_become_zero():
    server = coordinator()
    server = replace(server, events=(replace(server.events[0], commit_confirmed_ns=None), *server.events[1:]))
    result = summarize_shared_traces([nowait(), ordinary()], server)
    assert not result["valid"]
    assert any("missing_commit_clock" in s for s in result["invalid_reasons"])
    assert result["coordinator_distributions_by_operation"] is None


@pytest.mark.parametrize("late_op", ["ACQUIRE", "COMPLETE", "both"])
@pytest.mark.parametrize("deadline_reports", ["timer_only", "join_only", "both"])
def test_applied_owner_result_survives_overdue_but_positive_cleanup(late_op, deadline_reports):
    c = Client("a", 100, "explicit_nowait", deadline=0)
    c.start()
    late_acquire = late_op in ("ACQUIRE", "both")
    late_complete = late_op in ("COMPLETE", "both")
    c.rpc(1, "ACQUIRE", .25, "GRANTED", "AUTHORIZED", grant=True,
          deadline=late_acquire and deadline_reports != "join_only",
          duplicate_deadline=late_acquire and deadline_reports != "timer_only")
    c.retire_success(2, 2, deadline=late_complete and deadline_reports != "join_only",
                     duplicate_deadline=late_complete and deadline_reports != "timer_only")
    result = summarize_shared_traces([c.finish(5), ordinary()], coordinator())
    assert result["valid"], result["invalid_reasons"]
    a, _ = result["attempts"]
    assert a["confirmed_grant_application"] and a["release_observed"]
    assert a["terminal_ack"] == "SETTLED"
    assert a["intervals_ms"]["nowait_handshake_ms"] == 875
    assert a["intervals_ms"]["grant_receipt_to_application_ms"] == 375
    assert a["intervals_ms"]["local_proof_to_terminal_ack_ms"] == 1000
    assert a["intervals_ms"]["local_proof_to_claim_release_ms"] == 1375
    for rpc in (r for r in result["rpc_attempts"] if r["client"] == 0):
        op = rpc["operation"]
        assert rpc["validated_joined_result"]
        if late_op in (op, "both"):
            assert rpc["outcome"] == "deadline"
            assert rpc["successful_send_to_receipt_ms"] is None
            assert rpc["receipt_to_owner_application_ms"] is None
            deadline_elapsed = 937.5 if deadline_reports == "join_only" else 750
            assert rpc["failure_issue_to_observation_ms"] == deadline_elapsed
            assert rpc["failure_send_to_observation_ms"] == deadline_elapsed - 125
        else:
            assert rpc["outcome"] == "success"
    assert result["rpc_distributions_by_operation"]["ACQUIRE"]["successful_send_to_receipt_ms"]["n"] == (
        1 if late_acquire else 2)
    assert result["rpc_distributions_by_operation"]["COMPLETE"]["successful_send_to_receipt_ms"]["n"] == (
        1 if late_complete else 2)


@pytest.mark.parametrize("fault", ["queued_authorization", "missing_acquire_issue"])
def test_reverse_rpc_correlation_rejects_unmatched_authorization_or_acquire(fault):
    b = ordinary()
    if fault == "queued_authorization":
        b = replace(b, events=tuple(
            replace(e, reason="AUTHORIZED") if e.rpc_attempt == 1 and e.event == "rpc_apply" else e
            for e in b.events))
        expected = "authorization_without_matching_grant_application"
    else:
        b = replace(b, events=tuple(
            replace(e, operation="READ") if e.rpc_attempt == 1 else e for e in b.events))
        expected = "committed_acquire_without_matching_client_issue"
    result = summarize_shared_traces([nowait(), b], coordinator())
    assert not result["valid"]
    assert any(expected in reason for reason in result["invalid_reasons"])
    assert result["grant_accounting"] is None
    assert result["attempt_distributions_ms"] is None


def test_authorized_granted_receipt_requires_same_rpc_owner_grant_even_without_dispatch():
    # A genuinely reconciliation-only grant does not have a grant_applied
    # event. Falsely labelling that receipt AUTHORIZED must invalidate it.
    c = Client("a", 1000, "forced_nowait")
    c.start()
    c.event("deliver", .125, "cancelled")
    c.event("local_proof", .125, "NOT_SUBMITTED")
    c.event("caller_resumed", .125, "cancelled")
    c.rpc(1, "ACQUIRE", .25, "GRANTED", "RECONCILE")
    c.rpc(2, "COMPLETE", 2, "SETTLED", "TERMINAL_ACK", ack="NOT_SUBMITTED", release=True)
    client = c.finish(4)
    server = batch(
        txn(1, Operation.ACQUIRE, "a", delta("a", state("INITIAL", 0), state("GRANTED"))),
        txn(2, Operation.COMPLETE, "a", delta("a", state("GRANTED"), state("SETTLED"))),
    )
    original = summarize_shared_traces([client], server)
    assert original["valid"], original["invalid_reasons"]
    assert original["attempts"][0]["reconciliation_only_grant_commit"]
    client = replace(client, events=tuple(
        replace(e, reason="AUTHORIZED") if e.rpc_attempt == 1 and e.event == "rpc_apply" else e
        for e in client.events))
    result = summarize_shared_traces([client], server)
    assert not result["valid"]
    assert any("authorization_without_matching_grant_application" in reason
               for reason in result["invalid_reasons"])
    assert result["grant_accounting"] is None
    assert all(r["validated_joined_result"] is None for r in result["rpc_attempts"])


@pytest.mark.parametrize("mutation", ["logical_expiry", "unconfirmed_join"])
def test_overdue_rpc_does_not_excuse_missing_authoritative_application_or_join(mutation):
    c = Client("a", 100, "explicit_nowait", deadline=0)
    c.start()
    c.rpc(1, "ACQUIRE", .25, "GRANTED", "AUTHORIZED", grant=True, deadline=True)
    c.retire_success(2, 2)
    a = c.finish(5)
    if mutation == "logical_expiry":
        a = update_event(a, "rpc_deadline", reason="logical_expiry")
    else:
        a = replace(a, events=tuple(
            replace(e, reason="unconfirmed") if e.rpc_attempt == 1 and e.event == "rpc_join" else e
            for e in a.events))
    result = summarize_shared_traces([a, ordinary()], coordinator())
    assert not result["valid"]
    assert result["attempt_distributions_ms"] is None
    assert result["rpc_distributions_by_operation"] is None
