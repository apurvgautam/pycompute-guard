"""Correlate opt-in traces with real local service and spawned-worker evidence.

Only synthetic loopback fixtures on Linux, not deployment/reference evidence.
Neither trace is a ledger. Compare clock samples only within their own stream,
even though the service and client run on the same host for these tests.
"""
from __future__ import annotations

import asyncio
import multiprocessing
import os
import shutil
import sys
import threading

import httpx
import pytest
import test_coordinator_service as service_fixture
import test_shared_guard_service as shared_fixture

from pycompute_guard import OverloadedError, RunOptions, UnavailableError
from pycompute_guard._coordinator_protocol import Operation
from pycompute_guard._coordinator_service import run_coordinator_service
from pycompute_guard._coordinator_store import bootstrap_store, open_store
from pycompute_guard._coordinator_trace import CoordinatorTrace, TraceOutcome
from pycompute_guard._shared_trace import _SharedClientTrace
from pycompute_guard._trace import _GuardTrace, _trace_request_id

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires real Linux protected files and sockets"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
]


@pytest.fixture
def traced_service():
    fixture_type = service_fixture.LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        bootstrap_store(fixture.config, fixture.policy)
        trace = CoordinatorTrace(10_000)
        stop, ready = threading.Event(), threading.Event()
        errors = []

        def serve():
            try:
                run_coordinator_service(str(fixture.config_file), fixture.policy,
                                        stop=stop, ready=ready, trace=trace)
            except BaseException as error:
                errors.append(error)

        owner = threading.Thread(target=serve, daemon=True)
        owner.start()

        def finish():
            stop.set()
            owner.join(10)
            assert not owner.is_alive(), "service owner did not join"
            assert not errors
            assert not ready.is_set()
            # Both observations must be made only after positive owner join.
            assert trace.dropped == 0
            return trace.snapshot()

        try:
            assert ready.wait(5), "service did not become ready"
            assert owner.is_alive()
            yield fixture, finish
        finally:
            finish()
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()


def _guard(fixture, name):
    guard = shared_fixture._guard(fixture, name)
    guard._shared_trace = _SharedClientTrace(10_000)
    guard._trace = _GuardTrace(10_000)
    return guard


async def _run(guard, request_id, marker, *, nowait=False):
    token = _trace_request_id.set(request_id)
    try:
        if nowait:
            return await guard.run_with(RunOptions(queue_timeout=0),
                                        shared_fixture._blocking_work, str(marker), request_id)
        return await guard.run(shared_fixture._blocking_work, str(marker), request_id)
    finally:
        _trace_request_id.reset(token)


def _one(events, event, *, rpc=None):
    match = [e for e in events if e.event == event and (rpc is None or e.rpc_attempt == rpc)]
    assert len(match) == 1, match
    return match[0]


def _identity(event):
    return event.slot_id, event.generation, event.lane, event.seq


def _client_events(guard):
    assert guard._shared_trace.dropped == guard._trace.dropped == 0
    events = guard._shared_trace.drain()
    assert [e.sequence for e in events] == list(range(1, len(events) + 1))
    assert [e.time for e in events] == sorted(e.time for e in events)
    return events, guard._trace.drain()


def _commits(events):
    assert [e.sequence for e in events] == list(range(1, len(events) + 1))
    assert all(e.outcome == TraceOutcome.COMMITTED for e in events)
    for event in events:
        assert event.owner_entry_ns <= event.commit_confirmed_ns
        if event.slot_id is not None:
            assert event.framed_receipt_ns <= event.owner_entry_ns
    assert [e.commit_confirmed_ns for e in events] == sorted(e.commit_confirmed_ns for e in events)


def _change(events, identity, before, after):
    matches = [(event, c) for event in events for c in event.changes
               if (c.slot_id, c.after.generation, c.lane, c.after.seq) == identity
               and (c.before.state, c.after.state) == (before, after)]
    (event, delta), = matches
    assert not delta.after.uncertain
    return event


def _validated_rpc(events, rpc, identity, operation, row_state):
    points = [_one(events, kind, rpc=rpc) for kind in (
        "rpc_issue", "rpc_http_send", "rpc_validated_receipt",
        "rpc_logical_emit", "rpc_apply", "rpc_join",
    )]
    assert all(_identity(e) == identity and e.operation == operation for e in points)
    assert [e.time for e in points] == sorted(e.time for e in points)
    assert points[2].reason == "result:" + row_state
    assert points[3].reason == "validated_reply"
    assert points[4].row_state == row_state and points[5].reason == "joined"
    return points[4], points[5]


def _successful_claim(events, legacy, identity, *, grant_operation, admit_reason):
    admit, claim, grant, proof, terminal, release, delivered, resumed = [
        _one(events, kind) for kind in (
            "admit", "claim", "grant_applied", "local_proof", "terminal_ack",
            "claim_release", "deliver", "caller_resumed",
        )
    ]
    assert admit.reason == claim.reason == admit_reason
    assert admit.waiting == claim.waiting == (1 if admit_reason == "ordinary" else 0)
    assert claim.active == 1 and grant.waiting == 0
    assert claim.wait_ms == (30000 if admit_reason == "ordinary" else 0)
    assert all(_identity(e) == identity for e in (claim, grant, proof, terminal, release))
    applied, _ = _validated_rpc(events, grant.rpc_attempt, identity, grant_operation, "GRANTED")
    assert applied.reason == "AUTHORIZED"
    assert applied.time <= grant.time
    dispatch, handoff, ack, observed = [
        _one(events, kind) for kind in ("dispatch", "handoff", "submit_ack", "backend_observed")
    ]
    assert grant.time <= dispatch.time <= handoff.lane_taken_at == ack.lane_taken_at
    assert ack.lane_taken_at <= ack.backend_at <= observed.backend_at <= observed.time
    assert ack.reason == "accepted" and observed.reason == "success"
    assert observed.time <= proof.time <= delivered.time <= resumed.time
    assert proof.reason == "RETIRED" and delivered.reason == resumed.reason == "success"
    assert delivered.active == 1
    for item in (dispatch, handoff, ack, observed):
        source = _one(legacy, item.event)
        assert (item.attempt, item.request_id, item.lane_taken_at, item.backend_at) == (
            source.attempt, source.request_id, source.lane_taken_at, source.backend_at
        )
    applied, joined = _validated_rpc(events, terminal.rpc_attempt, identity, "COMPLETE", "SETTLED")
    assert applied.reason == "TERMINAL_ACK" and terminal.reason == "RETIRED"
    assert delivered.time <= applied.time <= terminal.time <= joined.time <= release.time
    assert release.active == 0 and release.reason == "ledger_ack"
    assert release.rpc_attempt == terminal.rpc_attempt
    assert not any(e.event in ("rpc_deadline", "rpc_uncertainty") for e in events)


@pytest.mark.asyncio
async def test_shared_trace_correlates_real_queue_grant_rejection_and_retirement(traced_service):
    fixture, finish = traced_service
    a, b = (_guard(fixture, name) for name in ("slot-a", "slot-b"))
    markers = [fixture.directory / name for name in ("first", "rejected", "queued")]
    first, rejected, queued = markers
    tasks = []
    before = {p.pid for p in multiprocessing.active_children()}
    try:
        async with asyncio.timeout(25):
            await asyncio.gather(a.start(), b.start())
            # Explicit no-wait takes the one available global grant.
            job_a = asyncio.create_task(_run(a, 101, first, nowait=True))
            tasks.append(job_a)
            await shared_fixture._until(first.exists)
            assert (await shared_fixture._row(fixture, "slot-a", "GRANTED"))["seq"] == 1
            with pytest.raises(OverloadedError):
                await _run(b, 102, rejected, nowait=True)
            row = await shared_fixture._row(fixture, "slot-b", "REJECTED")
            assert (row["seq"], row["wait_ms"], row["reason"]) == (1, 0, "CAPACITY")
            await shared_fixture._until(lambda: not b._active)
            assert not rejected.exists()

            job_b = asyncio.create_task(_run(b, 103, queued))
            tasks.append(job_b)
            row = await shared_fixture._row(fixture, "slot-b", "QUEUED")
            assert (row["seq"], row["wait_ms"]) == (2, 30000)
            # Hold A until B has actually consumed a queued response.
            await shared_fixture._until(lambda: b._shared.lanes[0].history.observed is not None
                                        and b._shared.lanes[0].history.observed.state == "QUEUED")
            assert not queued.exists()
            first.with_suffix(".release").touch()
            pid_a, value_a = await job_a
            assert value_a == 101 and pid_a == int(first.read_text(encoding="ascii"))
            assert pid_a != os.getpid()
            await shared_fixture._until(queued.exists)
            assert (await shared_fixture._row(fixture, "slot-b", "GRANTED"))["seq"] == 2
            queued.with_suffix(".release").touch()
            pid_b, value_b = await job_b
            assert value_b == 103 and pid_b == int(queued.read_text(encoding="ascii"))
            assert pid_b not in (os.getpid(), pid_a)
            await shared_fixture._until(lambda: not a._active and not b._active)
            await asyncio.gather(a.close(), b.close())
            assert a.state == b.state == "closed"
    finally:
        for marker in markers:
            marker.with_suffix(".release").touch()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        async with asyncio.timeout(10):
            await asyncio.gather(a.close(), b.close())
    assert {p.pid for p in multiprocessing.active_children()} <= before

    # The independent service is now positively joined; read its actual ledger
    # and trace independently of the guard buffers. Identities, not clocks,
    # are the cross-stream join key. B's rejected sequence is superseded by 2.
    coordinator = await asyncio.to_thread(finish)
    _commits(coordinator)
    with open_store(fixture.config, fixture.policy) as store:
        assert {(r.slot_id, r.generation, r.status) for r in store.snapshot.slots} == {
            ("slot-a", 1, "CLOSED"), ("slot-b", 1, "CLOSED"),
        }
        assert {(r.slot_id, r.generation, r.lane, r.seq, r.state, r.reason,
                 r.completion_origin, r.uncertain) for r in store.snapshot.lanes if r.seq} == {
            ("slot-a", 1, 1, 1, "SETTLED", "RETIRED", "CLIENT", 0),
            ("slot-b", 1, 1, 2, "SETTLED", "RETIRED", "CLIENT", 0),
        }

    a_id, reject_id, b_id = ("slot-a", 1, 1, 1), ("slot-b", 1, 1, 1), ("slot-b", 1, 1, 2)
    a_grant = _change(coordinator, a_id, "INITIAL", "GRANTED")
    b_reject = _change(coordinator, reject_id, "INITIAL", "REJECTED")
    b_queue = _change(coordinator, b_id, "REJECTED", "QUEUED")
    a_settle = _change(coordinator, a_id, "GRANTED", "SETTLED")
    b_grant = _change(coordinator, b_id, "QUEUED", "GRANTED")
    b_settle = _change(coordinator, b_id, "GRANTED", "SETTLED")
    assert a_grant.sequence < b_reject.sequence < b_queue.sequence < a_settle.sequence < b_settle.sequence
    # A's COMPLETE promotes B in the same committed transaction. A later
    # validated B READ observes the grant, not an invented READ commit.
    assert a_settle is b_grant
    for txn, target, op in (
        (a_grant, a_id, Operation.ACQUIRE), (b_reject, reject_id, Operation.ACQUIRE),
        (b_queue, b_id, Operation.ACQUIRE), (a_settle, a_id, Operation.COMPLETE),
        (b_settle, b_id, Operation.COMPLETE),
    ):
        assert _identity(txn) == target and txn.operation == op
    assert not any(e.operation == Operation.READ for e in coordinator)

    ae, al = _client_events(a)
    be, bl = _client_events(b)
    _successful_claim([e for e in ae if e.request_id == 101], [e for e in al if e.request_id == 101],
                      a_id, grant_operation="ACQUIRE", admit_reason="explicit_nowait")
    _successful_claim([e for e in be if e.request_id == 103], [e for e in bl if e.request_id == 103],
                      b_id, grant_operation="READ", admit_reason="ordinary")
    qe = [e for e in be if e.request_id == 103]
    acquire, = [e for e in qe if e.event == "rpc_issue" and e.operation == "ACQUIRE"]
    applied, joined = _validated_rpc(qe, acquire.rpc_attempt, b_id, "ACQUIRE", "QUEUED")
    assert applied.reason == "OBSERVED"
    assert joined.time <= _one(qe, "grant_applied").time

    re = [e for e in be if e.request_id == 102]
    ack, release = _one(re, "terminal_ack"), _one(re, "claim_release")
    applied, joined = _validated_rpc(re, ack.rpc_attempt, reject_id, "ACQUIRE", "REJECTED")
    assert applied.reason == "TERMINAL_ACK" and ack.reason == "CAPACITY"
    assert _one(re, "admit").reason == _one(re, "claim").reason == "explicit_nowait"
    assert _one(re, "claim").wait_ms == _one(re, "claim").waiting == 0
    assert _one(re, "local_proof").reason == "NOT_SUBMITTED"
    assert _one(re, "deliver").reason == _one(re, "caller_resumed").reason == "overloaded"
    assert applied.time <= ack.time <= joined.time <= release.time
    assert release.active == 0 and _identity(release) == reject_id
    assert not any(e.event in ("grant_applied", "dispatch", "submit_ack", "backend_observed") for e in re)
    assert not rejected.exists()


@pytest.mark.asyncio
async def test_shared_trace_uncertain_acquire_is_not_a_receipt(traced_service, monkeypatch):
    """Inject a body-reader fault after the real service has returned a body.

    The actual committed grant must be reconciled; no fake response,
    registration, worker result or ledger/retirement proof is supplied.
    """
    fixture, finish = traced_service
    guard = _guard(fixture, "slot-a")
    marker = fixture.directory / "unseen"
    before = {p.pid for p in multiprocessing.active_children()}
    real_iter = httpx.Response.aiter_raw
    faulted = False

    async def fail_once(response, *args, **kwargs):
        nonlocal faulted
        async for chunk in real_iter(response, *args, **kwargs):
            yield chunk
        if not faulted and response.request.url.path == Operation.ACQUIRE.value:
            faulted = True
            # The production parser never receives a completed body iterator.
            raise httpx.ReadError("synthetic body-reader fault", request=response.request)

    try:
        async with asyncio.timeout(15):
            await guard.start()
            monkeypatch.setattr(httpx.Response, "aiter_raw", fail_once)
            with pytest.raises(UnavailableError):
                await _run(guard, 104, marker, nowait=True)
            assert faulted and not marker.exists()
            await shared_fixture._until(lambda: not guard._active)
            row = await shared_fixture._row(fixture, "slot-a", "SETTLED")
            assert (row["seq"], row["reason"], row["origin"]) == (1, "NOT_SUBMITTED", "CLIENT")
            await guard.close()
            assert guard.state == "closed"
    finally:
        marker.with_suffix(".release").touch()
        async with asyncio.timeout(10):
            await guard.close()
    assert {p.pid for p in multiprocessing.active_children()} <= before
    coordinator = await asyncio.to_thread(finish)
    _commits(coordinator)
    identity = ("slot-a", 1, 1, 1)
    grant = _change(coordinator, identity, "INITIAL", "GRANTED")
    settle = _change(coordinator, identity, "GRANTED", "SETTLED")
    assert grant.sequence < settle.sequence
    assert grant.operation == Operation.ACQUIRE and settle.operation == Operation.COMPLETE
    assert _identity(grant) == _identity(settle) == identity
    with open_store(fixture.config, fixture.policy) as store:
        rows = [r for r in store.snapshot.lanes if r.seq]
        row, = rows
        assert (_identity(row), row.state, row.reason, row.completion_origin, row.uncertain) == (
            identity, "SETTLED", "NOT_SUBMITTED", "CLIENT", 0
        )

    events, _ = _client_events(guard)
    events = [e for e in events if e.request_id == 104]
    acquire, = [e for e in events if e.event == "rpc_issue" and e.operation == "ACQUIRE"]
    send, emit, apply, join = [_one(events, event, rpc=acquire.rpc_attempt) for event in (
        "rpc_http_send", "rpc_logical_emit", "rpc_apply", "rpc_join",
    )]
    assert all(_identity(e) == identity for e in (acquire, send, emit, apply, join))
    assert acquire.time <= send.time <= emit.time <= apply.time <= join.time
    assert emit.reason == "uncertainty" and apply.reason == "UNAVAILABLE"
    assert apply.row_state is None and join.reason == "joined"
    assert not any(e.event == "rpc_validated_receipt" and e.rpc_attempt == acquire.rpc_attempt for e in events)
    cancel, = [e for e in events if e.event == "rpc_issue" and e.operation == "CANCEL"]
    reconciled, cancel_join = _validated_rpc(events, cancel.rpc_attempt, identity, "CANCEL", "GRANTED")
    assert reconciled.reason == "RECONCILE" and join.time <= cancel.time
    proof = _one(events, "local_proof")
    assert proof.reason == "NOT_SUBMITTED"
    terminal, release = _one(events, "terminal_ack"), _one(events, "claim_release")
    applied, joined = _validated_rpc(events, terminal.rpc_attempt, identity, "COMPLETE", "SETTLED")
    assert terminal.reason == "NOT_SUBMITTED" and applied.reason == "TERMINAL_ACK"
    assert cancel_join.time <= applied.time <= terminal.time <= joined.time <= release.time
    assert release.active == 0 and _identity(release) == identity
    assert _one(events, "deliver").reason == _one(events, "caller_resumed").reason == "unavailable"
    assert not any(e.event in ("grant_applied", "dispatch", "submit_ack", "backend_observed") for e in events)
    assert not marker.exists()
