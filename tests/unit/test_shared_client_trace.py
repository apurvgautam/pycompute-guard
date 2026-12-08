"""Shared owner timing and correlation; no cross-process clock arithmetic."""
from __future__ import annotations

import asyncio
import json
from dataclasses import asdict

import httpx
import pytest

from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, ResponseTimeoutError, RunOptions
from pycompute_guard._coordinator_protocol import ErrorCode, Operation
from pycompute_guard._shared_rpc import _SharedRpc
from pycompute_guard._shared_trace import _SharedClientTrace
from pycompute_guard._trace import _GuardTrace, _trace_request_id
from test_coordinator_client import (
    NONCE, encoded_reply, endpoints, lane_request, lane_result, make_client, tls,
)
from test_engine import Fake, identity, until
from test_guard_trace import request
from test_shared_guard import attempt, close, registration, setup
from test_shared_poll_cadence import Clock, spin_until


def one(events, event, *, rpc_attempt=None):
    matching = [e for e in events if e.event == event
                and (rpc_attempt is None or e.rpc_attempt == rpc_attempt)]
    assert len(matching) == 1, matching
    return matching[0]


@pytest.mark.asyncio
async def test_admission_claim_backend_and_terminal_release_correlation():
    guard, backend, rpc = await setup(2, 1, 2)
    guard._shared_trace = trace = _SharedClientTrace(1000)
    guard._trace = backend_trace = _GuardTrace(1000)
    first = asyncio.create_task(request(guard, 101, "first-payload"))
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    second = asyncio.create_task(request(guard, 102, "second-payload"))
    forced = await attempt(rpc, 1, Operation.ACQUIRE)
    assert acquire.wait_ms == 30000 and forced.wait_ms == 0
    with pytest.raises(OverloadedError):
        await request(guard, 103, "rejected-payload")
    forced.reply("REJECTED", reason="CAPACITY", joined=None)
    with pytest.raises(OverloadedError):
        await second
    # Caller rejection and terminal server ack alone cannot release A.
    batch = trace.drain()
    second_events = [e for e in batch if e.request_id == 102]
    rejected_events = [e for e in batch if e.request_id == 103]
    assert one(rejected_events, "reject").reason == "overloaded"
    assert one(second_events, "deliver").reason == "overloaded"
    assert one(second_events, "caller_resumed").reason == "overloaded"
    assert one(second_events, "admit").reason == "forced_nowait"
    assert one(second_events, "claim").waiting == 1
    assert one(second_events, "claim").active == 2
    assert one(second_events, "terminal_ack").row_state == "REJECTED"
    assert one(second_events, "deliver").active == 2
    assert not any(e.event in ("grant_applied", "claim_release") for e in second_events)
    forced.join.set_result(True)
    await until(lambda: len(guard._active) == 1)
    acquire.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    backend.finish(0)
    assert await first == "first-payload"
    complete = await attempt(rpc, 2, Operation.COMPLETE)
    complete.reply("SETTLED", reason="RETIRED", joined=None)
    await until(lambda: guard._shared.lanes[0].replied)
    assert len(guard._active) == 1
    batch.extend(trace.drain())
    assert not any(e.event == "claim_release" and e.request_id == 101 for e in batch)
    complete.join.set_result(True)
    await until(lambda: not guard._active)
    batch.extend(trace.drain())
    assert trace.dropped == 0
    assert [e.sequence for e in batch] == list(range(1, len(batch)+1))
    assert [e.time for e in batch] == sorted(e.time for e in batch)
    first_events = [e for e in batch if e.request_id == 101]
    admit, claim = (one(first_events, kind) for kind in ("admit", "claim"))
    assert admit.reason == claim.reason == "ordinary"
    assert admit.time <= claim.time
    assert (admit.waiting, admit.active, admit.pending) == (1, 0, 0)
    assert (claim.waiting, claim.active, claim.pending) == (1, 1, 0)
    assert (claim.slot_id, claim.generation, claim.lane, claim.seq) == ("slot", 1, 1, 1)
    issue = one(first_events, "rpc_issue", rpc_attempt=1)
    emission = one(first_events, "rpc_logical_emit", rpc_attempt=1)
    apply = one(first_events, "rpc_apply", rpc_attempt=1)
    grant = one(first_events, "grant_applied")
    assert emission.reason == "fake_typed_result"
    assert issue.time <= emission.observed_at <= emission.time <= apply.time <= grant.time
    assert grant.pending == 1 and grant.waiting == 0
    assert issue.operation == apply.operation == grant.operation == "ACQUIRE"
    assert not any(e.event in ("rpc_validated_receipt", "rpc_http_send") for e in batch)
    proof = one(first_events, "local_proof")
    delivery = one(first_events, "deliver")
    joined = one(first_events, "rpc_join", rpc_attempt=3)
    terminal = one(first_events, "terminal_ack", rpc_attempt=3)
    release = one(first_events, "claim_release")
    assert proof.reason == "RETIRED"
    assert proof.time <= delivery.time <= terminal.time <= joined.time <= release.time
    assert release.active == 0
    assert (release.lane, release.seq, release.rpc_attempt) == (1, 1, 3)
    dispatched, handoff, ack, observed = (one(first_events, e) for e in (
        "dispatch", "handoff", "submit_ack", "backend_observed"))
    assert dispatched.time <= handoff.lane_taken_at == ack.lane_taken_at <= ack.backend_at
    assert ack.backend_at <= observed.backend_at <= observed.time <= proof.time
    legacy = [e for e in backend_trace.drain() if e.request_id == 101]
    for item in (dispatched, handoff, ack, observed):
        source = one(legacy, item.event)
        assert (item.attempt, item.request_id, item.lane_taken_at, item.backend_at) == (
            source.attempt, source.request_id, source.lane_taken_at, source.backend_at)
    raw = json.dumps([asdict(e) for e in batch])
    assert NONCE not in raw and "payload" not in raw
    await close(guard)


@pytest.mark.asyncio
async def test_remote_queue_full_rejection_trace_reason():
    guard, backend, rpc = await setup(1, 1, 1)
    guard._shared_trace = trace = _SharedClientTrace(100)
    job = asyncio.create_task(request(guard, 104, "private-payload"))
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    assert acquire.wait_ms > 0
    acquire.reply("REJECTED", reason="QUEUE_FULL")
    with pytest.raises(OverloadedError):
        await job
    await until(lambda: not guard._active)
    events = [e for e in trace.drain() if e.request_id == 104]
    assert one(events, "terminal_ack").reason == "QUEUE_FULL"
    assert one(events, "deliver").reason == "overloaded"
    assert one(events, "caller_resumed").reason == "overloaded"
    assert not backend.submissions
    await close(guard)


@pytest.mark.asyncio
async def test_exact_expiry_before_apply_never_claims_successful_grant(monkeypatch):
    guard, backend, rpc = await setup(1, 1, 1)
    guard._shared_trace = trace = _SharedClientTrace(1000)
    clock = Clock(guard._loop.time())
    monkeypatch.setattr(guard._loop, "time", clock.time)
    start = clock.now
    job = asyncio.create_task(request(guard, 1, 1, options=RunOptions(response_timeout=.25)))
    await spin_until(lambda: len(rpc.attempts) == 1)
    acquire = rpc.attempts[0]
    # Logical emission happens before the deadline; owner application on
    # the exact deadline must disarm instead of fabricating a grant.
    clock.now = start + .125
    acquire.reply("GRANTED", joined=None)
    clock.now = start + .25
    with pytest.raises(ResponseTimeoutError):
        await job
    assert not backend.submissions
    batch = trace.drain()
    assert one(batch, "admit").time == one(batch, "claim").time == start
    emission = one(batch, "rpc_logical_emit")
    assert emission.observed_at == start + .125
    assert emission.time == start + .25
    applied = one(batch, "rpc_apply")
    assert applied.time == start + .25 and applied.reason == "RECONCILE"
    assert applied.row_state == "GRANTED"
    assert one(batch, "deliver").reason == "response_timeout"
    assert one(batch, "local_proof").reason == "NOT_SUBMITTED"
    assert not any(e.event == "grant_applied" for e in batch)
    clock.now = start + .5
    acquire.join.set_result(True)
    await spin_until(lambda: len(rpc.attempts) == 2)
    settle = rpc.attempts[1]
    assert settle.request.operation == Operation.COMPLETE
    assert settle.request.fields["reason"] == "NOT_SUBMITTED"
    settle.reply("SETTLED", reason="NOT_SUBMITTED")
    await spin_until(lambda: not guard._active)
    assert one(trace.drain(), "claim_release").time == start + .5
    monkeypatch.undo()
    await close(guard)


@pytest.mark.asyncio
async def test_bounded_drop_does_not_change_claim_join_or_backend():
    guard, backend, rpc = await setup(1, 0, 1)
    guard._shared_trace = trace = _SharedClientTrace(1)
    token = _trace_request_id.set(object())
    try:
        job = asyncio.create_task(guard.run(identity, 7))
    finally:
        _trace_request_id.reset(token)
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    initial, = trace.drain()
    assert initial.event == "admit" and initial.reason == "forced_nowait"
    assert initial.request_id is None and initial.attempt == 1
    assert trace.dropped > 0
    dropped = trace.dropped
    acquire.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    backend.finish(0)
    assert await job == 7
    (await attempt(rpc, 1, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    later, = trace.drain()
    assert later.sequence > initial.sequence + 1
    assert trace.dropped > dropped
    await close(guard)


@pytest.mark.asyncio
async def test_default_no_trace_key_or_lane_history_and_standalone_isolated():
    guard, backend, rpc = await setup(1, 1, 1)
    assert guard._shared_trace is None
    job = asyncio.create_task(guard.run(identity, 1))
    acquire = await attempt(rpc, 0, Operation.ACQUIRE)
    lane = guard._shared.lanes[0]
    assert lane.trace_key is lane.trace_rpc is lane.record.trace_key is None
    acquire.reply("GRANTED")
    await until(lambda: len(backend.submissions) == 1)
    backend.finish(0)
    assert await job == 1
    (await attempt(rpc, 1, Operation.COMPLETE)).reply("SETTLED", reason="RETIRED")
    await until(lambda: not guard._active)
    await close(guard)

    # Installing the optional shared buffer does not instrument standalone.
    standalone = ComputeGuard(GuardConfig(queue_timeout=None))
    assert standalone._error_reason(OverloadedError("private detail")) == "other_error"
    standalone._executor = backend = Fake(1, 1)
    standalone._shared_trace = trace = _SharedClientTrace(100)
    await standalone.start()
    job = asyncio.create_task(standalone.run(identity, 2))
    await until(lambda: len(backend.submissions) == 1)
    assert next(iter(standalone._active)).trace_key is None
    backend.finish(0)
    assert await job == 2
    await standalone.close()
    assert not trace.drain() and trace.dropped == 0


@pytest.mark.asyncio
async def test_real_parser_receipt_precedes_blocked_close_and_logical_timeout(tls, monkeypatch):
    client_context, server_context = tls
    blocked, release, emitted = asyncio.Event(), asyncio.Event(), asyncio.Event()
    real_close = httpx.AsyncClient.aclose

    async def delayed_close(client):
        blocked.set()
        await release.wait()
        await real_close(client)

    async def respond(received, writer):
        writer.write(encoded_reply(lane_result()))
        await writer.drain()

    monkeypatch.setattr(httpx.AsyncClient, "aclose", delayed_close)
    monkeypatch.setattr("pycompute_guard._coordinator_client.RPC_DEADLINE_SECONDS", .5)
    async with endpoints(server_context(), respond) as (ports, _):
        adapter = _SharedRpc(make_client(ports, client_context()))
        adapter.set_lanes(2)
        taps, replies = [], []

        def emit(reply):
            replies.append(reply)
            emitted.set()

        running = asyncio.create_task(adapter.run_traced(
            lane_request(), emit, lambda event, reason, when: taps.append((event, reason, when))))
        try:
            await asyncio.wait_for(blocked.wait(), timeout=3)
            assert [e[0] for e in taps] == ["rpc_http_send", "rpc_validated_receipt"]
            assert taps[0][2] <= taps[1][2]
            assert taps[1][1] == "result:GRANTED"
            assert not replies
            await asyncio.wait_for(emitted.wait(), timeout=3)
            assert replies == [ErrorCode.UNAVAILABLE]
            assert taps[-1][:2] == ("rpc_logical_emit", "uncertainty")
            assert taps[1][2] < taps[-1][2]
            assert not running.done()
        finally:
            release.set()
            assert await asyncio.wait_for(running, timeout=3)
        assert replies == [ErrorCode.UNAVAILABLE]


@pytest.mark.asyncio
async def test_real_identity_mismatch_has_no_validated_receipt_and_trace_fault_isolated(tls):
    client_context, server_context = tls
    bad = True

    async def respond(received, writer):
        writer.write(encoded_reply(lane_result(slot_id="other" if bad else "slot")))
        await writer.drain()

    async with endpoints(server_context(), respond) as (ports, _):
        adapter = _SharedRpc(make_client(ports, client_context()))
        adapter.set_lanes(2)
        taps, replies = [], []
        assert not await adapter.run_traced(lane_request(), replies.append,
                                            lambda *args: taps.append(args))
        assert [e[0] for e in taps] == ["rpc_http_send", "rpc_logical_emit"]
        assert replies == [ErrorCode.UNAVAILABLE]
        bad = False

        def broken_tap(*args):
            raise RuntimeError("instrumentation failure")

        assert await adapter.run_traced(lane_request(), replies.append, broken_tap)
        assert replies[-1] == lane_result()


@pytest.mark.asyncio
async def test_real_trace_tap_flows_through_guard_owner(tls):
    client_context, server_context = tls

    async def respond(received, writer):
        operation = Operation(received.path)
        reply = (lane_result() if operation is Operation.ACQUIRE else
                 lane_result(operation, state="SETTLED", reason="RETIRED", origin="CLIENT"))
        writer.write(encoded_reply(reply))
        await writer.drain()

    async with endpoints(server_context(), respond) as (ports, seen):
        adapter = _SharedRpc(make_client(ports, client_context()))
        adapter.set_lanes(1)
        guard = ComputeGuard(GuardConfig(queue_timeout=None))
        guard._executor = backend = Fake(1, 0)
        guard._shared_trace = trace = _SharedClientTrace(1000)
        await guard.start()
        state, receipt = registration(1)
        guard._attach_shared_for_test(state, receipt, adapter)
        job = asyncio.create_task(request(guard, 42, 3))
        await until(lambda: len(backend.submissions) == 1)
        backend.finish(0)
        assert await job == 3
        await until(lambda: not guard._active)
        events = trace.drain()
        assert len(seen) == 2
        assert trace.dropped == 0
        for n, row in ((1, "GRANTED"), (2, "SETTLED")):
            observations = [one(events, kind, rpc_attempt=n) for kind in (
                "rpc_issue", "rpc_http_send", "rpc_validated_receipt",
                "rpc_logical_emit", "rpc_apply", "rpc_join")]
            assert [e.time for e in observations] == sorted(e.time for e in observations)
            assert all((e.slot_id, e.generation, e.lane, e.seq, e.request_id)
                       == ("slot", 1, 1, 1, 42) for e in observations)
            assert observations[2].reason == "result:" + row
            assert observations[3].reason == "validated_reply"
        assert one(events, "grant_applied").rpc_attempt == 1
        assert one(events, "claim_release").rpc_attempt == 2
        await close(guard)
