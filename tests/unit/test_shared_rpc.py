"""Private real transport adapter: no external targets, only owned loopback TLS."""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys

import httpx
import pytest

from pycompute_guard._coordinator_client import AttemptKind, AttemptOutcome
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, ProtocolError, build_result
from pycompute_guard._shared_registration import RegistrationClosure, RegistrationLifecycle
from pycompute_guard._shared_rpc import _SharedRpc

# Reuse the real client's local CA and ephemeral loopback listeners.
from test_coordinator_client import (
    DOMAIN, NONCE, encoded_reply, endpoints, lane_request, lane_result,
    make_client, registration_request, registration_result, tls,
)


def test_import_does_not_load_real_transport():
    script = """
import sys
from pycompute_guard._shared_rpc import _SharedRpc
assert "httpx" not in sys.modules
assert "pycompute_guard._coordinator_client" not in sys.modules
"""
    result = subprocess.run(
        [sys.executable, "-c", script], env=os.environ.copy(), capture_output=True,
        timeout=10, check=False,
    )
    assert result.returncode == 0, result.stderr.decode()


class FakeAttempt:
    def __init__(self, outcome, *, joined=True, deadline_offset=10):
        self.deadline = asyncio.get_running_loop().time() + deadline_offset
        self.outcome = outcome
        self.cleanup_joined = False
        self.joined = joined

    async def run(self):
        self.cleanup_joined = self.joined
        return self.outcome


class FakeClient:
    def __init__(self, attempt):
        self.test_attempt = attempt
        self.reservations = []

    def attempt(self, request, *, lanes=None):
        self.reservations.append((request, lanes))
        return self.test_attempt


@pytest.mark.asyncio
async def test_passes_only_trusted_lane_limit():
    attempt = FakeAttempt(AttemptOutcome(AttemptKind.REPLY, registration_result()))
    client = FakeClient(attempt)
    adapter = _SharedRpc(client)
    status = registration_request()
    replies = []
    assert await adapter.run(status, replies.append)
    assert replies == [attempt.outcome.reply]
    assert client.reservations == [(status, None)]
    for value in (0, 65, True, 2.0, "2", None):
        with pytest.raises(ProtocolError):
            adapter.set_lanes(value)
    adapter.set_lanes(2)
    adapter.set_lanes(2)
    with pytest.raises(ProtocolError):
        adapter.set_lanes(3)
    request = lane_request(lane=2)
    attempt.outcome = AttemptOutcome(AttemptKind.REPLY, lane_result(lane=2))
    assert await adapter.run(request, replies.append)
    assert replies[-1] == attempt.outcome.reply
    assert client.reservations[-1] == (request, 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("code", list(ErrorCode))
async def test_passes_validated_errors_unchanged(code):
    attempt = FakeAttempt(AttemptOutcome(AttemptKind.REPLY, code))
    adapter = _SharedRpc(FakeClient(attempt))
    replies = []
    assert await adapter.run(registration_request(), replies.append)
    assert replies == [code]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind, joined, expected",
    [
        (AttemptKind.UNAVAILABLE, True, True),
        (AttemptKind.TIMEOUT, True, True),
        (AttemptKind.CANCELLED, True, True),
        (AttemptKind.PROTOCOL_ERROR, True, False),
        (AttemptKind.CLEANUP_UNCONFIRMED, False, False),
        (AttemptKind.REPLY, False, False),
    ],
)
async def test_nonreply_never_synthesizes_rejection_or_join(kind, joined, expected):
    attempt = FakeAttempt(AttemptOutcome(kind), joined=joined)
    replies = []
    assert await _SharedRpc(FakeClient(attempt)).run(registration_request(), replies.append) is expected
    assert replies == [ErrorCode.UNAVAILABLE]


@pytest.mark.asyncio
async def test_tied_or_late_reply_never_eligible_and_bad_callback_fails_closed():
    attempt = FakeAttempt(AttemptOutcome(AttemptKind.REPLY, registration_result()), deadline_offset=0)
    replies = []
    assert await _SharedRpc(FakeClient(attempt)).run(registration_request(), replies.append)
    assert replies == [ErrorCode.UNAVAILABLE]

    def invalid_owner_callback(_):
        raise RuntimeError("synthetic owner fault")

    attempt = FakeAttempt(AttemptOutcome(AttemptKind.REPLY, registration_result()))
    assert not await _SharedRpc(FakeClient(attempt)).run(registration_request(), invalid_owner_callback)
    assert attempt.cleanup_joined


@pytest.mark.asyncio
async def test_malformed_register_reply_preserves_ambiguous_startup():
    """A local protocol failure is NOT an authenticated non-503 rejection."""
    lifecycle = RegistrationLifecycle(domain_id=DOMAIN, project_id="project", slot_id="slot",
                                      boot_nonce=NONCE)
    predecessor = registration_result(generation=0, boot_nonce=None, status="NEVER")
    client = FakeClient(FakeAttempt(AttemptOutcome(AttemptKind.REPLY, predecessor)))
    adapter = _SharedRpc(client)

    status = lifecycle.next_request()
    assert await adapter.run(status, lambda reply: lifecycle.apply(status, reply))
    lifecycle.joined(status, cleanup_joined=True)
    register = lifecycle.next_request()
    assert register.operation is Operation.REGISTER
    client.test_attempt = FakeAttempt(AttemptOutcome(AttemptKind.PROTOCOL_ERROR))
    joined = await adapter.run(register, lambda reply: lifecycle.apply(register, reply))
    lifecycle.joined(register, cleanup_joined=joined)
    lifecycle.begin_close()
    lifecycle.attest_close(submissions_stopped=True, lanes_settled=True)
    assert lifecycle.failed
    assert lifecycle.closure is RegistrationClosure.UNRESOLVED
    assert lifecycle.identity is None


@pytest.mark.asyncio
@pytest.mark.parametrize("hostname,cert", [("127.0.0.1", "valid"), ("localhost", "localhost")])
async def test_real_tls_registration_and_lane_routes(tls, hostname, cert):
    if hostname == "localhost" and sys.platform != "linux":
        pytest.skip("Real DNS attempt supported only on Linux")
    client_context, server_context = tls

    async def respond(received, writer):
        op = Operation(received.path)
        reply = registration_result() if op is Operation.REGISTRATION_STATUS else lane_result(op)
        writer.write(encoded_reply(reply))
        await writer.drain()

    async with endpoints(server_context(cert), respond) as (ports, seen):
        client = make_client(ports, client_context(cert), hostname=hostname)
        adapter = _SharedRpc(client)
        replies = []
        # No lane limit before authenticated registration; scope refusal occurs
        # before any network work and does not silently widen it.
        assert not await adapter.run(lane_request(), replies.append)
        assert replies == [ErrorCode.UNAVAILABLE]
        assert not seen
        assert await adapter.run(registration_request(), replies.append)
        assert replies[-1] == registration_result()
        adapter.set_lanes(replies[-1].fields["lanes"])
        assert await adapter.run(lane_request(), replies.append)
        assert replies[-1] == lane_result()
        assert await adapter.run(lane_request(Operation.CANCEL), replies.append)
        assert replies[-1] == lane_result(Operation.CANCEL)
        assert [item.endpoint for item in seen] == [1, 0, 2]
        assert all(item.headers[b"host"] == f"{hostname}:{ports[item.endpoint]}".encode() for item in seen)



@pytest.mark.asyncio
async def test_real_register_close_same_transport_and_trusted_lane_limit(tls):
    client_context, server_context = tls
    predecessor = registration_result(generation=0, boot_nonce=None, status="NEVER")
    registration = build_result(Operation.REGISTER, registration_result().fields)
    closed = build_result(Operation.CLOSE, registration_result(status="CLOSED").fields)
    responses = {
        Operation.REGISTRATION_STATUS: predecessor,
        Operation.REGISTER: registration,
        Operation.READ: build_result(Operation.READ, {
            "domain_id": DOMAIN, "slot_id": "slot", "generation": 1,
            "boot_nonce": NONCE, "registration_status": "ACTIVE",
            "lane": 1, "seq": 1, "state": "UNSEEN_NEXT",
            "wait_ms": None, "reason": None, "uncertain": False, "origin": None,
            "prior": {"seq": 0, "state": "INITIAL", "wait_ms": None,
                      "reason": None, "uncertain": False, "origin": None},
        }),
        Operation.CLOSE: closed,
    }

    async def respond(received, writer):
        writer.write(encoded_reply(responses[Operation(received.path)]))
        await writer.drain()

    async with endpoints(server_context(), respond) as (ports, seen):
        adapter = _SharedRpc(make_client(ports, client_context()))
        lifecycle = RegistrationLifecycle(domain_id=DOMAIN, project_id="project", slot_id="slot",
                                          boot_nonce=NONCE)

        async def issue(operation):
            request = lifecycle.next_request()
            assert request.operation is operation
            joined = await adapter.run(request, lambda reply: lifecycle.apply(request, reply))
            assert joined
            lifecycle.joined(request, cleanup_joined=joined)

        await issue(Operation.REGISTRATION_STATUS)
        assert lifecycle.identity is None and not lifecycle.registration_active
        await issue(Operation.REGISTER)
        assert lifecycle.identity is not None and lifecycle.registration_active
        adapter.set_lanes(lifecycle.identity.lanes)
        replies = []
        assert await adapter.run(lane_request(Operation.READ), replies.append)
        assert replies == [responses[Operation.READ]]
        # Synthetic owner proof: these are only READ operations, no local
        # work was submitted and no lane was charged by this test adapter.
        lifecycle.begin_close()
        lifecycle.attest_close(submissions_stopped=True, lanes_settled=True)
        await issue(Operation.CLOSE)
        assert lifecycle.closure is RegistrationClosure.CLOSED
        assert [item.path for item in seen] == [
            Operation.REGISTRATION_STATUS.value, Operation.REGISTER.value,
            Operation.READ.value, Operation.CLOSE.value,
        ]


@pytest.mark.asyncio
async def test_logical_timeout_during_real_cleanup_and_independent_lane(tls, monkeypatch):
    client_context, server_context = tls
    blocked = asyncio.Event()
    release = asyncio.Event()
    real_close = httpx.AsyncClient.aclose
    count = 0

    async def delayed_close(client):
        nonlocal count
        count += 1
        if count == 1:
            blocked.set()
            await release.wait()
        await real_close(client)

    async def respond(received, writer):
        if received.endpoint == 0:
            reply = lane_result()
        else:
            reply = lane_result(Operation.CANCEL, lane=2)
        writer.write(encoded_reply(reply))
        await writer.drain()

    monkeypatch.setattr(httpx.AsyncClient, "aclose", delayed_close)
    monkeypatch.setattr("pycompute_guard._coordinator_client.RPC_DEADLINE_SECONDS", 0.5)
    async with endpoints(server_context(), respond) as (ports, seen):
        client = make_client(ports, client_context())
        adapter = _SharedRpc(client)
        adapter.set_lanes(2)
        event = asyncio.Event()
        replies = []

        def emit(reply):
            replies.append(reply)
            event.set()

        task = asyncio.create_task(adapter.run(lane_request(), emit))
        try:
            await asyncio.wait_for(blocked.wait(), timeout=3)
            await asyncio.wait_for(event.wait(), timeout=3)
            assert replies == [ErrorCode.UNAVAILABLE]
            assert not task.done()
            # Reuse of the same real reservation must be refused, even with
            # logical failure already delivered; a different lane settles.
            other_replies = []
            assert not await adapter.run(lane_request(Operation.CANCEL), other_replies.append)
            assert other_replies == [ErrorCode.UNAVAILABLE]
            assert await adapter.run(lane_request(Operation.CANCEL, lane=2), other_replies.append)
            assert other_replies[-1] == lane_result(Operation.CANCEL, lane=2)
            assert len(seen) == 2
            # Repeat cancellation while cleanup is blocked; retained work
            # cannot be mistaken for a positive adapter completion.
            task.cancel()
            await asyncio.sleep(0)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
        finally:
            release.set()
            assert await asyncio.wait_for(task, timeout=3)
        assert replies == [ErrorCode.UNAVAILABLE]
        assert await adapter.run(lane_request(), replies.append)
        assert replies[-1] == lane_result()


@pytest.mark.asyncio
async def test_real_protocol_error_poison_and_cleanup_failure(tls, monkeypatch):
    client_context, server_context = tls

    async def malformed(received, writer):
        writer.write(encoded_reply(registration_result(slot_id="other")))
        await writer.drain()

    async with endpoints(server_context(), malformed) as (ports, seen):
        client = make_client(ports, client_context())
        adapter = _SharedRpc(client)
        replies = []
        assert not await adapter.run(registration_request(), replies.append)
        assert replies == [ErrorCode.UNAVAILABLE]
        assert len(seen) == 1

    real_close = httpx.AsyncClient.aclose

    async def failed_close(client):
        await real_close(client)
        raise OSError("synthetic cleanup fault")

    async def valid(received, writer):
        writer.write(encoded_reply(registration_result()))
        await writer.drain()

    monkeypatch.setattr(httpx.AsyncClient, "aclose", failed_close)
    async with endpoints(server_context(), valid) as (ports, seen):
        client = make_client(ports, client_context())
        adapter = _SharedRpc(client)
        replies = []
        assert not await adapter.run(registration_request(), replies.append)
        assert not await adapter.run(registration_request(), replies.append)
        assert replies == [ErrorCode.UNAVAILABLE] * 2
        assert len(seen) == 1
