"""Synthetic local TLS-only tests of the private, IPv4 RPC attempt."""
from __future__ import annotations

import asyncio
import shutil
import ssl
import subprocess
from contextlib import asynccontextmanager
from dataclasses import dataclass
from http import HTTPStatus
from http.cookiejar import Cookie, CookieJar
from urllib.request import Request as CookieRequest
from unittest.mock import patch

import httpx
import pytest

from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient, _DenyCookies
from pycompute_guard._coordinator_protocol import (
    ErrorCode,
    Operation,
    Role,
    build_request,
    build_result,
    encode_response,
    parse_request,
)
from pycompute_guard.errors import ConfigurationError, LifecycleError, UnavailableError

DOMAIN = "a" * 32
NONCE = "b" * 32
CREDENTIAL = b"c" * 64


@pytest.fixture(scope="module")
def tls(tmp_path_factory):
    if shutil.which("openssl") is None:
        pytest.skip("Requires the local OpenSSL fixture tool")
    directory = tmp_path_factory.mktemp("client-tls")
    config = directory / "req.cnf"
    config.write_text("[req]\ndistinguished_name=dn\n[dn]\n", encoding="ascii")

    def openssl(*args):
        subprocess.run(
            ["openssl", *args], cwd=directory, check=True, timeout=30,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL,
        )

    for name, san in (("valid", "IP:127.0.0.1"), ("wrong", "IP:127.0.0.2"),
                      ("cn-only", None), ("other", "IP:127.0.0.1")):
        # Synthetic self-signed deployment CA for each fixture. The client
        # always uses a fresh explicit trust context, never the system store.
        extras = [] if san is None else ["-addext", f"subjectAltName={san}"]
        openssl(
            "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-config", str(config), "-days", "2", "-subj", "/CN=127.0.0.1",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign",
            *extras, "-keyout", f"{name}.key", "-out", f"{name}.pem",
        )

    def client(name="valid"):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.hostname_checks_common_name = False
        context.load_verify_locations(cadata=(directory / f"{name}.pem").read_text("ascii"))
        return context

    def server(name="valid"):
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(str(directory / f"{name}.pem"), str(directory / f"{name}.key"))
        context.set_alpn_protocols(["http/1.1"])
        return context

    return client, server


def lane_request(operation=Operation.ACQUIRE, lane=1):
    fields = {"domain_id": DOMAIN, "generation": 1, "boot_nonce": NONCE, "lane": lane, "seq": 1}
    if operation == Operation.ACQUIRE:
        fields["wait_ms"] = 0
    elif operation == Operation.COMPLETE:
        fields["reason"] = "RETIRED"
    return build_request(operation, fields)


def registration_request():
    return build_request(Operation.REGISTRATION_STATUS, {"domain_id": DOMAIN})


def lane_result(operation=Operation.ACQUIRE, **changes):
    fields = {
        "domain_id": DOMAIN, "slot_id": "slot", "generation": 1, "boot_nonce": NONCE,
        "registration_status": "ACTIVE", "lane": 1, "seq": 1, "state": "GRANTED",
        "wait_ms": 0, "reason": None, "uncertain": False, "origin": None,
    }
    fields.update(changes)
    return build_result(operation, fields)


def registration_result(**changes):
    fields = {
        "domain_id": DOMAIN, "slot_id": "slot", "project_id": "project",
        "generation": 1, "boot_nonce": NONCE, "status": "ACTIVE", "lanes": 2,
    }
    fields.update(changes)
    return build_result(Operation.REGISTRATION_STATUS, fields)


def encoded_reply(result, *, extra=b"", omit=b"", body=None, status=None, version=b"HTTP/1.1"):
    code, original_body = encode_response(result)
    if status is not None:
        code = status
    if body is None:
        body = original_body
    headers = [
        b"Content-Length: " + str(len(body)).encode("ascii"),
        b"Content-Type: application/json", b"Connection: close", b"Cache-Control: no-store",
    ]
    if code == 401:
        headers += [b"WWW-Authenticate: Bearer"]
    if code == 405:
        headers += [b"Allow: POST"]
    head = version + b" " + str(code).encode("ascii") + b" " + HTTPStatus(code).phrase.encode("ascii") + b"\r\n"
    return head + b"".join(h + b"\r\n" for h in headers if not omit or not h.startswith(omit)) + extra + b"\r\n" + body


@dataclass
class Seen:
    endpoint: int
    path: str
    headers: dict[bytes, bytes]
    body: bytes


@asynccontextmanager
async def endpoints(context, responder):
    """Three ephemeral loopback listeners; join tracked synthetic handlers."""
    seen = []
    pending = set()
    listeners = []

    async def handle(endpoint, reader, writer):
        task = asyncio.current_task()
        pending.add(task)
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            line, *header_lines = head[:-4].split(b"\r\n")
            method, target, version = line.split(b" ")
            assert method == b"POST" and version == b"HTTP/1.1"
            headers = {}
            for value in header_lines:
                name, content = value.split(b": ", 1)
                assert name.lower() not in headers
                headers[name.lower()] = content
            request = Seen(endpoint, target.decode("ascii"), headers,
                           await reader.readexactly(int(headers[b"content-length"])))
            seen.append(request)
            await responder(request, writer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionError, ssl.SSLError):
                pass
            pending.discard(task)

    try:
        for i in range(3):
            def accepted(reader, writer, endpoint=i):
                asyncio.create_task(handle(endpoint, reader, writer))
            listeners.append(await asyncio.start_server(accepted, "127.0.0.1", 0, ssl=context))
        ports = tuple(listener.sockets[0].getsockname()[1] for listener in listeners)
        yield ports, seen
    finally:
        for listener in listeners:
            listener.close()
            await listener.wait_closed()
        for task in tuple(pending):
            task.cancel()
        await asyncio.gather(*tuple(pending), return_exceptions=True)


def make_client(ports, context, *, hostname="127.0.0.1", **changes):
    kwargs = {
        "acquire_url": f"https://{hostname}:{ports[0]}",
        "observe_url": f"https://{hostname}:{ports[1]}",
        "settlement_url": f"https://{hostname}:{ports[2]}",
        "ssl_context": context, "credential": CREDENTIAL,
        "role": Role.SLOT, "domain_id": DOMAIN, "slot_id": "slot", "project_id": "project",
    }
    kwargs.update(changes)
    return CoordinatorClient(**kwargs)


@pytest.mark.asyncio
async def test_fixed_one_attempt_fresh_client_cookie_policy_and_no_dns(tls, monkeypatch):
    client_context, server_context = tls

    async def respond(request, writer):
        operation = Operation(request.path)
        reply = registration_result() if operation == Operation.REGISTRATION_STATUS else lane_result(operation)
        writer.write(encoded_reply(reply))
        await writer.drain()

    # CookieJar policy and per-attempt client creation are inspected only in
    # tests, never replaced by a mock transport in the implementation.
    real_client = httpx.AsyncClient
    jars = []
    clients = []
    def checked_client(*args, **kwargs):
        assert kwargs["trust_env"] is False
        assert kwargs["follow_redirects"] is False
        assert kwargs["proxy"] is None
        assert kwargs["http1"] is True and kwargs["http2"] is False
        assert kwargs["limits"].max_connections == 1
        assert kwargs["limits"].max_keepalive_connections == 0
        jar = kwargs["cookies"]
        jars.append(jar)
        client = real_client(*args, **kwargs)
        clients.append(client)
        assert client.cookies.jar is jar
        return client

    # Invalid proxy values are never used, nor should ambient CA settings.
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.setenv(name, "http://127.0.0.1:1")
    monkeypatch.setenv("SSL_CERT_FILE", "/synthetic-missing-ca")
    async with endpoints(server_context(), respond) as (ports, seen):
        client = make_client(ports, client_context())
        with (
            patch("pycompute_guard._coordinator_client.httpx.AsyncClient", side_effect=checked_client),
            patch.object(asyncio.get_running_loop(), "getaddrinfo", side_effect=AssertionError("DNS was used")),
            patch("socket.getaddrinfo", side_effect=AssertionError("DNS was used")),
            patch("socket.gethostbyname", side_effect=AssertionError("DNS was used")),
        ):
            requests = [lane_request(), registration_request(), lane_request(Operation.CANCEL)] * 2
            for request in requests:
                attempt = client.attempt(request, lanes=2)
                outcome = await attempt.run()
                assert outcome.kind == AttemptKind.REPLY
                assert attempt.cleanup_joined
                assert outcome.reply.operation == request.operation
        assert len(seen) == len(jars) == len(clients) == 6
        assert len({id(jar) for jar in jars}) == 6
        assert all(not len(jar) for jar in jars)
        assert all(client.is_closed for client in clients)
        for received, request, listener in zip(seen, requests, [0, 1, 2] * 2):
            assert received.endpoint == listener
            assert received.path == request.operation.value
            assert parse_request(request.operation, received.body) == request
            assert received.headers == {
                b"host": f"127.0.0.1:{ports[listener]}".encode("ascii"),
                b"authorization": b"Bearer " + CREDENTIAL, b"accept": b"application/json",
                b"accept-encoding": b"identity", b"user-agent": b"pycompute-guard/1",
                b"content-type": b"application/json",
                b"content-length": str(len(received.body)).encode("ascii"),
                b"connection": b"close",
            }


@pytest.mark.asyncio
async def test_dns_refuses_before_attempt_and_insecure_context_rejected(tls):
    client, _ = tls
    with patch("socket.getaddrinfo", side_effect=AssertionError("DNS was used")):
        with pytest.raises(UnavailableError, match="DNS transport cleanup"):
            make_client((10001, 10002, 10003), client(), hostname="service.invalid")
    context = client()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    with pytest.raises(ConfigurationError):
        make_client((10001, 10002, 10003), context)


@pytest.mark.asyncio
@pytest.mark.parametrize("identity,trust", [("wrong", "wrong"), ("cn-only", "cn-only"), ("other", "valid")])
async def test_tls_verification_failure_never_sends_request(tls, identity, trust):
    client, server = tls
    async def respond(request, writer):
        raise AssertionError("TLS-invalid peer saw a request")
    async with endpoints(server(identity), respond) as (ports, seen):
        attempt = make_client(ports, client(trust)).attempt(registration_request())
        outcome = await attempt.run()
        assert outcome.kind == AttemptKind.UNAVAILABLE
        assert outcome.reply is None
        assert attempt.cleanup_joined
        assert seen == []


@pytest.mark.asyncio
async def test_error_codes_and_bad_response_shapes_and_no_cookie_propagation(tls):
    client, server = tls
    valid = registration_result()
    replies = [
        encoded_reply(ErrorCode.UNAUTHENTICATED),
        encoded_reply(ErrorCode.METHOD_NOT_ALLOWED),
        encoded_reply(ErrorCode.UNAVAILABLE),
        encoded_reply(ErrorCode.RATE_LIMITED),
        encoded_reply(valid, extra=b"Set-Cookie: synthetic=secret; Secure\r\n"),
        encoded_reply(valid, extra=b"Set-Cookie2: synthetic=secret; Version=1\r\n"),
        encoded_reply(valid, extra=b"Content-Encoding: gzip\r\n"),
        encoded_reply(valid, extra=b"Date: unexpected\r\n"),
        encoded_reply(valid, extra=b"Connection: close\r\n"),
        encoded_reply(valid, omit=b"Cache-Control"),
        encoded_reply(valid, version=b"HTTP/1.0"),
        encoded_reply(valid, status=307, extra=b"Location: https://127.0.0.1:1/\r\n"),
        encoded_reply(ErrorCode.DENIED, status=409),
        encoded_reply(valid, body=b"x" * 4097),
        encoded_reply(valid)[:-1],  # Declared length not satisfied.
        encoded_reply(valid, body=b'{"version":1,"version":1,"result":{}}'),
        encoded_reply(registration_result(slot_id="other")),
        encoded_reply(registration_result(project_id="other")),
        encoded_reply(registration_result(domain_id="c" * 32)),
        encoded_reply(registration_result(lanes=1)),
        encoded_reply(valid),
    ]
    sequence = iter(replies)
    jars = []
    real_client = httpx.AsyncClient
    def tracked(*args, **kwargs):
        jars.append(kwargs["cookies"])
        return real_client(*args, **kwargs)
    async def respond(request, writer):
        writer.write(next(sequence))
        await writer.drain()
    async with endpoints(server(), respond) as (ports, seen):
        rpc = make_client(ports, client())
        with patch("pycompute_guard._coordinator_client.httpx.AsyncClient", side_effect=tracked):
            for i in range(len(replies)):
                attempt = rpc.attempt(registration_request(), lanes=2)
                outcome = await attempt.run()
                assert attempt.cleanup_joined
                expected = (AttemptKind.REPLY if i < 4 or i == len(replies) - 1
                            else AttemptKind.PROTOCOL_ERROR)
                assert outcome.kind == expected, i
                if i < 4:
                    assert outcome.reply == (ErrorCode.UNAUTHENTICATED, ErrorCode.METHOD_NOT_ALLOWED,
                                             ErrorCode.UNAVAILABLE, ErrorCode.RATE_LIMITED)[i]
                elif expected != AttemptKind.REPLY:
                    assert outcome.reply is None
        assert not any(len(jar) for jar in jars)
        assert len(seen) == len(replies)
        assert all(b"cookie" not in item.headers for item in seen)


@pytest.mark.asyncio
async def test_absolute_deadline_slow_body_and_reservation(tls):
    client, server = tls
    # Each fragment arrives before inactivity timeout, but the full valid
    # response cannot be received by the logical 2 s deadline.
    prefix, body = encoded_reply(lane_result()).split(b"\r\n\r\n")
    async def respond(request, writer):
        if request.path == Operation.CANCEL.value:
            writer.write(encoded_reply(lane_result(Operation.CANCEL, lane=2)))
            await writer.drain()
            return
        writer.write(prefix + b"\r\n\r\n")
        await writer.drain()
        for chunk_start in range(0, len(body), 20):
            await asyncio.sleep(0.3)
            writer.write(body[chunk_start:chunk_start + 20])
            await writer.drain()
    async with endpoints(server(), respond) as (ports, seen):
        rpc = make_client(ports, client())
        attempt = rpc.attempt(lane_request(), lanes=2)
        with pytest.raises(LifecycleError):
            rpc.attempt(lane_request(Operation.CANCEL), lanes=2)
        # A different lane can reserve settlement independently.
        other = rpc.attempt(lane_request(Operation.CANCEL, lane=2), lanes=2)
        # It has its own logical deadline and no sockets until run.
        assert other.deadline >= attempt.deadline
        slow = asyncio.create_task(attempt.run())
        control = await asyncio.wait_for(other.run(), timeout=1)
        assert control.kind == AttemptKind.REPLY and other.cleanup_joined
        assert not slow.done()
        result = await asyncio.wait_for(slow, timeout=4.0)
        assert result.kind == AttemptKind.TIMEOUT
        assert result.reply is None
        assert attempt.cleanup_joined
        assert sorted(item.endpoint for item in seen) == [0, 2]
        with pytest.raises(LifecycleError):
            await attempt.run()
        # Cleanup joined, so the same reservation can be reused by the owner.
        rpc.attempt(lane_request(Operation.CANCEL), lanes=2)


@pytest.mark.asyncio
async def test_cancel_join_and_cleanup_error_poison(tls):
    client, server = tls
    request_seen = asyncio.Event()
    released = asyncio.Event()

    async def respond(request, writer):
        request_seen.set()
        await released.wait()
        writer.write(encoded_reply(registration_result()))
        await writer.drain()

    async with endpoints(server(), respond) as (ports, _):
        rpc = make_client(ports, client())
        attempt = rpc.attempt(registration_request())
        task = asyncio.create_task(attempt.run())
        await asyncio.wait_for(request_seen.wait(), timeout=2)
        task.cancel()
        await asyncio.sleep(0)
        assert not attempt.cleanup_joined
        assert not task.done()
        with pytest.raises(LifecycleError):
            rpc.attempt(registration_request())
        task.cancel()
        released.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert attempt.cleanup_joined
        assert attempt.outcome.kind == AttemptKind.CANCELLED

        # A test-only close fault after actual closure must never be reported
        # as a successful attempt/sample or release the reservation.
        real_close = httpx.AsyncClient.aclose
        async def damaged_close(client):
            await real_close(client)
            raise OSError("synthetic-close-failure-marker")
        with patch("pycompute_guard._coordinator_client.httpx.AsyncClient.aclose", damaged_close):
            failed = rpc.attempt(registration_request())
            outcome = await failed.run()
        assert outcome.kind == AttemptKind.CLEANUP_UNCONFIRMED
        assert outcome.reply is None
        assert not failed.cleanup_joined
        with pytest.raises(LifecycleError):
            rpc.attempt(registration_request())
        rpc.attempt(lane_request(), lanes=2)


@pytest.mark.asyncio
async def test_logical_timeout_visible_during_blocked_client_cleanup(tls):
    client, server = tls
    entered = asyncio.Event()
    release = asyncio.Event()
    real_close = httpx.AsyncClient.aclose
    async def delayed_close(client):
        entered.set()
        await release.wait()
        await real_close(client)
    async def respond(request, writer):
        writer.write(encoded_reply(registration_result()))
        await writer.drain()
    async with endpoints(server(), respond) as (ports, _):
        rpc = make_client(ports, client())
        with patch("pycompute_guard._coordinator_client.httpx.AsyncClient.aclose", delayed_close):
            attempt = rpc.attempt(registration_request())
            task = asyncio.create_task(attempt.run())
            try:
                await asyncio.wait_for(entered.wait(), timeout=2)
                await asyncio.sleep(max(0, attempt.deadline - asyncio.get_running_loop().time()) + .05)
                assert attempt.outcome.kind == AttemptKind.TIMEOUT
                assert not attempt.cleanup_joined and not task.done()
                with pytest.raises(LifecycleError):
                    rpc.attempt(registration_request())
            finally:
                release.set()
                outcome = await task
            assert outcome.kind == AttemptKind.TIMEOUT
            assert outcome.reply is None
            assert attempt.cleanup_joined


def test_cookie_policy_denies_return_even_if_programmatically_inserted():
    policy = _DenyCookies()
    jar = CookieJar(policy)
    cookie = Cookie(
        0, "synthetic", "secret", None, False, "127.0.0.1", False, False,
        "/", True, True, None, True, None, None, {},
    )
    request = CookieRequest("https://127.0.0.1:12345/v1/read")
    assert not policy.set_ok(cookie, request)
    assert not policy.return_ok(cookie, request)
    jar.set_cookie(cookie)
    jar.add_cookie_header(request)
    assert not request.has_header("Cookie")


@pytest.mark.asyncio
async def test_stalled_local_tls_handshake_phase_timeout_closes_tcp(tls):
    client, _ = tls
    peer_closed = asyncio.Event()
    accepted = 0
    server_task = None

    async def stall(reader, writer):
        nonlocal accepted, server_task
        server_task = asyncio.current_task()
        accepted += 1
        # Receive the synthetic TLS ClientHello but never respond. In the
        # tested backend a native phase timeout must close its underlying
        # TCP stream, rather than detach the pre-TLS connection.
        try:
            received = await reader.read(4096)
            assert received
            while await reader.read(4096):
                pass
            peer_closed.set()
        finally:
            writer.close()
            await writer.wait_closed()
    listener = await asyncio.start_server(stall, "127.0.0.1", 0)
    port = listener.sockets[0].getsockname()[1]
    other = (port + 1 if port != 65535 else port - 2,
             port - 1 if port > 1 else port + 2)
    try:
        rpc = make_client((other[0], port, other[1]), client())
        # Check cancellation by owner during the stalled handshake, not just
        # logical timeout. The shielded transport gets its finite phase
        # timeout and closes the local TCP connection.
        attempt = rpc.attempt(registration_request())
        task = asyncio.create_task(attempt.run())
        while not accepted:
            await asyncio.sleep(.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert attempt.cleanup_joined
        await asyncio.wait_for(peer_closed.wait(), timeout=1)
        assert accepted == 1
    finally:
        listener.close()
        await listener.wait_closed()
        if server_task is not None and not server_task.done():
            server_task.cancel()
        if server_task is not None:
            await asyncio.gather(server_task, return_exceptions=True)
