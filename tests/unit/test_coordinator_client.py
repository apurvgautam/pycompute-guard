"""Synthetic local TLS-only tests of the private IPv4/DNS RPC attempt."""
from __future__ import annotations

import asyncio
import os
import socket
import sys
import threading
import time
import shutil
import ssl
import subprocess
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass
from http import HTTPStatus
from http.cookiejar import Cookie, CookieJar
from urllib.request import Request as CookieRequest
from unittest.mock import patch

import httpx
import pytest

from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient, _DenyCookies
from pycompute_guard._coordinator_resolver import Resolver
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

    for name, san, cn in (
        ("valid", "IP:127.0.0.1", "127.0.0.1"),
        ("wrong", "IP:127.0.0.2", "127.0.0.1"),
        ("cn-only", None, "127.0.0.1"),
        ("other", "IP:127.0.0.1", "127.0.0.1"),
        ("dns", "DNS:service.invalid", "service.invalid"),
        ("dns-wrong", "DNS:other.invalid", "service.invalid"),
        ("dns-cn-only", None, "service.invalid"),
        ("dns-ip-only", "IP:127.0.0.1", "service.invalid"),
        ("localhost", "DNS:localhost", "localhost"),
    ):
        # Synthetic self-signed deployment CA for each fixture. The client
        # always uses a fresh explicit trust context, never the system store.
        extras = [] if san is None else ["-addext", f"subjectAltName={san}"]
        openssl(
            "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
            "-config", str(config), "-days", "2", "-subj", f"/CN={cn}",
            "-addext", "basicConstraints=critical,CA:TRUE",
            "-addext", "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign",
            *extras, "-keyout", f"{name}.key", "-out", f"{name}.pem",
        )

    # Expired synthetic DNS SAN leaf, signed by the local fixture CA.
    openssl("req", "-new", "-key", "dns.key", "-config", str(config),
            "-subj", "/CN=service.invalid", "-out", "expired-dns.csr")
    shutil.copyfile(directory / "dns.key", directory / "expired-dns.key")
    (directory / "index.txt").touch()
    (directory / "serial").write_text("1000\n", encoding="ascii")
    ca_config = directory / "ca.cnf"
    ca_config.write_text(
        "[ca]\ndefault_ca=test\n[test]\ndatabase=index.txt\n"
        "serial=serial\nnew_certs_dir=.\ndefault_md=sha256\npolicy=policy\n"
        "[policy]\ncommonName=supplied\n"
        "[leaf]\nbasicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:service.invalid\n",
        encoding="ascii",
    )
    openssl(
        "ca", "-batch", "-notext", "-config", str(ca_config),
        "-cert", "dns.pem", "-keyfile", "dns.key",
        "-in", "expired-dns.csr", "-out", "expired-dns.pem", "-extensions", "leaf",
        "-startdate", "20200101000000Z", "-enddate", "20200102000000Z",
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
async def endpoints(context, responder, *, bind_ports=(0, 0, 0)):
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
            listeners.append(await asyncio.start_server(accepted, "127.0.0.1", bind_ports[i], ssl=context))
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
async def test_dns_construction_pure_nonlinux_refusal_and_insecure_context_rejected(tls):
    client, _ = tls
    with patch("socket.getaddrinfo", side_effect=AssertionError("DNS was used")):
        if sys.platform == "linux":
            make_client((10001, 10002, 10003), client(), hostname="service.invalid")
        else:
            with pytest.raises(UnavailableError, match="requires Linux"):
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


linux_dns = pytest.mark.skipif(sys.platform != "linux", reason="Linux DNS candidate only")
DNS_HOST = "service.invalid"


def ipv4_rows(port, *addresses):
    return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (address, port))
            for address in addresses]


def checked_lookup(host, port, family, kind, protocol, flags):
    assert host == DNS_HOST
    assert type(port) is int
    assert (family, kind, protocol, flags) == (
        socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, socket.AI_NUMERICSERV,
    )
    worker = threading.current_thread()
    assert worker.name == "pcg-coordinator-resolver"
    assert worker.daemon is False
    return ipv4_rows(port, "127.0.0.1")


async def wait_for_condition(predicate, timeout=2.0):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.002)


@linux_dns
@pytest.mark.asyncio
async def test_dns_original_sni_and_host_all_routes_no_second_lookup_and_fresh_clients(tls, monkeypatch):
    client_context, server_context = tls
    seen_sni = []
    context = server_context("dns")
    context.set_servername_callback(lambda sock, name, context: seen_sni.append(name))
    lookups = []
    workers = []
    jars = []
    observed_requests = []
    real_client_send = httpx.AsyncClient.send
    real_client = httpx.AsyncClient

    def lookup(*args):
        lookups.append(args)
        workers.append(threading.current_thread())
        row = checked_lookup(*args)
        # Exactly the post-return cardinality cap; duplicate entries allowed,
        # but they must still produce one connection attempt.
        return row * 32

    async def tracked_send(client, request, **kwargs):
        assert not workers[-1].is_alive()
        assert request.url.host == "127.0.0.1"
        assert request.extensions["sni_hostname"] == DNS_HOST
        observed_requests.append(request)
        return await real_client_send(client, request, **kwargs)

    def tracked_client(*args, **kwargs):
        assert not workers[-1].is_alive()
        jars.append(kwargs["cookies"])
        return real_client(*args, **kwargs)

    async def respond(request, writer):
        operation = Operation(request.path)
        reply = registration_result() if operation == Operation.REGISTRATION_STATUS else lane_result(operation)
        # First attempt in each class sees a prohibited cookie; the next
        # fresh attempt must not send or retain it.
        extra = b"Set-Cookie: synthetic=secret; Secure\r\n" if len(observed_requests) <= 3 else b""
        writer.write(encoded_reply(reply, extra=extra))
        await writer.drain()

    for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        monkeypatch.setenv(key, "http://127.0.0.1:1")
    monkeypatch.setenv("SSL_CERT_FILE", "/synthetic-missing-ca")
    async with endpoints(context, respond) as (ports, seen):
        rpc = make_client(ports, client_context("dns"), hostname="SERVICE.INVALID")
        baseline_threads = len(os.listdir("/proc/self/task"))
        baseline_fds = len(os.listdir("/proc/self/fd"))
        with (
            patch("socket.getaddrinfo", side_effect=lookup),
            patch.object(asyncio.get_running_loop(), "getaddrinfo", side_effect=AssertionError("Second DNS")),
            patch.object(httpx.AsyncClient, "send", tracked_send),
            patch("pycompute_guard._coordinator_client.httpx.AsyncClient", side_effect=tracked_client),
        ):
            requests = [lane_request(), registration_request(), lane_request(Operation.CANCEL)] * 2
            for i, request in enumerate(requests):
                attempt = rpc.attempt(request, lanes=2)
                outcome = await attempt.run()
                assert attempt.cleanup_joined
                assert outcome.kind == (AttemptKind.PROTOCOL_ERROR if i < 3 else AttemptKind.REPLY)
                assert not workers[-1].is_alive()
                assert not len(jars[-1])
        assert len({id(worker) for worker in workers}) == 6
        assert [row[1] for row in lookups] == list(ports) * 2
        assert seen_sni == [DNS_HOST] * 6
        assert len(seen) == 6
        for received, request, listener in zip(seen, requests, [0, 1, 2] * 2):
            assert received.endpoint == listener
            assert received.headers[b"host"] == f"{DNS_HOST}:{ports[listener]}".encode()
            assert b"cookie" not in received.headers
            assert parse_request(request.operation, received.body) == request
        await wait_for_condition(lambda: len(os.listdir("/proc/self/fd")) <= baseline_fds)
        assert len(os.listdir("/proc/self/task")) == baseline_threads


@linux_dns
@pytest.mark.asyncio
async def test_actual_linux_localhost_resolver_and_default_port_authority(tls):
    client_context, server_context = tls
    calls = []
    workers = []
    original_lookup = socket.getaddrinfo
    context = server_context("localhost")
    sni = []
    context.set_servername_callback(lambda sock, name, context: sni.append(name))

    def lookup(*args):
        assert args == ("localhost", 443, socket.AF_INET, socket.SOCK_STREAM,
                        socket.IPPROTO_TCP, socket.AI_NUMERICSERV)
        calls.append(args)
        workers.append(threading.current_thread())
        return original_lookup(*args)

    async def respond(request, writer):
        writer.write(encoded_reply(registration_result()))
        await writer.drain()

    # Real libc/NSS lookup is only localhost from the isolated test namespace;
    # no external DNS service or target is used.
    try:
        async with endpoints(context, respond, bind_ports=(0, 443, 0)) as (ports, seen):
            with (
                patch("socket.getaddrinfo", side_effect=lookup),
                patch.object(asyncio.get_running_loop(), "getaddrinfo",
                             side_effect=AssertionError("Second DNS")),
            ):
                rpc = make_client(ports, client_context("localhost"), hostname="localhost")
                attempt = rpc.attempt(registration_request())
                result = await attempt.run()
                assert result.kind == AttemptKind.REPLY
                assert attempt.cleanup_joined
            assert len(calls) == 1 and not workers[0].is_alive()
            assert sni == ["localhost"]
            assert seen[0].headers[b"host"] == b"localhost:443"
    except OSError as exc:
        # Binding a privileged/default port can be unavailable outside the
        # isolated root-run Linux fixture; do not use an external endpoint.
        if exc.errno in (13, 98):
            pytest.skip("Local port 443 not available")
        raise


@linux_dns
@pytest.mark.asyncio
@pytest.mark.parametrize("identity,trust", [
    ("dns-ip-only", "dns-ip-only"), ("dns-cn-only", "dns-cn-only"),
    ("dns-wrong", "dns-wrong"), ("dns", "other"), ("expired-dns", "dns"),
])
async def test_dns_certificate_must_authenticate_original_host_not_ip(tls, identity, trust):
    client_context, server_context = tls

    async def respond(request, writer):
        raise AssertionError("Invalid DNS identity received a request")

    async with endpoints(server_context(identity), respond) as (ports, seen):
        with patch("socket.getaddrinfo", side_effect=checked_lookup) as lookup:
            rpc = make_client(ports, client_context(trust), hostname=DNS_HOST)
            attempt = rpc.attempt(registration_request())
            outcome = await attempt.run()
            assert lookup.call_count == 1
        assert outcome.kind == AttemptKind.UNAVAILABLE and outcome.reply is None
        assert attempt.cleanup_joined
        assert not seen


@linux_dns
@pytest.mark.asyncio
async def test_late_dns_lookup_retains_lane_independent_settlement_and_retries_fresh(tls):
    client_context, server_context = tls
    entered = threading.Event()
    release = threading.Event()
    threads = []
    calls = []

    async def respond(request, writer):
        operation = Operation(request.path)
        writer.write(encoded_reply(lane_result(operation, lane=2 if operation == Operation.CANCEL else 1)))
        await writer.drain()

    async with endpoints(server_context("dns"), respond) as (ports, seen):
        baseline_threads = len(os.listdir("/proc/self/task"))
        rpc = make_client(ports, client_context("dns"), hostname=DNS_HOST)

        def lookup(*args):
            calls.append(args)
            threads.append(threading.current_thread())
            result = checked_lookup(*args)
            if args[1] == ports[0] and not release.is_set():
                entered.set()
                assert release.wait(10), "Resolver fixture was not released"
            return result

        with patch("socket.getaddrinfo", side_effect=lookup):
            request = lane_request()
            attempt = rpc.attempt(request, lanes=2)
            task = asyncio.create_task(attempt.run())
            try:
                await wait_for_condition(entered.is_set)
                assert not attempt.cleanup_joined
                assert len(os.listdir("/proc/self/task")) == baseline_threads + 1
                # Another lane's independently reserved settlement finishes
                # while the acquire's thread is physically blocked.
                other = rpc.attempt(lane_request(Operation.CANCEL, lane=2), lanes=2)
                assert (await other.run()).kind == AttemptKind.REPLY
                assert other.cleanup_joined
                await wait_for_condition(lambda: attempt.outcome is not None, timeout=3)
                assert attempt.outcome.kind == AttemptKind.TIMEOUT
                assert not attempt.cleanup_joined and not task.done()
                assert threads[0].is_alive()
                assert [item.endpoint for item in seen] == [2]
                with pytest.raises(LifecycleError):
                    rpc.attempt(request, lanes=2)
                assert len(calls) == 2
            finally:
                release.set()
                result = await task
            assert result.kind == AttemptKind.TIMEOUT and result.reply is None
            assert attempt.cleanup_joined
            assert not threads[0].is_alive()
            # Same authorized logical identity may reconcile only after true
            # cleanup. Resolution is fresh, not cached from the late result.
            retry = rpc.attempt(request, lanes=2)
            assert (await retry.run()).kind == AttemptKind.REPLY
            assert retry.cleanup_joined
        assert [item.endpoint for item in seen] == [2, 0]
        assert len(calls) == 3
        assert len(os.listdir("/proc/self/task")) == baseline_threads


@linux_dns
@pytest.mark.asyncio
async def test_notification_is_not_thread_exit_repeated_owner_cancel_still_joins(tls):
    client_context, server_context = tls
    loop = asyncio.get_running_loop()
    original_notify = loop.call_soon_threadsafe
    notified = threading.Event()
    release = threading.Event()
    workers = []

    def notify(callback, *args, **kwargs):
        handle = original_notify(callback, *args, **kwargs)
        worker = threading.current_thread()
        if worker.name == "pcg-coordinator-resolver":
            workers.append(worker)
            notified.set()
            assert release.wait(10), "Resolver fixture was not released"
        return handle

    async def respond(request, writer):
        raise AssertionError("Cancelled lookup started HTTPS")

    async with endpoints(server_context("dns"), respond) as (ports, seen):
        rpc = make_client(ports, client_context("dns"), hostname=DNS_HOST)
        with (
            patch("socket.getaddrinfo", side_effect=checked_lookup) as lookup,
            patch.object(loop, "call_soon_threadsafe", side_effect=notify),
        ):
            attempt = rpc.attempt(registration_request())
            task = asyncio.create_task(attempt.run())
            try:
                await wait_for_condition(notified.is_set)
                await wait_for_condition(lambda: attempt._resolver._complete.done())
                assert workers[0].is_alive()
                task.cancel()
                await asyncio.sleep(0)
                task.cancel()
                await wait_for_condition(lambda: attempt.outcome is not None)
                assert attempt.outcome.kind == AttemptKind.CANCELLED
                assert not attempt.cleanup_joined and not task.done()
                assert not seen and workers[0].is_alive()
                with pytest.raises(LifecycleError):
                    rpc.attempt(registration_request())
                assert lookup.call_count == 1
            finally:
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert attempt.cleanup_joined and not workers[0].is_alive()


@linux_dns
@pytest.mark.asyncio
async def test_deadline_before_helper_start_and_after_physical_join_precludes_https(tls, monkeypatch):
    client_context, server_context = tls
    async def respond(request, writer):
        raise AssertionError("Late attempt started HTTPS")
    async with endpoints(server_context("dns"), respond) as (ports, seen):
        rpc = make_client(ports, client_context("dns"), hostname=DNS_HOST)
        monkeypatch.setattr("pycompute_guard._coordinator_client.RPC_DEADLINE_SECONDS", .1)
        with patch("socket.getaddrinfo", side_effect=checked_lookup) as lookup:
            expired = rpc.attempt(registration_request())
            await asyncio.sleep(.12)
            assert (await expired.run()).kind == AttemptKind.TIMEOUT and expired.cleanup_joined
            assert lookup.call_count == 0

            original_init = Resolver.__init__
            def slow_constructor(self, *args):
                original_init(self, *args)
                time.sleep(.12)
            with patch.object(Resolver, "__init__", slow_constructor):
                before_start = rpc.attempt(registration_request())
                assert (await before_start.run()).kind == AttemptKind.TIMEOUT
                assert before_start.cleanup_joined
                assert lookup.call_count == 0

            original_resolve = Resolver.resolve
            ready = asyncio.Event()
            release = asyncio.Event()
            async def paused_after_join(self):
                result = await original_resolve(self)
                assert self.cleanup_joined
                ready.set()
                await release.wait()
                return result
            monkeypatch.setattr("pycompute_guard._coordinator_client.RPC_DEADLINE_SECONDS", .3)
            with patch.object(Resolver, "resolve", paused_after_join):
                after_join = rpc.attempt(registration_request())
                task = asyncio.create_task(after_join.run())
                try:
                    await asyncio.wait_for(ready.wait(), timeout=1)
                    await wait_for_condition(lambda: after_join.outcome is not None)
                    assert after_join.outcome.kind == AttemptKind.TIMEOUT
                    assert not after_join.cleanup_joined
                    assert lookup.call_count == 1
                finally:
                    release.set()
                    result = await task
                assert result.kind == AttemptKind.TIMEOUT and after_join.cleanup_joined
        assert not seen


@linux_dns
@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["start", "notify", "join", "unexpected"])
async def test_resolver_ownership_faults_poison_reservation(tls, fault):
    client_context, server_context = tls
    workers = []
    async def respond(request, writer):
        raise AssertionError("Unconfirmed resolver ownership started HTTP")
    async with endpoints(server_context("dns"), respond) as (ports, seen):
        rpc = make_client(ports, client_context("dns"), hostname=DNS_HOST)
        marker = "synthetic-sensitive-resolver-error"

        def lookup(*args):
            workers.append(threading.current_thread())
            if fault == "unexpected":
                raise RuntimeError(marker)
            return checked_lookup(*args)

        def boom(*args, **kwargs):
            raise OSError(marker)

        if fault == "start":
            failure = patch.object(threading.Thread, "start", boom)
        elif fault == "join":
            failure = patch.object(threading.Thread, "join", boom)
        elif fault == "notify":
            failure = patch.object(asyncio.get_running_loop(), "call_soon_threadsafe", boom)
        else:
            failure = nullcontext()
        with patch("socket.getaddrinfo", side_effect=lookup), failure:
            attempt = rpc.attempt(registration_request())
            result = await attempt.run()
        assert result.kind == AttemptKind.CLEANUP_UNCONFIRMED
        assert result.reply is None and marker not in repr(result)
        assert not attempt.cleanup_joined
        assert not seen
        assert all(not worker.is_alive() for worker in workers)
        with pytest.raises(LifecycleError):
            rpc.attempt(registration_request())


@linux_dns
@pytest.mark.asyncio
@pytest.mark.parametrize("kind", [
    "gaierror", "empty", "overcap", "wrong-port", "wrong-family",
    "wrong-kind", "wrong-proto", "noncanonical", "malformed", "bad-second-row",
])
async def test_invalid_lookup_result_no_http_but_ordinary_failure_joined(tls, kind):
    client_context, _ = tls
    workers = []
    def lookup(*args):
        workers.append(threading.current_thread())
        row = checked_lookup(*args)[0]
        port = args[1]
        if kind == "gaierror":
            raise socket.gaierror(socket.EAI_NONAME, "synthetic-sensitive-nxdomain")
        return {
            "empty": [],
            "overcap": [row] * 33,
            "wrong-port": ipv4_rows(port + 1, "127.0.0.1"),
            "wrong-family": [(socket.AF_INET6, *row[1:])],
            "wrong-kind": [(row[0], socket.SOCK_DGRAM, *row[2:])],
            "wrong-proto": [(row[0], row[1], socket.IPPROTO_UDP, *row[3:])],
            "noncanonical": ipv4_rows(port, "127.000.0.1"),
            "malformed": [("unexpected",)],
            "bad-second-row": [row, *ipv4_rows(port, "::1")],
        }[kind]

    rpc = make_client((10001, 10002, 10003), client_context("dns"), hostname=DNS_HOST)
    with (
        patch("socket.getaddrinfo", side_effect=lookup) as resolve,
        patch("pycompute_guard._coordinator_client.httpx.AsyncClient",
              side_effect=AssertionError("Resolver failure attempted HTTP")) as http_client,
    ):
        attempt = rpc.attempt(registration_request())
        result = await attempt.run()
        assert resolve.call_count == 1
        http_client.assert_not_called()
    assert attempt.cleanup_joined and result.kind == AttemptKind.UNAVAILABLE
    assert result.reply is None and not workers[0].is_alive()
    rpc.attempt(registration_request())


@linux_dns
@pytest.mark.asyncio
async def test_dns_first_address_only_no_connection_fallback(tls):
    client_context, server_context = tls
    addresses = []
    loop = asyncio.get_running_loop()
    original_connect = loop.create_connection

    async def connect(*args, **kwargs):
        addresses.append((args[1], args[2]))
        return await original_connect(*args, **kwargs)

    async def respond(request, writer):
        raise AssertionError("Second address attempted")
    async with endpoints(server_context("dns"), respond) as (ports, seen):
        def lookup(*args):
            checked_lookup(*args)
            return ipv4_rows(args[1], "127.0.0.2", "127.0.0.1")
        rpc = make_client(ports, client_context("dns"), hostname=DNS_HOST)
        with (
            patch("socket.getaddrinfo", side_effect=lookup) as resolve,
            patch.object(loop, "create_connection", side_effect=connect),
        ):
            attempt = rpc.attempt(registration_request())
            result = await attempt.run()
        assert result.kind == AttemptKind.UNAVAILABLE and attempt.cleanup_joined
        assert addresses == [("127.0.0.2", ports[1])]
        assert resolve.call_count == 1 and not seen


@linux_dns
@pytest.mark.asyncio
async def test_pending_wrapper_cancel_after_join_blocks_client_creation(tls):
    client_context, _ = tls
    rpc = make_client((10001, 10002, 10003), client_context("dns"), hostname=DNS_HOST)
    resolve = Resolver.resolve
    task = None

    async def cancel_at_join(self):
        result = await resolve(self)
        assert self.cleanup_joined
        # The exchange returns from its resolver in this loop turn before
        # the wrapper has processed the cancellation exception.
        assert task is not None
        task.cancel()
        return result

    with (
        patch("socket.getaddrinfo", side_effect=checked_lookup) as lookup,
        patch.object(Resolver, "resolve", cancel_at_join),
        patch("pycompute_guard._coordinator_client.httpx.AsyncClient",
              side_effect=AssertionError("Cancelled attempt created HTTP client")) as http_client,
    ):
        attempt = rpc.attempt(registration_request())
        task = asyncio.create_task(attempt.run())
        with pytest.raises(asyncio.CancelledError):
            await task
        assert lookup.call_count == 1
        http_client.assert_not_called()
    assert attempt.cleanup_joined
    assert attempt.outcome.kind == AttemptKind.CANCELLED
