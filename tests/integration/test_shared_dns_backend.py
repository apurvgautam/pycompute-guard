"""Small real libc DNS-backend regression, only in an owned isolated container.

Run with Docker --network none, without host-network/privileged mode or /etc
bind mounts. Prepare /etc/resolv.conf *inside that disposable container* with
exactly these non-comment lines::

    nameserver 127.0.0.1
    options timeout:5 attempts:1 edns0

Use "hosts: files dns" in the container's nsswitch.conf, and set
PCG_TEST_ISOLATED_DNS=1 for this test. No forwarding or system resolver changes
are performed by the test itself. Its local UDP fixture serves one fixed
synthetic hostname, only A records, within a finite test plan. Test only
with synthetic credentials and ephemeral loopback TLS/SQLite service.

This is a sequential private client witness, not a maximum-lane, hybrid,
production backend latency, or native allocation bound. Samples are discrete
and can miss transient libc descriptors/allocations.
"""
from __future__ import annotations

import asyncio
import json
import os
import platform
import queue
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import threading
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from importlib.metadata import version
from pathlib import Path
from unittest.mock import patch

import pytest
import test_coordinator_service as service_fixture
from test_shared_dns_resources import _resources, _until

from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient
from pycompute_guard._coordinator_config import SharedConfig
from pycompute_guard._coordinator_protocol import Listener, Operation, Result, build_request
from pycompute_guard._coordinator_store import bootstrap_store
from pycompute_guard.errors import LifecycleError


_HOST = "pcg-backend.invalid"
_QUESTION = b"\x0bpcg-backend\x07invalid\0\0\x01\0\x01"
_IPS = tuple(f"127.0.0.{i}" for i in range(1, 34))
_PLAN_LIMIT = 6


def _require_isolated_dns():
    if os.environ.get("PCG_TEST_ISOLATED_DNS") != "1":
        pytest.skip("requires explicit owned --network none container opt-in")
    assert sys.platform == "linux" and Path("/.dockerenv").is_file()
    assert platform.libc_ver()[0] == "glibc" and shutil.which("openssl")
    import fcntl

    # Docker's Linux namespace can include inactive kernel fallback tunnel
    # interfaces even with --network none. No non-loopback interface may be UP.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        for _, name in socket.if_nameindex():
            flags = struct.unpack_from("H", fcntl.ioctl(
                sock, 0x8913, struct.pack("16s24x", name.encode("ascii")),
            ), 16)[0]  # Linux SIOCGIFFLAGS, IFF_UP
            assert bool(flags & 1) == (name == "lo"), "requires loopback-only active interfaces"
    assert all(row.split()[0] == "lo" for row in
               Path("/proc/net/route").read_text().splitlines()[1:] if row.strip())
    assert all(row.split()[-1] == "lo" for row in
               Path("/proc/net/ipv6_route").read_text().splitlines() if row.strip())

    def rows(path):
        return [row for line in Path(path).read_text().splitlines()
                if (row := line.split("#", 1)[0].split())]

    assert [row for row in rows("/etc/nsswitch.conf") if row[0] == "hosts:"] == [
        ["hosts:", "files", "dns"],
    ]
    assert not any(_HOST in [item.lower().rstrip(".") for item in row[1:]]
                   for row in rows("/etc/hosts"))
    assert rows("/etc/resolv.conf") == [
        ["nameserver", "127.0.0.1"], ["options", "timeout:5", "attempts:1", "edns0"],
    ]
    assert not any(key in os.environ for key in (
        "LOCALDOMAIN", "RES_OPTIONS", "HOSTALIASES", "LD_PRELOAD", "LD_AUDIT",
    ))
    assert not any(Path(path).exists() for path in (
        "/var/run/nscd/socket", "/run/nscd/socket", "/var/run/nscd/nscd.sock",
    ))
    assert all(Path(f"/proc/self/{name}").exists() for name in ("task", "fd", "status"))


@dataclass
class _Answer:
    count: int
    received: threading.Event = field(default_factory=threading.Event)
    released: threading.Event = field(default_factory=threading.Event)
    sent: threading.Event = field(default_factory=threading.Event)


class _LocalDns:
    """A closed, non-forwarding UDP fixture with no client or credential input."""

    def __init__(self):
        self.pending = queue.Queue(maxsize=1)
        self.plans = []
        self.stop = threading.Event()
        self.error = None

    def prepare(self, count, *, hold=False):
        assert len(self.plans) < _PLAN_LIMIT and count in (1, 32, 33)
        plan = _Answer(count)
        if not hold:
            plan.released.set()
        self.plans.append(plan)
        self.pending.put_nowait(plan)
        return plan

    def _serve(self, sock):
        try:
            while not self.stop.is_set():
                try:
                    request, peer = sock.recvfrom(1232)
                except TimeoutError:
                    continue
                # Only the one fixed glibc EDNS0 A question from loopback is
                # allowed; reject rather than respond to unexpected requests.
                txid, flags, questions, answer, authority, additional = struct.unpack_from(
                    "!6H", request,
                )
                assert peer[0] == "127.0.0.1"
                assert (flags, questions, answer, authority, additional) == (0x0100, 1, 0, 0, 1)
                end = 12 + len(_QUESTION)
                assert request[12:end] == _QUESTION and request[end:end + 3] == b"\0\0\x29"
                assert len(request) == end + 11 and request[-2:] == b"\0\0"
                plan = self.pending.get_nowait()
                plan.received.set()
                assert plan.released.wait(4), "bounded DNS fixture response hold expired"
                records = b"".join(
                    struct.pack("!HHHIH", 0xc00c, 1, 1, 0, 4) + socket.inet_aton(ip)
                    for ip in _IPS[:plan.count]
                )
                # Ordinary untruncated A answer. EDNS0 lets it exceed 512
                # bytes; no compression beyond pointer to the fixed question.
                opt = struct.pack("!BHHIH", 0, 41, 1232, 0, 0)
                response = (
                    struct.pack("!6H", txid, 0x8180, 1, plan.count, 0, 1)
                    + _QUESTION + records + opt
                )
                assert len(response) <= 1232
                sock.sendto(response, peer)
                plan.sent.set()
        except BaseException as error:
            self.error = error

    @contextmanager
    def running(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 53))
            sock.settimeout(.1)
            server = threading.Thread(target=self._serve, args=(sock,), name="fixture-local-dns")
            server.start()
            try:
                yield self
            finally:
                self.stop.set()
                for plan in self.plans:
                    plan.released.set()
                server.join(5)
                assert not server.is_alive()
                assert self.error is None, self.error
                assert self.pending.empty() and all(plan.sent.is_set() for plan in self.plans)


@pytest.fixture
def backend_service():
    _require_isolated_dns()
    fixture_type = service_fixture.LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        ext = fixture.root / "backend-leaf.ext"
        ext.write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            f"extendedKeyUsage=serverAuth\nsubjectAltName=DNS:{_HOST}\n", encoding="ascii",
        )
        subprocess.run(
            ["openssl", "x509", "-req", "-in", "server.csr", "-CA", "ca.pem",
             "-CAkey", "ca.key", "-set_serial", "2", "-days", "2", "-extfile", str(ext),
             "-out", "backend-server.pem"], cwd=fixture.root, check=True, timeout=30,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        authorities = {kind: f"{_HOST}:{port}" for kind, port in fixture.ports.items()}
        config = fixture.config = replace(fixture.config, transport=replace(
            fixture.config.transport, tls_cert_file=str(fixture.root / "backend-server.pem"),
            **{f"{kind.value}_authorities": (authority,) for kind, authority in authorities.items()},
        ))
        fixture.config_file.write_text(json.dumps(asdict(config)), encoding="ascii")
        bootstrap_store(config, fixture.policy)
        client = CoordinatorClient.from_shared_config(SharedConfig(
            **{f"{kind.value}_url": f"https://{authority}" for kind, authority in authorities.items()},
            domain_id=config.domain_id, project_id="project-a", slot_id="slot-a",
            credential_file=str(fixture.directory / "slot-a"), ca_file=str(fixture.ca),
        ), fixture.policy)
        yield fixture, client
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()


class _ObserveBackend:
    def __init__(self, port):
        self.port = port
        self.started = []
        self.returned = []
        self.joins = []
        self.connects = []
        self.tls = []
        self.samples = []

    def sample(self):
        self.samples.append(_resources())

    @contextmanager
    def installed(self):
        lookup, connect, connect_ex, join, wrap = (
            socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex,
            threading.Thread.join, ssl.SSLContext.wrap_bio,
        )

        def observed_lookup(host, port, family, kind, protocol, flags):
            assert (host, port, family, kind, protocol, flags) == (
                _HOST, self.port, socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP,
                socket.AI_NUMERICSERV,
            )
            worker = threading.current_thread()
            assert worker.name == "pcg-coordinator-resolver" and not worker.daemon
            self.started.append(worker)
            self.sample()
            rows = lookup(host, port, family, kind, protocol, flags)
            assert len(rows) in (1, 32, 33)
            assert set(row[4] for row in rows) == {(ip, port) for ip in _IPS[:len(rows)]}
            self.returned.append((worker, len(rows), rows[0][4]))
            self.sample()
            return rows

        def observed_join(worker, *args, **kwargs):
            result = join(worker, *args, **kwargs)
            if worker.name == "pcg-coordinator-resolver":
                assert not worker.is_alive()
                self.joins.append(worker)
            return result

        def recorded(method):
            def observed_connect(sock, address):
                worker, count, chosen = self.returned[-1]
                assert sock.family == socket.AF_INET and address == chosen == ("127.0.0.1", self.port)
                assert worker in self.joins and not worker.is_alive() and count <= 32
                self.connects.append(address)
                self.sample()
                try:
                    return method(sock, address)
                finally:
                    self.sample()
            return observed_connect

        def observed_tls(context, *args, **kwargs):
            assert kwargs.get("server_hostname") in (_HOST, _HOST.encode("ascii"))
            assert context.check_hostname and not context.hostname_checks_common_name
            assert context.verify_mode == ssl.CERT_REQUIRED
            self.tls.append(_HOST)
            return wrap(context, *args, **kwargs)

        def unexpected_dns(*args, **kwargs):
            raise AssertionError("unexpected second resolver API")

        with (
            patch("socket.getaddrinfo", observed_lookup),
            patch("socket.gethostbyname", unexpected_dns),
            patch("socket.gethostbyname_ex", unexpected_dns),
            patch.object(asyncio.get_running_loop(), "getaddrinfo", unexpected_dns),
            patch.object(socket.socket, "connect", recorded(connect)),
            patch.object(socket.socket, "connect_ex", recorded(connect_ex)),
            patch.object(threading.Thread, "join", observed_join),
            patch.object(ssl.SSLContext, "wrap_bio", observed_tls),
        ):
            yield

    def released(self, baseline, returned_counts):
        self.sample()
        current = self.samples[-1]
        assert (current.threads, current.fds, current.sockets) == (
            baseline.threads, baseline.fds, baseline.sockets,
        )
        assert [count for _, count, _ in self.returned] == returned_counts
        assert self.started == [worker for worker, _, _ in self.returned] == self.joins
        assert len(set(self.joins)) == len(returned_counts)
        assert all(not worker.is_alive() for worker in self.joins)

    def summary(self, baseline):
        # Finite regression allowances, not resource certification.
        peak = {name: max(getattr(sample, name) for sample in self.samples)
                for name in asdict(baseline)}
        assert peak["threads"] == baseline.threads + 1
        assert baseline.fds < peak["fds"] <= baseline.fds + 5
        assert baseline.sockets < peak["sockets"] <= baseline.sockets + 5
        assert peak["rss_kib"] <= baseline.rss_kib + 16 * 1024
        assert peak["hwm_kib"] <= baseline.hwm_kib + 16 * 1024
        return {"baseline": asdict(baseline), "sampled_peaks": peak,
                "last": asdict(self.samples[-1]), "samples": len(self.samples),
                "returned_rows": [count for _, count, _ in self.returned],
                "physical_joins": len(self.joins), "numeric_connects": len(self.connects),
                "verified_hostname_tls_calls": len(self.tls)}


@pytest.mark.asyncio
async def test_actual_local_dns_cardinality_and_backend_hold(backend_service, record_property):
    fixture, client = backend_service
    port = fixture.ports[Listener.OBSERVE]
    status = build_request(Operation.REGISTRATION_STATUS, {"domain_id": fixture.config.domain_id})

    async def call(expected):
        attempt = client.attempt(status, lanes=8)
        outcome = await attempt.run()
        assert attempt.cleanup_joined and not client._active and outcome.kind == expected
        if expected == AttemptKind.REPLY:
            assert isinstance(outcome.reply, Result) and outcome.reply.fields["status"] == "NEVER"

    with _LocalDns().running() as dns:
        # An occupied but not listening fixture-owned endpoint gives an actual
        # TCP refusal, not a mocked HTTPX outcome or an unowned target.
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", port))
            observer = _ObserveBackend(port)
            baseline = _resources()
            with observer.installed():
                dns.prepare(1)
                await call(AttemptKind.UNAVAILABLE)
                observer.released(baseline, [1])
                assert len(observer.connects) == 1 and not observer.tls
            refusal = observer.summary(baseline)

        process, stop, _, receiver, _ = fixture._start()
        observer = _ObserveBackend(port)
        baseline = _resources()
        counts = []
        holds = []
        async with asyncio.timeout(20):
            with observer.installed():
                for count, expected in ((32, AttemptKind.REPLY), (33, AttemptKind.UNAVAILABLE)):
                    dns.prepare(count)
                    await call(expected)
                    counts.append(count)
                    observer.released(baseline, counts)
                    assert len(observer.connects) == len(observer.tls) == 1

                for cancel in (False, True):
                    plan = dns.prepare(1, hold=True)
                    attempt = client.attempt(status, lanes=8)
                    run = asyncio.create_task(attempt.run())
                    loop = asyncio.get_running_loop()
                    start = loop.time()
                    try:
                        await _until(plan.received.is_set)
                        worker = observer.started[-1]
                        assert worker.is_alive() and not plan.sent.is_set()
                        assert len(observer.returned) == len(counts)
                        observer.sample()
                        assert observer.samples[-1].sockets > baseline.sockets
                        if cancel:
                            run.cancel()
                        await _until(lambda: attempt.outcome is not None)
                        assert attempt.outcome.kind == (
                            AttemptKind.CANCELLED if cancel else AttemptKind.TIMEOUT
                        )
                        if cancel:
                            run.cancel()
                            await asyncio.sleep(0)
                        else:
                            assert loop.time() >= attempt.deadline
                        # DNS request is received but not answered. The actual
                        # libc call has not returned; no observer-side barrier.
                        assert not plan.sent.is_set() and len(observer.returned) == len(counts)
                        assert worker.is_alive() and not run.done() and not attempt.cleanup_joined
                        with pytest.raises(LifecycleError):
                            client.attempt(status, lanes=8)
                        assert len(client._active) == 1
                        assert len(observer.connects) == len(observer.tls) == 1
                        logical_outcome_observed = loop.time()
                    finally:
                        release = loop.time()
                        plan.released.set()
                        if cancel:
                            with pytest.raises(asyncio.CancelledError):
                                await run
                        else:
                            assert (await run).kind == AttemptKind.TIMEOUT
                    # The send event may be scheduled just after libc receives
                    # the datagram. Observe both completed physical actions.
                    await _until(plan.sent.is_set)
                    assert not worker.is_alive() and attempt.cleanup_joined
                    assert not client._active
                    holds.append({
                        "outcome": attempt.outcome.kind.value,
                        "logical_observed_seconds": logical_outcome_observed - start,
                        "answer_released_seconds": release - start,
                        "release_minus_deadline_seconds": release - attempt.deadline,
                        "cleanup_observed_seconds": loop.time() - start,
                        "numeric_connects_after_release": len(observer.connects) - 1,
                    })
                    counts.append(1)
                    observer.released(baseline, counts)
                    assert len(observer.connects) == len(observer.tls) == 1

                dns.prepare(1)
                await call(AttemptKind.REPLY)
                observer.released(baseline, counts + [1])
                assert len(observer.connects) == len(observer.tls) == 2
        recovery = observer.summary(baseline)
        assert len(dns.plans) == _PLAN_LIMIT
        stop.set()
        fixture._report(process, receiver, "stopped")

    record_property("native_dns_backend_witness", json.dumps({
        "scope": "loopback-only deterministic UDP DNS; sequential private client; sampled own-process resources",
        "platform": platform.platform(), "libc": platform.libc_ver(),
        "python": platform.python_version(), "openssl": ssl.OPENSSL_VERSION,
        "dependencies": {name: version(name) for name in ("httpx", "httpcore", "anyio", "h11")},
        "refused_tcp": refusal, "cardinality_timeout_cancel_recovery": recovery,
        "backend_holds": holds,
    }, sort_keys=True))
