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

The historical Guard witness uses two configured workers and 64 enrolled lanes
through a private test seam;
the private capacity case separately supplies the transport its enrolled lane
limit. Neither certifies a 64-worker deployment, hybrid, production latency,
or native allocation bounds. Discrete samples may miss transient libc
descriptors/allocations.
"""
from __future__ import annotations

import asyncio
import json
import multiprocessing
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
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field, replace
from importlib.metadata import version
from pathlib import Path
from unittest.mock import patch

import pytest
import test_coordinator_service as service_fixture
from test_shared_dns_resources import _resources, _until
from test_shared_guard_service import _blocking_work

from pycompute_guard import ComputeGuard, GuardConfig, UnavailableError

from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient
from pycompute_guard._coordinator_config import SharedConfig
from pycompute_guard._coordinator_protocol import Listener, Operation, Result, WireError, build_request
from pycompute_guard._coordinator_store import bootstrap_store, open_store
from pycompute_guard.errors import LifecycleError
from pycompute_guard._scheduler import _RetirementProof


_HOST = "pcg-backend.invalid"
_QUESTION = b"\x0bpcg-backend\x07invalid\0\0\x01\0\x01"
_IPS = tuple(f"127.0.0.{i}" for i in range(1, 34))
_PLAN_LIMIT = 6
_CAPACITY_LANES = 64
_CAPACITY_RESERVATIONS = _CAPACITY_LANES + 1
_CAPACITY_PLANS = _CAPACITY_RESERVATIONS + 5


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

    def __init__(self, *, capacity=False, guard=False):
        assert not (capacity and guard)
        self.guard = guard
        self.reservations = 3 if guard else (_CAPACITY_RESERVATIONS if capacity else 1)
        self.plan_limit = (2 * _CAPACITY_LANES + 24 if guard else
                           (_CAPACITY_PLANS if capacity else _PLAN_LIMIT))
        self.pending = queue.Queue(maxsize=self.reservations)
        self.plans = []
        self.stop = threading.Event()
        self.error = None

    def prepare(self, count, *, hold=False):
        assert len(self.plans) < self.plan_limit and count in (1, 32, 33)
        plan = _Answer(count)
        if not hold:
            plan.released.set()
        self.plans.append(plan)
        self.pending.put_nowait(plan)
        return plan

    def _serve(self, sock):
        try:
            # Retain at most the fixture's fixed number of pending replies.
            # Continue receiving while a held datagram awaits release so the
            # separate available-lane call can settle independently.
            held = []
            while not self.stop.is_set():
                unreleased = []
                for plan, response, peer, deadline in held:
                    if plan.released.is_set():
                        sock.sendto(response, peer)
                        plan.sent.set()
                    else:
                        assert time.monotonic() < deadline, "bounded DNS fixture response hold expired"
                        unreleased.append((plan, response, peer, deadline))
                held = unreleased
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
                try:
                    plan = self.pending.get_nowait()
                except queue.Empty:
                    # Public owner reconciliation issues a bounded scan of idle
                    # enrolled lanes; respond once per real request rather than
                    # predicting the order of its independent lifecycle lane.
                    assert self.guard and len(self.plans) < self.plan_limit
                    plan = _Answer(1)
                    plan.released.set()
                    self.plans.append(plan)
                plan.received.set()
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
                assert len(held) < self.reservations
                held.append((plan, response, peer, time.monotonic() + 4))
        except BaseException as error:
            self.error = error

    @contextmanager
    def running(self):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 53))
            sock.settimeout(.01)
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
def backend_service(request):
    _require_isolated_dns()
    enrolled_lanes = getattr(request, "param", 8)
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
        projects = tuple(replace(project, slots=(replace(project.slots[0], lanes=enrolled_lanes),))
                         if project.id == "project-a" else project for project in fixture.config.projects)
        config = fixture.config = replace(fixture.config, projects=projects, transport=replace(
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
    def __init__(self, port, *, sample_lookup=True):
        self.ports = {port} if isinstance(port, int) else set(port)
        self.sample_lookup = sample_lookup
        self.started = []
        self.returned = []
        self.joins = []
        self.connects = []
        self.tls = []
        self.samples = []
        self.connected_workers = []

    def sample(self):
        self.samples.append(_resources())

    @contextmanager
    def installed(self):
        lookup, connect, connect_ex, join, wrap = (
            socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex,
            threading.Thread.join, ssl.SSLContext.wrap_bio,
        )

        def observed_lookup(host, port, family, kind, protocol, flags):
            assert port in self.ports
            assert (host, family, kind, protocol, flags) == (
                _HOST, socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP,
                socket.AI_NUMERICSERV,
            )
            worker = threading.current_thread()
            assert worker.name == "pcg-coordinator-resolver" and not worker.daemon
            self.started.append(worker)
            if self.sample_lookup:
                self.sample()
            rows = lookup(host, port, family, kind, protocol, flags)
            assert len(rows) in (1, 32, 33)
            assert set(row[4] for row in rows) == {(ip, port) for ip in _IPS[:len(rows)]}
            self.returned.append((worker, len(rows), rows[0][4]))
            if self.sample_lookup:
                self.sample()
            return rows

        # Each exchange runs in its own task. Its actual resolver join sets
        # this test-only observation; asyncio's connect child inherits it.
        # Unlike a global last-returned row, it distinguishes simultaneous
        # owner-authorized attempts on the same listener.
        joined_worker = ContextVar("backend_joined_worker", default=None)

        def observed_join(worker, *args, **kwargs):
            result = join(worker, *args, **kwargs)
            if worker.name == "pcg-coordinator-resolver":
                assert not worker.is_alive()
                self.joins.append(worker)
                joined_worker.set(worker)
            return result

        def recorded(method):
            def observed_connect(sock, address):
                worker, count, chosen = next(row for row in self.returned if row[0] is joined_worker.get())
                assert sock.family == socket.AF_INET and address == chosen
                assert address[0] == "127.0.0.1" and address[1] in self.ports
                assert worker in self.joins and not worker.is_alive() and count <= 32
                self.connects.append(address)
                self.connected_workers.append(worker)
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


@pytest.mark.parametrize("backend_service", [_CAPACITY_LANES], indirect=True)
@pytest.mark.asyncio
async def test_actual_local_dns_private_reservations(backend_service, record_property):
    fixture, client = backend_service
    lanes = next(slot.lanes for project in fixture.config.projects for slot in project.slots
                 if slot.id == "slot-a")
    assert lanes == _CAPACITY_LANES
    domain = {"domain_id": fixture.config.domain_id}
    lane_fields = {**domain, "generation": 1, "boot_nonce": "b" * 32, "seq": 1}
    status = build_request(Operation.REGISTRATION_STATUS, domain)
    read_requests = [build_request(Operation.READ, {**lane_fields, "lane": lane})
                     for lane in range(1, lanes + 1)]

    async def call(request):
        dns.prepare(1)
        attempt = client.attempt(request, lanes=lanes)
        outcome = await attempt.run()
        assert attempt.cleanup_joined and outcome.kind == AttemptKind.REPLY
        assert isinstance(outcome.reply, Result)
        return outcome.reply.fields

    def assert_drained():
        observer.sample()
        current = observer.samples[-1]
        assert (current.threads, current.fds, current.sockets) == (
            baseline.threads, baseline.fds, baseline.sockets,
        )
        assert not client._active
        assert len(observer.started) == len(observer.returned) == len(observer.joins)
        assert set(observer.started) == set(observer.joins) == {
            worker for worker, _, _ in observer.returned
        }
        assert len(set(observer.joins)) == len(observer.joins)
        assert all(not worker.is_alive() for worker in observer.joins)

    def assert_refused(requests):
        # The client validates the supplied trusted enrollment bound and refuses
        # duplicate lane/lifecycle reservations, rather than owning guard admission.
        active = dict(client._active)
        starts = len(observer.started)
        for request in requests:
            with pytest.raises(LifecycleError):
                client.attempt(request, lanes=lanes)
        with pytest.raises(WireError):
            build_request(Operation.READ, {**lane_fields, "lane": lanes + 1})
        assert client._active == active and len(observer.started) == starts

    with _LocalDns(capacity=True).running() as dns:
        process, stop, _, receiver, _ = fixture._start()
        observer = _ObserveBackend(fixture.ports.values(), sample_lookup=False)
        baseline = _resources()
        async with asyncio.timeout(20):
            with observer.installed():
                registered = await call(build_request(Operation.REGISTER, {
                    **domain, "expected_generation": 0, "boot_nonce": lane_fields["boot_nonce"],
                }))
                assert registered["status"] == "ACTIVE" and registered["lanes"] == lanes
                assert registered["generation"] == lane_fields["generation"]
                assert_drained()

                # Saturate only the actual private transport reservation space:
                # one numeric lane each and one lifecycle reservation. No real
                # guard executor, jobs, parallel admissions, or load generator.
                requests = [*read_requests, status]
                plans = [dns.prepare(1, hold=True) for _ in requests]
                attempts = [client.attempt(request, lanes=lanes) for request in requests]
                assert set(client._active) == {*range(1, lanes + 1), None}
                assert_refused(requests)
                # No helper starts merely by reserving or refusing an attempt.
                assert len(observer.started) == 1
                assert not any(plan.received.is_set() for plan in plans)
                runs = [asyncio.create_task(attempt.run()) for attempt in attempts]
                try:
                    await _until(lambda: all(plan.received.is_set() for plan in plans))
                    workers = observer.started[1:]
                    assert len(workers) == _CAPACITY_RESERVATIONS
                    assert all(worker.is_alive() for worker in workers)
                    assert len(observer.returned) == len(observer.joins) == len(observer.connects) == 1
                    observer.sample()
                    pending = observer.samples[-1]
                    assert pending.threads == baseline.threads + _CAPACITY_RESERVATIONS
                    assert pending.sockets >= baseline.sockets + _CAPACITY_RESERVATIONS

                    await _until(lambda: all(attempt.outcome is not None for attempt in attempts))
                    assert all(attempt.outcome.kind == AttemptKind.TIMEOUT for attempt in attempts)
                    assert not any(plan.sent.is_set() for plan in plans)
                    assert all(worker.is_alive() for worker in workers)
                    assert not any(attempt.cleanup_joined for attempt in attempts)
                    assert not any(run.done() for run in runs)
                    assert len(observer.returned) == len(observer.joins) == len(observer.connects) == 1
                    assert len(client._active) == _CAPACITY_RESERVATIONS
                    assert_refused(requests)
                    observer.sample()
                finally:
                    for plan in plans:
                        plan.released.set()
                    outcomes = await asyncio.gather(*runs, return_exceptions=True)
                assert all(outcome.kind == AttemptKind.TIMEOUT for outcome in outcomes)
                assert all(attempt.cleanup_joined for attempt in attempts)
                await _until(lambda: all(plan.sent.is_set() for plan in plans))
                assert len(observer.connects) == len(observer.tls) == 1
                assert_drained()
                assert len(observer.joins) == _CAPACITY_RESERVATIONS + 1

                # Separate lower-occupancy wave: genuine settlement via an
                # available lane while a lifecycle attempt remains in libc.
                lane = {**lane_fields, "lane": lanes}
                assert (await call(build_request(Operation.ACQUIRE, {
                    **lane, "wait_ms": 0,
                })))["state"] == "GRANTED"
                assert_drained()
                plan = dns.prepare(1, hold=True)
                held = client.attempt(status, lanes=lanes)
                run = asyncio.create_task(held.run())
                try:
                    await _until(plan.received.is_set)
                    worker = observer.started[-1]
                    run.cancel()
                    await _until(lambda: held.outcome is not None)
                    assert held.outcome.kind == AttemptKind.CANCELLED
                    assert not held.cleanup_joined and not run.done() and worker.is_alive()
                    assert_refused([status])
                    assert (await call(build_request(Operation.COMPLETE, {
                        **lane, "reason": "NOT_SUBMITTED",
                    })))["state"] == "SETTLED"
                    assert worker.is_alive() and not held.cleanup_joined and not run.done()
                    assert not plan.sent.is_set() and worker not in observer.joins
                    assert set(client._active) == {None}
                    assert_refused([status])
                    observer.sample()
                finally:
                    plan.released.set()
                    with pytest.raises(asyncio.CancelledError):
                        await run
                await _until(plan.sent.is_set)
                assert held.cleanup_joined
                assert_drained()
                # The same lifecycle reservation can now be used with fresh
                # DNS resolution and authenticated HTTPS to the real service.
                assert (await call(status))["status"] == "ACTIVE"
                assert_drained()
                assert observer.connects == [("127.0.0.1", fixture.ports[kind])
                                            for kind in (Listener.OBSERVE, Listener.ACQUIRE,
                                                         Listener.SETTLEMENT, Listener.OBSERVE)]
                assert len(observer.tls) == 4

        assert len(dns.plans) == _CAPACITY_PLANS == len(observer.joins)
        assert all(count == 1 for _, count, _ in observer.returned)
        peak = {name: max(getattr(sample, name) for sample in observer.samples)
                for name in asdict(baseline)}
        assert peak["threads"] == baseline.threads + _CAPACITY_RESERVATIONS
        assert baseline.fds < peak["fds"] <= baseline.fds + _CAPACITY_RESERVATIONS + 5
        assert baseline.sockets < peak["sockets"] <= baseline.sockets + _CAPACITY_RESERVATIONS + 5
        # Loose regression ceilings, not certification of native allocations.
        assert peak["rss_kib"] <= baseline.rss_kib + 64 * 1024
        assert peak["hwm_kib"] <= baseline.hwm_kib + 64 * 1024
        stop.set()
        fixture._report(process, receiver, "stopped")

    record_property("native_dns_private_reservation_witness", json.dumps({
        "scope": "private transport only; authoritative 64-lane enrollment supplied by fixture; "
                 "loopback-only DNS, no actual guard workers; discrete own-process resource samples",
        "platform": platform.platform(), "libc": platform.libc_ver(),
        "python": platform.python_version(), "openssl": ssl.OPENSSL_VERSION,
        "dependencies": {name: version(name) for name in ("httpx", "httpcore", "anyio", "h11")},
        "enrolled_lanes": lanes, "saturated_reservations": _CAPACITY_RESERVATIONS,
        "logical_timeouts_before_physical_join": _CAPACITY_RESERVATIONS,
        "baseline": asdict(baseline), "sampled_peaks": peak, "full_pending": asdict(pending),
        "last": asdict(observer.samples[-1]), "samples": len(observer.samples),
        "physical_joins": len(observer.joins), "numeric_connects": len(observer.connects),
        "verified_hostname_tls_calls": len(observer.tls),
        "independent_settlement": "SETTLED while lifecycle DNS still held",
    }, sort_keys=True))


@pytest.mark.parametrize("backend_service", [_CAPACITY_LANES], indirect=True)
@pytest.mark.asyncio
async def test_actual_local_dns_private_guard_lanes(backend_service, record_property):
    fixture, client = backend_service
    shared = SharedConfig(
        **{f"{kind.value}_url": f"https://{_HOST}:{port}" for kind, port in fixture.ports.items()},
        domain_id=fixture.config.domain_id, project_id="project-a", slot_id="slot-a",
        credential_file=str(fixture.directory / "slot-a"), ca_file=str(fixture.ca),
    )
    # Preserve the historical private transport/owner stress cell with its
    # two local workers and 64 enrolled lanes. The public profile is narrower.
    from pycompute_guard._shared_rpc import _SharedRpc

    guard = ComputeGuard(GuardConfig(max_workers=2, max_queue=1, queue_timeout=None))
    guard._configure_shared(shared, rpc_factory=lambda _: _SharedRpc(client))
    markers = [fixture.directory / name for name in ("first", "disarmed", "third", "fourth")]
    tasks = []
    hold = None

    def launch(index):
        task = asyncio.create_task(guard.run(_blocking_work, str(markers[index]), index))
        tasks.append(task)
        return task

    def release(index):
        markers[index].with_suffix(".release").touch()

    def workers_sample(pids):
        # The actual spawned workers are independent of the guard parent.
        # Read each /proc entry at the observation, never infer their physical
        # resource occupancy from the local record/attempt count.
        samples = {}
        for pid in pids:
            proc = Path(f"/proc/{pid}")
            targets = []
            for fd in (proc / "fd").iterdir():
                try:
                    targets.append(os.readlink(fd))
                except FileNotFoundError:
                    pass
            status = dict(line.split(":", 1) for line in
                          (proc / "status").read_text().splitlines())
            samples[pid] = {
                "threads": len(list((proc / "task").iterdir())), "fds": len(targets),
                "sockets": sum(target.startswith("socket:[") for target in targets),
                "rss_kib": int(status["VmRSS"].split()[0]),
                "hwm_kib": int(status["VmHWM"].split()[0]),
            }
        return samples

    with _LocalDns(guard=True).running() as dns:
        process, stop, _, receiver, _ = fixture._start()
        children_before = {child.pid for child in multiprocessing.active_children()}
        observer = _ObserveBackend(fixture.ports.values(), sample_lookup=False)
        try:
            async with asyncio.timeout(25):
                await guard.start()
                assert guard.resources is not None and guard.resources.cpu.effective_ceiling >= 2
                session = guard._shared
                assert session is not None and session.capacity == _CAPACITY_LANES
                assert session._limit == guard._slots == 2 and guard._queue_capacity == 1
                client = session.rpc._client
                assert session.rpc._lanes == _CAPACITY_LANES
                assert session.gate and not client._active
                worker_pids = {pid for pid in guard._workers}
                assert len(worker_pids) == 2
                assert {child.pid for child in multiprocessing.active_children()} == children_before | worker_pids

                with observer.installed():
                    first = launch(0)
                    await _until(markers[0].exists)
                    first_pid = int(markers[0].read_text(encoding="ascii"))
                    assert first_pid in worker_pids
                    lane_a, lane_b = session.lanes[:2]
                    await _until(lambda: not client._active)
                    assert lane_a.history.observed.state == "GRANTED"
                    assert lane_a.record.retirement is None and len(guard._active) == 1
                    baseline = _resources()
                    worker_baseline = workers_sample(worker_pids)
                    # Only the next actual DNS query is held, on lane 2's
                    # initial ACQUIRE. Its local grant never becomes known.
                    hold = dns.prepare(1, hold=True)
                    second = launch(1)
                    await _until(hold.received.is_set)
                    held_worker = observer.started[-1]
                    transport = client._active[2]
                    owner_attempt = lane_b.attempt
                    assert owner_attempt.request.operation is Operation.ACQUIRE
                    assert owner_attempt.request.fields["seq"] == 1
                    assert lane_b.record in guard._active and lane_b.record.retirement is None
                    assert len(guard._active) == len(session.claims) == 2
                    assert held_worker.is_alive() and not hold.sent.is_set()
                    assert not markers[1].exists()
                    observer.sample()
                    pending = observer.samples[-1]
                    assert pending.threads == baseline.threads + 1
                    assert pending.sockets >= baseline.sockets + 1
                    workers_pending = workers_sample(worker_pids)

                    # Real timeout from the actual lookup (not an observer
                    # barrier). Owner disarms the preclaim but retains it until
                    # physical join AND terminal acknowledgment.
                    with pytest.raises(UnavailableError):
                        await second
                    await _until(lambda: transport.outcome is not None)
                    assert transport.outcome.kind == AttemptKind.TIMEOUT
                    assert not session.gate and lane_b.replied
                    assert lane_b.record.retirement is lane_b.history.proof is _RetirementProof.NOT_SUBMITTED
                    assert lane_b.attempt is owner_attempt and client._active[2] is transport
                    assert lane_b.task is not None and not lane_b.task.done()
                    assert not transport.cleanup_joined and held_worker.is_alive()
                    assert not hold.sent.is_set() and held_worker not in observer.connected_workers
                    assert not markers[1].exists()

                    # The real worker on lane 1 finishes and the real remote
                    # COMPLETE is joined while lane 2 still owns its DNS
                    # helper, including after its logical uncertainty.
                    release(0)
                    assert await first == (first_pid, 0)
                    await _until(lambda: lane_a.record is None)
                    assert lane_a.history.prior.state == "SETTLED"
                    assert len(session.claims) == len(guard._active) == 1
                    assert lane_b.attempt is owner_attempt and client._active[2] is transport
                    assert not transport.cleanup_joined and held_worker.is_alive()
                    assert not hold.sent.is_set() and held_worker not in observer.joins
                    assert held_worker not in observer.connected_workers
                    assert not markers[1].exists()
                    observer.sample()
                    workers_settled = workers_sample(worker_pids)

                    hold.released.set()
                    await _until(hold.sent.is_set)
                    await _until(lambda: transport.cleanup_joined)
                    assert held_worker in observer.joins and not held_worker.is_alive()
                    assert held_worker not in observer.connected_workers
                    # This must include the full 64-lane recovery scan; there
                    # is no direct gate-control or mock ledger evidence.
                    async with asyncio.timeout(10):
                        while not session.gate:
                            assert len(client._active) <= 3
                            assert sum(lane.attempt is not None for lane in session.lanes) <= 2
                            observer.sample()
                            await asyncio.sleep(.005)
                    assert not session.claims and not guard._active and not client._active
                    assert lane_b.history.prior.seq == 1 and lane_b.history.prior.state == "CANCELLED"
                    assert held_worker not in observer.connected_workers
                    assert not markers[1].exists()

                    # Obtain a fresh lane-2 claim via the public owner after
                    # recovery; its sequence must advance, not replay the
                    # expired ACQUIRE. A first real worker keeps lane 1 busy.
                    third = launch(2)
                    await _until(markers[2].exists)
                    fourth = launch(3)
                    await _until(lambda: lane_b.history.sequence == 2 and
                                 lane_b.history.observed is not None and
                                 lane_b.history.observed.state == "QUEUED")
                    assert not markers[3].exists()
                    release(2)
                    third_pid, third_value = await third
                    assert third_pid in worker_pids and third_value == 2
                    await _until(markers[3].exists)
                    release(3)
                    fourth_pid, fourth_value = await fourth
                    assert fourth_pid in worker_pids and fourth_value == 3
                    await _until(lambda: not session.claims and not guard._active and not client._active)
                    assert lane_b.history.prior.seq == 2 and lane_b.history.prior.state == "SETTLED"
                    assert not markers[1].exists()
                    assert held_worker not in observer.connected_workers
                    observer.sample()
                    drained = observer.samples[-1]
                    workers_drained = workers_sample(worker_pids)
                    assert (drained.threads, drained.fds, drained.sockets) == (
                        baseline.threads, baseline.fds, baseline.sockets)
                    assert len(observer.started) == len(observer.returned) == len(observer.joins)
                    assert set(observer.started) == set(observer.joins)
                    assert len(set(observer.joins)) == len(observer.joins)
                    assert all(not worker.is_alive() for worker in observer.joins)
                    assert set(observer.connected_workers) == set(observer.joins) - {held_worker}
                    assert len(observer.connected_workers) == len(set(observer.connected_workers)) == len(observer.tls)

                # Guard shutdown exercises the real lifetime owner but may
                # start another control thread, outside the warm comparison.
                await guard.close()
                assert guard.state == "closed" and session.settled and not client._active
                assert {child.pid for child in multiprocessing.active_children()} == children_before
        finally:
            if hold is not None:
                hold.released.set()
            for index in range(len(markers)):
                release(index)
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            async with asyncio.timeout(10):
                await guard.close()
        stop.set()
        fixture._report(process, receiver, "stopped")
        with open_store(fixture.config, fixture.policy) as store:
            assert next(row for row in store.snapshot.slots if row.slot_id == "slot-a").status == "CLOSED"
            assert {(row.lane, row.seq, row.state, row.completion_origin)
                    for row in store.snapshot.lanes if row.slot_id == "slot-a" and row.seq} == {
                (1, 2, "SETTLED", "CLIENT"), (2, 2, "SETTLED", "CLIENT"),
            }
            assert all(not row.uncertain for row in store.snapshot.lanes)

    # These finite relative regression ceilings characterize this small
    # configured deployment, not universal libc peaks or a 64-worker pool.
    peak = {name: max(getattr(sample, name) for sample in observer.samples)
            for name in asdict(baseline)}
    assert baseline.threads + 1 <= peak["threads"] <= baseline.threads + 3
    assert baseline.fds < peak["fds"] <= baseline.fds + 12
    assert baseline.sockets < peak["sockets"] <= baseline.sockets + 12
    assert peak["rss_kib"] <= baseline.rss_kib + 32 * 1024
    assert peak["hwm_kib"] <= baseline.hwm_kib + 32 * 1024
    for samples in (workers_pending, workers_settled, workers_drained):
        for pid, sample in samples.items():
            prior = worker_baseline[pid]
            assert sample["threads"] == prior["threads"]
            assert sample["fds"] <= prior["fds"] + 2 and sample["sockets"] == prior["sockets"]
            assert sample["rss_kib"] <= prior["rss_kib"] + 16 * 1024
            assert sample["hwm_kib"] <= prior["hwm_kib"] + 16 * 1024
    record_property("native_dns_private_guard_witness", json.dumps({
        "scope": "actual Guard via private S=2,Q=1,L=64 harness, isolated loopback DNS;"
                 " discrete warm parent and physical worker samples; not deployment certification",
        "platform": platform.platform(), "libc": platform.libc_ver(),
        "python": platform.python_version(), "openssl": ssl.OPENSSL_VERSION,
        "dependencies": {name: version(name) for name in ("httpx", "httpcore", "anyio", "h11")},
        "cpu_effective_ceiling": guard.resources.cpu.effective_ceiling,
        "parent_baseline": asdict(baseline), "parent_pending": asdict(pending),
        "parent_drained": asdict(drained), "parent_sampled_peaks": peak,
        "parent_samples": len(observer.samples),
        "workers_baseline": worker_baseline, "workers_pending": workers_pending,
        "workers_settled": workers_settled, "workers_drained": workers_drained,
        "physical_joins": len(observer.joins), "numeric_connects": len(observer.connects),
        "verified_hostname_tls_calls": len(observer.tls),
        "logical_timeout_before_physical_join": True,
        "independent_settlement": "lane 1 SETTLED while lane 2 DNS still held",
        "expired_lookup_connects": 0, "expired_lane_reuse_after_join": "seq 2 SETTLED",
    }, sort_keys=True))
