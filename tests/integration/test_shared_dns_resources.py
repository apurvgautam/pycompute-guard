"""Bounded local Linux NSS witness, not deployment/DNS certification.

Real libc localhost lookup, real numeric socket connect, DNS-only TLS SAN,
and an independent SQLite coordinator. The cancellation barrier deliberately
holds the observer *after* getaddrinfo returns; it is not a stalled NSS backend.
Only this client's process is sampled, at discrete points, with at most two
private attempt reservations. Transient libc sockets/allocations may escape
sampling; neither maximum guard lanes, actual backend stalls, worst result
cardinality, external/embedded DNS nor Compose/hybrid are established here.
"""
from __future__ import annotations

import asyncio
import json
import os
import platform
import shutil
import socket
import ssl
import subprocess
import sys
import threading
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, replace
from importlib.metadata import version
from pathlib import Path
from unittest.mock import patch

import pytest
import test_coordinator_service as service_fixture

from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient
from pycompute_guard._coordinator_config import SharedConfig
from pycompute_guard._coordinator_protocol import Listener, Operation, Result, build_request
from pycompute_guard._coordinator_store import bootstrap_store
from pycompute_guard.errors import LifecycleError

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="requires actual Linux libc/NSS and /proc"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="requires local synthetic TLS fixture tool"),
]


def _require_local_files_nss():
    """Do not run against unknown hosts configuration or call external DNS."""
    try:
        hosts = [line.split("#", 1)[0].split(":", 1)[1].split()
                 for line in Path("/etc/nsswitch.conf").read_text().splitlines()
                 if line.strip().startswith("hosts:")]
        rows = [line.split("#", 1)[0].split()
                for line in Path("/etc/hosts").read_text().splitlines()]
    except OSError:
        pytest.skip("requires readable local /etc/hosts and /etc/nsswitch.conf")
    # Default successful files lookup returns immediately. In particular do
    # not enter unsupported NSS actions such as [SUCCESS=continue].
    if len(hosts) != 1 or not hosts[0] or hosts[0][0] != "files" or any(
            entry.startswith("[") for entry in hosts[0]):
        pytest.skip("requires files-first hosts NSS without action overrides")
    ipv4_localhost = {row[0] for row in rows if len(row) > 1 and ":" not in row[0]
                      and "localhost" in row[1:]}
    if ipv4_localhost != {"127.0.0.1"}:
        pytest.skip("requires localhost IPv4 provided solely by loopback /etc/hosts entry")
    if not all(Path(f"/proc/self/{name}").exists() for name in ("task", "fd", "status")):
        pytest.skip("requires /proc/self task, fd and status counters")
    return " ".join(hosts[0])


@pytest.fixture
def dns_service():
    nss = _require_local_files_nss()
    fixture_type = service_fixture.LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        # Reuse the fixture's local CA/key but sign a DNS-only leaf: an IP
        # SAN or fallback identity cannot make this HTTPS handshake succeed.
        ext = fixture.root / "dns-leaf.ext"
        ext.write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost\n", encoding="ascii",
        )
        subprocess.run(
            ["openssl", "x509", "-req", "-in", "server.csr", "-CA", "ca.pem",
             "-CAkey", "ca.key", "-set_serial", "2", "-days", "2", "-extfile", str(ext),
             "-out", "dns-server.pem"], cwd=fixture.root, check=True, timeout=30,
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        authorities = {kind: f"localhost:{port}" for kind, port in fixture.ports.items()}
        config = fixture.config = replace(fixture.config, transport=replace(
            fixture.config.transport, tls_cert_file=str(fixture.root / "dns-server.pem"),
            **{f"{kind.value}_authorities": (authority,) for kind, authority in authorities.items()},
        ))
        fixture.config_file.write_text(json.dumps(asdict(config)), encoding="ascii")
        bootstrap_store(config, fixture.policy)
        client = CoordinatorClient.from_shared_config(SharedConfig(
            **{f"{kind.value}_url": f"https://{authority}" for kind, authority in authorities.items()},
            domain_id=config.domain_id, project_id="project-a", slot_id="slot-a",
            credential_file=str(fixture.directory / "slot-a"), ca_file=str(fixture.ca),
        ), fixture.policy)
        yield fixture, client, nss
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()


@dataclass(frozen=True)
class _Resources:
    threads: int
    fds: int
    sockets: int
    rss_kib: int
    hwm_kib: int


def _resources():
    # os.listdir's directory descriptor is already closed when readlink runs;
    # discard vanished descriptors, not just sockets whose targets changed.
    targets = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            targets.append(os.readlink(f"/proc/self/fd/{fd}"))
        except FileNotFoundError:
            pass
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    return _Resources(
        threads=len(os.listdir("/proc/self/task")), fds=len(targets),
        sockets=sum(target.startswith("socket:[") for target in targets),
        rss_kib=int(status["VmRSS"].split()[0]), hwm_kib=int(status["VmHWM"].split()[0]),
    )


class _ObserveNative:
    """Observe real calls, never fabricate addresses or connect outcomes."""

    def __init__(self, ports):
        self.ports = set(ports)
        self.lookups = []
        self.joins = []
        self.connects = []
        self.samples = []
        self.hold = None
        self.idle_tasks = set(os.listdir("/proc/self/task"))
        self.drained_joins = 0

    def sample(self):
        self.samples.append(_resources())

    @contextmanager
    def installed(self):
        lookup, connect, connect_ex, join = (
            socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex, threading.Thread.join,
        )

        def observed_lookup(host, port, family, kind, protocol, flags):
            assert host == "localhost" and port in self.ports, "unexpected resolver call"
            assert (family, kind, protocol, flags) == (
                socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, socket.AI_NUMERICSERV,
            )
            worker = threading.current_thread()
            assert worker.name == "pcg-coordinator-resolver" and not worker.daemon
            self.sample()
            rows = lookup(host, port, family, kind, protocol, flags)
            assert 1 <= len(rows) <= 32
            assert all(row[4] == ("127.0.0.1", port) for row in rows)
            self.lookups.append((port, worker, len(rows)))
            self.sample()
            if self.hold is not None and self.hold[0] == port:
                _, entered, release = self.hold
                entered.set()
                assert release.wait(6), "test-only post-lookup barrier expired"
            return rows

        def recorded(method):
            def observed_connect(sock, address):
                assert (sock.family == socket.AF_INET and isinstance(address, tuple)
                        and address[0] == "127.0.0.1" and address[1] in self.ports), "unexpected connect"
                port, worker, _ = self.lookups[-1]
                assert port == address[1] and worker in self.joins and not worker.is_alive()
                self.connects.append(address[1])
                self.sample()
                try:
                    return method(sock, address)
                finally:
                    self.sample()
            return observed_connect

        def observed_join(worker, *args, **kwargs):
            if worker.name == "pcg-coordinator-resolver":
                assert not worker.is_alive()
                result = join(worker, *args, **kwargs)
                assert not worker.is_alive()
                self.joins.append(worker)
                return result
            return join(worker, *args, **kwargs)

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
        ):
            yield

    async def assert_released(self, baseline):
        assert all(not worker.is_alive() for _, worker, _ in self.lookups)
        assert len(self.joins) == len(self.lookups)
        assert set(self.joins) == {worker for _, worker, _ in self.lookups}
        joined_tasks = {str(worker.native_id) for worker in self.joins[self.drained_joins:]}
        assert len(self.idle_tasks) == baseline.threads

        # CPython can finish a thread join before /proc drops its task.
        # Wait only for joined resolver TIDs, then require the original
        # kernel census before starting another attempt.
        def kernel_released():
            tasks = set(os.listdir("/proc/self/task"))
            assert self.idle_tasks <= tasks
            assert tasks - self.idle_tasks <= joined_tasks, "unexpected extra Linux task"
            return tasks == self.idle_tasks

        await _until(kernel_released)
        self.sample()
        current = self.samples[-1]
        assert (current.threads, current.fds, current.sockets) == (
            baseline.threads, baseline.fds, baseline.sockets,
        )
        self.drained_joins = len(self.joins)

    def summarize(self, baseline, *, max_reservations):
        # Finite regression allowances relative to a warmed local process;
        # NOT a certified resource budget or proof of native backend peaks.
        peak = {field: max(getattr(sample, field) for sample in self.samples)
                for field in asdict(baseline)}
        assert baseline.threads < peak["threads"] <= baseline.threads + max_reservations
        assert baseline.fds < peak["fds"] <= baseline.fds + max_reservations + 4
        assert baseline.sockets < peak["sockets"] <= baseline.sockets + max_reservations + 4
        assert peak["rss_kib"] <= baseline.rss_kib + 16 * 1024
        assert peak["hwm_kib"] <= baseline.hwm_kib + 16 * 1024
        return {"baseline": asdict(baseline), "sampled_peaks": peak,
                "last": asdict(self.samples[-1]), "samples": len(self.samples),
                "getaddrinfo_calls": len(self.lookups), "physical_joins": len(self.joins),
                "connect_calls": len(self.connects), "max_returned_rows": max(row[2] for row in self.lookups)}


async def _until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(.001)


@pytest.mark.asyncio
async def test_localhost_nss_refusal_recovery_and_physical_join(dns_service, record_property):
    fixture, client, nss = dns_service
    ports = fixture.ports
    domain = {"domain_id": fixture.config.domain_id}
    nonce = "b" * 32
    status = build_request(Operation.REGISTRATION_STATUS, domain)

    async def call(request, expected_kind=AttemptKind.REPLY):
        attempt = client.attempt(request, lanes=8)
        outcome = await attempt.run()
        assert attempt.cleanup_joined and outcome.kind == expected_kind
        if expected_kind == AttemptKind.REPLY:
            assert isinstance(outcome.reply, Result)
            return outcome.reply.fields
        return None

    # Hold the ports without listen() so all refused connections use an
    # actual fixture-owned numeric destination, never a foreign service.
    with ExitStack() as reserved:
        for port in ports.values():
            sock = reserved.enter_context(socket.socket())
            sock.bind(("127.0.0.1", port))
        refused = _ObserveNative(ports.values())
        baseline = _resources()
        with refused.installed():
            for _ in range(8):
                await call(status, AttemptKind.UNAVAILABLE)
                await refused.assert_released(baseline)
        assert refused.connects == [ports[Listener.OBSERVE]] * 8
        assert [port for port, _, _ in refused.lookups] == refused.connects
        refusal_metrics = refused.summarize(baseline, max_reservations=1)

    process, stop, _, receiver, _ = fixture._start()
    # Sample after startup, before each new burst. The same private client is
    # reused, but every attempt has a new helper and connection.
    recovered = _ObserveNative(ports.values())
    baseline = _resources()
    async with asyncio.timeout(25):
        with recovered.installed():
            # Retry the same logical request once the real coordinator is listening.
            assert (await call(status))["status"] == "NEVER"
            await recovered.assert_released(baseline)
            registered = await call(build_request(Operation.REGISTER, {
                **domain, "expected_generation": 0, "boot_nonce": nonce,
            }))
            assert registered["status"] == "ACTIVE" and registered["generation"] == 1
            await recovered.assert_released(baseline)
            for seq in range(1, 9):
                lane = {**domain, "generation": 1, "boot_nonce": nonce, "lane": 1, "seq": seq}
                assert (await call(build_request(Operation.ACQUIRE, {**lane, "wait_ms": 0})))["state"] == "GRANTED"
                await recovered.assert_released(baseline)
                entered, release = threading.Event(), threading.Event()
                recovered.hold = (ports[Listener.OBSERVE], entered, release)
                attempt = client.attempt(status, lanes=8)
                run = asyncio.create_task(attempt.run())
                try:
                    await _until(entered.is_set)
                    held_worker = recovered.lookups[-1][1]
                    assert held_worker.is_alive() and not attempt.cleanup_joined
                    connection_count = len(recovered.connects)
                    run.cancel()
                    await _until(lambda: attempt.outcome is not None)
                    assert attempt.outcome.kind == AttemptKind.CANCELLED
                    run.cancel()
                    await asyncio.sleep(0)
                    assert not run.done() and not attempt.cleanup_joined and held_worker.is_alive()
                    with pytest.raises(LifecycleError):
                        client.attempt(status, lanes=8)
                    assert len(recovered.connects) == connection_count
                    # Independent *private client* lane settlement, not a
                    # maximum guard lane or worker retirement claim. This
                    # fixture never submitted work for the granted row.
                    settled = await call(build_request(Operation.COMPLETE, {**lane, "reason": "NOT_SUBMITTED"}))
                    assert settled["state"] == "SETTLED"
                    assert held_worker.is_alive() and not attempt.cleanup_joined
                    assert len(recovered.connects) == connection_count + 1
                finally:
                    release.set()
                    recovered.hold = None
                    with pytest.raises(asyncio.CancelledError):
                        await run
                assert attempt.cleanup_joined and not held_worker.is_alive()
                await recovered.assert_released(baseline)
                # Same reservation may now retry, with fresh actual resolution.
                assert (await call(status))["status"] == "ACTIVE"
                await recovered.assert_released(baseline)
            assert not client._active
    acquire, observe, settle = (ports[kind] for kind in (Listener.ACQUIRE, Listener.OBSERVE, Listener.SETTLEMENT))
    assert [port for port, _, _ in recovered.lookups] == [observe, observe] + [acquire, observe, settle, observe] * 8
    assert recovered.connects == [observe, observe] + [acquire, settle, observe] * 8
    assert len({worker for _, worker, _ in refused.lookups + recovered.lookups}) == 42
    recovery_metrics = recovered.summarize(baseline, max_reservations=2)
    assert recovery_metrics["sampled_peaks"]["threads"] == baseline.threads + 2
    stop.set()
    fixture._report(process, receiver, "stopped")
    record_property("native_dns_resource_witness", json.dumps({
        "scope": "localhost files-first NSS, sampled own-process resources, no backend-stall or deployment certification",
        "platform": platform.platform(), "libc": platform.libc_ver(), "nss_hosts": nss,
        "python": platform.python_version(), "openssl": ssl.OPENSSL_VERSION,
        "dependencies": {name: version(name) for name in ("httpx", "httpcore", "anyio", "h11")},
        "refusal": refusal_metrics, "recovery_cancel_settlement": recovery_metrics,
    }, sort_keys=True))
