"""Finite, sequential private-client RPC witness. No workload is dispatched.

Used unchanged as a native process and as container source. Real transport
calls are delegated; /proc samples are process-local, not continuous peaks.
"""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import asdict
from importlib.metadata import version
import ipaddress
import json
import os
from pathlib import Path
import platform
import secrets
import socket
import ssl
import sys
import threading
import time
from unittest.mock import patch

if __package__:
    from .shared_dns_witness import Resources, embedded_dns_preflight, require, resources
else:
    from shared_dns_witness import Resources, embedded_dns_preflight, require, resources

PORTS = (8743, 8744, 8745)


def hybrid_dns_preflight(etc: Path = Path("/etc")) -> None:
    # Verify the actual container NSS and resolver files before using DNS;
    # a per-process environment override would invalidate that evidence.
    embedded_dns_preflight(etc)
    require("LOCALDOMAIN" not in os.environ, "Unexpected DNS search environment override")


class Observe:
    def __init__(self, role: str, expected_ip: str):
        require(role in ("native", "container"), "Unexpected client role")
        self.role = role
        self.ip = str(ipaddress.IPv4Address(expected_ip))
        require((self.ip == "127.0.0.1") == (role == "native"), "Unexpected destination")
        self.host = "127.0.0.1" if role == "native" else "coordinator"
        self.samples: list[Resources] = []
        self.lookups = []
        self.joins = []
        self.connects = []
        self.tls = []
        self.authorities = []
        self.port = 0

    def sample(self):
        self.samples.append(resources())

    @contextmanager
    def installed(self):
        import httpx

        lookup, connect, connect_ex, join, wrap, send = (
            socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex,
            threading.Thread.join, ssl.SSLContext.wrap_bio, httpx.AsyncClient.send,
        )

        def observed_lookup(host, port, family, kind, protocol, flags):
            require(self.role == "container" and (host, port, family, kind, protocol, flags) ==
                    (self.host, self.port, socket.AF_INET, socket.SOCK_STREAM,
                     socket.IPPROTO_TCP, socket.AI_NUMERICSERV), "Unexpected resolver request")
            worker = threading.current_thread()
            require(worker.name == "pcg-coordinator-resolver" and not worker.daemon,
                    "Expected owned resolver thread")
            self.sample()
            rows = lookup(host, port, family, kind, protocol, flags)
            self.sample()
            require(1 <= len(rows) <= 32 and all(row[4] == (self.ip, port) for row in rows),
                    "Unexpected embedded DNS results")
            self.lookups.append((worker, len(rows)))
            return rows

        def observed_join(worker, *args, **kwargs):
            result = join(worker, *args, **kwargs)
            if worker.name == "pcg-coordinator-resolver":
                require(not worker.is_alive(), "Expected physical resolver join")
                self.joins.append(worker)
            return result

        def recorded(method):
            def observed_connect(sock, address):
                require(sock.family == socket.AF_INET and address == (self.ip, self.port),
                        "Unexpected numeric destination")
                if self.role == "container":
                    require(bool(self.lookups) and self.lookups[-1][0] in self.joins
                            and not self.lookups[-1][0].is_alive(), "Connect before physical join")
                self.connects.append(address[1])
                self.sample()
                try:
                    return method(sock, address)
                finally:
                    self.sample()
            return observed_connect

        def observed_tls(context, *args, **kwargs):
            require(kwargs.get("server_hostname") in (self.host, self.host.encode("ascii"))
                    and context.check_hostname and not context.hostname_checks_common_name
                    and context.verify_mode == ssl.CERT_REQUIRED, "Unexpected verified TLS authority")
            self.tls.append(self.host)
            return wrap(context, *args, **kwargs)

        async def observed_send(client, request, *args, **kwargs):
            authority = f"{self.host}:{self.port}"
            require(request.headers.get("Host") == authority
                    and request.url.host == self.ip and request.url.port == self.port,
                    "Unexpected HTTP authority or numeric URL")
            self.authorities.append(authority)
            return await send(client, request, *args, **kwargs)

        def unexpected_dns(*args, **kwargs):
            raise RuntimeError("Unexpected secondary DNS API")

        with (
            patch("socket.getaddrinfo", observed_lookup),
            patch("socket.gethostbyname", unexpected_dns),
            patch("socket.gethostbyname_ex", unexpected_dns),
            patch.object(asyncio.get_running_loop(), "getaddrinfo", unexpected_dns),
            patch.object(socket.socket, "connect", recorded(connect)),
            patch.object(socket.socket, "connect_ex", recorded(connect_ex)),
            patch.object(threading.Thread, "join", observed_join),
            patch.object(ssl.SSLContext, "wrap_bio", observed_tls),
            patch.object(httpx.AsyncClient, "send", observed_send),
        ):
            yield

    def released(self, baseline: Resources, calls: int):
        self.sample()
        current = self.samples[-1]
        require((current.threads, current.fds, current.sockets) ==
                (baseline.threads, baseline.fds, baseline.sockets), "Per-attempt resources not released")
        dns_calls = calls if self.role == "container" else 0
        require(len(self.lookups) == len(self.joins) == dns_calls
                and [worker for worker, _ in self.lookups] == self.joins
                and len(set(self.joins)) == dns_calls and all(not worker.is_alive() for worker in self.joins)
                and len(self.connects) == len(self.tls) == len(self.authorities) == calls,
                "Missing or unexpected resolver, connect, TLS or authority observation")

    def summary(self, baseline: Resources):
        peak = {key: max(getattr(sample, key) for sample in self.samples) for key in asdict(baseline)}
        thread_delta = int(self.role == "container")
        require(peak["threads"] == baseline.threads + thread_delta, "Unexpected sampled thread occupancy")
        for key in ("fds", "sockets"):
            require(getattr(baseline, key) < peak[key] <= getattr(baseline, key) + 5,
                    "Unexpected sampled descriptor/socket occupancy")
        for key in ("rss_kib", "hwm_kib"):
            require(peak[key] <= getattr(baseline, key) + 16 * 1024,
                    "Unexpected sampled memory growth")
        require(set(self.connects) == set(PORTS), "All three listener connections required")
        return {"ip": self.ip, "baseline": asdict(baseline), "sampled_peaks": peak,
                "last": asdict(self.samples[-1]), "samples": len(self.samples),
                "lookups": len(self.lookups), "physical_joins": len(self.joins),
                "connect_ports": self.connects, "verified_tls_calls": len(self.tls),
                "authorities": sorted(set(self.authorities)),
                "max_returned_rows": max((count for _, count in self.lookups), default=0)}


async def witness(role: str, config_file: Path, signal_file: Path, first_ip: str):
    from pycompute_guard._coordinator_client import CoordinatorClient, AttemptKind
    from pycompute_guard._coordinator_config import SharedConfig
    from pycompute_guard._coordinator_files import ProtectedFilePolicy
    from pycompute_guard._coordinator_protocol import Operation, Result, ROUTES, Listener, build_request

    require(role in ("native", "container"), "Unexpected client role")
    if role == "container":
        hybrid_dns_preflight()
    config = SharedConfig(**json.loads(config_file.read_text()))
    host = "coordinator" if role == "container" else "127.0.0.1"
    require((config.acquire_url, config.observe_url, config.settlement_url) ==
            tuple(f"https://{host}:{port}" for port in PORTS), "Unexpected enrollment origins")
    client = CoordinatorClient.from_shared_config(config, ProtectedFilePolicy(os.geteuid(), (0, os.geteuid())))
    baseline = resources()
    ports = dict(zip((Listener.ACQUIRE, Listener.OBSERVE, Listener.SETTLEMENT), PORTS))
    domain = {"domain_id": config.domain_id}

    async def burst(ip, generation):
        observer = Observe(role, ip)
        calls = 0

        async def call(operation, fields):
            nonlocal calls
            observer.port = ports[ROUTES[operation].listener]
            attempt = client.attempt(build_request(operation, fields), lanes=1)
            outcome = await attempt.run()
            require(attempt.cleanup_joined and not client._active
                    and outcome.kind == AttemptKind.REPLY and isinstance(outcome.reply, Result),
                    f"Expected joined authenticated {operation.value} reply: {outcome.kind}")
            calls += 1
            observer.released(baseline, calls)
            await asyncio.sleep(.25)
            return outcome.reply.fields

        with observer.installed():
            initial = await call(Operation.REGISTRATION_STATUS, domain)
            require(initial["status"] == ("NEVER" if generation == 1 else "CLOSED")
                    and initial["generation"] == generation - 1, "Unexpected persisted registration")
            nonce = secrets.token_hex(16)
            registered = await call(Operation.REGISTER, {**domain, "expected_generation": generation - 1,
                                                        "boot_nonce": nonce})
            require(registered["status"] == "ACTIVE" and registered["generation"] == generation,
                    "Registration did not become active")
            session = {**domain, "generation": generation, "boot_nonce": nonce}
            for seq in range(1, 5):
                lane = {**session, "lane": 1, "seq": seq}
                grant = await call(Operation.ACQUIRE, {**lane, "wait_ms": 0})
                require(grant["state"] == "GRANTED", "Expected uncontended finite grant")
                # No work is submitted by this private transport witness.
                settled = await call(Operation.COMPLETE, {**lane, "reason": "NOT_SUBMITTED"})
                require(settled["state"] == "SETTLED", "Expected confirmed not-submitted settlement")
            close = await call(Operation.CLOSE, session)
            require(close["status"] == "CLOSED" and close["generation"] == generation,
                    "Expected closed registration")
        return observer.summary(baseline)

    print(json.dumps({"phase": "first", "role": role, "pid": os.getpid(), "metrics": await burst(first_ip, 1),
                      "platform": platform.platform(), "libc": platform.libc_ver(),
                      "python": platform.python_version(), "openssl": ssl.OPENSSL_VERSION,
                      "dependencies": {name: version(name) for name in ("httpx", "httpcore", "anyio", "h11")}}),
          flush=True)
    # Same process, event loop, client configuration, transport owner and
    # original baseline; only the inspected expected numeric DNS answer changes.
    end = time.monotonic() + 120
    while not signal_file.exists() and time.monotonic() < end:
        await asyncio.sleep(.05)
    require(signal_file.is_file(), "Replacement signal expired")
    ip = signal_file.read_text()
    require((ip != first_ip) == (role == "container"), "Unexpected destination change")
    if role == "container":
        hybrid_dns_preflight()
    print(json.dumps({"phase": "second", "role": role, "pid": os.getpid(), "metrics": await burst(ip, 2)}),
          flush=True)


if __name__ == "__main__":
    asyncio.run(witness(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4]))
