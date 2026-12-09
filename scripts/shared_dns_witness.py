"""Client-side witness executed unchanged inside the owned Compose client.

Real DNS, TCP and TLS calls are observed, not replaced. Samples are discrete
and process-local; no claims about native resolver peak allocation, stalls,
parallel admitted lanes or hybrid deployments.
"""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from importlib.metadata import version
import ipaddress
import json
import os
from pathlib import Path
import platform
import socket
import ssl
import sys
import threading
import time
from unittest.mock import patch


@dataclass(frozen=True)
class Resources:
    threads: int
    fds: int
    sockets: int
    rss_kib: int
    hwm_kib: int


def resources(proc: Path = Path("/proc/self")) -> Resources:
    """Discard disappearing FDs, including listdir's already closed FD."""
    targets = []
    for fd in (proc / "fd").iterdir():
        try:
            targets.append(os.readlink(fd))
        except FileNotFoundError:
            pass
    status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
    return Resources(len(list((proc / "task").iterdir())), len(targets),
                     sum(target.startswith("socket:[") for target in targets),
                     int(status["VmRSS"].split()[0]), int(status["VmHWM"].split()[0]))


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def embedded_dns_preflight(etc: Path = Path("/etc")) -> None:
    """Reject unexpected host mappings or resolver configuration before lookup."""
    def rows(name):
        return [line.split("#", 1)[0].split() for line in (etc / name).read_text().splitlines()]

    hosts = [row[1:] for row in rows("nsswitch.conf") if row and row[0] == "hosts:"]
    require(hosts == [["files", "dns"]], "Expected files then DNS NSS")
    require(not any("coordinator" in [item.lower().rstrip(".") for item in row[1:]]
                    for row in rows("hosts")), "Coordinator unexpectedly mapped in hosts file")
    resolv = rows("resolv.conf")
    require([row for row in resolv if row and row[0] == "nameserver"] == [["nameserver", "127.0.0.11"]],
            "Expected solely Docker embedded DNS")
    require(not any(row and row[0] in {"domain", "search"} and len(row) > 1
                    and row[1:] != ["."] for row in resolv), "Unexpected DNS search suffix")


class Observe:
    """Bounded sequential attempt instrumentation; all real calls delegated."""

    def __init__(self, expected_ip: str):
        self.address = (str(ipaddress.IPv4Address(expected_ip)), 8744)
        self.samples: list[Resources] = []
        self.lookups = []
        self.joins = []
        self.connects = []
        self.tls = []

    def sample(self):
        self.samples.append(resources())

    @contextmanager
    def installed(self):
        lookup, connect, connect_ex, join, wrap = (
            socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex,
            threading.Thread.join, ssl.SSLContext.wrap_bio,
        )

        def observed_lookup(host, port, family, kind, protocol, flags):
            require((host, port, family, kind, protocol, flags) ==
                    ("coordinator", 8744, socket.AF_INET, socket.SOCK_STREAM,
                     socket.IPPROTO_TCP, socket.AI_NUMERICSERV), "Unexpected resolver request")
            worker = threading.current_thread()
            require(worker.name == "pcg-coordinator-resolver" and not worker.daemon,
                    "Expected owned resolver thread")
            self.sample()
            rows = lookup(host, port, family, kind, protocol, flags)
            self.sample()
            require(1 <= len(rows) <= 32 and all(row[4] == self.address for row in rows),
                    "Embedded DNS did not return exclusively the inspected coordinator address")
            self.lookups.append((worker, len(rows)))
            return rows

        def observed_join(worker, *args, **kwargs):
            result = join(worker, *args, **kwargs)
            if worker.name == "pcg-coordinator-resolver":
                require(not worker.is_alive(), "Resolver join did not physically release worker")
                self.joins.append(worker)
            return result

        def recorded(method):
            def observed_connect(sock, address):
                require(sock.family == socket.AF_INET and address == self.address,
                        "Unexpected numeric destination")
                require(bool(self.lookups) and self.lookups[-1][0] in self.joins
                        and not self.lookups[-1][0].is_alive(), "Connect before physical join")
                self.connects.append(address[0])
                self.sample()
                try:
                    return method(sock, address)
                finally:
                    self.sample()
            return observed_connect

        def observed_tls(context, *args, **kwargs):
            require(kwargs.get("server_hostname") in ("coordinator", b"coordinator") and context.check_hostname
                    and not context.hostname_checks_common_name and context.verify_mode == ssl.CERT_REQUIRED,
                    "TLS did not preserve verified coordinator hostname")
            self.tls.append("coordinator")
            return wrap(context, *args, **kwargs)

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
        ):
            yield

    def released(self, baseline: Resources, calls: int):
        self.sample()
        sample = self.samples[-1]
        require((sample.threads, sample.fds, sample.sockets) ==
                (baseline.threads, baseline.fds, baseline.sockets), "Per-attempt resources not released")
        require(len(self.lookups) == len(self.joins) == len(self.connects) == len(self.tls) == calls
                and [worker for worker, _ in self.lookups] == self.joins
                and len(set(self.joins)) == calls and all(not worker.is_alive() for worker in self.joins),
                "Missing fresh DNS, physical join, connect or TLS observation")

    def summary(self, baseline: Resources):
        peak = {key: max(getattr(sample, key) for sample in self.samples) for key in asdict(baseline)}
        require(baseline.threads < peak["threads"] <= baseline.threads + 1,
                "Unexpected sampled thread occupancy")
        for key in ("fds", "sockets"):
            require(getattr(baseline, key) < peak[key] <= getattr(baseline, key) + 5,
                    "Unexpected sampled descriptor/socket occupancy")
        for key in ("rss_kib", "hwm_kib"):
            require(peak[key] <= getattr(baseline, key) + 16 * 1024,
                    "Unexpected sampled memory growth")
        return {"ip": self.address[0], "baseline": asdict(baseline), "sampled_peaks": peak,
                "last": asdict(self.samples[-1]), "samples": len(self.samples),
                "lookups": len(self.lookups), "physical_joins": len(self.joins),
                "numeric_connects": len(self.connects), "verified_hostname_tls_calls": len(self.tls),
                "max_returned_rows": max(row[1] for row in self.lookups)}


async def witness(first_ip: str) -> None:
    from pycompute_guard._coordinator_client import CoordinatorClient, AttemptKind
    from pycompute_guard._coordinator_config import SharedConfig
    from pycompute_guard._coordinator_files import ProtectedFilePolicy
    from pycompute_guard._coordinator_protocol import Operation, Result, build_request

    embedded_dns_preflight()
    config = SharedConfig(**json.loads(Path("/enrollment/shared.json").read_text()))
    client = CoordinatorClient.from_shared_config(config, ProtectedFilePolicy(os.geteuid(), (0, os.geteuid())))
    request = build_request(Operation.REGISTRATION_STATUS, {"domain_id": config.domain_id})
    baseline = resources()

    async def burst(ip):
        observer = Observe(ip)
        with observer.installed():
            for call in range(1, 9):
                attempt = client.attempt(request, lanes=1)
                outcome = await attempt.run()
                require(attempt.cleanup_joined and not client._active and outcome.kind == AttemptKind.REPLY
                        and isinstance(outcome.reply, Result) and outcome.reply.fields["status"] == "NEVER",
                        f"Expected real authenticated unregistered slot reply and joined attempt: {outcome.kind}, "
                        f"joined={attempt.cleanup_joined}, lookups={len(observer.lookups)}, "
                        f"joins={len(observer.joins)}, connects={len(observer.connects)}, tls={len(observer.tls)}")
                observer.released(baseline, call)
                # Stay below the one-lane observe rate limit; do not infer
                # an admission or resource bound from this cadence.
                await asyncio.sleep(.2)
        return observer.summary(baseline)

    print(json.dumps({"phase": "first", "pid": os.getpid(), "metrics": await burst(first_ip),
                      "platform": platform.platform(), "libc": platform.libc_ver(),
                      "python": platform.python_version(), "openssl": ssl.OPENSSL_VERSION,
                      "dependencies": {name: version(name) for name in ("httpx", "httpcore", "anyio", "h11")}}),
          flush=True)
    # Signal via this owned client's tmpfs (never via DNS, host or ledger
    # edits); retain the same client, event loop, logical request and baseline.
    signal = Path("/tmp/next-ip")
    end = time.monotonic() + 90
    while not signal.exists() and time.monotonic() < end:
        await asyncio.sleep(.05)
    require(signal.is_file(), "Replacement address signal expired")
    new_ip = signal.read_text()
    require(new_ip != first_ip, "Coordinator address did not change")
    print(json.dumps({"phase": "second", "pid": os.getpid(), "metrics": await burst(new_ip)}), flush=True)


if __name__ == "__main__":
    asyncio.run(witness(sys.argv[1]))
