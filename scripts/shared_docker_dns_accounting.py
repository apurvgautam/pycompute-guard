"""Read-only Linux accounting for Docker embedded-DNS evidence fixtures."""
from __future__ import annotations

import errno
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import subprocess
import sys
import time


EMBEDDED = "127.0.0.11"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def socket_inodes(proc):
    entries = list((proc / "fd").iterdir())
    inodes = set()
    total = 0
    for entry in entries:
        try:
            target = os.readlink(entry)
        except FileNotFoundError:
            continue
        total += 1
        if target.startswith("socket:[") and target.endswith("]"):
            inodes.add(int(target[8:-1]))
    return total, inodes


def daemon_identity(proc):
    comm, fields = (proc / "stat").read_text().rsplit(")", 1)
    require(comm.split("(", 1)[1] == "dockerd" and proc.stat().st_uid == 0,
            "Expected the real root-owned native Docker daemon")
    return int(fields.split()[19])


def read_daemon_fds(pid, start_ticks):
    """Read only the validated dockerd's descriptor count and socket inodes."""
    require(type(pid) is int and pid > 1 and type(start_ticks) is int and start_ticks > 0,
            "Invalid Docker daemon identity")
    proc = Path("/proc") / str(pid)
    require(daemon_identity(proc) == start_ticks, "Docker daemon changed before descriptor sampling")
    count, inodes = socket_inodes(proc)
    require(daemon_identity(proc) == start_ticks, "Docker daemon changed during descriptor sampling")
    return {"fds": count, "socket_inodes": sorted(inodes)}


def endpoint(value):
    address, port = value.split(":")
    return str(IPv4Address(int(address, 16).to_bytes(4, sys.byteorder))), int(port, 16)


def sockets(proc):
    for protocol in ("tcp", "udp"):
        for line in (proc / "net" / protocol).read_text().splitlines()[1:]:
            fields = line.split()
            yield {
                "protocol": protocol,
                "local": endpoint(fields[1]),
                "remote": endpoint(fields[2]),
                "state": fields[3],
                "uid": int(fields[7]),
                "inode": int(fields[9]),
            }


class NamespaceCensus:
    """Identify resolver socket lifetimes inside one real Guard namespace."""

    def __init__(self, upstream_ip):
        require(sys.platform == "linux" and os.geteuid() != 0, "Require a non-root Linux Guard")
        self.upstream = str(IPv4Address(upstream_ip))
        self.proc = Path("/proc/self")
        self.samples = {}
        self.listeners = None
        self.pending = None

    def _snapshot(self):
        _, owned = socket_inodes(self.proc)
        listeners, forwarded, client = [], [], []
        for row in sockets(self.proc):
            if row["local"][0] == EMBEDDED and row["remote"] == ("0.0.0.0", 0):
                listeners.append(row)
            elif row["remote"] == (self.upstream, 53):
                forwarded.append(row)
            elif row["remote"] == (EMBEDDED, 53):
                client.append(row)
        for row in (*listeners, *forwarded):
            require(row["uid"] == 0 and row["inode"] > 0 and row["inode"] not in owned,
                    "Resolver socket does not match root-owned non-Guard socket evidence")
        for row in client:
            require(row["uid"] == os.geteuid() and row["inode"] in owned,
                    "Client resolver socket is absent from Guard FDs")
        require(sorted((row["protocol"], row["state"]) for row in listeners)
                == [("tcp", "0A"), ("udp", "07")], "Expected the two embedded-DNS listeners")
        return {
            "when": time.monotonic(),
            "listeners": sorted(listeners, key=lambda row: row["protocol"]),
            "forwarded": forwarded,
            "client": client,
        }

    def sample(self, phase):
        require(phase not in self.samples, "Duplicate resolver accounting phase")
        row = self._snapshot()
        if phase == "idle":
            require(self.listeners is None and not (row["forwarded"] or row["client"]),
                    "Unexpected resolver activity at idle")
            self.listeners = row["listeners"]
        else:
            require(self.listeners is not None and row["listeners"] == self.listeners,
                    "Embedded DNS listener identities changed during the trial")
            kind, _, wave = phase.partition("-")
            require(bool(wave) and kind in ("pending", "overlap", "drained"),
                    "Unexpected resource accounting phase")
            if kind == "pending":
                require(self.pending is None and len(row["forwarded"]) == len(row["client"]) == 1,
                        "Expected exactly one forwarder socket and one Guard DNS socket")
                require(all(sock["protocol"] == "udp" for sock in (*row["forwarded"], *row["client"])),
                        "Unexpected TCP fallback for a held lookup")
                self.pending = wave
            elif kind == "overlap":
                require(self.pending == wave and len(row["forwarded"]) == len(row["client"]) == 2,
                        "Expected exactly two forwarder sockets and two Guard DNS sockets")
                require(all(sock["protocol"] == "udp" for sock in (*row["forwarded"], *row["client"])),
                        "Unexpected TCP fallback for concurrent held lookups")
            else:
                require(self.pending == wave, "Drain does not match the held lookup")
                deadline = time.monotonic() + 1
                while row["forwarded"] or row["client"]:
                    require(time.monotonic() < deadline, "Transient resolver sockets did not retire")
                    time.sleep(.01)
                    row = self._snapshot()
                    require(row["listeners"] == self.listeners, "Embedded DNS listener identities changed")
                self.pending = None
        self.samples[phase] = row

    def report(self):
        require(self.pending is None and len(self.samples) >= 3, "Incomplete resolver lifecycle evidence")
        return {
            "scope": "Linux network namespace and Guard FD census, resolver process FD ownership sampled separately",
            "upstream": self.upstream,
            "samples": self.samples,
        }


class DockerDaemonCensus:
    """Sample process-wide dockerd resources if the native host exposes them."""

    def __init__(self, *, require_fds=False, read_fds_with_sudo=False):
        self.proc = None
        self.start = None
        self.samples = {}
        self.unavailable = None
        self.require_fds = require_fds
        self.read_fds_with_sudo = read_fds_with_sudo
        if sys.platform != "linux":
            self.unavailable = "Docker Desktop engine Linux /proc is outside the macOS host"
            return
        try:
            pid = int(Path("/run/docker.pid").read_text().strip())
        except (OSError, ValueError):
            matches = []
            for proc in Path("/proc").iterdir():
                if proc.name.isdecimal():
                    try:
                        if (proc / "comm").read_text().strip() == "dockerd":
                            matches.append(int(proc.name))
                    except (FileNotFoundError, PermissionError, ProcessLookupError):
                        continue
            if len(matches) != 1:
                self.unavailable = "Exactly one visible native Docker daemon could not be identified"
                return
            (pid,) = matches
        self.proc = Path("/proc") / str(pid)
        self.start = daemon_identity(self.proc)

    def _fds_with_sudo(self):
        # Existing fixture host only. This isolated interpreter executes just
        # this module's fixed PID/inode reader and never imports the application.
        require(os.environ.get("GITHUB_ACTIONS") == "true"
                and os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted"
                and os.geteuid() != 0 and not Path("/.dockerenv").exists(),
                "Elevated Docker FD observation requires a disposable hosted Linux runner")
        result = subprocess.run(
            ["/usr/bin/sudo", "-n", "--", str(Path(sys.executable).resolve()), "-I",
             str(Path(__file__).resolve()), "--read-dockerd-fds", self.proc.name, str(self.start)],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=3, check=False,
        )
        require(result.returncode == 0, "Read-only Docker daemon FD observation failed")
        value = json.loads(result.stdout)
        require(set(value) == {"fds", "socket_inodes"} and type(value["fds"]) is int
                and value["fds"] >= 0 and isinstance(value["socket_inodes"], list)
                and len(value["socket_inodes"]) <= value["fds"]
                and all(type(item) is int and item > 0 for item in value["socket_inodes"]),
                "Invalid Docker daemon FD observation")
        return value

    def sample(self, phase):
        require(phase not in self.samples, "Duplicate daemon accounting phase")
        if self.proc is None:
            require(not self.require_fds, "Docker daemon descriptor evidence is unavailable")
            return
        require(daemon_identity(self.proc) == self.start, "Docker daemon changed during evidence collection")
        status = dict(row.split(":", 1) for row in (self.proc / "status").read_text().splitlines())
        result = {key: int(status[key].split()[0]) for key in ("Threads", "VmRSS", "VmHWM", "FDSize")}
        result["when"] = time.monotonic()
        try:
            count, inodes = socket_inodes(self.proc)
        except PermissionError as exc:
            if self.read_fds_with_sudo:
                result.update(fd_access="read", fd_reader="sudo-read-only", **self._fds_with_sudo())
            else:
                result["fd_access"] = errno.errorcode[exc.errno]
                require(not self.require_fds, "Docker daemon descriptor access denied")
        else:
            result.update(fd_access="read", fd_reader="direct", fds=count, socket_inodes=sorted(inodes))
        require(daemon_identity(self.proc) == self.start, "Docker daemon changed during process sampling")
        self.samples[phase] = result

    def report(self):
        if self.proc is None:
            return {"unavailable": self.unavailable}
        return {
            "scope": "Entire shared dockerd process, sampled totals include Docker work outside the fixture",
            "pid": int(self.proc.name),
            "start_ticks": self.start,
            "samples": self.samples,
        }


if __name__ == "__main__":
    require(sys.platform == "linux" and os.geteuid() == 0 and len(sys.argv) == 4
            and sys.argv[1] == "--read-dockerd-fds", "Expected elevated Docker FD reader arguments")
    print(json.dumps(read_daemon_fds(int(sys.argv[2]), int(sys.argv[3]))))
