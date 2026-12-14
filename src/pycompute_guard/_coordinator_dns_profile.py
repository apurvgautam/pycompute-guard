"""Checked enrollment for the supported mixed Docker embedded-DNS Guard."""
from __future__ import annotations

from dataclasses import dataclass
import ipaddress
import json
import os
from pathlib import Path
import platform
import stat
import sys

from ._coordinator_config import SharedConfig, _MIXED_DNS_PORTS, _object, _pairs, hostname_part
from ._coordinator_files import FileKind, ProtectedFilePolicy
from .errors import ConfigurationError


_PROFILE = "mixed-docker-nss-v1"
_FIELDS = {
    "schema_version", "profile", "domain_id", "project_id", "slot_id",
    "hostname", "bridge_subnet", "bridge_gateway",
}
_RESOLVER_ENV = {"LOCALDOMAIN", "RES_OPTIONS", "HOSTALIASES", "LD_PRELOAD", "LD_AUDIT"}
_RESOLVER_OPTIONS = {"ndots:0", "timeout:5", "attempts:1", "edns0"}
_PRIVATE_RANGES = tuple(map(ipaddress.IPv4Network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))


def _unsupported() -> ConfigurationError:
    return ConfigurationError("Hostname Guard requires the approved mixed Docker DNS profile")


def _read_rows(path: Path, *, system_file: bool = False) -> list[list[str]]:
    if system_file:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022:
            raise _unsupported()
    with path.open("rb") as stream:
        raw = stream.read(16385)
    if len(raw) > 16384:
        raise _unsupported()
    return [line.split("#", 1)[0].split() for line in raw.decode("ascii").splitlines()]


def _check_container() -> None:
    if (sys.platform != "linux" or platform.machine() != "x86_64"
            or sys.implementation.name != "cpython" or sys.version_info[:2] != (3, 12)
            or platform.libc_ver() != ("glibc", "2.41") or os.geteuid() == 0
            or not Path("/.dockerenv").is_file() or Path("/var/run/docker.sock").exists()
            or Path("/run/docker.sock").exists()):
        raise _unsupported()
    kernel = os.uname()
    if (any(word in (kernel.release + kernel.version).lower()
            for word in ("microsoft", "wsl", "linuxkit", "docker-desktop"))
            or {"WSL_INTEROP", "WSL_DISTRO_NAME"} & os.environ.keys()):
        raise _unsupported()


def _check_platform() -> None:
    _check_container()
    if Path("/ledger").exists() or _RESOLVER_ENV & os.environ.keys():
        raise _unsupported()


def _check_nss(hostname: str) -> None:
    if any(Path(path).exists() for path in ("/run/nscd/socket", "/var/run/nscd/socket", "/var/run/nscd/nscd.sock")):
        raise _unsupported()
    etc = Path("/etc")
    hosts = [row[1:] for row in _read_rows(etc / "nsswitch.conf", system_file=True)
             if row and row[0] == "hosts:"]
    aliases = {name.lower().rstrip(".") for row in _read_rows(etc / "hosts", system_file=True)
               for name in row[1:]}
    if hosts != [["files", "dns"]] or hostname in aliases:
        raise _unsupported()
    resolv = [row for row in _read_rows(etc / "resolv.conf", system_file=True) if row]
    nameservers = [row[1:] for row in resolv if row[0] == "nameserver"]
    options = [row[1:] for row in resolv if row[0] == "options"]
    search = [row[1:] for row in resolv if row[0] == "search"]
    if (nameservers != [["127.0.0.11"]] or len(options) != 1
            or len(options[0]) != len(_RESOLVER_OPTIONS) or set(options[0]) != _RESOLVER_OPTIONS
            or search not in ([], [["."]]) or len(resolv) != 2 + len(search)):
        raise _unsupported()


def _route_ip(field: str) -> ipaddress.IPv4Address:
    return ipaddress.IPv4Address(bytes.fromhex(field)[::-1])


def _ordinary_bridge() -> tuple[ipaddress.IPv4Network, ipaddress.IPv4Address]:
    routes = _read_rows(Path("/proc/net/route"))[1:]
    if (len(routes) != 2 or any(len(row) != 11 for row in routes)
            or routes[0][0] != routes[1][0]):
        raise _unsupported()
    default, connected = sorted(routes, key=lambda row: _route_ip(row[1]))
    zero = ipaddress.IPv4Address("0.0.0.0")
    gateway = _route_ip(default[2])
    subnet = ipaddress.IPv4Network((_route_ip(connected[1]), str(_route_ip(connected[7]))))
    if (_route_ip(default[1]) != zero or _route_ip(default[7]) != zero or _route_ip(connected[2]) != zero
            or int(default[3], 16) != 3 or int(connected[3], 16) != 1
            or not any(subnet.subnet_of(private) for private in _PRIVATE_RANGES)
            or gateway not in subnet or gateway in (subnet.network_address, subnet.broadcast_address)):
        raise _unsupported()
    return subnet, gateway


def verify_dns_coordinator(*, serving: bool) -> None:
    """Bootstrap is offline; serving also needs the actual ordinary bridge."""
    try:
        _check_container()
        if serving:
            _ordinary_bridge()
    except (OSError, ValueError):
        raise _unsupported() from None


@dataclass(frozen=True, slots=True)
class _DnsProfile:
    hostname: str
    subnet: ipaddress.IPv4Network
    gateway: ipaddress.IPv4Address

    def verify_runtime(self) -> None:
        """Check observable conditions without contacting a resolver or Docker."""
        try:
            _check_platform()
            _check_nss(self.hostname)
            if _ordinary_bridge() != (self.subnet, self.gateway):
                raise _unsupported()
        except (OSError, ValueError):
            raise _unsupported() from None

    def allows_address(self, address: str) -> bool:
        target = ipaddress.IPv4Address(address)
        return target in self.subnet and target not in (
            self.subnet.network_address, self.subnet.broadcast_address, self.gateway,
        )


def _parse(data: bytes, config: SharedConfig) -> _DnsProfile:
    try:
        document = _object(json.loads(data, object_pairs_hook=_pairs), _FIELDS, set())
        hostname = hostname_part(config.acquire_url)
        ports = tuple(int(origin.rsplit(":", 1)[1]) for origin in (
            config.acquire_url, config.observe_url, config.settlement_url,
        ))
        if (type(document["schema_version"]) is not int or document["schema_version"] != 1
                or document["profile"] != _PROFILE or document["domain_id"] != config.domain_id
                or document["project_id"] != config.project_id or document["slot_id"] != config.slot_id
                or hostname is None or "." not in hostname or document["hostname"] != hostname
                or ports != _MIXED_DNS_PORTS
                or type(document["bridge_subnet"]) is not str or type(document["bridge_gateway"]) is not str):
            raise _unsupported()
        subnet = ipaddress.IPv4Network(document["bridge_subnet"])
        gateway = ipaddress.IPv4Address(document["bridge_gateway"])
        if (document["bridge_subnet"] != subnet.with_prefixlen
                or not any(subnet.subnet_of(private) for private in _PRIVATE_RANGES)
                or gateway not in subnet or gateway in (subnet.network_address, subnet.broadcast_address)):
            raise _unsupported()
        return _DnsProfile(hostname, subnet, gateway)
    except (ValueError, UnicodeError, TypeError, RecursionError):
        raise _unsupported() from None


def claim_dns_profile(config: SharedConfig) -> tuple[_DnsProfile, int]:
    """Hold one exclusive enrollment claim before the Guard may issue DNS."""
    # Check the platform before importing its locking primitive or traversing
    # the enrollment path. Neither Docker nor host-level access is used.
    path = config.dns_profile_file
    if path is None or sys.platform != "linux":
        raise _unsupported()
    _check_platform()
    import fcntl
    from ._coordinator_files import _hold_protected_file

    uid = os.geteuid()
    lock: int | None = None
    try:
        with _hold_protected_file(path, FileKind.DNS_PROFILE, ProtectedFilePolicy(uid, (0, uid))) as held:
            if not os.fstatvfs(held.fd).f_flag & os.ST_RDONLY:
                raise _unsupported()
            profile = _parse(held.opened.data, config)
            profile.verify_runtime()
            lock = os.dup(held.fd)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return profile, lock
    except (OSError, ConfigurationError):
        if lock is not None:
            os.close(lock)
        raise _unsupported() from None
