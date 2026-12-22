"""Offline-only workload commands and protected enrollment receiver."""
from __future__ import annotations

import argparse
import base64
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
import ctypes
from ipaddress import IPv4Address, IPv4Network
import json
import os
from pathlib import Path
import re
import secrets
import signal
import stat
import sys
from typing import BinaryIO


SERVICE_CIDR = "10.96.0.0/16"
SERVICE_NETWORK = IPv4Network(SERVICE_CIDR)
RESERVED_SERVICE_IPS = frozenset(map(IPv4Address, (
    "10.96.0.0", "10.96.0.1", "10.96.0.10", "10.96.255.255",
)))
ROLES = {
    "bootstrap": 10001, "coordinator": 10001, "app-a": 10002,
    "app-b": 10003, "operator": 10004, "peer": 10005, "sink": 10006,
}
SERVER_FILES = frozenset({
    "config.json", "admin.token", "slot-a.token", "slot-b.token", "server.pem", "server.key",
})
APP_FILES = frozenset({"slot.token", "ca.pem", "shared.json"})
FILES = {
    "bootstrap": SERVER_FILES, "coordinator": SERVER_FILES, "app-a": APP_FILES,
    "app-b": APP_FILES, "operator": frozenset({"admin.token", "ca.pem", "observe.json"}),
    "peer": frozenset(), "sink": frozenset(),
}
MAX_PACKET_BYTES = 64 * 1024
MAX_SIGNAL_BYTES = 1024
MAX_WORK_ITERATIONS = 1_000_000
STAGE = Path("/stage")
MATERIAL = "material"
_DIRECTORY_FLAGS = (os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
                    if sys.platform in {"darwin", "linux"} else None)
_FILE_CAPS = {".json": 4096, ".pem": 8192, ".key": 8192, ".token": 64}
_TOKEN = re.compile(rb"[0-9a-f]{64}")
_RUN = re.compile(r"[a-z](?:[a-z0-9-]{0,30}[a-z0-9])?", re.ASCII)
_UID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_MARKER = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}", re.ASCII)
_SIGNALS = frozenset({"barrier", "challenge", "evidence", "authorize"})


def service_ip(value: str, service_cidr: str = SERVICE_CIDR) -> str:
    if service_cidr != SERVICE_CIDR:
        raise ValueError("Require the canonical Service CIDR 10.96.0.0/16")
    if type(value) is not str or len(value) > 15:
        raise ValueError("Require a usable numeric IPv4 ClusterIP in the Service CIDR")
    try:
        address = IPv4Address(value)
    except ValueError:
        raise ValueError("Require a usable numeric IPv4 ClusterIP in the Service CIDR") from None
    if str(address) != value or address not in SERVICE_NETWORK or address in RESERVED_SERVICE_IPS:
        raise ValueError("Require a usable numeric IPv4 ClusterIP in the Service CIDR")
    return value


def _json_bytes(value: object) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode("ascii")


def _json_object(raw: bytes, cap: int) -> dict[str, object]:
    if type(raw) is not bytes or not 0 < len(raw) <= cap:
        raise ValueError("Invalid fixture input size")
    try:
        value = json.loads(raw)
        if type(value) is dict and _json_bytes(value) == raw:
            return value
    except (ValueError, RecursionError):
        pass
    raise ValueError("Invalid canonical fixture input")


def _check_files(role: str, files: Mapping[str, bytes]) -> None:
    if role not in FILES or files.keys() != FILES[role]:
        raise ValueError("Invalid enrollment file set")
    for name, data in files.items():
        suffix = Path(name).suffix
        if type(data) is not bytes or not 0 < len(data) <= _FILE_CAPS[suffix]:
            raise ValueError("Invalid enrollment file size")
        if suffix == ".token" and _TOKEN.fullmatch(data) is None:
            raise ValueError("Invalid enrollment credential encoding")


def encode_packet(role: str, files: Mapping[str, bytes]) -> bytes:
    _check_files(role, files)
    encoded = {name: base64.b64encode(data).decode("ascii") for name, data in files.items()}
    raw = _json_bytes({"version": 1, "role": role, "files": encoded})
    if len(raw) > MAX_PACKET_BYTES:
        raise ValueError("Invalid enrollment packet size")
    return raw


def decode_packet(role: str, raw: bytes) -> dict[str, bytes]:
    packet = _json_object(raw, MAX_PACKET_BYTES)
    if (role not in FILES or packet.keys() != {"version", "role", "files"}
            or type(packet["version"]) is not int or packet["version"] != 1 or packet["role"] != role):
        raise ValueError("Invalid enrollment packet header")
    encoded = packet["files"]
    if type(encoded) is not dict or encoded.keys() != FILES[role]:
        raise ValueError("Invalid enrollment file set")
    try:
        files = {name: base64.b64decode(data, validate=True) for name, data in encoded.items()}
    except (ValueError, TypeError):
        raise ValueError("Invalid enrollment file encoding") from None
    if encode_packet(role, files) != raw:
        raise ValueError("Invalid canonical enrollment packet")
    return files


def absolute_path(raw: str) -> Path:
    path = Path(raw)
    if (not path.is_absolute() or path.anchor != "/" or str(path) != raw
            or any(part == ".." for part in path.parts)
            or any(ord(char) < 32 or ord(char) == 127 for char in raw)):
        raise ValueError("Require a canonical absolute path")
    return path


@contextmanager
def open_directory(path: Path, *, excluded: os.stat_result | None = None) -> Iterator[int]:
    """Walk protected paths without symlinks or an excluded directory identity."""
    if _DIRECTORY_FLAGS is None:
        raise ValueError("Protected directories require Darwin or Linux")
    path = absolute_path(str(path))
    uid = os.geteuid()
    fd = os.open("/", _DIRECTORY_FLAGS)
    try:
        for part in (*path.parts[1:], None):
            parent = os.fstat(fd)
            if excluded is not None and os.path.samestat(parent, excluded):
                raise ValueError("Require a directory outside the source tree")
            if part is None:
                break
            if parent.st_uid not in (0, uid) or parent.st_mode & 0o022:
                raise ValueError("Require protected directory ancestors")
            next_fd = os.open(part, _DIRECTORY_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        yield fd
    finally:
        os.close(fd)


def publish_directory(source_fd: int, source_name: str, target_fd: int, target_name: str) -> None:
    """Publish atomically, including refusal if an empty destination appeared."""
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "linux":
        rename, flags = libc.renameat2, 1  # RENAME_NOREPLACE
    elif sys.platform == "darwin":
        rename, flags = libc.renameatx_np, 4  # RENAME_EXCL
    else:
        raise ValueError("Atomic no-replace directory publication unavailable")
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    if rename(source_fd, os.fsencode(source_name), target_fd, os.fsencode(target_name), flags) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def _verify_material(fd: int, role: str) -> None:
    uid = os.geteuid()
    directory = os.fstat(fd)
    if directory.st_uid != uid or stat.S_IMODE(directory.st_mode) != 0o700:
        raise ValueError("Invalid enrollment directory owner or mode")
    remaining = set(FILES[role])
    with os.scandir(fd) as entries:
        for entry in entries:
            if entry.name not in remaining:
                raise ValueError("Invalid enrollment file set")
            info = entry.stat(follow_symlinks=False)
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != uid
                    or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1
                    or not 0 < info.st_size <= _FILE_CAPS[Path(entry.name).suffix]):
                raise ValueError("Invalid enrollment file type, owner, mode, links or size")
            remaining.remove(entry.name)
    if remaining:
        raise ValueError("Incomplete enrollment file set")


def verify_enrollment(path: Path, role: str) -> None:
    """Check the role's files, effective-UID ownership, metadata and read-only status."""
    with open_directory(path) as fd:
        _verify_material(fd, role)
        if not os.fstatvfs(fd).f_flag & os.ST_RDONLY:
            raise ValueError("Require a read-only enrollment mount")


def receive(role: str, raw: bytes, *, stage: Path = STAGE, offline: bool = False) -> None:
    """Validate an entire packet before creating anything, then publish once."""
    files = decode_packet(role, raw)
    uid = os.geteuid()
    if uid == 0 or (not offline and (stage != STAGE or (uid, os.getegid()) != (ROLES[role], ROLES[role]))):
        raise ValueError("Require the non-root receiver identity")
    with open_directory(stage) as stage_fd:
        info = os.fstat(stage_fd)
        expected = (uid, 0o700) if offline else (0, 0o1777)
        if (info.st_uid, stat.S_IMODE(info.st_mode)) != expected:
            raise ValueError("Invalid staging directory owner or mode")
        if not offline:
            # The designated memory emptyDir has a separate device from its parent.
            with open_directory(stage.parent) as parent_fd:
                if info.st_dev == os.fstat(parent_fd).st_dev:
                    raise ValueError("Require a separate staging mount")
        pending = f".pending-{secrets.token_hex(16)}"
        os.mkdir(pending, mode=0o700, dir_fd=stage_fd)
        pending_fd = os.open(pending, _DIRECTORY_FLAGS, dir_fd=stage_fd)
        try:
            for name, data in files.items():
                fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
                             mode=0o600, dir_fd=pending_fd)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
            _verify_material(pending_fd, role)
            publish_directory(stage_fd, pending, stage_fd, MATERIAL)
        finally:
            try:
                _clean_pending(stage_fd, pending, pending_fd, files)
            finally:
                os.close(pending_fd)


def _clean_pending(stage_fd: int, pending: str, pending_fd: int, files: Mapping[str, bytes]) -> None:
    try:
        current = os.stat(pending, dir_fd=stage_fd, follow_symlinks=False)
    except FileNotFoundError:
        # Publication may have completed immediately before an interruption.
        return
    if not os.path.samestat(current, os.fstat(pending_fd)):
        raise ValueError("Staging directory identity changed")
    for name in files:
        try:
            os.unlink(name, dir_fd=pending_fd)
        except FileNotFoundError:
            pass
    os.rmdir(pending, dir_fd=stage_fd)


def parse_signal(raw: bytes, *, run: str, recipient_uid: str, generation: int | None,
                 step: int, kind: str) -> str:
    """Accept a nonsecret signal only for the exact expected recipient and step."""
    payload = _json_object(raw, MAX_SIGNAL_BYTES)
    if (payload.keys() != {"run", "recipient_uid", "generation", "step", "kind", "value"}
            or type(run) is not str or _RUN.fullmatch(run) is None
            or type(recipient_uid) is not str or _UID.fullmatch(recipient_uid) is None
            or type(kind) is not str or kind not in _SIGNALS
            or type(step) is not int or not 1 <= step <= 2**31 - 1
            or (generation is not None
                and (type(generation) is not int or not 1 <= generation <= 2**63 - 1))
            or payload["run"] != run or payload["recipient_uid"] != recipient_uid
            or payload["kind"] != kind or type(payload["step"]) is not int or payload["step"] != step
            or type(payload["generation"]) is not type(generation) or payload["generation"] != generation):
        raise ValueError("Fixture signal binding mismatch")
    value = payload["value"]
    if type(value) is not str or _MARKER.fullmatch(value) is None:
        raise ValueError("Invalid fixture signal value")
    return value


def synthetic_work(marker: str, iterations: int) -> dict[str, str | int]:
    """Produce a finite CPU result without networking or a workload entry point."""
    if (type(marker) is not str or _MARKER.fullmatch(marker) is None
            or type(iterations) is not int or not 1 <= iterations <= MAX_WORK_ITERATIONS):
        raise ValueError("Invalid synthetic work inputs")
    checksum = 0
    for byte in marker.encode("ascii"):
        checksum = (checksum * 33 + byte) % 1_000_003
    for _ in range(iterations):
        checksum = (checksum * 33 + 1) % 1_000_003
    return {"marker": marker, "worker_pid": os.getpid(), "checksum": checksum}


def _stdin_packet(stream: BinaryIO) -> bytes:
    def deadline(signum: int, frame: object) -> None:
        raise TimeoutError("Enrollment stdin deadline exceeded")

    previous = signal.signal(signal.SIGALRM, deadline)
    try:
        signal.alarm(15)
        return stream.read(MAX_PACKET_BYTES + 1)
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, previous)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("pod", "wait", "receive"):
        sub = commands.add_parser(command)
        sub.add_argument("role", choices=ROLES)
        if command == "receive":
            sub.add_argument("--offline-stage", type=absolute_path)
    args = parser.parse_args()
    if args.command != "receive":
        print("Kubernetes fixture execution requires separate qualification.", file=sys.stderr)
        return 2
    try:
        os.umask(0o077)
        receive(args.role, _stdin_packet(sys.stdin.buffer),
                stage=args.offline_stage or STAGE, offline=args.offline_stage is not None)
    except (AttributeError, OSError, ValueError, KeyboardInterrupt):
        print("Enrollment receiver refused fixture input.", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
