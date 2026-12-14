"""Read the finite groups of an operator-provisioned native cgroup v2 envelope."""
from __future__ import annotations

from contextlib import ExitStack
from dataclasses import dataclass
from errno import ELOOP
from fractions import Fraction
import os
from pathlib import Path, PurePosixPath
from stat import S_ISDIR, S_ISREG
from threading import Event, Lock, Thread
from time import monotonic_ns
from typing import Literal

from ._coordinator_files import _required_open_flag
from ._linux_resources import Device, _decode, _device_id, _parse_members, _path
from ._platform import _read, _unsigned
from .errors import ConfigurationError

_MOUNT = Path("/sys/fs/cgroup")
_THREAD = Path("/proc/thread-self")
_ROOT = PurePosixPath("/")
_SCOPE_FILES = ("cgroup.type", "memory.max", "memory.current")
_NON_DOMAIN = ("domain threaded\n", "domain invalid\n", "threaded\n")
_U64 = 2**64 - 1
_SECOND_NS = 1_000_000_000
_JOIN_TIMEOUT_SECONDS = 2
Identity = tuple[int, int]


@dataclass(frozen=True)
class CgroupMemoryReading:
    status: Literal["known", "unknown", "lost"]
    usage: tuple[int, int] | None = None
    finite_groups: tuple[PurePosixPath, ...] = ()


_UNKNOWN = CgroupMemoryReading("unknown")
_LOST = CgroupMemoryReading("lost")


class _ScopeLost(Exception):
    """Positive evidence that the bound topology changed."""


@dataclass(frozen=True)
class _MountEntry:
    mount_id: int
    parent_id: int
    device: Device
    root: PurePosixPath
    point: PurePosixPath
    filesystem: str


def _mount_entries(text: str | None) -> dict[int, _MountEntry] | None:
    # The discovery parser skips non-cgroup mounts and incomplete records.
    # Here a skipped record could hide an overlay or look like removal.
    if text is None or not text.endswith("\n"):
        return None
    entries: dict[int, _MountEntry] = {}
    for line in text.split("\n")[:-1]:
        before, sep, after = line.partition(" - ")
        fields, rest = before.split(), after.split()
        if not sep or len(fields) < 6 or len(rest) != 3:
            return None
        mount_id, parent_id = map(_unsigned, fields[:2])
        device = fields[2].split(":")
        if len(device) != 2:
            return None
        major, minor = map(_unsigned, device)
        root, point = _path(_decode(fields[3])), _path(_decode(fields[4]))
        if (mount_id is None or mount_id in entries or parent_id is None
                or major is None or minor is None or root is None or point is None):
            return None
        entries[mount_id] = _MountEntry(mount_id, parent_id, (major, minor), root, point, rest[0])
    return entries or None


def _mount_scope(paths: set[PurePosixPath]) -> tuple[_MountEntry, ...] | None:
    entries = _mount_entries(_read(_THREAD / "mountinfo"))
    if entries is None:
        return None
    root = PurePosixPath(_MOUNT)
    views = [entry for entry in entries.values() if entry.point == root]
    if len(views) != 1 or views[0].root != _ROOT or views[0].filesystem != "cgroup2":
        raise _ScopeLost
    # A bind mount can have the very same device, including over one file.
    if any(entry.point in paths and entry.point != root for entry in entries.values()):
        raise _ScopeLost

    ancestry = [views[0]]
    visited = {views[0].mount_id}
    while ancestry[-1].parent_id in entries:
        parent = entries[ancestry[-1].parent_id]
        if parent.mount_id in visited or not root.is_relative_to(parent.point):
            return None
        visited.add(parent.mount_id)
        ancestry.append(parent)
    if any(entry.point in root.parents and entry.mount_id not in visited for entry in entries.values()):
        raise _ScopeLost
    return tuple(ancestry)


def _identity(info: os.stat_result) -> Identity:
    return info.st_dev, info.st_ino


def _checked_read(directory: int, name: str, device: int) -> tuple[str, Identity]:
    before = os.stat(name, dir_fd=directory, follow_symlinks=False)
    if not S_ISREG(before.st_mode) or before.st_dev != device:
        raise _ScopeLost
    try:
        flags = os.O_RDONLY | _required_open_flag("O_NOFOLLOW") | _required_open_flag("O_NONBLOCK")
        descriptor = os.open(name, flags, dir_fd=directory)
    except OSError as exc:
        if exc.errno == ELOOP:
            raise _ScopeLost from exc
        raise
    try:
        opened = os.fstat(descriptor)
        if not S_ISREG(opened.st_mode) or _identity(opened) != _identity(before):
            raise _ScopeLost
        # Read through the pinned descriptor. Cgroup scalar files are small.
        raw = os.read(descriptor, 128)
        after = os.stat(name, dir_fd=directory, follow_symlinks=False)
        if not S_ISREG(after.st_mode) or _identity(after) != _identity(opened):
            raise _ScopeLost
        if len(raw) == 128 or not raw.endswith(b"\n"):
            raise ValueError("Incomplete cgroup scalar")
        return raw.decode("ascii"), _identity(opened)
    finally:
        os.close(descriptor)


@dataclass(frozen=True)
class _Binding:
    member: PurePosixPath
    mounts: tuple[_MountEntry, ...]
    directories: dict[PurePosixPath, Identity]


class CgroupMemoryProbe:
    """Measure a pinned native view. Invoke from one sampling thread.

    The operator places the coordinator and all participating Guard
    processes inside the named groups, keeps credentials within that
    deployment, and verifies that this is the native hierarchy view.
    This probe corroborates the coordinator's actual thread membership
    and the accounting directories. Container namespace views alone
    cannot establish that operator precondition. A replaced scope requires
    fresh operator enrollment.
    """

    def __init__(self, envelope: PurePosixPath,
                 participant_groups: tuple[PurePosixPath, ...]) -> None:
        if (envelope == _ROOT or not envelope.is_absolute() or ".." in envelope.parts
                or not participant_groups
                or any(not group.is_relative_to(envelope) or ".." in group.parts
                       for group in participant_groups)):
            raise ValueError("Invalid cgroup v2 pressure envelope")
        self._envelope = envelope
        self._participants = participant_groups
        self._bound: _Binding | None = None

    def _membership(self) -> PurePosixPath | None:
        raw = _read(_THREAD / "cgroup")
        if raw is None or not raw.endswith("\n"):
            return None
        members, malformed = _parse_members(raw)
        if malformed:
            return None
        group = members.get("unified")
        if "memory" in members or (group is not None and (
            not group.is_relative_to(self._envelope)
            or (self._bound is not None and group != self._bound.member)
        )):
            raise _ScopeLost
        return group

    @staticmethod
    def _usage(directory: int, device: int) -> tuple[int, int] | None:
        before = _checked_read(directory, "memory.max", device)
        limit = before[0].strip()
        current = None
        if limit != "max":
            raw_current, _ = _checked_read(directory, "memory.current", device)
            current = _unsigned(raw_current.strip())
        after = _checked_read(directory, "memory.max", device)
        if before[1] != after[1]:
            raise _ScopeLost
        if before[0] != after[0]:
            raise ValueError("Unstable memory limit")
        if limit == "max":
            return None
        capacity = _unsigned(limit)
        if (capacity is None or not 0 < capacity <= _U64 or current is None or current > _U64):
            raise ValueError("Invalid memory counters")
        return current, capacity

    @staticmethod
    def _directory_identity(name: Path | str, parent: int | None, device: Device) -> Identity:
        try:
            info = os.stat(name, dir_fd=parent, follow_symlinks=False)
        except (FileNotFoundError, NotADirectoryError) as exc:
            raise _ScopeLost from exc
        if not S_ISDIR(info.st_mode) or _device_id(info.st_dev) != device:
            raise _ScopeLost
        return _identity(info)

    def _read_directories(
        self, groups: list[PurePosixPath], device: Device,
    ) -> tuple[dict[PurePosixPath, Identity], dict[PurePosixPath, tuple[int, int] | None], bool]:
        with ExitStack() as stack:
            directories: dict[PurePosixPath, int] = {}
            identities: dict[PurePosixPath, Identity] = {}
            for group in groups:
                parent = directories.get(group.parent)
                name = _MOUNT if parent is None else group.name
                identity = self._directory_identity(name, parent, device)
                try:
                    flags = os.O_RDONLY | _required_open_flag("O_DIRECTORY") | _required_open_flag("O_NOFOLLOW")
                    descriptor = os.open(name, flags, dir_fd=parent)
                except (FileNotFoundError, NotADirectoryError) as exc:
                    raise _ScopeLost from exc
                stack.callback(os.close, descriptor)
                if _identity(os.fstat(descriptor)) != identity:
                    raise _ScopeLost
                directories[group] = descriptor
                identities[group] = identity
            if self._bound is not None and identities != self._bound.directories:
                raise _ScopeLost
            readings, topologies_known = self._read_groups(directories, identities)
            for group, identity in identities.items():
                parent = None if group == _ROOT else directories[group.parent]
                name = _MOUNT if parent is None else group.name
                if self._directory_identity(name, parent, device) != identity:
                    raise _ScopeLost
            return identities, readings, topologies_known

    def read(self) -> CgroupMemoryReading:
        try:
            member = self._membership()
            groups = {_ROOT}
            expected_member = self._bound.member if self._bound is not None else self._envelope
            for leaf in (*self._participants, member or expected_member):
                groups.add(leaf)
                groups.update(leaf.parents)
            paths = {PurePosixPath(_MOUNT).joinpath(*group.parts[1:]) for group in groups}
            paths.update(path / name for path in tuple(paths) for name in _SCOPE_FILES)
            mounts = _mount_scope(paths)
            if self._bound is not None and mounts is not None and mounts != self._bound.mounts:
                raise _ScopeLost
            if member is None or mounts is None:
                return _UNKNOWN
            try:
                snapshot = self._read_directories(sorted(groups), mounts[0].device)
            except (OSError, ConfigurationError):
                snapshot = None

            ending_member = self._membership()
            ending_mounts = _mount_scope(paths)
            if ((ending_member is not None and ending_member != member)
                    or (ending_mounts is not None and ending_mounts != mounts)):
                raise _ScopeLost
            if ending_member is None or ending_mounts is None or snapshot is None:
                return _UNKNOWN
            identities, usages, topologies_known = snapshot
            common = [group for group in groups if group != _ROOT and self._envelope.is_relative_to(group)]
            if all(group in usages and usages[group] is None for group in common):
                return _LOST if self._bound is not None else _UNKNOWN
            if not topologies_known or len(usages) != len(groups) - 1:
                return _UNKNOWN
            readings = {group: usage for group, usage in usages.items() if usage is not None}
            self._bound = _Binding(member, mounts, identities)
            largest = max(readings.values(), key=lambda usage: Fraction(*usage))
            return CgroupMemoryReading("known", largest, tuple(readings))
        except _ScopeLost:
            return _LOST

    @staticmethod
    def _topology(directory: int, device: int) -> bool:
        try:
            topology, _ = _checked_read(directory, "cgroup.type", device)
        except (OSError, ValueError):
            return False
        if topology in _NON_DOMAIN:
            raise _ScopeLost
        return topology == "domain\n"

    def _read_groups(
        self, directories: dict[PurePosixPath, int], identities: dict[PurePosixPath, Identity],
    ) -> tuple[dict[PurePosixPath, tuple[int, int] | None], bool]:
        readings: dict[PurePosixPath, tuple[int, int] | None] = {}
        topologies_known = True
        for group, directory in directories.items():
            if group == _ROOT:
                continue
            device, _ = identities[group]
            topologies_known &= self._topology(directory, device)
            try:
                readings[group] = self._usage(directory, device)
            except (OSError, ValueError):
                continue
        for group, directory in directories.items():
            if group != _ROOT:
                topologies_known &= self._topology(directory, identities[group][0])
        return readings, topologies_known


@dataclass(frozen=True)
class PressureCapture:
    scheduled_ns: int
    observed_ns: int
    reading: CgroupMemoryReading
    last_loss_ns: int | None
    started_ns: int | None = None


class CgroupPressureMonitor:
    """Sample outside the owner with one coalesced capture and a loss latch."""

    def __init__(self, probe: CgroupMemoryProbe) -> None:
        self._probe = probe
        self._stop = Event()
        self._lock = Lock()
        self._latest: PressureCapture | None = None
        self._thread = Thread(target=self._run, name="pcg-cgroup-memory", daemon=True)

    def start(self) -> None:
        with self._lock:
            if not self._stop.is_set():
                self._thread.start()

    def close(self) -> None:
        with self._lock:
            self._stop.set()
        if self._thread.ident is None:
            return
        self._thread.join(timeout=_JOIN_TIMEOUT_SECONDS)
        if self._thread.is_alive():
            raise TimeoutError("Cgroup pressure sampler did not stop")

    def latest(self) -> PressureCapture | None:
        with self._lock:
            return self._latest

    def _run(self) -> None:
        last_loss: int | None = None
        start_after = monotonic_ns()
        while not self._stop.is_set():
            started = monotonic_ns()
            if started < start_after:
                self._stop.wait((start_after - started) / _SECOND_NS)
                continue
            start_after = started + _SECOND_NS
            scheduled = started // _SECOND_NS * _SECOND_NS
            reading = self._probe.read()
            observed = monotonic_ns()
            if reading.status == "lost":
                last_loss = observed
            with self._lock:
                if self._stop.is_set():
                    return
                self._latest = PressureCapture(scheduled, observed, reading, last_loss, started)
