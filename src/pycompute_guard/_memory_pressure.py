"""Read the finite groups of an operator-provisioned native cgroup v2 envelope."""
from __future__ import annotations

from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path, PurePosixPath
from stat import S_ISDIR
from threading import Event, Lock, Thread
from time import monotonic_ns
from typing import Literal

from ._linux_resources import _checked_read, _device_id, _mounts, _parse_members
from ._platform import _read, _unsigned

_MOUNT = Path("/sys/fs/cgroup")
_THREAD = Path("/proc/thread-self")
_ROOT = PurePosixPath("/")
_U64 = 2**64 - 1
_SECOND_NS = 1_000_000_000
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


class CgroupMemoryProbe:
    """Measure a pinned native view. Invoke from one sampling thread.

    The operator places the coordinator and all participating Guard
    processes inside the named groups, keeps credentials within that
    deployment, and verifies that this is the native hierarchy view.
    This probe corroborates the coordinator's actual thread membership
    and the accounting directories. Container namespace views alone
    cannot establish that operator precondition.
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
        self._bound: tuple[PurePosixPath, dict[PurePosixPath, Identity]] | None = None

    @staticmethod
    def _identity(path: Path, device: tuple[int, int]) -> Identity:
        info = path.stat(follow_symlinks=False)
        if not S_ISDIR(info.st_mode) or _device_id(info.st_dev) != device:
            raise _ScopeLost
        return info.st_dev, info.st_ino

    @staticmethod
    def _usage(path: Path, device: int) -> tuple[int, int] | None:
        before = _checked_read(path / "memory.max", device)
        if before is None:
            raise ValueError("Missing memory.max")
        limit = before.strip()
        if limit == "max":
            return None
        capacity = _unsigned(limit)
        current_raw = _checked_read(path / "memory.current", device)
        current = _unsigned(current_raw.strip()) if current_raw is not None else None
        if (capacity is None or not 0 < capacity <= _U64 or current is None
                or current > _U64 or before != _checked_read(path / "memory.max", device)):
            raise ValueError("Unstable or invalid memory counters")
        return current, capacity

    def read(self) -> CgroupMemoryReading:
        membership = _read(_THREAD / "cgroup")
        mountinfo = _read(_THREAD / "mountinfo")
        members, malformed = _parse_members(membership)
        own_group = members.get("unified")
        if malformed or own_group is None or mountinfo is None:
            return _UNKNOWN
        views = [(root, fs, device) for root, mount, fs, _, device in _mounts(mountinfo)
                 if mount == PurePosixPath(_MOUNT)]
        if len(views) != 1 or views[0][:2] != (_ROOT, "cgroup2") or "memory" in members:
            return _LOST
        if not own_group.is_relative_to(self._envelope):
            return _LOST
        device = views[0][2]
        groups = {_ROOT}
        for leaf in (*self._participants, own_group):
            groups.add(leaf)
            groups.update(leaf.parents)
        paths = {group: _MOUNT.joinpath(*group.parts[1:]) for group in sorted(groups)}
        try:
            identities = {group: self._identity(path, device) for group, path in paths.items()}
            if self._bound is not None and (own_group, identities) != self._bound:
                return _LOST
            readings = self._read_groups(paths, identities)
            if any(self._identity(path, device) != identities[group]
                   for group, path in paths.items()):
                return _LOST
        except (_ScopeLost, FileNotFoundError):
            return _LOST
        except (OSError, ValueError):
            return _UNKNOWN
        if membership != _read(_THREAD / "cgroup") or mountinfo != _read(_THREAD / "mountinfo"):
            return _UNKNOWN
        if not any(self._envelope.is_relative_to(group) for group in readings):
            return _UNKNOWN
        self._bound = own_group, identities
        largest = max(readings.values(), key=lambda usage: Fraction(*usage))
        return CgroupMemoryReading("known", largest, tuple(readings))

    def _read_groups(self, paths: dict[PurePosixPath, Path],
                     identities: dict[PurePosixPath, Identity]) -> dict[PurePosixPath, tuple[int, int]]:
        readings: dict[PurePosixPath, tuple[int, int]] = {}
        for group, path in paths.items():
            if group == _ROOT:
                continue
            device, _ = identities[group]
            topology = _checked_read(path / "cgroup.type", device)
            if topology is None:
                raise ValueError("Missing cgroup topology")
            if topology.strip() != "domain":
                raise _ScopeLost
            usage = self._usage(path, device)
            if usage is not None:
                readings[group] = usage
        return readings


@dataclass(frozen=True)
class PressureCapture:
    scheduled_ns: int
    observed_ns: int
    reading: CgroupMemoryReading
    last_loss_ns: int | None


class CgroupPressureMonitor:
    """Sample outside the owner with one coalesced capture and a loss latch."""

    def __init__(self, probe: CgroupMemoryProbe) -> None:
        self._probe = probe
        self._stop = Event()
        self._lock = Lock()
        self._latest: PressureCapture | None = None
        self._thread = Thread(target=self._run, name="pcg-cgroup-memory", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2)

    def latest(self) -> PressureCapture | None:
        with self._lock:
            return self._latest

    def _run(self) -> None:
        last_loss: int | None = None
        while not self._stop.is_set():
            scheduled = monotonic_ns() // _SECOND_NS * _SECOND_NS
            reading = self._probe.read()
            observed = monotonic_ns()
            if reading.status == "lost":
                last_loss = observed
            with self._lock:
                self._latest = PressureCapture(scheduled, observed, reading, last_loss)
            # Skip missed slots instead of treating their samples as a burst.
            delay_ns = _SECOND_NS - observed % _SECOND_NS
            self._stop.wait(delay_ns / _SECOND_NS)
