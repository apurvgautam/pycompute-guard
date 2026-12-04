"""Local read-only platform observations; absent evidence remains unknown."""
from __future__ import annotations

import ctypes
from collections.abc import Callable
from dataclasses import dataclass, field
from fractions import Fraction
import os
from pathlib import Path
import sys

from .resources import CgroupProvenance, Observation, ResourceWarning, Scope, Scheduling, Status


@dataclass
class Discovery:
    observations: list[Observation] = field(default_factory=list)
    warnings: list[ResourceWarning] = field(default_factory=list)
    cpu_bounds: list[Fraction] = field(default_factory=list)
    quotas: list[Fraction] = field(default_factory=list)
    host_count: int | None = None
    allowed_count: int | None = None
    host_memory: int | None = None
    memory_limit: int | None = None
    memory_usage: int | None = None
    memory_headroom: int | None = None
    placement_scope: Scope = "unknown"
    bandwidth_scope: Scope = "unknown"
    memory_scope: Scope = "unknown"
    scheduling: Scheduling = "not_checked"
    cpu_complete: bool = False
    memory_complete: bool = False

    def observe(
        self, key: str, source: str, value: int | float | None, scope: Scope,
        reason: str, status: Status | None = None,
        cgroup: CgroupProvenance | None = None,
    ) -> None:
        self.observations.append(Observation(key=key, source=source, value=value,
            status=status or ("known" if value is not None else "unknown"),
            scope=scope, reason=reason, cgroup=cgroup))


def _read(path: Path) -> str | None:
    try:
        with path.open(encoding="ascii") as stream:
            result = stream.read(65537)
        return result if len(result) <= 65536 else None
    except (OSError, UnicodeError):
        return None


def _unsigned(token: str) -> int | None:
    return int(token) if 0 < len(token) <= 20 and token.isascii() and token.isdecimal() else None


def _positive(value: object) -> int | None:
    return value if isinstance(value, int) and value > 0 else None


def _sysconf(name: str) -> int | None:
    try:
        sysconf: Callable[[str], int] = getattr(os, "sysconf")
        return _positive(sysconf(name))
    except (AttributeError, OSError, ValueError):
        return None


def _sysctl_memory() -> int | None:
    try:
        fn = ctypes.CDLL(None, use_errno=True).sysctlbyname
        fn.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
        fn.restype = ctypes.c_int
        value = ctypes.c_uint64()
        size = ctypes.c_size_t(ctypes.sizeof(value))
        if fn(b"hw.memsize", ctypes.byref(value), ctypes.byref(size), None, 0) == 0 and size.value == ctypes.sizeof(value):
            return _positive(value.value)
    except (AttributeError, OSError):
        pass
    return None


def _windows_memory() -> int | None:
    class Memory(ctypes.Structure):
        _fields_ = [("length", ctypes.c_uint32), ("load", ctypes.c_uint32)] + [(name, ctypes.c_uint64) for name in ("total", "available", "page", "page_available", "virtual", "virtual_available", "extended")]
    try:
        kernel: ctypes.CDLL = getattr(ctypes, "windll").kernel32
        fn = kernel.GlobalMemoryStatusEx
        fn.argtypes = [ctypes.POINTER(Memory)]
        fn.restype = ctypes.c_int
        value = Memory()
        value.length = ctypes.sizeof(value)
        if fn(ctypes.byref(value)):
            return _positive(value.total)
    except (AttributeError, OSError):
        pass
    return None


def _mask_count(groups: int, process: int, system: int, width: int, active: int) -> int | None:
    if groups != 1 or not 0 < active <= width or not 0 < process <= system < (1 << width):
        return None
    if process & ~system or system.bit_count() != active:
        return None
    return process.bit_count()


def _win_affinity() -> int | None:
    try:
        kernel: ctypes.CDLL = getattr(ctypes, "windll").kernel32
        group = kernel.GetActiveProcessorGroupCount
        group.restype = ctypes.c_ushort
        count = kernel.GetActiveProcessorCount
        count.argtypes = [ctypes.c_ushort]
        count.restype = ctypes.c_uint32
        current = kernel.GetCurrentProcess
        current.restype = ctypes.c_void_p
        mask = kernel.GetProcessAffinityMask
        mask.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t), ctypes.POINTER(ctypes.c_size_t)]
        mask.restype = ctypes.c_int
        process, system = ctypes.c_size_t(), ctypes.c_size_t()
        if mask(current(), ctypes.byref(process), ctypes.byref(system)):
            return _mask_count(group(), process.value, system.value, ctypes.sizeof(process) * 8, count(0))
    except (AttributeError, OSError):
        pass
    return None


def _cpu_ids(text: str | None) -> set[int] | None:
    if not text or not text.strip():
        return None
    result: set[int] = set()
    for chunk in text.strip().split(","):
        parts = chunk.split("-")
        values = [_unsigned(p) for p in parts]
        if len(values) not in (1, 2) or None in values:
            return None
        lo, hi = values[0], values[-1]
        if lo is None or hi is None or not 0 <= lo <= hi <= 1048575 or hi - lo > 65535:
            return None
        result.update(range(lo, hi + 1))
        if len(result) > 65536:
            return None
    return result


def _linux_memory() -> int | None:
    text = _read(Path("/proc/meminfo"))
    for line in (text or "").splitlines():
        tokens = line.split()
        if len(tokens) == 3 and tokens[0] == "MemTotal:" and tokens[2] == "kB":
            amount = _unsigned(tokens[1])
            if amount and amount <= (2**64 - 1) // 1024:
                return amount * 1024
    pages, size = _sysconf("SC_PHYS_PAGES"), _sysconf("SC_PAGE_SIZE")
    return pages * size if pages and size and pages * size < 2**64 else None


def _host_count(data: Discovery) -> None:
    # Prefer independently observed OS count over Python configuration.
    count = _sysconf("SC_NPROCESSORS_ONLN") if sys.platform.startswith("linux") else None
    if count is None and sys.platform.startswith("linux"):
        ids = _cpu_ids(_read(Path("/sys/devices/system/cpu/online")))
        count = len(ids) if ids else None
        source = "sysfs"
    else:
        source = "sysconf" if count is not None else "os"
    if count is None:
        source = "os"
        try:
            count = _positive(os.cpu_count())
        except OSError:
            count = None
        if ("cpu_count" in sys._xoptions or "PYTHON_CPU_COUNT" in os.environ) and count is not None:
            data.observe("cpu.host_logical_count", source, count, "guest_or_host",
                         "python_count_override_possible", "unknown")
            return
    data.host_count = count
    data.observe("cpu.host_logical_count", source, count, "guest_or_host", "os_count")
    if count is not None:
        data.cpu_bounds.append(Fraction(count))


def discover() -> Discovery:
    data = Discovery()
    _host_count(data)
    if sys.platform.startswith("linux"):
        from ._linux_resources import probe
        data.host_memory = _linux_memory()
        memsource = "procfs_or_sysconf"
        probe(data)
    elif sys.platform == "darwin":
        data.host_memory = _sysctl_memory()
        memsource = "sysctl"
    elif sys.platform.startswith("win"):
        data.host_memory = _windows_memory()
        memsource = "global_memory_status"
        data.allowed_count = _win_affinity()
        if data.allowed_count:
            data.placement_scope = "process"
            data.cpu_bounds.append(Fraction(data.allowed_count))
        data.observe("cpu.allowed_count", "native", data.allowed_count, "process", "affinity_mask" if data.allowed_count else "partial_or_unknown_mask")
        data.warnings.append(ResourceWarning(code="windows_enforcement_unverified",
            message="Windows Job Object limits and CPU Sets are not inspected."))
    else:
        memsource = "native"
    data.observe("memory.host_total_bytes", memsource, data.host_memory, "guest_or_host", "physical_total")
    if data.memory_scope == "unknown" and data.host_memory:
        data.memory_scope = "guest_or_host"
    if not sys.platform.startswith("linux"):
        data.observe("cpu.quota_ceiling", "native", None, "process", "native_limit_gap")
        data.observe("memory.limit_bytes", "native", None, "process", "native_limit_gap")
    return data
