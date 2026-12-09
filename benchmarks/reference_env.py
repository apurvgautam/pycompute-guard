"""Read-only, local reference-environment preflight; never a benchmark certification.

Observe explicit local application/generator PIDs from a common Linux namespace.
No target process is started, moved, signalled or contacted by this module.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import subprocess
import sys
import time
from typing import Any

GIB = 1024 ** 3
LANES = {"primary": (4, Fraction(4), 4 * GIB),
         "constrained": (2, Fraction(2), 2 * GIB),
         "fractional": (None, Fraction(3, 2), None)}
MAX_READ = 1024 * 1024
MAX_CPUS = 16384
MAX_THREADS = 4096
MAX_PID = 2 ** 31 - 1
NAMESPACE_NAMES = ("mnt", "cgroup", "pid")
MAX_DEPTH = 64
VERIFIED_CFS_MAX_US = (1 << 44) - 1


def read(path: Path) -> str | None:
    try:
        with path.open("rb") as stream:
            content = stream.read(MAX_READ + 1)
        return content.decode("utf-8") if len(content) <= MAX_READ else None
    except (OSError, UnicodeError):
        return None


def uint(value: str | None) -> int | None:
    if value is None:
        return None
    value = value.strip()
    return int(value) if re.fullmatch(r"[0-9]{1,19}", value) else None


def cpus(value: str | None) -> list[int] | None:
    if value is None or not value.strip():
        return None
    result: set[int] = set()
    chunks = value.strip().split(",")
    if len(chunks) > MAX_CPUS:
        return None
    for chunk in chunks:
        match = re.fullmatch(r"([0-9]{1,5})(?:-([0-9]{1,5}))?", chunk)
        if not match:
            return None
        lo = int(match[1])
        hi = int(match[2]) if match[2] else lo
        if not lo <= hi < MAX_CPUS:
            return None
        span = set(range(lo, hi + 1))
        if result & span:
            return None
        result.update(span)
    return sorted(result)


def scalar(value: str | None, *, unlimited: bool = True) -> dict[str, Any]:
    number = uint(value)
    if number is not None:
        return {"status": "finite", "value": number}
    if value is not None and value.strip() == "max" and unlimited:
        return {"status": "unlimited", "value": None}
    return {"status": "unavailable" if value is None else "invalid", "value": None}


def verified_quota_maximum(release: str | None, architecture: str | None) -> int | None:
    # Same narrow upstream kernel families accepted in design 02 §4:
    # v5.15 and v6.12 64-bit kernel/sched/core.c and kernel/sched/sched.h.
    # Vendor suffixes or other versions do not establish the same maximum.
    if architecture in ("x86_64", "aarch64") and release in ("5.15", "5.15.0", "6.12", "6.12.0"):
        return VERIFIED_CFS_MAX_US
    return None


def quota(value: str | None, *, maximum: int | None = None) -> dict[str, Any]:
    parts = value.split() if value else []
    period = uint(parts[1]) if len(parts) == 2 else None
    if period is not None and 1000 <= period <= 1000000:
        if parts[0] == "max":
            return {"status": "unlimited", "quota_us": None, "period_us": period}
        amount = uint(parts[0])
        if amount is not None and amount >= 1000:
            if maximum is None:
                # Preserve numeric settings only; do not derive a verified
                # configured ratio without applicable finite range evidence.
                return {"status": "unverified", "quota_us": amount, "period_us": period}
            if amount <= maximum:
                return {"status": "finite", "quota_us": amount, "period_us": period}
    return {"status": "unavailable" if value is None else "invalid", "quota_us": None, "period_us": None}


def named_numbers(value: str | None, names: tuple[str, ...]) -> dict[str, int | None]:
    result: dict[str, int | None] = {name: None for name in names}
    seen: set[str] = set()
    for line in (value or "").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in result:
            name = parts[0]
            result[name] = uint(parts[1]) if name not in seen else None
            seen.add(name)
    return result


def sanitized(value: str | None, pattern: str = r"[A-Za-z0-9_.+()@ -]{1,160}") -> str | None:
    value = value.strip() if value else ""
    return value if re.fullmatch(pattern, value) else None


def mac_sysctl(key: str) -> str | None:
    # Only fixed, nonsensitive hardware properties are queried by this module.
    try:
        value = subprocess.run(["/usr/sbin/sysctl", "-n", key], check=True,
                               capture_output=True, text=True, timeout=2).stdout
        return value if len(value) <= 256 else None
    except (OSError, UnicodeError, subprocess.SubprocessError):
        return None


def host_snapshot(proc: Path = Path("/proc"), sys_cpu: Path = Path("/sys/devices/system/cpu"),
                  *, linux: bool | None = None) -> dict[str, Any]:
    if linux is None:
        linux = sys.platform == "linux"
    host: dict[str, Any] = {
        "scope": "OS-visible host or guest; not proof of physical host capacity",
        "system": platform.system(), "kernel_release": sanitized(platform.release()),
        "architecture": sanitized(platform.machine()), "online_cpus": None,
        "logical_cpu_count": None, "ram_bytes": None, "swap_total_bytes": None,
        "cpu_model": None, "topology": None, "physical_cores_visible": None,
        "smt_active": None, "process_count_visible": None,
    }
    if not linux:
        try:
            import psutil
            host.update(logical_cpu_count=psutil.cpu_count(), physical_cores_visible=psutil.cpu_count(logical=False),
                        ram_bytes=psutil.virtual_memory().total, swap_total_bytes=psutil.swap_memory().total,
                        process_count_visible=len(psutil.pids()))
        except (ImportError, OSError, NotImplementedError):
            host["logical_cpu_count"] = os.cpu_count()
        if sys.platform == "darwin":
            host["logical_cpu_count"] = uint(mac_sysctl("hw.logicalcpu")) or host["logical_cpu_count"]
            host["physical_cores_visible"] = uint(mac_sysctl("hw.physicalcpu")) or host["physical_cores_visible"]
            host["ram_bytes"] = uint(mac_sysctl("hw.memsize")) or host["ram_bytes"]
            host["cpu_model"] = sanitized(mac_sysctl("machdep.cpu.brand_string"))
        return host
    online = cpus(read(sys_cpu / "online"))
    host["online_cpus"] = online
    host["logical_cpu_count"] = len(online) if online else None
    for line in (read(proc / "meminfo") or "").splitlines():
        match = re.fullmatch(r"(MemTotal|SwapTotal):\s+([0-9]{1,19}) kB\s*", line)
        if match:
            host["ram_bytes" if match[1] == "MemTotal" else "swap_total_bytes"] = int(match[2]) * 1024
    models = set()
    for line in (read(proc / "cpuinfo") or "").splitlines():
        key, sep, value = line.partition(":")
        if sep and key.strip() in {"model name", "Hardware", "Processor"}:
            model = sanitized(value)
            if model:
                models.add(model)
    host["cpu_model"] = sorted(models) or None
    smt = read(sys_cpu / "smt/active")
    host["smt_active"] = smt.strip() == "1" if smt and smt.strip() in {"0", "1"} else None
    if online:
        topology = []
        for cpu in online:
            path = sys_cpu / f"cpu{cpu}"
            topology.append({"logical_id": cpu,
                             "package_id": uint(read(path / "topology/physical_package_id")),
                             "core_id": uint(read(path / "topology/core_id")),
                             "thread_siblings": cpus(read(path / "topology/thread_siblings_list")),
                             "governor": sanitized(read(path / "cpufreq/scaling_governor"), r"[A-Za-z0-9_-]{1,40}"),
                             "frequency_khz": uint(read(path / "cpufreq/scaling_cur_freq")),
                             "min_frequency_khz": uint(read(path / "cpufreq/scaling_min_freq")),
                             "max_frequency_khz": uint(read(path / "cpufreq/scaling_max_freq"))})
        host["topology"] = topology
        if all(row["package_id"] is not None and row["core_id"] is not None for row in topology):
            host["physical_cores_visible"] = len({(r["package_id"], r["core_id"]) for r in topology})
    try:
        count = 0
        for item in proc.iterdir():
            if item.name.isascii() and item.name.isdecimal():
                count += 1
                if count > 100000:
                    break
        host["process_count_visible"] = count if count <= 100000 else None
    except OSError:
        pass
    return host


def absolute_path(value: str) -> PurePosixPath | None:
    # Do not normalize away namespace-relative ``..`` or escaped components.
    if not value.startswith("/") or "\x00" in value or any(p == ".." for p in value.split("/")):
        return None
    return PurePosixPath(value)


def unescape(value: str) -> str:
    return re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), value)


def membership(value: str | None) -> PurePosixPath | None:
    rows = []
    for line in (value or "").splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3 or parts[:2] != ["0", ""]:
            # This benchmark preflight only covers pure cgroup v2.
            return None
        rows.append(absolute_path(parts[2]))
    return rows[0] if len(rows) == 1 and rows[0] is not None else None


def mount_view(value: str | None, group: PurePosixPath) -> tuple[PurePosixPath, Path, Path] | None:
    candidates: set[tuple[PurePosixPath, Path, Path]] = set()
    for line in (value or "").splitlines():
        left, sep, right = line.partition(" - ")
        fields, fs = left.split(), right.split()
        if not sep or len(fields) < 6 or len(fs) < 3 or fs[0] != "cgroup2":
            continue
        root = absolute_path(unescape(fields[3]))
        mount = absolute_path(unescape(fields[4]))
        if root is None or mount is None or not group.is_relative_to(root):
            continue
        point = Path(str(mount))
        leaf = point.joinpath(*group.relative_to(root).parts)
        candidates.add((root, point, leaf))
    # Ambiguous views or inaccessible deeper ancestors are deliberately unknown.
    return next(iter(candidates)) if len(candidates) == 1 else None


def cgroup_type(path: Path) -> tuple[str | None, str]:
    raw = read(path)
    if raw is None:
        # The actual root lacks this file. Distinguish absent from an existing
        # unreadable file and from a readable but malformed type token.
        try:
            path.stat()
        except FileNotFoundError:
            return None, "absent"
        except OSError:
            pass
        return None, "unavailable"
    kind = sanitized(raw, r"(?:domain|domain threaded|threaded|domain invalid)")
    return kind, "invalid" if kind is None or kind == "domain invalid" else "observed"


def cgroup_snapshot(value: str | None, mountinfo: str | None, *, pid: int, quota_maximum: int | None = None) -> dict[str, Any]:
    result: dict[str, Any] = {"status": "unavailable", "ancestry": "unknown; namespace may hide parents",
                              "mount_root_scope": None, "visible_levels": [],
                              "minimum_verified_visible_configured_cpu_quota_ratio": None,
                              "finite_cpu_quota_maximum_us": quota_maximum,
                              "cpu_bandwidth_applicability": "unknown; role scheduling class and sched_ext not verified",
                              "visible_memory_bytes_upper_bound": None,
                              "leaf_effective_cpuset": None}
    group = membership(value)
    view = mount_view(mountinfo, group) if group is not None else None
    if view is None:
        return result
    root, mount, leaf = view
    result["mount_root_scope"] = "namespace-root" if root == PurePosixPath("/") else "subtree"
    if len(leaf.relative_to(mount).parts) >= MAX_DEPTH:
        return result
    # Verify membership against the visible leaf. No paths or membership names
    # (including hashes of suggestive names) are emitted.
    leaf_pids = read(leaf / "cgroup.procs")
    if leaf_pids is None or str(pid) not in leaf_pids.split():
        return result
    current = leaf
    while True:
        kind, kind_status = cgroup_type(current / "cgroup.type")
        row = {"depth_from_leaf": len(result["visible_levels"]),
               "type": kind, "type_status": kind_status,
               "cpu_max": quota(read(current / "cpu.max"), maximum=quota_maximum),
               "memory_max_bytes": scalar(read(current / "memory.max")),
               "effective_cpuset": cpus(read(current / "cpuset.cpus.effective")),
               "cpu_weight": scalar(read(current / "cpu.weight"), unlimited=False),
               "cpu_stat": named_numbers(read(current / "cpu.stat"), ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec")),
               "memory_current_bytes": scalar(read(current / "memory.current"), unlimited=False),
               "swap_max_bytes": scalar(read(current / "memory.swap.max")),
               "swap_current_bytes": scalar(read(current / "memory.swap.current"), unlimited=False),
               "pids_max": scalar(read(current / "pids.max")),
               "pids_current": scalar(read(current / "pids.current"), unlimited=False)}
        result["visible_levels"].append(row)
        if current == mount:
            break
        current = current.parent
    levels = result["visible_levels"]
    result["leaf_effective_cpuset"] = levels[0]["effective_cpuset"]
    quotas = [Fraction(r["cpu_max"]["quota_us"], r["cpu_max"]["period_us"]) for r in levels
              if r["cpu_max"]["status"] == "finite"]
    memories = [r["memory_max_bytes"]["value"] for r in levels if r["memory_max_bytes"]["status"] == "finite"]
    if quotas:
        minimum = min(quotas)
        result["minimum_verified_visible_configured_cpu_quota_ratio"] = {"numerator": minimum.numerator, "denominator": minimum.denominator}
    if memories:
        result["visible_memory_bytes_upper_bound"] = min(memories)
    # Absence of type at a visible root is not proof that it is the actual
    # hierarchy root. A typed domain leaf is required for memory comparisons.
    terminal_domain_or_absent = levels[-1]["type"] == "domain" or (
        levels[-1]["type_status"] == "absent" and root == PurePosixPath("/"))
    domain = levels[0]["type"] == "domain" and all(r["type"] == "domain" for r in levels[:-1]) and terminal_domain_or_absent
    result["status"] = "visible-domain-only" if domain else "unsupported-or-unknown-topology"
    if not domain:
        result["visible_memory_bytes_upper_bound"] = None
    result["cpu_limit_files_complete_visible_scope"] = all(r["cpu_max"]["status"] in {"finite", "unlimited"} for r in levels)
    result["memory_limit_files_complete_visible_scope"] = domain and all(r["memory_max_bytes"]["status"] in {"finite", "unlimited"} for r in levels)
    return result


def identity(proc: Path, pid: int) -> int | None:
    """Observe only the numeric starttime (Linux /proc/<pid>/stat field 22)."""
    data = read(proc / "stat")
    # comm may itself contain parentheses or spaces; never emit its contents.
    if data is None or not data.startswith(f"{pid} (") or ") " not in data:
        return None
    fields = data.rsplit(") ", 1)[1].split()
    if (len(fields) <= 19 or not re.fullmatch(r"[RSDZTtWXxKPI]", fields[0])
            or any(not re.fullmatch(r"-?[0-9]{1,20}", field) for field in fields[1:19])
            or not re.fullmatch(r"[0-9]{1,20}", fields[19])):
        return None
    starttime = int(fields[19])
    return starttime if starttime <= 2 ** 64 - 1 else None


def boot_id(proc: Path) -> str | None:
    return sanitized(read(proc / "sys/kernel/random/boot_id"),
                     r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def namespaces(proc: Path) -> tuple[tuple[int, int] | None, ...]:
    # The same mount namespace does not rule out a different process root.
    paths = [*(proc / "ns" / n for n in NAMESPACE_NAMES), proc / "root"]
    ids = []
    for path in paths:
        try:
            stat = path.stat()
            ids.append((stat.st_dev, stat.st_ino))
        except OSError:
            ids.append(None)
    return tuple(ids)


def process_identity(pid: int, proc: Path, starttime: int | None,
                     ns: tuple[tuple[int, int] | None, ...]) -> dict[str, Any]:
    def identifier(pair: tuple[int, int] | None) -> dict[str, int] | None:
        return {"device": pair[0], "inode": pair[1]} if pair is not None else None

    return {"pid": pid if starttime is not None else None, "boot_id": boot_id(proc), "starttime_ticks": starttime,
            "namespaces": {name: identifier(pair) for name, pair in zip(NAMESPACE_NAMES, ns)},
            "root": identifier(ns[-1])}


def threads(proc: Path) -> list[tuple[int, list[int] | None, str | None,
                                     tuple[tuple[int, int] | None, ...], int]] | None:
    try:
        rows = []
        for task in (proc / "task").iterdir():
            if not task.name.isascii() or not task.name.isdecimal():
                continue
            tid = uint(task.name)
            if tid is None or not 0 < tid <= MAX_PID or task.name != str(tid) or len(rows) >= MAX_THREADS:
                return None
            starttime = identity(task, tid)
            if starttime is None:
                return None
            affinity = [line.split(":", 1)[1] for line in (read(task / "status") or "").splitlines()
                        if line.startswith("Cpus_allowed_list:")]
            rows.append((tid, cpus(affinity[0]) if len(affinity) == 1 else None,
                         read(task / "cgroup"), namespaces(task), starttime))
            # A vanished or reused TID is not a stable thread observation.
            if starttime != identity(task, tid):
                return None
        return sorted(rows) if rows else None
    except OSError:
        return None


def role_snapshot(pid: int | None, *, proc: Path = Path("/proc"), linux: bool | None = None,
                  quota_maximum: int | None = None) -> dict[str, Any]:
    if linux is None:
        linux = sys.platform == "linux"
    result: dict[str, Any] = {"supplied_pid": pid, "observed_pid": None, "status": "not-supplied", "thread_count": None,
                              "affinity_union": None, "all_threads_same_affinity": None,
                              "namespace_scope": "unknown", "cgroup": None,
                              "process_identity": {"status": "unknown", "before": None, "after": None,
                                                   "scope": "two local process identity reads; not proof of continuity or isolation"}}
    if pid is None:
        return result
    if type(pid) is not int or not 0 < pid <= MAX_PID:
        result.update(supplied_pid=None, status="invalid-pid")
        return result
    if not linux:
        result["status"] = "unsupported-platform"
        return result
    path = proc / str(pid)
    start = identity(path, pid)
    own_ns, role_ns = namespaces(proc / "self"), namespaces(path)
    before_identity = process_identity(pid, proc, start, role_ns)
    before = threads(path) if start is not None and before_identity["boot_id"] is not None else None
    leader_matches = before is not None and any(row[0] == pid and row[4] == start for row in before)
    same_group = bool(before) and len({row[2] for row in before}) == 1 and before[0][2] is not None
    same_ns = (all(pair is not None for pair in own_ns) and role_ns == own_ns
               and before is not None and all(row[3] == role_ns for row in before))
    observe_group = same_group and same_ns and leader_matches
    mountinfo = read(path / "mountinfo") if observe_group else None
    group = cgroup_snapshot(before[0][2], mountinfo, pid=pid, quota_maximum=quota_maximum) if observe_group else None
    after = threads(path) if before is not None else None
    after_own_ns, after_role_ns = namespaces(proc / "self"), namespaces(path)
    after_mountinfo = read(path / "mountinfo") if observe_group else None
    end = identity(path, pid)
    after_identity = process_identity(pid, proc, end, after_role_ns)
    evidence = result["process_identity"]
    evidence.update(before=before_identity, after=after_identity)
    if before_identity != after_identity:
        evidence["status"] = "changed-during-observation"
    elif start is not None and before_identity["boot_id"] is not None and all(pair is not None for pair in role_ns):
        evidence["status"] = "stable-across-observation"
    if (before_identity != after_identity or before != after or own_ns != after_own_ns
            or mountinfo != after_mountinfo):
        result["status"] = "changed-during-observation"
        return result
    if not leader_matches:
        result["status"] = "unavailable"
        return result
    result.update(status="observed-local-process", observed_pid=pid, thread_count=len(before),
                  namespace_scope="same-mount-cgroup-pid-namespaces-and-root" if same_ns else "different-or-unavailable",
                  cgroup=group)
    if all(row[1] is not None for row in before):
        result["affinity_union"] = sorted(set().union(*(row[1] for row in before if row[1] is not None)))
        result["all_threads_same_affinity"] = all(row[1] == before[0][1] for row in before)
    return result


def evaluate(host: dict[str, Any], app: dict[str, Any], generator: dict[str, Any], lane: str) -> dict[str, Any]:
    count, expected_quota, memory = LANES[lane]
    checks: dict[str, str] = {}

    def check(name: str, state: bool | None) -> None:
        checks[name] = "unknown" if state is None else "observed-match" if state else "observed-mismatch"

    check("linux_x86_64", None if host["architecture"] is None else host["system"] == "Linux" and host["architecture"] == "x86_64")
    check("minimum_8_logical_cpus", None if host["logical_cpu_count"] is None else host["logical_cpu_count"] >= 8)
    check("minimum_16_gib_ram", None if host["ram_bytes"] is None else host["ram_bytes"] >= 16 * GIB)
    aa, ga = app["affinity_union"], generator["affinity_union"]
    group = app["cgroup"] or {}
    cpuset = group.get("leaf_effective_cpuset")
    check("app_affinity_width", None if count is None or aa is None or app["all_threads_same_affinity"] is None else len(aa) == count and app["all_threads_same_affinity"])
    check("app_effective_cpuset_equals_affinity", aa == cpuset if aa is not None and cpuset is not None else None)
    visible_quota = group.get("minimum_verified_visible_configured_cpu_quota_ratio")
    check("app_minimum_verified_visible_configured_cpu_quota_ratio", None if visible_quota is None or
          group.get("status") != "visible-domain-only" or not group.get("cpu_limit_files_complete_visible_scope")
          else Fraction(**visible_quota) == expected_quota)
    visible_memory = group.get("visible_memory_bytes_upper_bound")
    check("app_visible_memory_hard_limit", None if memory is None or visible_memory is None else visible_memory == memory)
    roles_distinct = app["observed_pid"] != generator["observed_pid"] if (
        app["status"] == generator["status"] == "observed-local-process" and
        app["observed_pid"] is not None and generator["observed_pid"] is not None) else None
    check("distinct_observed_app_generator_pids", roles_distinct)
    check("observed_thread_affinities_disjoint", not bool(set(aa) & set(ga)) if aa is not None and ga is not None else None)
    check("generator_affinity_outside_app_effective_cpuset", not bool(set(cpuset) & set(ga)) if cpuset is not None and ga is not None else None)
    # A match above is an observation, never evidence of exclusive CPU use or
    # longevity. Hidden ancestors/foreign processes cannot be excluded locally.
    outstanding = ["true_host_or_guest_identity_and_capacity", "complete_cgroup_ancestry_and_domain", "role_fair_scheduler_and_quota_applicability",
                   "dedicated_otherwise_idle_host_and_reserved_generator_capacity",
                   "stable_physical_topology_and_frequency_controls", "app_worker_launch_and_replacement_context",
                   "generator_capacity_and_arrival_accuracy_during_runs", "deployment_and_runtime_version_provenance",
                   "network_transport_and_numeric_library_settings", "reference_calibration_and_matrix_execution"]
    return {"status": "blocked", "requirements": {"application_logical_cpus": count,
                "application_cpu_equivalents": float(expected_quota), "application_memory_bytes": memory,
                "minimum_logical_cpus": 8, "minimum_ram_bytes": 16 * GIB},
            "observation_checks": checks, "unverified_requirements": outstanding,
            "note": "No observation, including disjoint affinity, proves reference isolation or acceptance."}


def inspector_resource_preview(lane: str) -> dict[str, Any]:
    """Select safe structured fields from the library's caller-only report."""
    result: dict[str, Any] = {"scope": "preflight caller; not application or worker context", "status": "unavailable"}
    try:
        from pycompute_guard import GuardConfig, inspect_resources
        from pycompute_guard.errors import ConfigurationError
    except ImportError:
        return result
    slots = 3 if lane == "primary" else 1
    try:
        report = inspect_resources(GuardConfig(max_workers=slots, max_queue=2 * slots, response_timeout=3.0))
        result["status"] = "configured-preview-only"
    except ConfigurationError as exc:
        report = exc.report
        result["status"] = "configuration-rejected"
    except Exception:
        # Avoid leaking raw exception messages or arbitrary filesystem context.
        return result
    if report is not None:
        result.update(cpu=asdict(report.cpu), memory=asdict(report.memory),
                      budget=asdict(report.budget) if report.budget else None,
                      launcher_verification=report.launcher_verification,
                      worker_verification=report.worker_verification,
                      warning_codes=[w.code for w in report.warnings])
    return result


def collect(*, lane: str, deployment: str, app_pid: int | None, generator_pid: int | None) -> dict[str, Any]:
    host = host_snapshot()
    maximum = verified_quota_maximum(host["kernel_release"], host["architecture"]) if host["system"] == "Linux" else None
    app = role_snapshot(app_pid, quota_maximum=maximum)
    generator = role_snapshot(generator_pid, quota_maximum=maximum)
    return {"schema_version": 1, "purpose": "local preflight observations; not reference acceptance",
            "observed_unix_ns": time.time_ns(), "collector_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "requested_deployment_not_verified": deployment,
            "requested_envelope": lane, "python_version": ".".join(map(str, sys.version_info[:3])),
            "host": host, "application": app, "generator": generator,
            "inspector_resource_preview": inspector_resource_preview(lane),
            "assessment": evaluate(host, app, generator, lane)}


def write_evidence(output: Path, report: dict[str, Any]) -> None:
    output.mkdir(parents=True, exist_ok=False)
    payload = (json.dumps(report, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")
    (output / "preflight.json").write_bytes(payload)
    (output / "sha256.json").write_text(json.dumps({"preflight.json": hashlib.sha256(payload).hexdigest()}, indent=2) + "\n", encoding="utf-8")


def parse_pid(value: str) -> int:
    number = uint(value)
    if number is None or not 0 < number <= MAX_PID:
        raise argparse.ArgumentTypeError("expected positive local PID")
    return number


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new evidence directory; never overwritten")
    parser.add_argument("--deployment", choices=("native", "compose"), required=True)
    parser.add_argument("--envelope", choices=tuple(LANES), required=True)
    parser.add_argument("--app-pid", type=parse_pid, help="operator-provisioned local application PID")
    parser.add_argument("--generator-pid", type=parse_pid, help="operator-provisioned local generator PID")
    args = parser.parse_args()
    if args.output.exists():
        parser.error("output directory already exists")
    report = collect(lane=args.envelope, deployment=args.deployment, app_pid=args.app_pid, generator_pid=args.generator_pid)
    try:
        write_evidence(args.output, report)
    except OSError as exc:
        parser.error(f"could not create new evidence: {type(exc).__name__}")
    print("reference preflight: BLOCKED; local observation evidence saved")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
