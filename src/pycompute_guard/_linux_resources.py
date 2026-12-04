"""Read-only current Linux resource measurements. No OS controls are modified."""
from __future__ import annotations

from fractions import Fraction
import os
from pathlib import Path, PurePosixPath
import platform
import re
from copy import deepcopy
from collections.abc import Callable, Iterator
from typing import Literal

from ._platform import Discovery, _read, _unsigned, _cpu_ids, _sysconf
from .resources import CgroupProvenance, Scheduling, Status

Version = Literal["v1", "v2"]
Controller = Literal["cpu", "memory", "cpuset"]
Topology = Literal["domain", "domain_threaded", "threaded", "unknown", "not_applicable"]
Members = dict[str, PurePosixPath | None]
Device = tuple[int, int]
Mount = tuple[PurePosixPath, PurePosixPath, str, set[str], Device]
View = tuple[Path, Path, Device]
SchedulingEvidence = tuple[int | None, str | None, str]
_TOPOLOGY: dict[str, Topology] = {"domain": "domain", "threaded": "threaded", "domain threaded": "domain_threaded"}
_CONTROLLERS: tuple[Controller, ...] = ("cpu", "memory", "cpuset")


def _path(text: str) -> PurePosixPath | None:
    if not text.startswith("/") or "//" in text or "\0" in text or any(p in (".", "..") for p in text.split("/")):
        return None
    return PurePosixPath(text)


def _parse_members(text: str | None) -> tuple[Members, bool]:
    result: Members = {}
    invalid = not bool(text and text.strip())
    hierarchies = set()
    for line in (text or "").splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3:
            invalid = True
            continue
        index, controllers, path = parts
        hierarchy = _unsigned(index)
        parsed = _path(path)
        names = controllers.split(",") if controllers else ["unified"]
        if (hierarchy is None or parsed is None or hierarchy in hierarchies
                or (hierarchy == 0) != (not controllers)
                or any(not name or not re.fullmatch(r"[A-Za-z0-9_.=-]+", name) for name in names)
                or len(set(names)) != len(names)):
            invalid = True
            continue
        hierarchies.add(hierarchy)
        for controller in names:
            if controller in result:
                invalid = True
                result[controller] = None
            else:
                result[controller] = parsed
    return result, invalid


def _members(text: str | None) -> Members:
    return _parse_members(text)[0]


def _decode(text: str) -> str:
    return re.sub(r"\\(040|011|012|134)", lambda m: {"040":" ", "011":"\t", "012":"\n", "134":"\\"}[m[1]], text)


def _mounts(text: str | None) -> Iterator[Mount]:
    for line in (text or "").splitlines():
        before, sep, after = line.partition(" - ")
        a, b = before.split(), after.split()
        if not sep or len(a) < 6 or len(b) != 3 or b[0] not in ("cgroup", "cgroup2"):
            continue
        root, mount = _path(_decode(a[3])), _path(_decode(a[4]))
        device = a[2].split(":")
        if len(device) != 2:
            continue
        major, minor = map(_unsigned, device)
        if root is not None and mount is not None and major is not None and minor is not None:
            yield root, mount, b[0], set(b[2].split(",")), (major, minor)


def _device_id(st_dev: int) -> Device | None:
    try:
        major: Callable[[int], int] = getattr(os, "major")
        minor: Callable[[int], int] = getattr(os, "minor")
        return major(st_dev), minor(st_dev)
    except (AttributeError, OverflowError, ValueError):
        return None


def _views(members: Members, mounts: list[Mount], controller: Controller) -> tuple[Version, list[View]]:
    version: Version = "v1" if controller in members else "v2"
    membership = members.get(controller if version == "v1" else "unified")
    if membership is None:
        return version, []
    matches: list[View] = []
    for root, mount, fs, opts, device in mounts:
        if not ((version == "v1" and fs == "cgroup" and controller in opts) or (version == "v2" and fs == "cgroup2")):
            continue
        try:
            relative = membership.relative_to(root)
        except ValueError:
            continue
        if len(relative.parts) > 128:
            continue
        leaf = Path(mount.joinpath(relative))
        try:
            if not leaf.is_dir():
                continue
            # A covered/replaced mount or nested filesystem is not evidence
            # about the intended cgroup. Check every visible directory.
            visible = Path(mount)
            group_paths = [leaf]
            while group_paths[-1] != visible:
                group_paths.append(group_paths[-1].parent)
            if any(_device_id(path.stat().st_dev) != device for path in group_paths):
                continue
            matches.append((leaf, visible, device))
        except OSError:
            continue
    return version, sorted(set(matches), key=lambda v: str(v))


def _quota(version: Version, quota: str | None, period: str | None = None, maximum: int | None = None) -> tuple[Status, Fraction | None]:
    if quota is None:
        return "unknown", None
    if version == "v2":
        tokens = quota.split()
        if len(tokens) != 2:
            return "invalid", None
        quota, period = tokens
    else:
        quota = quota.strip()
        period = period.strip() if period is not None else None
    n = _unsigned(period or "")
    if n is None or not 1000 <= n <= 1000000:
        return "invalid", None
    if quota == ("max" if version == "v2" else "-1"):
        return "unlimited", None
    q = _unsigned(quota)
    if q is None or q < 1000 or (maximum is not None and q > maximum):
        return "invalid", None
    if maximum is None:
        return "unknown", Fraction(q, n)
    return "known", Fraction(q, n)


def _scheduling_evidence(task: Path) -> SchedulingEvidence:
    policy: int | None
    try:
        scheduler: Callable[[int], int] = getattr(os, "sched_getscheduler")
        policy = scheduler(0)
    except (AttributeError, OSError):
        policy = None
    sched = _read(task / "sched") or ""
    state = (_read(Path("/sys/kernel/sched_ext/state")) or "").strip()
    ext = re.search(r"^ext\.enabled\s*:\s*([01])\s*$", sched, re.M)
    return policy, ext[1] if ext else None, state


def _scheduling(evidence: SchedulingEvidence) -> Scheduling:
    policy, ext, state = evidence
    if policy is None:
        return "unknown"
    fair_policies = tuple(getattr(os, k, -100) for k in ("SCHED_OTHER", "SCHED_BATCH", "SCHED_IDLE"))
    if policy not in fair_policies:
        return "inapplicable"
    if ext == "1":
        return "inapplicable" if state == "enabled" else "unknown"
    if ext == "0" and state in ("enabled", "disabled", ""):
        return "fair_verified"
    if state == "disabled":
        return "fair_verified"
    return "unknown"


def _quota_maximum() -> int | None:
    # Only upstream releases with the documented 64-bit CFS implementation.
    # A vendor suffix or another release does not establish identical bounds.
    # Linux v5.15/v6.12 kernel/sched/core.c and kernel/sched/sched.h:
    # max_cfs_runtime = MAX_BW * NSEC_PER_USEC, MAX_BW = (1<<44)-1.
    release = platform.release()
    if platform.machine() in ("x86_64", "aarch64") and release in ("5.15.0", "6.12.0", "5.15", "6.12"):
        return (1 << 44) - 1
    return None


def _verified_views(views: list[View]) -> list[View]:
    # Bind views are corroborated by the same leaf device/inode; if these
    # identities disagree, neither mapping is established.
    if not views:
        return []
    try:
        identities = set()
        for leaf, _, expected_device in views:
            info = leaf.stat()
            if _device_id(info.st_dev) != expected_device:
                return []
            identities.add((info.st_dev, info.st_ino))
    except OSError:
        return []
    return views if len(identities) == 1 else []


def _checked_read(path: Path, device: int) -> str | None:
    try:
        before = path.stat()
        if before.st_dev != device:
            return None
        result = _read(path)
        after = path.stat()
        return result if (after.st_dev, after.st_ino) == (before.st_dev, before.st_ino) else None
    except OSError:
        return None


def _topology_valid(types: list[str]) -> bool:
    # The actual hierarchy root lacks cgroup.type. Missing terminal type is
    # an unknown boundary, not proof of global ancestry; other gaps are invalid.
    chain = list(types)
    if chain and not chain[-1]:
        chain.pop()
    if not chain:
        return False
    if any(t not in ("domain", "domain threaded", "threaded") for t in chain):
        return False
    if chain[0] == "threaded":
        i = next((i for i,t in enumerate(chain) if t != "threaded"), None)
        return i is not None and chain[i] == "domain threaded" and all(t == "domain" for t in chain[i+1:])
    if chain[0] == "domain threaded":
        return all(t == "domain" for t in chain[1:])
    return all(t == "domain" for t in chain)


def _attempt(data: Discovery) -> bool:
    task = Path("/proc/thread-self")
    if _read(task / "cgroup") is None:
        import threading
        task = Path("/proc/self/task") / str(threading.get_native_id())
    first = _read(task / "cgroup")
    mounts = _read(task / "mountinfo")
    def read_affinity() -> set[int] | None:
        try:
            get_affinity: Callable[[int], set[int]] = getattr(os, "sched_getaffinity")
            return set(get_affinity(0))
        except (OSError, AttributeError):
            status = _read(task / "status") or ""
            match = re.search(r"^Cpus_allowed_list:\s*(.+)$", status, re.M)
            return _cpu_ids(match[1]) if match else None
    affinity = read_affinity()
    if affinity:
        data.allowed_count = len(affinity)
        data.placement_scope = "caller_thread"
        data.observe("cpu.allowed_count", "affinity", len(affinity), "caller_thread", "allowed_cpu_set")
        data.cpu_bounds.append(Fraction(len(affinity)))
    else:
        data.observe("cpu.allowed_count", "affinity", None, "caller_thread", "unknown_affinity")
    sched_evidence = _scheduling_evidence(task)
    data.scheduling = _scheduling(sched_evidence)
    topology_reads: dict[Path, str | None] = {}
    max_quota = _quota_maximum()
    members, malformed_members = _parse_members(first)
    mount_list = list(_mounts(mounts))
    if malformed_members:
        data.observe("cpu.quota_ceiling", "cgroup", None, "unknown", "malformed_membership", "invalid")
        data.observe("memory.limit_bytes", "cgroup", None, "unknown", "malformed_membership", "invalid")
        members = {}
    # Only an unambiguous leaf identity contributes controller bounds.
    # Neither a root-shaped path nor missing files prove global ancestry.
    # With no independently authenticated initial hierarchy view, retain the
    # visible observations but use the conservative incomplete policy.
    for ctrl in _CONTROLLERS:
        version, views = _views(members, mount_list, ctrl)
        views = _verified_views(views)
        if not views:
            key = {"cpu":"cpu.quota_ceiling", "memory":"memory.limit_bytes", "cpuset":"cpu.allowed_count"}[ctrl]
            data.observe(key, "cgroup", None, "unknown", "unresolved_controller")
            continue
        # Independently read each verified bind view. Identical sanitized
        # observations are deduplicated when the report is assembled.
        cpuset_intersection: set[int] | None = None
        cpuset_conflict = False
        cpuset_observations: list[tuple[set[int] | None, CgroupProvenance]] = []
        for leaf, root, expected_device in views:
            try:
                device = leaf.stat().st_dev
                if _device_id(device) != expected_device:
                    continue
            except OSError:
                continue
            def read(path: Path) -> str | None:
                return _checked_read(path, device)
            ancestry = [leaf]
            while ancestry[-1] != root:
                ancestry.append(ancestry[-1].parent)
            if version == "v2":
                for p in ancestry:
                    topology_reads[p / "cgroup.type"] = read(p / "cgroup.type")
                types = [(topology_reads[p / "cgroup.type"] or "").strip() for p in ancestry]
            else:
                types = []
            topology: Topology = _TOPOLOGY.get(types[0], "unknown") if types else "not_applicable"
            if version == "v2" and not _topology_valid(types):
                key = {"cpu":"cpu.quota_ceiling", "memory":"memory.limit_bytes", "cpuset":"cpu.allowed_count"}[ctrl]
                data.observe(key, "cgroup", None, "unknown", "invalid_or_unknown_topology", "invalid")
                if ctrl != "cpu":
                    continue
            if ctrl == "memory" and version == "v2":
                if topology == "threaded":
                    domain = next((i for i,t in enumerate(types) if t != "threaded"), None)
                    if domain is None or types[domain] != "domain threaded":
                        data.observe("memory.limit_bytes", "cgroup", None, "unknown", "unknown_memory_domain")
                        continue
                    ancestry = ancestry[domain:]
                    topology = "domain_threaded"
                elif topology not in ("domain", "domain_threaded"):
                    data.observe("memory.limit_bytes", "cgroup", None, "unknown", "unknown_memory_domain")
                    continue
            hierarchy_applicable = True
            view_limits: list[int] = []
            stat_limit: tuple[Status, int | None] | None = None
            for depth, path in enumerate(ancestry):
                provenance = CgroupProvenance(version=version, controller=ctrl,
                    hierarchy="v2_unified" if version=="v2" else "v1_controller", topology=topology,
                    level="ancestor" if depth else "leaf", depth=depth)
                if ctrl == "cpu":
                    # Unknown vendor/kernel bounds leave finite ratios as
                    # diagnostic-only controller observations.
                    quota = read(path / ("cpu.max" if version=="v2" else "cpu.cfs_quota_us"))
                    period = read(path / "cpu.cfs_period_us") if version=="v1" else None
                    status, val = _quota(version, quota, period, max_quota)
                    if status == "known" and isinstance(val, Fraction):
                        if data.scheduling == "fair_verified" and (version=="v1" or _topology_valid(types)):
                            data.quotas.append(val)
                            data.cpu_bounds.append(val)
                            data.bandwidth_scope = "visible_controller_ancestry"
                        else:
                            status = "inapplicable" if data.scheduling == "inapplicable" else "unknown"
                    data.observe("cpu.quota_ceiling", "cgroup", float(val) if isinstance(val,Fraction) else val,
                        "visible_controller_ancestry", "finite_quota" if status=="known" else "quota_"+status, status, provenance)
                elif ctrl == "memory":
                    raw = read(path / ("memory.max" if version=="v2" else "memory.limit_in_bytes"))
                    token = raw.strip() if raw is not None else ""
                    value = _unsigned(token)
                    page = _sysconf("SC_PAGE_SIZE")
                    sentinel = ((2**63-1)//page)*page if page and platform.machine() in ("x86_64","aarch64") else None
                    unlimited = token=="max" if version=="v2" else value is not None and value==sentinel
                    status = "unlimited" if unlimited else "unknown" if raw is None else "invalid" if value is None or value >= 2**64 else "known"
                    if version=="v1" and depth:
                        hierarchy_applicable = hierarchy_applicable and (read(path / "memory.use_hierarchy") or "").strip() == "1"
                        if not hierarchy_applicable:
                            status = "unknown"
                    if status == "known" and value is not None:
                        view_limits.append(value)
                        data.memory_limit = value if data.memory_limit is None else min(data.memory_limit,value)
                        data.memory_scope = "memory_domain"
                    data.observe("memory.limit_bytes", "cgroup", value if status=="known" else None, "memory_domain", "memory_"+status,status,provenance)
                    usage = _unsigned((read(path / ("memory.current" if version=="v2" else "memory.usage_in_bytes")) or "").strip())
                    if usage is not None and usage >= 2**64:
                        usage = None
                    data.observe("memory.usage_bytes", "cgroup", usage, "memory_domain", "group_usage", cgroup=provenance)
                    if depth == 0:
                        if usage is not None:
                            data.memory_usage = usage
                    if status == "known" and usage is not None and value is not None:
                        headroom = max(0, value - usage)
                        data.observe("memory.headroom_bytes", "cgroup", headroom, "memory_domain", "group_headroom", cgroup=provenance)
                        data.memory_headroom = headroom if data.memory_headroom is None else min(data.memory_headroom, headroom)
                    if version == "v1" and depth == 0:
                        entries = [line.split() for line in (read(path / "memory.stat") or "").splitlines()]
                        limits = [parts[1] for parts in entries if len(parts)==2 and parts[0]=="hierarchical_memory_limit"]
                        h = _unsigned(limits[0]) if len(limits)==1 else None
                        if h is not None and h == sentinel:
                            stat_limit = ("unlimited", None)
                            data.observe("memory.limit_bytes", "cgroup", None, "memory_domain", "hierarchical_stat", "unlimited", provenance)
                        elif h is not None and h < 2**64:
                            stat_limit = ("known", h)
                            data.memory_limit = h if data.memory_limit is None else min(data.memory_limit, h)
                            data.memory_scope = "memory_domain"
                            data.observe("memory.limit_bytes", "cgroup", h, "memory_domain", "hierarchical_stat", cgroup=provenance)
                elif depth == 0:
                    raw = read(path / ("cpuset.cpus.effective" if version=="v2" else "cpuset.effective_cpus"))
                    ids = _cpu_ids(raw)
                    if ids is None and version == "v1":
                        masks = [_cpu_ids(read(p / "cpuset.cpus")) for p in ancestry]
                        if masks and all(m is not None for m in masks):
                            ids = set.intersection(*(m for m in masks if m is not None))
                    if ids and affinity:
                        ids &= affinity
                        if not ids:
                            cpuset_conflict = True
                    if ids:
                        # Intersect verified placement sets, not cardinalities.
                        prior = cpuset_intersection
                        cpuset_intersection = ids if prior is None else prior & ids
                        if not cpuset_intersection:
                            cpuset_conflict = True
                    cpuset_observations.append((ids, provenance))
            if ctrl == "memory" and stat_limit is not None and view_limits:
                if stat_limit[0] == "unlimited" or stat_limit[1] != min(view_limits):
                    data.observe("memory.limit_bytes", "cgroup", None, "memory_domain",
                        "hierarchical_limit_disagreement", "unknown",
                        CgroupProvenance(version="v1", controller="memory", hierarchy="v1_controller",
                            topology="not_applicable", level="leaf", depth=0))
        if ctrl == "cpuset":
            if cpuset_intersection and not cpuset_conflict:
                count = len(cpuset_intersection)
                data.allowed_count = count if data.allowed_count is None else min(count, data.allowed_count)
                data.cpu_bounds.append(Fraction(count))
                data.placement_scope = "caller_thread"
                for ids, provenance in cpuset_observations:
                    if ids:
                        data.observe("cpu.allowed_count", "cgroup", count, "visible_controller_ancestry", "effective_cpuset_intersection", cgroup=provenance)
                    else:
                        data.observe("cpu.allowed_count", "cgroup", None, "visible_controller_ancestry", "unknown_cpuset", cgroup=provenance)
            else:
                for ids, provenance in cpuset_observations:
                    data.observe("cpu.allowed_count", "cgroup", None, "visible_controller_ancestry", "incompatible_cpuset" if cpuset_conflict else "unknown_cpuset", cgroup=provenance)
    last_affinity = read_affinity()
    if (first != _read(task / "cgroup") or mounts != _read(task / "mountinfo")
            or sched_evidence != _scheduling_evidence(task) or last_affinity != affinity
            or any(_read(p) != old for p, old in topology_reads.items())):
        # A changed snapshot invalidates controller-specific values.
        data.observations = [o for o in data.observations if o.source != "cgroup"]
        if last_affinity != affinity:
            data.observations = [o for o in data.observations if o.source != "affinity"]
            affinity = None
            data.placement_scope = "unknown"
            data.observe("cpu.allowed_count", "affinity", None, "caller_thread", "snapshot_changed")
        data.cpu_bounds = [Fraction(x) for x in (data.host_count,len(affinity) if affinity else None) if x]
        data.quotas.clear()
        data.allowed_count = len(affinity) if affinity else None
        data.memory_limit = data.memory_usage = data.memory_headroom = None
        data.memory_scope = data.bandwidth_scope = "unknown"
        data.scheduling = "unknown"
        data.observe("cpu.quota_ceiling", "cgroup", None,"unknown","snapshot_changed")

        return False
    return True


def probe(data: Discovery) -> None:
    # A single retry starts from the independent host observations, rather
    # than mixing controller values from different snapshots.
    original = deepcopy(data)
    if not _attempt(data):
        data.__dict__.update(deepcopy(original).__dict__)
        _attempt(data)
