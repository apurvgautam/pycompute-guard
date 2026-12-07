"""Opt-in Linux container probe. Expectations come from kernel files, not guard internals.

No host/daemon access or kernel writes. Only selected numeric controller values,
categories and equality checks are serialized; paths, namespace IDs and PIDs stay
in memory. Run through run_docker.py for hard timeout and cleanup.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict
from fractions import Fraction
import json
import multiprocessing
import os
from pathlib import Path, PurePosixPath
import platform
import re
import sys
import sysconfig

CONTROLLERS = ("cpu", "cpuset", "memory")
SAFE_TOKEN = re.compile(r"[a-zA-Z0-9_.,:\-\s]+", re.ASCII)


def read(path: Path) -> str | None:
    try:
        with path.open(encoding="ascii") as f:
            value = f.read(65537)
        return value.strip() if len(value) <= 65536 else None
    except (OSError, UnicodeError):
        return None


def numeric_text(path: Path) -> str | None:
    """Allow only controller tokens, numbers and whitespace, not arbitrary paths."""
    value = read(path)
    return value if value is not None and len(value) < 4096 and (not value or SAFE_TOKEN.fullmatch(value)) else None


def decode(text: str) -> str:
    return re.sub(r"\\(040|011|012|134)", lambda m: chr(int(m[1], 8)), text)


def path(text: str) -> PurePosixPath:
    if not text.startswith("/") or any(p == ".." for p in text.split("/")):
        raise ValueError("unresolved namespace path")
    return PurePosixPath(text)


def cpu_ids(text: str) -> list[int]:
    ids: set[int] = set()
    for part in text.split(","):
        a, sep, b = part.partition("-")
        lo, hi = int(a), int(b) if sep else int(a)
        if not 0 <= lo <= hi <= 65535:
            raise ValueError("invalid CPU set")
        ids.update(range(lo, hi + 1))
    return sorted(ids)


def controller_files(task: Path) -> dict:
    # Independent mount resolution on a normal Docker topology, not the
    # library resolver. Ambiguous bind views or relative memberships are
    # unsupported test infrastructure (blocked) rather than guessed.
    memberships = {}
    raw = read(task / "cgroup")
    mounts = read(task / "mountinfo")
    if raw is None or mounts is None:
        raise ValueError("missing proc controller view")
    for line in raw.splitlines():
        _, ctrls, member = line.split(":", 2)
        for ctrl in ctrls.split(","):
            memberships[ctrl] = member
    result = {}
    for ctrl in CONTROLLERS:
        version = "v1" if ctrl in memberships else "v2"
        member = path(memberships[ctrl if version == "v1" else ""])
        views = set()
        for line in mounts.splitlines():
            before, after = line.split(" - ", 1)
            fields = before.split()
            fs, _, opts = after.split()
            if fs != ("cgroup" if version == "v1" else "cgroup2"):
                continue
            if version == "v1" and ctrl not in opts.split(","):
                continue
            root, mount = path(decode(fields[3])), Path(decode(fields[4]))
            if not member.is_relative_to(root):
                continue
            leaf = mount.joinpath(*member.relative_to(root).parts)
            if leaf.is_dir():
                views.add((leaf, mount))
        if len(views) != 1:
            raise ValueError("ambiguous or missing controller mount")
        leaf, mount = views.pop()
        if version == "v2":
            names = {
                "cpu": ("cpu.max",),
                "cpuset": ("cpuset.cpus", "cpuset.cpus.effective"),
                "memory": ("memory.max", "memory.current"),
            }[ctrl] + ("cgroup.type",)
        else:
            names = {
                "cpu": ("cpu.cfs_quota_us", "cpu.cfs_period_us"),
                "cpuset": ("cpuset.cpus", "cpuset.effective_cpus"),
                "memory": ("memory.limit_in_bytes", "memory.usage_in_bytes", "memory.use_hierarchy"),
            }[ctrl]
        chain = []
        current = leaf
        for depth in range(129):
            values = {name: numeric_text(current / name) for name in names}
            if ctrl == "memory" and version == "v1" and depth == 0:
                stat = read(current / "memory.stat") or ""
                limits = [ln.split()[1] for ln in stat.splitlines()
                          if ln.startswith("hierarchical_memory_limit ") and len(ln.split()) == 2]
                values["hierarchical_memory_limit"] = limits[0] if len(limits) == 1 and limits[0].isdigit() else None
            chain.append({"depth": depth, **values})
            if current == mount:
                break
            current = current.parent
        else:
            raise ValueError("controller chain too deep")
        result[ctrl] = {"version": version, "visible_files": chain}
    return result


def identity(task: Path, tid: int) -> tuple:
    # Never serialize this object: memberships/mount names can contain IDs.
    return (
        sorted(os.sched_getaffinity(tid)),
        read(task / "cgroup"),
        os.readlink(task / "ns/mnt"),
        os.readlink(task / "ns/cgroup"),
        os.sched_getscheduler(tid),
        read(task / "mountinfo"),
    )


def scheduling(task: Path, tid: int) -> dict:
    sched = read(task / "sched") or ""
    ext = re.search(r"^ext\.enabled\s*:\s*([01])\s*$", sched, re.M)
    state = read(Path("/sys/kernel/sched_ext/state"))
    # Only recognized tokens; do not leak proc data.
    return {"policy": os.sched_getscheduler(tid), "task_ext_enabled": int(ext[1]) if ext else None,
            "sched_ext_state": state if state in ("enabled", "disabled", "enabling", "disabling") else None}


def snapshot() -> dict:
    task = Path("/proc/thread-self")
    meminfo = read(Path("/proc/meminfo")) or ""
    match = re.search(r"^MemTotal:\s+(\d+) kB$", meminfo, re.M)
    status = read(task / "status") or ""
    cpus = re.search(r"^Cpus_allowed_list:\s*([0-9,\-]+)$", status, re.M)
    return {
        "affinity": sorted(os.sched_getaffinity(0)),
        "proc_status_allowed_list": cpus[1] if cpus else None,
        "os_logical_count": os.cpu_count(),
        "memtotal_bytes": int(match[1]) * 1024 if match else None,
        "page_size": os.sysconf("SC_PAGE_SIZE"),
        "scheduling": scheduling(task, 0),
        "controllers": controller_files(task),
    }


def child_sample() -> tuple:
    """Top-level spawn-picklable task. Private identity returned only for comparison."""
    return os.getpid(), identity(Path("/proc/thread-self"), 0), snapshot()


def report_dict(report) -> dict:
    """Known public diagnostic schema (no private object repr, proc paths or IDs)."""
    raw = asdict(report)
    raw["observed_at"] = report.observed_at.isoformat()
    def sanitize(value):
        if isinstance(value, str):
            # Diagnostics are categories, numeric text, prose and timestamps;
            # neither filesystem paths nor proc/namespace identities belong here.
            if "/" in value or "\\" in value or any(ord(ch) < 32 for ch in value):
                return "<redacted>"
        elif isinstance(value, dict):
            return {key: sanitize(item) for key, item in value.items()}
        elif isinstance(value, (list, tuple)):
            return [sanitize(item) for item in value]
        return value
    return sanitize(raw)


def scheduling_status(raw: dict) -> str:
    sched = raw["scheduling"]
    if sched["policy"] not in (os.SCHED_OTHER, os.SCHED_BATCH, os.SCHED_IDLE):
        return "inapplicable"
    ext, state = sched["task_ext_enabled"], sched["sched_ext_state"]
    if ext == 1:
        return "inapplicable" if state == "enabled" else "unknown"
    if (ext == 0 and state in ("enabled", "disabled", None)) or (ext is None and state == "disabled"):
        return "fair_verified"
    return "unknown"


class EnvironmentBlock(Exception):
    """An independent oracle read cannot establish the test environment."""


def independent(fn, *args):
    try:
        return fn(*args)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        # Only errors from our independent oracle become environmental blocks;
        # package/guard exceptions remain failures.
        raise EnvironmentBlock(type(exc).__name__) from None


def verified_maximum() -> int | None:
    # Independent acceptance boundary, based on the exact documented upstream
    # 64-bit v5.15 and v6.12 releases; do not assume vendor suffixes identical.
    # docs/design/02-resources.md links the two kernels' scheduler sources.
    uname = platform.uname()
    if uname.machine in ("x86_64", "aarch64") and uname.release in ("5.15", "5.15.0", "6.12", "6.12.0"):
        return 17592186044415
    return None


def quotas(raw: dict) -> list[Fraction | None]:
    ctr = raw["controllers"]["cpu"]
    values = []
    for row in ctr["visible_files"]:
        if ctr["version"] == "v2":
            if row["cpu.max"] is None:
                raise ValueError("missing visible quota")
            q, p = row["cpu.max"].split()
            sentinel = "max"
        else:
            q, p, sentinel = row["cpu.cfs_quota_us"], row["cpu.cfs_period_us"], "-1"
        if p is None or not 1000 <= int(p) <= 1000000:
            raise ValueError("missing or invalid quota period")
        if q == sentinel:
            values.append(None)
        elif q is not None and int(q) >= 1000:
            values.append(Fraction(int(q), int(p)))
        else:
            raise ValueError("missing or invalid quota")
    return values


def memory_limit(raw: dict) -> int:
    ctr = raw["controllers"]["memory"]
    values = []
    for index, row in enumerate(ctr["visible_files"]):
        if ctr["version"] == "v2":
            token, sentinel = row["memory.max"], "max"
        else:
            token = row["memory.limit_in_bytes"]
            sentinel = str((2**63 - 1) // raw["page_size"] * raw["page_size"])
            if index and row["memory.use_hierarchy"] != "1":
                raise ValueError("unverified v1 accounting hierarchy")
            if index == 0:
                stat = row["hierarchical_memory_limit"]
                if stat is not None and stat != sentinel:
                    values.append(int(stat))
        if token is None:
            raise ValueError("missing visible memory limit")
        if token != sentinel:
            values.append(int(token))
    if not values:
        raise ValueError("no independently observed finite memory limit")
    return min(values)


async def run(args: argparse.Namespace, result: dict) -> None:
    from pycompute_guard import ComputeGuard, ConfigurationError, GuardConfig, inspect_resources

    def check(name: str, passed: bool, *, blocked: bool = False) -> None:
        result["checks"].append({"name": name, "status": "pass" if passed else "blocked" if blocked else "fail"})

    check("non_root", os.geteuid() != 0)
    cap_status = read(Path("/proc/thread-self/status")) or ""
    match = re.search(r"^CapEff:\s*([0-9a-f]+)$", cap_status, re.M)
    check("no_effective_capabilities", bool(match and int(match[1], 16) == 0))
    check("no_standard_daemon_socket", not any(Path(p).exists() for p in ("/run/docker.sock", "/var/run/docker.sock")))
    check("no_docker_host_environment", "DOCKER_HOST" not in os.environ)
    check("no_docker_executable", not any((Path(d) / "docker").exists() for d in os.environ.get("PATH", "").split(":") if d))
    nnp = re.search(r"^NoNewPrivs:\s*([01])$", cap_status, re.M)
    check("no_new_privileges", bool(nnp and nnp[1] == "1"))
    check("supported_standard_gil_cpython",
          platform.python_implementation() == "CPython" and (3, 11) <= sys.version_info[:2] <= (3, 14)
          and not sysconfig.get_config_var("Py_GIL_DISABLED"), blocked=True)
    raw = independent(snapshot)
    result["kernel_files_before"] = raw
    expected_ids = independent(cpu_ids, args.cpuset)
    check("kernel_affinity_matches_request", raw["affinity"] == expected_ids, blocked=True)
    check("proc_status_affinity_corroborates_kernel_affinity", raw["proc_status_allowed_list"] is not None
          and independent(cpu_ids, raw["proc_status_allowed_list"]) == raw["affinity"], blocked=True)
    cpu_ctrl = raw["controllers"]["cpu"]
    mem_ctrl = raw["controllers"]["memory"]
    cpuset_ctrl = raw["controllers"]["cpuset"]
    for ctrl, desc in raw["controllers"].items():
        if desc["version"] == "v2":
            check(f"{ctrl}_normal_domain", all(row["cgroup.type"] == "domain" for row in desc["visible_files"]), blocked=True)
    if args.controller_version:
        check("requested_controller_version", all(desc["version"] == args.controller_version
                                                   for desc in raw["controllers"].values()), blocked=True)
    cpuset_leaf = cpuset_ctrl["visible_files"][0]
    cpuset_text = cpuset_leaf["cpuset.cpus.effective" if cpuset_ctrl["version"] == "v2" else "cpuset.effective_cpus"]
    if cpuset_text is None and cpuset_ctrl["version"] == "v1":
        masks = [independent(cpu_ids, row["cpuset.cpus"]) for row in cpuset_ctrl["visible_files"] if row["cpuset.cpus"]]
        cpuset_readback = sorted(set.intersection(*(set(mask) for mask in masks))) if masks else []
    else:
        cpuset_readback = independent(cpu_ids, cpuset_text) if cpuset_text else []
    check("controller_effective_cpuset_matches_request", cpuset_readback == expected_ids, blocked=True)
    visible_quotas = independent(quotas, raw)
    request_quota = Fraction(args.quota, args.period) if args.quota is not None else None
    check("kernel_leaf_quota_matches_request", visible_quotas[0] == request_quota, blocked=True)
    cpu_leaf = cpu_ctrl["visible_files"][0]
    expected_period = int(cpu_leaf["cpu.max"].split()[1] if cpu_ctrl["version"] == "v2" else cpu_leaf["cpu.cfs_period_us"])
    check("kernel_leaf_period_matches_request", expected_period == args.period, blocked=True)
    leaf = mem_ctrl["visible_files"][0]
    check("kernel_leaf_memory_matches_request", independent(int, leaf["memory.max" if mem_ctrl["version"] == "v2" else "memory.limit_in_bytes"]) == args.memory, blocked=True)
    mem_cap = independent(memory_limit, raw)
    if not raw["memtotal_bytes"] or not raw["os_logical_count"]:
        raise EnvironmentBlock("missing_host_totals")
    finite = [q for q in visible_quotas if q is not None]
    visible_min = min(finite, default=None)
    expected_scheduling = scheduling_status(raw)
    fair = expected_scheduling == "fair_verified"
    applicable = visible_min is not None and verified_maximum() is not None and fair
    # No positive completeness claim: read-back certifies visible ceilings only.
    result["independent_expected"] = {
        "visible_quota_ratio": str(visible_min) if visible_min is not None else None,
        "verified_kernel_quota_maximum": verified_maximum(),
        "fair_class_evidence": fair,
        "finite_quota_applicable": applicable,
        "memory_ceiling_bytes": mem_cap,
        "effective_memory_bytes": min(mem_cap, raw["memtotal_bytes"]),
        "affinity_count": len(raw["affinity"]),
        "global_ancestry_certified": False,
    }
    if visible_min is not None:
        check("finite_quota_applicability_established", applicable, blocked=True)

    def assess_report(prefix: str, report) -> None:
        result[prefix] = report_dict(report)
        check(prefix + "_sanitized_diagnostics", "<redacted>" not in json.dumps(result[prefix]))
        check(prefix + "_allowed_count", report.cpu.allowed_count == len(raw["affinity"]))
        check(prefix + "_host_cpu", report.cpu.host_logical_count == raw["os_logical_count"])
        check(prefix + "_host_memory", report.memory.host_total_bytes == raw["memtotal_bytes"])
        check(prefix + "_scheduling_applicability", report.worker_context.scheduling_applicability == expected_scheduling)
        check(prefix + "_visible_memory_ceiling", report.memory.limit_bytes == mem_cap)
        check(prefix + "_effective_memory_ceiling", report.memory.effective_bytes == min(mem_cap, raw["memtotal_bytes"]))
        check(prefix + "_does_not_claim_complete_ancestry", not report.cpu.complete and not report.memory.complete
              and not any(o.cgroup.ancestry_complete for o in report.observations if o.cgroup))
        budget = report.budget
        check(prefix + "_conservative_auto_budget", bool(budget and budget.max_workers == 1
              and budget.max_queue == 2 and budget.workers_reason == "incomplete_discovery"))
        exp_cpu = min(len(raw["affinity"]), raw["os_logical_count"])
        if applicable:
            exp_cpu = min(Fraction(exp_cpu), visible_min)
        check(prefix + "_accepted_cpu_ceiling", report.cpu.effective_ceiling == float(exp_cpu))
        check(prefix + "_accepted_quota_ceiling", report.cpu.quota_ceiling == (float(visible_min) if applicable else None))
        obs = [o for o in report.observations if o.key == "cpu.quota_ceiling" and o.cgroup
               and o.cgroup.level == "leaf" and o.cgroup.version == cpu_ctrl["version"]]
        if request_quota is None:
            check(prefix + "_raw_leaf_quota", any(o.status == "unlimited" and o.value is None for o in obs))
        else:
            expected_status = ("known" if applicable else "inapplicable"
                               if verified_maximum() is not None and expected_scheduling == "inapplicable"
                               else "unknown")
            check(prefix + "_raw_leaf_quota", any(o.value == float(request_quota) and
                  o.status == expected_status for o in obs))

    before_identity = independent(identity, Path("/proc/thread-self"), 0)
    assess_report("inspection", inspect_resources())
    try:
        inspect_resources(GuardConfig(max_workers=len(expected_ids) + 1))
    except ConfigurationError:
        check("manual_override_above_affinity_rejected", True)
    else:
        check("manual_override_above_affinity_rejected", False)
    if request_quota is not None and len(expected_ids) > max(1, int(request_quota)):
        try:
            manual = inspect_resources(GuardConfig(max_workers=len(expected_ids)))
        except ConfigurationError:
            check("manual_override_respects_verified_bounds", applicable)
        else:
            check("manual_override_respects_verified_bounds", not applicable and
                  any(w.code == "manual_incomplete_discovery" for w in manual.warnings))

    guard = ComputeGuard()
    before_children = {p.pid for p in multiprocessing.active_children()}
    pid = None
    try:
        await guard.start()
        startup = guard.resources
        if startup is None:
            raise RuntimeError("missing startup report")
        assess_report("startup_before_user_task", startup)
        check("guard_ready_before_user_task", guard.state == "ready")
        check("initial_worker_probed_before_user_task", startup.worker_context.initial_checked == 1
              and startup.launcher_verification == "verified"
              and startup.worker_verification == ("verified" if fair else "partial"))
        # Examine each actual app task (including the control lane). If all
        # extant tasks agree, the unidentified native launcher agrees too.
        thread_dirs = list(Path("/proc/self/task").iterdir())
        matches = [identity(t, int(t.name)) == before_identity for t in thread_dirs]
        result["launcher_context_check"] = {"app_thread_count": len(matches), "all_match": all(matches)}
        check("actual_control_lane_context_matches", len(matches) >= 2 and all(matches))
        pid, worker_identity, worker_raw = await guard.run(child_sample)
        result["worker_kernel_files"] = worker_raw
        check("actual_worker_is_child_process", pid != os.getpid() and
              pid in {p.pid for p in multiprocessing.active_children()})
        check("actual_worker_context_matches_launcher", worker_identity == before_identity)
        check("actual_worker_affinity", worker_raw["affinity"] == raw["affinity"]
              and worker_raw["proc_status_allowed_list"] == raw["proc_status_allowed_list"])
        check("actual_worker_scheduling", worker_raw["scheduling"] == raw["scheduling"])
        check("actual_worker_visible_quotas", quotas(worker_raw) == visible_quotas)
        check("actual_worker_visible_memory_ceiling", memory_limit(worker_raw) == mem_cap)
    finally:
        await guard.close()
    check("guard_closed", guard.state == "closed")
    check("no_new_active_pool_children", {p.pid for p in multiprocessing.active_children()} == before_children)
    check("sampled_worker_process_gone", pid is not None and not Path(f"/proc/{pid}").exists())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cpuset", required=True)
    parser.add_argument("--quota", type=int)
    parser.add_argument("--period", type=int, default=100000)
    parser.add_argument("--memory", type=int, required=True)
    parser.add_argument("--controller-version", choices=("v1", "v2"))
    args = parser.parse_args()
    result = {"runtime": {"architecture": platform.machine(), "kernel": platform.release(),
                          "python": platform.python_version(), "implementation": platform.python_implementation()},
              "checks": []}
    try:
        asyncio.run(run(args, result))
    except EnvironmentBlock:
        # Missing/nonstandard kernel topology is not a green result. Do not
        # serialize exception messages as they can include paths.
        result["checks"].append({"name": "probe_environment", "status": "blocked"})
    except Exception as exc:
        result["checks"].append({"name": "probe_execution", "status": "fail", "exception_type": type(exc).__name__})
    statuses = {c["status"] for c in result["checks"]}
    result["verdict"] = "fail" if "fail" in statuses else "blocked" if "blocked" in statuses else "pass"
    print(json.dumps(result, allow_nan=False, sort_keys=True))
    return {"pass": 0, "fail": 1, "blocked": 2}[result["verdict"]]


if __name__ == "__main__":
    raise SystemExit(main())
