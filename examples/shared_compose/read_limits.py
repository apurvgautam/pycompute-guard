"""Inspect the disposable Compose fixture with the current operator's Docker access."""
from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
from dataclasses import asdict
from fractions import Fraction
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import stat
import subprocess
import sys
import time

CPU = 1
MEMORY = 384 * 1024**2
CGROUP = Path("/sys/fs/cgroup")
SCRATCH = Path("/tmp/pcg-limit-readback")
BOUNDED_SERVICES = {"coordinator", "app-a", "app-b"}
LIMIT_KEYS = {"cpus", "mem_limit", "cgroup"}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def docker(*args):
    try:
        return subprocess.run(["docker", *args], check=True, timeout=30, capture_output=True,
                              text=True, stdin=subprocess.DEVNULL).stdout
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"Docker {args[0]} failed: {exc.stderr.strip()}") from None


def engine():
    context = docker("context", "show").strip()
    require(not os.environ.get("DOCKER_HOST"), "Select a local Unix-socket context")
    endpoint = docker("context", "inspect", context, "--format", "{{.Endpoints.docker.Host}}").strip()
    require(endpoint.startswith("unix://") and stat.S_ISSOCK(Path(endpoint[7:]).stat().st_mode),
            "Expected a local Docker Unix socket")
    info = json.loads(docker("info", "--format", "{{json .}}"))
    require(info["OSType"] == "linux" and info["CgroupVersion"] == "2"
            and not any(option.startswith("name=rootless") for option in info["SecurityOptions"])
            and info["MemoryLimit"] and info["CpuCfsQuota"]
            and info["NCPU"] >= CPU and info["MemTotal"] >= 3 * MEMORY,
            "Expected a rootful Linux cgroup v2 engine with fixture capacity")
    desktop = "docker desktop" in info["OperatingSystem"].lower()
    if not desktop:
        require(sys.platform == "linux" and platform.machine() == info["Architecture"] == "x86_64"
                and platform.release() == info["KernelVersion"],
                "Expected the operator to be on the native Linux x86-64 engine host")
    return {key: info[key] for key in ("ServerVersion", "OperatingSystem", "Architecture", "KernelVersion",
                                      "CgroupDriver", "CgroupVersion", "NCPU", "MemTotal")} | {
        "scope": "desktop-linux-guest" if desktop else "native-linux-x86_64",
        "compose_version": docker("compose", "version", "--short").strip(),
    }


def check_renderings(default, bounded):
    expected = {"cpus": CPU, "mem_limit": str(MEMORY), "cgroup": "private"}
    require(BOUNDED_SERVICES <= default["services"].keys(), "Missing bounded service in default model")
    for name, service in default["services"].items():
        require(LIMIT_KEYS.isdisjoint(service), f"Default model unexpectedly limits {name}")
    # Normalize only the representation of the memory byte count.
    changed = deepcopy(bounded)
    for name in BOUNDED_SERVICES:
        service = changed["services"][name]
        actual = {key: service.pop(key) for key in LIMIT_KEYS}
        actual["mem_limit"] = str(actual["mem_limit"])
        require(actual == expected, f"Unexpected Compose limits for {name}")
    require(changed == default, "The override changed settings beyond the three intended services")


def engine_limits(value):
    host = value["HostConfig"]
    require(host["NanoCpus"] == CPU * 10**9 and host["Memory"] == MEMORY
            and host["CpuQuota"] == host["CpuPeriod"] == 0 and host["CpusetCpus"] == ""
            and host["CgroupnsMode"] == "private",
            "Unexpected Docker quota, memory, placement or cgroup namespace settings")
    return {key: host[key] for key in ("NanoCpus", "Memory", "CpuQuota", "CpuPeriod",
                                      "CpusetCpus", "CgroupnsMode")}


def process_stat(proc):
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    require(fields[0] not in {"Z", "X", "x"}, "Expected a live, non-zombie process")
    return int(fields[1]), int(fields[19])


def process_status(proc):
    return dict(line.split(":\t", 1) for line in (proc / "status").read_text().splitlines()
                if ":\t" in line)


def membership(proc):
    rows = (proc / "cgroup").read_text().splitlines()
    require(len(rows) == 1 and rows[0].startswith("0::/"), "Expected unified cgroup v2 membership")
    path = Path(rows[0][3:])
    require(".." not in path.parts and path.is_absolute(), "Invalid cgroup path")
    return path


def cpu_ids(raw):
    result = set()
    for item in raw.split(","):
        endpoints = item.split("-")
        require(len(endpoints) <= 2 and all(value.isascii() and value.isdecimal() for value in endpoints),
                "Invalid CPU placement list")
        start, end = int(endpoints[0]), int(endpoints[-1])
        require(0 <= start <= end < 2**20, "Invalid CPU placement range")
        result.update(range(start, end + 1))
    return sorted(result)


def cpu_ratio(raw):
    quota, period = raw.split()
    require(period.isascii() and period.isdecimal() and int(period) > 0, "Invalid cpu.max period")
    if quota == "max":
        return None
    require(quota.isascii() and quota.isdecimal() and int(quota) > 0, "Invalid cpu.max quota")
    return Fraction(int(quota), int(period))


def memory_bytes(raw):
    if raw == "max":
        return None
    require(raw.isascii() and raw.isdecimal(), "Invalid memory.max")
    return int(raw)


def cgroup_controls(path):
    return {key: (path / key).read_text().strip() for key in
            ("cpu.max", "memory.max", "cpuset.cpus.effective")}


def sample(pid, parent, start_ticks):
    """Read kernel state from a separate Docker exec in the worker's namespaces."""
    require(pid > 1 and parent > 1 and pid != parent and start_ticks > 0, "Invalid worker identity")
    proc = Path("/proc") / str(pid)
    require(process_stat(proc) == (parent, start_ticks), "Worker has the wrong parent or start time")
    targets = (proc, Path("/proc") / str(parent), Path("/proc/1"), Path("/proc/self"))
    require(all(membership(path) == Path("/") for path in targets),
            "Worker, app parent, container init and observer must share the private cgroup root")
    mounts = [row.split(" - ", 1) for row in (proc / "mountinfo").read_text().splitlines()]
    controls = [left.split() for left, right in mounts if right.split()[0] == "cgroup2"]
    require(len(controls) == 1 and controls[0][3:5] == ["/", str(CGROUP)]
            and "ro" in controls[0][5].split(",") and os.statvfs(CGROUP).f_flag & os.ST_RDONLY,
            "Expected a read-only cgroup v2 mount rooted at the container cgroup")
    members = {int(value) for value in (CGROUP / "cgroup.procs").read_text().split()}
    require({pid, parent, 1, os.getpid()} <= members, "Worker or its parent missing from cgroup.procs")
    status = process_status(proc)
    affinity = sorted(os.sched_getaffinity(pid))
    require(affinity and affinity == cpu_ids(status["Cpus_allowed_list"]),
            "Kernel worker affinity observations disagree")
    uid, gid = int(status["Uid"].split()[1]), int(status["Gid"].split()[1])
    require(uid > 0 and (uid, gid) == (os.geteuid(), os.getegid())
            and int(status["CapEff"], 16) == int(status["CapBnd"], 16) == 0
            and status["NoNewPrivs"] == "1", "Worker has unexpected identity or privileges")
    limits = cgroup_controls(CGROUP)
    require(process_stat(proc) == (parent, start_ticks) and all(membership(path) == Path("/") for path in targets),
            "Worker identity or cgroup changed during readback")
    return {"worker_pid": pid, "parent_pid": parent, "worker_start_ticks": start_ticks,
            "membership": "/", "cgroup_mount_read_only": True, "affinity": affinity,
            "uid": uid, "gid": gid, **limits}


def worker_report():
    """Produce the package's own readback inside the submitted workload."""
    import pycompute_guard
    from pycompute_guard import GuardConfig, inspect_resources

    report = inspect_resources(GuardConfig(max_workers=1, max_queue=1))
    return {"cpu": asdict(report.cpu), "memory": asdict(report.memory), "budget": asdict(report.budget),
            "warnings": [warning.code for warning in report.warnings],
            "observations": [asdict(row) for row in report.observations if row.cgroup is not None],
            "package": version("pycompute-guard"), "python": platform.python_version(),
            "interpreter": platform.python_implementation(), "module": pycompute_guard.__file__}


def compare_readbacks(started, independent):
    for field in ("worker_pid", "parent_pid", "worker_start_ticks"):
        require(independent[field] == started[field], "Inconsistent worker identity")
    require(independent["membership"] == "/" and independent["cgroup_mount_read_only"] is True,
            "Missing private read-only cgroup evidence")
    require(cpu_ratio(independent["cpu.max"]) == CPU and memory_bytes(independent["memory.max"]) == MEMORY,
            "Live worker cgroup ceilings differ from the expected Docker limits")
    affinity = independent["affinity"]
    require(affinity and set(affinity) <= set(cpu_ids(independent["cpuset.cpus.effective"])),
            "Worker affinity is outside the effective cgroup cpuset")

    report = started["probe"]
    require(report["interpreter"] == "CPython" and report["python"].startswith("3.12.")
            and Path(report["module"]).is_relative_to("/usr/local/lib/python3.12/site-packages")
            and report["package"], "Worker did not exercise the installed CPython 3.12 example")
    require(report["cpu"]["allowed_count"] == len(affinity)
            and report["memory"]["limit_bytes"] == MEMORY
            and report["memory"]["effective_bytes"] == MEMORY
            and report["budget"]["max_workers"] == report["budget"]["max_queue"] == 1,
            "Package probe disagrees with worker placement, memory or explicit budget")

    def leaf(key, controller):
        rows = [row for row in report["observations"] if row["key"] == key
                and row["source"] == "cgroup" and row["cgroup"]["version"] == "v2"
                and row["cgroup"]["controller"] == controller and row["cgroup"]["level"] == "leaf"
                and row["cgroup"]["depth"] == 0 and row["cgroup"]["topology"] == "domain"]
        require(len(rows) == 1, f"Missing or ambiguous package probe observation for {key}")
        return rows[0]

    quota = leaf("cpu.quota_ceiling", "cpu")
    memory = leaf("memory.limit_bytes", "memory")
    # Vendor kernels can expose a diagnostic ratio without the package
    # accepting it as an applicable scheduling ceiling.
    accepted = {("known", "finite_quota", CPU), ("unknown", "quota_unknown", None)}
    require((quota["status"], quota["reason"], report["cpu"]["quota_ceiling"]) in accepted
            and quota["value"] == CPU and memory["status"] == "known" and memory["value"] == MEMORY,
            "Package probe disagrees with worker cgroup controller readback")


def ancestor_limits(leaf, root=CGROUP):
    rows = []
    for directory in leaf.parents:
        if directory == root:
            break  # The actual hierarchy root has no cpu.max or memory.max.
        require(directory.is_relative_to(root), "Cgroup ancestors escaped the unified mount")
        row = {"path": str(directory.relative_to(root)), "unavailable": [], "stronger_than_leaf": []}
        for key, parse, leaf_value in (("cpu.max", cpu_ratio, CPU), ("memory.max", memory_bytes, MEMORY),
                                       ("cpuset.cpus.effective", cpu_ids, None)):
            try:
                raw = (directory / key).read_text().strip()
            except OSError as exc:
                row["unavailable"].append({"control": key, "error": type(exc).__name__})
                continue
            parsed = parse(raw)
            row[key] = raw
            if leaf_value is not None and parsed is not None and parsed < leaf_value:
                row["stronger_than_leaf"].append(key)
        rows.append(row)
    return rows


def host_view(init_pid, observed, scope):
    if scope == "desktop-linux-guest":
        return {"scope": "ancestors outside the guest container view unavailable", "ancestors": [],
                "all_ancestor_controls_readable": False}
    host_proc = Path("/proc")
    root = host_proc / str(init_pid)
    mountinfo = (host_proc / "self/mountinfo").read_text().splitlines()
    require(any(parts[3:5] == ["/", str(CGROUP)] for row in mountinfo
                if row.split(" - ", 1)[1].split()[0] == "cgroup2" for parts in [row.split()]),
            "Expected a native view of the cgroup v2 hierarchy root")
    group = membership(root)
    require(group != Path("/"), "Engine container must occupy a non-root host cgroup")
    leaf = CGROUP / group.relative_to("/")
    members = {int(value) for value in (leaf / "cgroup.procs").read_text().split()}
    require(init_pid in members, "Container init missing from host cgroup.procs")
    host_pids = {}
    for pid in members:
        try:
            nsids = process_status(host_proc / str(pid))["NSpid"].split()
        except FileNotFoundError:
            # Unrelated transient Docker exec/CLI process.
            continue
        if len(nsids) > 1 and int(nsids[-1]) in (1, observed["parent_pid"], observed["worker_pid"]):
            inner = int(nsids[-1])
            require(inner not in host_pids, "Ambiguous host/namespace PID mapping")
            host_pids[inner] = pid
    host_parent = host_pids[observed["parent_pid"]]
    host_worker = host_pids[observed["worker_pid"]]
    proc = host_proc / str(host_worker)
    require(host_pids[1] == init_pid and membership(proc) == group
            and process_stat(proc) == (host_parent, observed["worker_start_ticks"])
            and sorted(os.sched_getaffinity(host_worker)) == observed["affinity"]
            and all(value == observed[key] for key, value in cgroup_controls(leaf).items()),
            "Native host and worker namespace kernel observations disagree")
    ancestors = ancestor_limits(leaf)
    return {"scope": "host-visible cgroup v2 hierarchy",
            "leaf": str(group), "host_worker_pid": host_worker, "host_parent_pid": host_parent,
            "ancestors": ancestors,
            "all_ancestor_controls_readable": not any(row["unavailable"] for row in ancestors)}


def inspect_worker(container, started, runtime):
    (before,) = json.loads(docker("inspect", container))
    labels = before["Config"]["Labels"]
    require(labels["com.docker.compose.project"] and labels["com.docker.compose.service"] in {"app-a", "app-b"},
            "Expected one of the two Compose example app services")
    require(before["State"]["Running"] and before["State"]["Pid"] > 0, "Expected a running fixture container")
    settings = engine_limits(before)
    independent = json.loads(docker("exec", before["Id"], "python", "/example/read_limits.py", "sample",
                                    *(str(started[key]) for key in
                                      ("worker_pid", "parent_pid", "worker_start_ticks"))))
    require(before["Config"]["User"] == f'{independent["uid"]}:{independent["gid"]}',
            "Worker and Docker receiving identities disagree")
    compare_readbacks(started, independent)
    ancestry = host_view(before["State"]["Pid"], independent, runtime["scope"])
    (after,) = json.loads(docker("inspect", before["Id"]))
    require(after["State"]["Running"] and all(after["State"][key] == before["State"][key]
            for key in ("Pid", "StartedAt")) and engine_limits(after) == settings,
            "Container settings or identity changed during live readback")
    return {"container_id": before["Id"], "image_id": before["Image"], "engine": settings,
            "independent": independent, "worker_probe": started["probe"], "ancestry": ancestry}


def walkthrough_work():
    from app import work

    SCRATCH.mkdir(mode=0o700)
    parent, start_ticks = process_stat(Path("/proc/self"))
    started = {"worker_pid": os.getpid(), "parent_pid": parent,
               "worker_start_ticks": start_ticks, "probe": worker_report()}
    temporary = SCRATCH / "started.tmp"
    temporary.write_text(json.dumps(started))
    temporary.replace(SCRATCH / "started.json")
    print(f'Worker {started["worker_pid"]} is ready for operator readback', flush=True)
    deadline = time.monotonic() + 90
    while not (SCRATCH / "release").is_file():
        require(time.monotonic() < deadline, "Operator readback deadline expired")
        time.sleep(.05)
    return work()


async def walkthrough():
    from pycompute_guard import ComputeGuard, GuardConfig, SharedConfig

    shared = SharedConfig(**json.loads(Path("/enrollment/shared.json").read_text()))
    async with ComputeGuard(GuardConfig(max_workers=1, max_queue=1, queue_timeout=120,
                                        response_timeout=110), shared=shared) as guard:
        result = await guard.run(walkthrough_work)
    print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("work", help="Run one held synthetic worker invocation through ComputeGuard")
    check = commands.add_parser("check", help="Compare the running worker's limits with Docker and the probe")
    check.add_argument("container")
    kernel = commands.add_parser("sample", help="Read a worker from its container namespace")
    for field in ("pid", "parent", "start_ticks"):
        kernel.add_argument(field, type=int)
    args = parser.parse_args()
    if args.command == "work":
        asyncio.run(walkthrough())
    elif args.command == "sample":
        print(json.dumps(sample(args.pid, args.parent, args.start_ticks)))
    else:
        runtime = engine()
        started = json.loads(docker("exec", args.container, "cat", str(SCRATCH / "started.json")))
        print(json.dumps({"runtime": runtime, **inspect_worker(args.container, started, runtime)}, indent=2))


if __name__ == "__main__":
    main()
