"""Deterministic fixture tests: no real cgroup writes or process manipulation."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from benchmarks import reference_env as env


def put(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def mount_line(mount: Path, root: str = "/") -> str:
    point = str(mount).replace("\\", r"\134").replace(" ", r"\040")
    return f"42 10 0:33 {root} {point} rw - cgroup2 none rw\n"


def group(path: Path, *, pid: int = 123, quota: str = "400000 100000", memory: str = str(4 * env.GIB),
          affinity: str = "0-3", kind: str = "domain") -> None:
    for key, value in {"cgroup.procs": f"{pid}\n", "cgroup.type": kind, "cpu.max": quota,
                       "memory.max": memory, "cpuset.cpus.effective": affinity, "cpu.weight": "100",
                       "memory.current": "1024", "memory.swap.current": "0", "memory.swap.max": "max",
                       "pids.max": "128", "pids.current": "2", "cpu.stat": "usage_usec 125\nnr_throttled 3\nthrottled_usec 56\n"}.items():
        put(path / key, value)


@pytest.mark.parametrize("raw,expected", [("1,3-5,8\n", [1, 3, 4, 5, 8]), ("", None), (None, None),
    ("0-16384", None), ("5-1", None), ("0-4,3-5", None), ("-1", None), ("0-1,", None), ("1;2", None)])
def test_cpuset_parsing(raw, expected):
    assert env.cpus(raw) == expected


@pytest.mark.parametrize("raw,status", [("150000 100000", "finite"), ("max 100000", "unlimited"),
    ("0 100000", "invalid"), ("100 0", "invalid"), ("", "invalid"), (None, "unavailable"),
    ("100 20 extra", "invalid"), ("-1 20", "invalid")])
def test_quota_parsing(raw, status):
    assert env.quota(raw, maximum=env.VERIFIED_CFS_MAX_US)["status"] == status


@pytest.mark.parametrize("raw,status", [("4 1", "invalid"), ("max 1", "invalid"), ("999 1000", "invalid"),
    ("max 999", "invalid"), ("max 1000001", "invalid"), ("1000 1000", "finite"),
    ("1000 1000000", "finite"), ("max 1000", "unlimited"), ("max 1000000", "unlimited"),
    (f"{env.VERIFIED_CFS_MAX_US} 1000", "finite"), (f"{env.VERIFIED_CFS_MAX_US + 1} 1000", "invalid"),
    ("9999999999999999999999999 100000", "invalid")])
def test_quota_accepted_design_bounds(raw, status):
    assert env.quota(raw, maximum=env.VERIFIED_CFS_MAX_US)["status"] == status
    if status == "invalid" and raw not in (f"{env.VERIFIED_CFS_MAX_US + 1} 1000",):
        assert env.quota(raw)["status"] == status


def test_quota_maximum_mapping_and_unverified_raw_settings():
    assert env.verified_quota_maximum("6.12.0", "x86_64") == env.VERIFIED_CFS_MAX_US
    assert env.verified_quota_maximum("5.15.0", "aarch64") == env.VERIFIED_CFS_MAX_US
    for release, machine in [("6.12.0-vendor", "x86_64"), ("6.12.1", "x86_64"), ("6.12.0", "i686"), (None, None)]:
        assert env.verified_quota_maximum(release, machine) is None
    assert env.quota("400000 100000") == {"status": "unverified", "quota_us": 400000, "period_us": 100000}
    assert env.quota(f"{env.VERIFIED_CFS_MAX_US + 1} 1000")["status"] == "unverified"
    assert env.quota("max 100000")["status"] == "unlimited"


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
def test_visible_parent_ceiling_and_safe_provenance(tmp_path):
    mount = tmp_path / "private mount"
    parent = mount / "private-tenant"
    leaf = parent / "private-workload"
    group(mount, quota="max 100000", memory="max")
    group(parent, quota="150000 100000", memory=str(2 * env.GIB))
    group(leaf, quota="400000 100000")
    snapshot = env.cgroup_snapshot("0::/private-tenant/private-workload\n", mount_line(mount), pid=123, quota_maximum=env.VERIFIED_CFS_MAX_US)
    assert snapshot["status"] == "visible-domain-only"
    assert snapshot["mount_root_scope"] == "namespace-root"
    assert snapshot["minimum_verified_visible_configured_cpu_quota_ratio"] == {"numerator": 3, "denominator": 2}
    assert snapshot["visible_memory_bytes_upper_bound"] == 2 * env.GIB
    assert snapshot["leaf_effective_cpuset"] == [0, 1, 2, 3]
    assert snapshot["visible_levels"][0]["cpu_stat"]["nr_throttled"] == 3
    assert snapshot["visible_levels"][0]["swap_max_bytes"]["status"] == "unlimited"
    assert snapshot["ancestry"].startswith("unknown")
    assert "private" not in json.dumps(snapshot)
    assert [r["depth_from_leaf"] for r in snapshot["visible_levels"]] == [0, 1, 2]


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
def test_submount_mapping_missing_controls_and_hidden_ancestry(tmp_path):
    mount = tmp_path / "cg"
    leaf = mount / "workload"
    group(leaf)
    group(mount, quota="max 100000", memory="nonsense")
    (leaf / "cpu.max").unlink()
    view = env.cgroup_snapshot("0::/ancestor/workload", mount_line(mount, "/ancestor"), pid=123)
    assert view["mount_root_scope"] == "subtree"
    assert len(view["visible_levels"]) == 2
    assert view["minimum_verified_visible_configured_cpu_quota_ratio"] is None
    assert not view["cpu_limit_files_complete_visible_scope"]
    assert not view["memory_limit_files_complete_visible_scope"]
    assert view["visible_levels"][0]["cpu_max"]["status"] == "unavailable"
    assert view["visible_levels"][1]["memory_max_bytes"]["status"] == "invalid"
    assert view["visible_memory_bytes_upper_bound"] == 4 * env.GIB
    assert view["ancestry"].startswith("unknown")


@pytest.mark.parametrize("membership", ["0::/ancestorish/workload", "0::/../escape", "0::relative", "1:cpu:/a\n0::/ancestor", "0::/ancestor\n0::/ancestor"])
@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
def test_unverifiable_membership_is_not_assumed_unlimited(tmp_path, membership):
    mount = tmp_path / "cg"
    group(mount)
    snapshot = env.cgroup_snapshot(membership, mount_line(mount, "/ancestor"), pid=123)
    assert snapshot["status"] == "unavailable"
    assert snapshot["visible_levels"] == []
    assert snapshot["visible_memory_bytes_upper_bound"] is None


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
def test_wrong_pid_duplicate_mount_and_threaded_domain(tmp_path):
    mount = tmp_path / "cg"
    group(mount, kind="threaded")
    assert env.cgroup_snapshot("0::/", mount_line(mount), pid=42)["status"] == "unavailable"
    assert env.cgroup_snapshot("0::/", mount_line(mount) + mount_line(tmp_path / "other"), pid=123)["status"] == "unavailable"
    snapshot = env.cgroup_snapshot("0::/", mount_line(mount), pid=123)
    assert snapshot["status"] == "unsupported-or-unknown-topology"
    assert snapshot["visible_memory_bytes_upper_bound"] is None


def test_host_sysfs_and_proc_fixture(tmp_path):
    proc = tmp_path / "proc"
    cpu = tmp_path / "cpu"
    put(proc / "meminfo", "MemTotal: 16777216 kB\nSwapTotal: 1024 kB\n")
    put(proc / "cpuinfo", "model name: Test Processor\nSerial: SECRET\n")
    put(cpu / "online", "0-1\n")
    put(cpu / "smt/active", "1\n")
    for n in (0, 1):
        base = cpu / f"cpu{n}"
        put(base / "topology/physical_package_id", "0")
        put(base / "topology/core_id", "0")
        put(base / "topology/thread_siblings_list", "0-1")
        put(base / "cpufreq/scaling_governor", "performance")
        put(base / "cpufreq/scaling_cur_freq", "3000000")
    (proc / "123").mkdir()
    (proc / "456").mkdir()
    host = env.host_snapshot(proc, cpu, linux=True)
    assert host["ram_bytes"] == 16 * env.GIB
    assert host["swap_total_bytes"] == env.GIB // 1024
    assert host["logical_cpu_count"] == 2
    assert host["physical_cores_visible"] == 1
    assert host["smt_active"] is True
    assert host["process_count_visible"] == 2
    assert host["topology"][1]["governor"] == "performance"
    assert host["topology"][1]["frequency_khz"] == 3000000
    assert "SECRET" not in json.dumps(host)


BOOT_ID = "abcde012-3456-789a-bcde-f0123456789a"


def stat_record(pid: int, starttime: int = 555) -> str:
    # starttime is field 22; file deliberately includes ')' in comm.
    return f"{pid} (private command) inside) S " + " ".join(["0"] * 18 + [str(starttime)])


def process_fixture(proc: Path, mount: Path, pid: int, affinities: tuple[str, ...], *, group_name: str = "app") -> None:
    put(proc / "sys/kernel/random/boot_id", BOOT_ID + "\n")
    put(proc / str(pid) / "stat", stat_record(pid))
    put(proc / str(pid) / "mountinfo", mount_line(mount))
    for index, affinity in enumerate(affinities):
        path = proc / str(pid) / "task" / str(pid + index)
        put(path / "stat", stat_record(pid + index, 555 + index))
        put(path / "status", f"Name:\tprivate\nCpus_allowed_list:\t{affinity}\n")
        put(path / "cgroup", f"0::/{group_name}\n")
    group(mount / group_name, pid=pid, affinity=affinities[0])
    group(mount, quota="max 100000", memory="max")
    for ns in ("mnt", "cgroup", "pid"):
        original = proc / "self" / "ns" / ns
        if not original.exists():
            put(original, "private")
        dest = proc / str(pid) / "ns" / ns
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.hardlink_to(original)
    root = proc / "self" / "root"
    root.mkdir(exist_ok=True)
    (proc / str(pid) / "root").symlink_to(root, target_is_directory=True)
    for index in range(len(affinities)):
        task = proc / str(pid) / "task" / str(pid + index)
        (task / "ns").mkdir()
        for ns in ("mnt", "cgroup", "pid"):
            (task / "ns" / ns).hardlink_to(proc / "self" / "ns" / ns)
        (task / "root").symlink_to(root, target_is_directory=True)


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
def test_roles_disjoint_observations_not_certification(tmp_path):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3", "0-3"))
    process_fixture(proc, mount, 456, ("4-5",), group_name="generator")
    app = env.role_snapshot(123, proc=proc, linux=True, quota_maximum=env.VERIFIED_CFS_MAX_US)
    generator = env.role_snapshot(456, proc=proc, linux=True, quota_maximum=env.VERIFIED_CFS_MAX_US)
    assert app["thread_count"] == 2
    assert app["status"] == "observed-local-process"
    assert app["namespace_scope"].startswith("same-")
    host = {"system": "Linux", "architecture": "x86_64", "logical_cpu_count": 8, "ram_bytes": 16 * env.GIB}
    assessment = env.evaluate(host, app, generator, "primary")
    assert set(assessment["observation_checks"].values()) == {"observed-match"}
    assert assessment["status"] == "blocked"
    assert "complete_cgroup_ancestry_and_domain" in assessment["unverified_requirements"]
    assert env.evaluate(host, app, app, "primary")["observation_checks"]["observed_thread_affinities_disjoint"] == "observed-mismatch"
    assert env.evaluate(host, app, app, "primary")["observation_checks"]["distinct_observed_app_generator_pids"] == "observed-mismatch"
    missing = env.role_snapshot(789, proc=proc, linux=True)
    assert missing["supplied_pid"] == 789 and missing["observed_pid"] is None
    assert env.evaluate(host, app, missing, "primary")["observation_checks"]["distinct_observed_app_generator_pids"] == "unknown"
    assert env.evaluate(host, app, generator, "fractional")["requirements"]["application_memory_bytes"] is None
    assert env.evaluate(host, app, generator, "fractional")["observation_checks"]["app_minimum_verified_visible_configured_cpu_quota_ratio"] == "observed-mismatch"


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
def test_thread_change_or_namespace_mismatch(tmp_path, monkeypatch):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3", "0-2"))
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["affinity_union"] == [0, 1, 2, 3]
    assert role["all_threads_same_affinity"] is False
    foreign_thread = proc / "123/task/124/ns/mnt"
    foreign_thread.unlink()
    put(foreign_thread, "different-thread")
    assert env.role_snapshot(123, proc=proc, linux=True)["cgroup"] is None
    foreign = proc / "123/ns/mnt"
    foreign.unlink()
    put(foreign, "different")
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["cgroup"] is None
    assert role["namespace_scope"] == "different-or-unavailable"
    original = env.threads
    changed = iter([original(proc / "123"), []])
    monkeypatch.setattr(env, "threads", lambda path: next(changed))
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["status"] == "changed-during-observation"
    assert role["affinity_union"] is None


@pytest.mark.skipif(os.name != "posix", reason="POSIX proc namespace fixture")
def test_role_identity_exact_typed_observations(tmp_path):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3", "0-3"))
    role = env.role_snapshot(123, proc=proc, linux=True)
    evidence = role["process_identity"]
    assert evidence["status"] == "stable-across-observation"
    assert evidence["before"] == evidence["after"]
    sample = evidence["before"]
    assert sample["pid"] == 123 and type(sample["pid"]) is int
    assert sample["boot_id"] == BOOT_ID
    assert sample["starttime_ticks"] == 555 and type(sample["starttime_ticks"]) is int
    for name in ("mnt", "cgroup", "pid"):
        st = (proc / "123/ns" / name).stat()
        assert sample["namespaces"][name] == {"device": st.st_dev, "inode": st.st_ino}
        assert all(type(value) is int for value in sample["namespaces"][name].values())
    st = (proc / "123/root").stat()
    assert sample["root"] == {"device": st.st_dev, "inode": st.st_ino}
    assert json.loads(json.dumps(evidence)) == evidence
    assert "private command" not in json.dumps(role)
    assert str(tmp_path) not in json.dumps(role)


@pytest.mark.skipif(os.name != "posix", reason="POSIX proc namespace fixture")
@pytest.mark.parametrize("change", ["process", "boot", "namespace", "thread", "vanished"])
def test_role_identity_change_discards_role_observation(tmp_path, monkeypatch, change):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3", "0-3"))
    original = env.cgroup_snapshot

    def changing(*args, **kwargs):
        observation = original(*args, **kwargs)
        if change == "process":
            put(proc / "123/stat", stat_record(123, 777))
        elif change == "boot":
            put(proc / "sys/kernel/random/boot_id", "fedcb012-3456-789a-bcde-f0123456789a")
        elif change == "namespace":
            (proc / "123/ns/pid").unlink()
            put(proc / "123/ns/pid", "replacement")
        elif change == "thread":
            put(proc / "123/task/124/stat", stat_record(124, 777))
        elif change == "vanished":
            (proc / "123/stat").unlink()
        return observation

    monkeypatch.setattr(env, "cgroup_snapshot", changing)
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["status"] == "changed-during-observation"
    assert all(role[key] is None for key in ("observed_pid", "cgroup", "affinity_union", "thread_count"))
    evidence = role["process_identity"]
    assert evidence["before"]["starttime_ticks"] == 555
    if change == "thread":
        assert evidence["before"] == evidence["after"]  # process identity alone is insufficient
    else:
        assert evidence["status"] == "changed-during-observation"
        assert evidence["before"] != evidence["after"]
    host = {"system": "Linux", "architecture": "x86_64", "logical_cpu_count": 8, "ram_bytes": 16 * env.GIB}
    assessment = env.evaluate(host, role, role, "primary")
    assert assessment["status"] == "blocked"
    assert assessment["observation_checks"]["distinct_observed_app_generator_pids"] == "unknown"
    assert assessment["observation_checks"]["app_affinity_width"] == "unknown"


@pytest.mark.skipif(os.name != "posix", reason="POSIX proc namespace fixture")
@pytest.mark.parametrize("record", [None, "", "SECRET", "wrong-pid", "bad-start", "overflow", "bad-state", "short"])
def test_role_unknown_process_stat(tmp_path, record):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3",))
    path = proc / "123/stat"
    if record is None:
        path.unlink()
    else:
        if record == "wrong-pid":
            record = stat_record(999)
        elif record == "bad-start":
            record = stat_record(123, -1)
        elif record == "overflow":
            record = stat_record(123, 2 ** 64)
        elif record == "bad-state":
            record = stat_record(123).replace(") S ", ") Q ")
        elif record == "short":
            record = stat_record(123).rsplit(" ", 1)[0]
        put(path, record)
    role = env.role_snapshot(123, proc=proc, linux=True)
    evidence = role["process_identity"]
    assert role["status"] == "unavailable"
    assert evidence["status"] == "unknown"
    assert evidence["before"]["starttime_ticks"] is None
    assert evidence["before"]["pid"] is None
    assert evidence["after"] == evidence["before"]
    assert role["observed_pid"] is None
    assert "SECRET" not in json.dumps(role)


@pytest.mark.skipif(os.name != "posix", reason="POSIX proc namespace fixture")
@pytest.mark.parametrize("record", [None, "PRIVATE", BOOT_ID + " extra"])
def test_role_unknown_boot_id(tmp_path, record):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3",))
    path = proc / "sys/kernel/random/boot_id"
    if record is None:
        path.unlink()
    else:
        put(path, record)
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["status"] == "unavailable"
    assert role["observed_pid"] is None
    evidence = role["process_identity"]
    assert evidence["status"] == "unknown"
    assert evidence["before"]["boot_id"] is None
    assert evidence["after"]["boot_id"] is None
    assert "PRIVATE" not in json.dumps(role)


@pytest.mark.skipif(os.name != "posix", reason="POSIX proc namespace fixture")
def test_role_partial_namespace_identity(tmp_path):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3",))
    (proc / "123/ns/cgroup").unlink()
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["namespace_scope"] == "different-or-unavailable"
    assert role["cgroup"] is None
    evidence = role["process_identity"]
    assert evidence["status"] == "unknown"
    assert evidence["before"] == evidence["after"]
    assert evidence["before"]["namespaces"]["cgroup"] is None
    assert evidence["before"]["namespaces"]["pid"] is not None


@pytest.mark.skipif(os.name != "posix", reason="POSIX proc namespace fixture")
def test_role_missing_thread_identity_or_intra_sample_tid_reuse(tmp_path, monkeypatch):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3", "0-3"))
    path = proc / "123/task/124/stat"
    path.unlink()
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["status"] == "unavailable"
    assert role["observed_pid"] is None
    put(path, stat_record(124, 556))
    # A matching leader task starttime is required, not just its numeric PID.
    put(proc / "123/task/123/stat", stat_record(123, 777))
    assert env.role_snapshot(123, proc=proc, linux=True)["observed_pid"] is None
    put(proc / "123/task/123/stat", stat_record(123))
    original = env.read

    def changing(path):
        if path == proc / "123/task/124/status":
            put(proc / "123/task/124/stat", stat_record(124, 557))
        return original(path)

    monkeypatch.setattr(env, "read", changing)
    role = env.role_snapshot(123, proc=proc, linux=True)
    assert role["status"] == "unavailable"
    assert role["affinity_union"] is None


def test_role_identity_platform_fallback_and_invalid_pid(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("no identity reads expected")

    monkeypatch.setattr(env, "read", unexpected)
    for pid, linux, status in [(123, False, "unsupported-platform"), (None, True, "not-supplied"),
                               (0, True, "invalid-pid"), (True, True, "invalid-pid"),
                               (2 ** 31, True, "invalid-pid")]:
        role = env.role_snapshot(pid, linux=linux)
        assert role["status"] == status
        evidence = role["process_identity"]
        assert evidence["status"] == "unknown"
        assert evidence["before"] is None and evidence["after"] is None
        assert role["observed_pid"] is None


def test_read_bound_and_hash_index(tmp_path):
    path = tmp_path / "oversize"
    path.write_bytes(b"a" * (env.MAX_READ + 1))
    assert env.read(path) is None
    output = tmp_path / "report"
    env.write_evidence(output, {"value": None})
    assert json.loads((output / "sha256.json").read_text()) == {"preflight.json": hashlib.sha256((output / "preflight.json").read_bytes()).hexdigest()}
    with pytest.raises(FileExistsError):
        env.write_evidence(output, {"value": 42})
    assert json.loads((output / "preflight.json").read_text()) == {"value": None}


def test_cli_blocks_and_retains_partial_observations(tmp_path):
    output = tmp_path / "new"
    command = [sys.executable, "-m", "benchmarks.reference_env", "--output", str(output), "--deployment", "compose", "--envelope", "primary"]
    completed = subprocess.run(command, capture_output=True, text=True, timeout=30)
    assert completed.returncode == 1
    report = json.loads((output / "preflight.json").read_text())
    assert report["assessment"]["status"] == "blocked"
    assert report["application"]["status"] == "not-supplied"
    assert report["assessment"]["observation_checks"]["observed_thread_affinities_disjoint"] == "unknown"
    assert report["assessment"]["observation_checks"]["distinct_observed_app_generator_pids"] == "unknown"
    assert subprocess.run(command, capture_output=True, timeout=30).returncode == 2


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
@pytest.mark.parametrize("root_kind", ["", "BAD_PRIVATE_TOKEN", "domain invalid", "threaded"])
def test_invalid_visible_root_is_not_absent_root(tmp_path, root_kind):
    mount = tmp_path / "cg"
    leaf = mount / "app"
    group(mount, quota="max 100000", memory="max", kind=root_kind)
    group(leaf)
    snapshot = env.cgroup_snapshot("0::/app", mount_line(mount), pid=123, quota_maximum=env.VERIFIED_CFS_MAX_US)
    assert snapshot["status"] == "unsupported-or-unknown-topology"
    assert snapshot["visible_memory_bytes_upper_bound"] is None
    assert snapshot["visible_levels"][-1]["type_status"] != "absent"
    assert "BAD_PRIVATE_TOKEN" not in json.dumps(snapshot)
    (mount / "cgroup.type").unlink()
    snapshot = env.cgroup_snapshot("0::/app", mount_line(mount), pid=123, quota_maximum=env.VERIFIED_CFS_MAX_US)
    assert snapshot["visible_levels"][-1]["type_status"] == "absent"
    assert snapshot["status"] == "visible-domain-only"
    assert snapshot["visible_memory_bytes_upper_bound"] == 4 * env.GIB
    assert snapshot["ancestry"].startswith("unknown")
    snapshot = env.cgroup_snapshot("0::/ancestor/app", mount_line(mount, "/ancestor"), pid=123, quota_maximum=env.VERIFIED_CFS_MAX_US)
    assert snapshot["status"] == "unsupported-or-unknown-topology"


@pytest.mark.skipif(os.name != "posix", reason="POSIX cgroup mount path fixture")
@pytest.mark.parametrize("pair,maximum", [("4 1", env.VERIFIED_CFS_MAX_US), ("max 1", env.VERIFIED_CFS_MAX_US),
    ("999 1000", env.VERIFIED_CFS_MAX_US), ("400000 100000", None)])
def test_invalid_or_unverified_quota_cannot_match_envelope(tmp_path, pair, maximum):
    proc, mount = tmp_path / "proc", tmp_path / "cg"
    process_fixture(proc, mount, 123, ("0-3",))
    put(mount / "app/cpu.max", pair)
    app = env.role_snapshot(123, proc=proc, linux=True, quota_maximum=maximum)
    generator = env.role_snapshot(None, proc=proc, linux=True)
    host = {"system": "Linux", "architecture": "x86_64", "logical_cpu_count": 8, "ram_bytes": 16 * env.GIB}
    group_snapshot = app["cgroup"]
    assert group_snapshot["minimum_verified_visible_configured_cpu_quota_ratio"] is None
    assert group_snapshot["cpu_limit_files_complete_visible_scope"] is False
    assert group_snapshot["cpu_bandwidth_applicability"].startswith("unknown")
    assert env.evaluate(host, app, generator, "primary")["observation_checks"]["app_minimum_verified_visible_configured_cpu_quota_ratio"] == "unknown"
