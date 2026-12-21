"""Fail-closed checks for the optional Compose worker readback."""
from copy import deepcopy
import json

import pytest

from examples.shared_compose import read_limits as limits


@pytest.fixture
def readbacks():
    def observation(key, controller, status, value, reason):
        return {"key": key, "status": status, "value": value, "reason": reason, "source": "cgroup",
                "cgroup": {"version": "v2", "controller": controller, "level": "leaf",
                           "depth": 0, "topology": "domain"}}

    worker = {"worker_pid": 8, "parent_pid": 7, "worker_start_ticks": 100}
    probe = {
        "python": "3.12.9", "interpreter": "CPython", "package": "0.6.0",
        "module": "/usr/local/lib/python3.12/site-packages/pycompute_guard/__init__.py",
        "cpu": {"allowed_count": 3, "quota_ceiling": None},
        "memory": {"limit_bytes": limits.MEMORY, "effective_bytes": limits.MEMORY},
        "budget": {"max_workers": 1, "max_queue": 1},
        "observations": [
            observation("cpu.quota_ceiling", "cpu", "unknown", 1.0, "quota_unknown"),
            observation("memory.limit_bytes", "memory", "known", limits.MEMORY, "memory_known"),
        ],
    }
    return {**worker, "probe": probe}, {
        **worker, "membership": "/", "cgroup_mount_read_only": True,
        "cpu.max": "100000 100000", "memory.max": str(limits.MEMORY),
        "cpuset.cpus.effective": "1-4", "affinity": [1, 2, 3], "uid": 1000, "gid": 1000,
    }


@pytest.mark.parametrize("known_quota", [False, True])
def test_required_readbacks_agree_without_claiming_complete_ancestry(readbacks, known_quota):
    worker, kernel = readbacks
    if known_quota:
        worker["probe"]["cpu"]["quota_ceiling"] = 1
        worker["probe"]["observations"][0].update(status="known", reason="finite_quota")
    limits.compare_readbacks(worker, kernel)


@pytest.mark.parametrize(("field", "value"), [
    ("worker_start_ticks", 101), ("parent_pid", 9), ("membership", "/other"),
    ("cgroup_mount_read_only", False), ("cpu.max", "max 100000"),
    ("cpu.max", "100000 0"), ("memory.max", "0"), ("memory.max", "unreadable"),
    ("affinity", []), ("affinity", [0, 1, 2]), ("cpuset.cpus.effective", "1-"),
])
def test_wrong_or_malformed_kernel_evidence_fails(readbacks, field, value):
    worker, kernel = readbacks
    kernel[field] = value
    with pytest.raises(RuntimeError):
        limits.compare_readbacks(worker, kernel)


def test_missing_or_duplicated_package_and_kernel_evidence_fails(readbacks):
    worker, kernel = readbacks
    missing = deepcopy(worker)
    missing["probe"]["observations"].pop()
    with pytest.raises(RuntimeError, match="Missing or ambiguous"):
        limits.compare_readbacks(missing, kernel)
    worker["probe"]["observations"].append(worker["probe"]["observations"][0])
    with pytest.raises(RuntimeError, match="Missing or ambiguous"):
        limits.compare_readbacks(worker, kernel)
    del kernel["cpu.max"]
    with pytest.raises(KeyError, match="cpu.max"):
        limits.compare_readbacks(missing, kernel)


def test_unreadable_worker_sample_leaves_no_validation_result(monkeypatch, readbacks):
    worker, _ = readbacks
    host = {"NanoCpus": 10**9, "Memory": limits.MEMORY, "CpuQuota": 0, "CpuPeriod": 0,
            "CpusetCpus": "", "CgroupnsMode": "private"}
    container = {"Id": "owned", "HostConfig": host, "State": {"Running": True, "Pid": 200},
                 "Config": {"Labels": {"com.docker.compose.project": "synthetic",
                                       "com.docker.compose.service": "app-a"}}}

    def docker(command, *args):
        if command == "inspect":
            return json.dumps([container])
        raise PermissionError("kernel sample denied")

    monkeypatch.setattr(limits, "docker", docker)
    with pytest.raises(PermissionError, match="kernel sample denied"):
        limits.inspect_worker("owned", worker, {"scope": "desktop-linux-guest"})


def test_ancestor_visibility_stronger_limits_and_invalid_data(tmp_path):
    ancestor = tmp_path / "system.slice"
    leaf = ancestor / "docker.scope"
    leaf.mkdir(parents=True)
    (ancestor / "cpu.max").write_text("50000 100000")
    (ancestor / "memory.max").write_text(str(limits.MEMORY // 2))
    [row] = limits.ancestor_limits(leaf, tmp_path)
    assert row["path"] == "system.slice"
    assert row["stronger_than_leaf"] == ["cpu.max", "memory.max"]
    assert row["unavailable"] == [{"control": "cpuset.cpus.effective", "error": "FileNotFoundError"}]
    (ancestor / "cpu.max").write_text("invalid 100000")
    with pytest.raises(RuntimeError, match="Invalid cpu.max quota"):
        limits.ancestor_limits(leaf, tmp_path)


def test_rendering_only_adds_limits_on_selected_services():
    default = {"services": {service: {"read_only": True} for service in limits.BOUNDED_SERVICES | {"operator"}}}
    bounded = deepcopy(default)
    for name in limits.BOUNDED_SERVICES:
        bounded["services"][name].update(cpus=1, mem_limit=str(limits.MEMORY), cgroup="private")
    limits.check_renderings(default, bounded)
    bounded["services"]["operator"]["read_only"] = False
    with pytest.raises(RuntimeError, match="beyond"):
        limits.check_renderings(default, bounded)
