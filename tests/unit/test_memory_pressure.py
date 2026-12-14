from __future__ import annotations

from pathlib import Path, PurePosixPath

import pytest

from pycompute_guard import _memory_pressure as pressure


class Hierarchy:
    def __init__(self, mount: Path, proc: Path):
        self.mount = mount
        self.proc = proc
        mount.mkdir()
        proc.mkdir()
        device = pressure._device_id(mount.stat().st_dev)
        assert device is not None
        major, minor = device
        self.mountinfo = f"19 12 {major}:{minor} / {mount} rw - cgroup2 cgroup rw\n"
        (proc / "mountinfo").write_text(self.mountinfo)
        (proc / "cgroup").write_text("0::/service/envelope/coordinator\n")
        self.group("service", 90, 100)
        self.group("service/envelope", 550, 1000)
        self.group("service/envelope/coordinator", 40, "max")
        self.group("service/envelope/worker", 101, 200)

    def group(self, group: str, current: int, limit: int | str) -> Path:
        path = self.mount / group
        path.mkdir(parents=True, exist_ok=True)
        (path / "cgroup.type").write_text("domain\n")
        (path / "memory.max").write_text(f"{limit}\n")
        (path / "memory.current").write_text(f"{current}\n")
        return path


@pytest.fixture
def hierarchy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Hierarchy:
    mount, proc = tmp_path / "mount", tmp_path / "proc"
    monkeypatch.setattr(pressure, "_MOUNT", mount)
    monkeypatch.setattr(pressure, "_THREAD", proc)
    return Hierarchy(mount, proc)


def probe() -> pressure.CgroupMemoryProbe:
    return pressure.CgroupMemoryProbe(
        PurePosixPath("/service/envelope"),
        (PurePosixPath("/service/envelope/worker"),),
    )


def test_largest_matching_usage_in_finite_scope(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read() == pressure.CgroupMemoryReading("known", (90, 100), (
        PurePosixPath("/service"), PurePosixPath("/service/envelope"),
        PurePosixPath("/service/envelope/worker"),
    ))
    hierarchy.group("service/envelope/worker", 220, 200)
    assert witness.read().usage == (220, 200)


def test_requires_finite_common_ancestor(hierarchy: Hierarchy) -> None:
    hierarchy.group("service/envelope", 550, "max")
    witness = probe()
    assert witness.read().usage == (90, 100)
    hierarchy.group("service", 90, "max")
    assert witness.read().status == "unknown"


def test_unknown_counter_does_not_become_a_small_sample(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    worker = hierarchy.mount / "service/envelope/worker"
    for invalid in ("0", "n/a", str(2**64)):
        (worker / "memory.max").write_text(invalid)
        assert witness.read().status == "unknown"
    (worker / "memory.max").write_text("200")
    (worker / "memory.current").unlink()
    assert witness.read().status == "unknown"
    hierarchy.group("service/envelope/worker", 50, 200)
    assert witness.read().status == "known"


def test_group_replacement_and_coordinator_migration_are_loss(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    worker = hierarchy.mount / "service/envelope/worker"
    worker.rename(worker.with_name("retired"))
    hierarchy.group("service/envelope/worker", 1, 200)
    assert witness.read().status == "lost"
    replacement = probe()
    assert replacement.read().status == "known"
    (hierarchy.proc / "cgroup").write_text("0::/service/elsewhere\n")
    assert replacement.read().status == "lost"


def test_rejects_private_subtree_and_nondomain_group(hierarchy: Hierarchy) -> None:
    witness = probe()
    info = hierarchy.proc / "mountinfo"
    info.write_text(hierarchy.mountinfo.replace(" / ", " /private "))
    assert witness.read().status == "lost"
    info.write_text(hierarchy.mountinfo)
    group = hierarchy.mount / "service/envelope/worker/cgroup.type"
    group.write_text("threaded")
    assert witness.read().status == "lost"


def test_path_replaced_by_symlink_is_loss(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    worker = hierarchy.mount / "service/envelope/worker"
    retired = worker.with_name("retired")
    worker.rename(retired)
    worker.symlink_to(retired, target_is_directory=True)
    assert witness.read().status == "lost"


def test_malformed_membership_is_unknown(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    (hierarchy.proc / "cgroup").write_text("0::/service/envelope/coordinator\n0::/other\n")
    assert witness.read().status == "unknown"


def test_changing_limit_is_unknown(hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch) -> None:
    read = pressure._checked_read
    max_path = hierarchy.mount / "service/envelope/worker/memory.max"

    def changed(path: Path, device: int) -> str | None:
        result = read(path, device)
        if path == max_path and result == "200\n":
            path.write_text("100\n")
        return result

    monkeypatch.setattr(pressure, "_checked_read", changed)
    witness = probe()
    assert witness.read().status == "unknown"
    assert witness.read().usage == (101, 100)
