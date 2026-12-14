from __future__ import annotations

import os
from pathlib import Path, PurePosixPath
from threading import Event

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
        self.device = f"{major}:{minor}"
        self.mountinfo = (
            f"12 11 {self.device} / / rw - tmpfs tmpfs rw\n"
            f"19 12 {self.device} / {mount} rw - cgroup2 cgroup rw\n"
        )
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
    if os.open not in os.supports_dir_fd:
        pytest.skip("requires descriptor-relative POSIX opens")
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
    worker = hierarchy.mount / "service/envelope/worker/memory.current"
    worker.write_text("invalid\n")
    assert witness.read().status == "lost"
    assert probe().read().status == "unknown"
    worker.write_text("101\n")
    hierarchy.group("service", 75, 100)
    assert witness.read().usage == (75, 100)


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
    info.write_text(hierarchy.mountinfo.replace(f" / {hierarchy.mount}", f" /private {hierarchy.mount}"))
    assert witness.read().status == "lost"
    info.write_text(hierarchy.mountinfo)
    group = hierarchy.mount / "service/envelope/worker/cgroup.type"
    group.write_text("threaded\n")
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


def test_missing_nofollow_flag_leaves_scope_unverified(
    hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch,
) -> None:
    witness = probe()
    assert witness.read().status == "known"
    monkeypatch.delattr(os, "O_NOFOLLOW")
    assert witness.read().status == "unknown"


def test_changing_limit_is_unknown(hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch) -> None:
    read = pressure._checked_read
    max_path = hierarchy.mount / "service/envelope/worker/memory.max"

    def changed(directory: int, name: str, device: int) -> tuple[str, pressure.Identity]:
        result = read(directory, name, device)
        if (os.fstat(directory).st_ino == max_path.parent.stat().st_ino
                and name == max_path.name and result[0] == "200\n"):
            max_path.write_text("100\n")
        return result

    monkeypatch.setattr(pressure, "_checked_read", changed)
    witness = probe()
    assert witness.read().status == "unknown"
    assert witness.read().usage == (101, 100)


@pytest.mark.parametrize("name", ["memory.current", "memory.max", "cgroup.type"])
def test_counter_path_must_be_a_regular_same_directory_file(hierarchy: Hierarchy, name: str) -> None:
    witness = probe()
    assert witness.read().status == "known"
    worker = hierarchy.mount / "service/envelope/worker" / name
    coordinator = hierarchy.mount / "service/envelope/coordinator" / name
    original = worker.with_name("saved")
    worker.rename(original)
    worker.symlink_to(coordinator)
    assert worker.stat().st_dev == original.stat().st_dev
    assert witness.read().status == "lost"
    worker.unlink()
    original.rename(worker)
    assert witness.read().status == "known"


def test_counter_identity_is_rechecked_after_read(
    hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch,
) -> None:
    witness = probe()
    assert witness.read().status == "known"
    counter = hierarchy.mount / "service/envelope/worker/memory.current"
    original = (counter.stat().st_dev, counter.stat().st_ino)
    read = os.read

    def replaced(descriptor: int, size: int) -> bytes:
        result = read(descriptor, size)
        opened = os.fstat(descriptor)
        if original == (opened.st_dev, opened.st_ino):
            counter.rename(counter.with_name("saved"))
            counter.write_bytes(result)
        return result

    monkeypatch.setattr(os, "read", replaced)
    assert witness.read().status == "lost"


@pytest.mark.parametrize("suffix", ["", "/memory.current"])
def test_same_device_overlay_on_sampled_scope_is_loss(hierarchy: Hierarchy, suffix: str) -> None:
    witness = probe()
    assert witness.read().status == "known"
    mountinfo = hierarchy.proc / "mountinfo"
    worker = hierarchy.mount / "service/envelope/worker"
    overlay = f"20 19 {hierarchy.device} /foreign {worker}{suffix} rw - cgroup2 cgroup rw\n"
    mountinfo.write_text(hierarchy.mountinfo + overlay)
    assert witness.read().status == "lost"
    mountinfo.write_text(hierarchy.mountinfo)
    assert witness.read().status == "known"


def test_ancestry_overlay_cannot_hide_the_verified_mount(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    info = hierarchy.proc / "mountinfo"
    overlay = f"20 12 {hierarchy.device} / {hierarchy.mount.parent} rw - tmpfs tmpfs rw\n"
    info.write_text(hierarchy.mountinfo + overlay)
    assert witness.read().status == "lost"


def test_mount_replacement_with_same_device_and_directories_is_loss(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    info = hierarchy.proc / "mountinfo"
    info.write_text(hierarchy.mountinfo.replace("19 12", "20 12"))
    assert witness.read().status == "lost"
    assert probe().read().status == "known"


def test_unrelated_mount_churn_preserves_a_verified_scope(hierarchy: Hierarchy) -> None:
    witness = probe()
    assert witness.read().status == "known"
    info = hierarchy.proc / "mountinfo"
    unrelated = hierarchy.mount / "service/outside"
    info.write_text(
        hierarchy.mountinfo + f"20 19 {hierarchy.device} / {unrelated} rw - tmpfs tmpfs rw\n",
    )
    assert witness.read().status == "known"


@pytest.mark.parametrize(("relative_file", "contents"), [
    ("proc/cgroup", "0::/service/elsewhere"),
    ("proc/cgroup", "0::/other\ninvalid\n"),
    ("proc/mountinfo", "19 12"),
    ("proc/mountinfo", "19 12 foo / /other rw - cgroup2 cgroup rw\n"),
    ("mount/service/envelope/worker/cgroup.type", "domain"),
    ("mount/service/envelope/worker/cgroup.type", "domain thread\n"),
    ("mount/service/envelope/worker/cgroup.type", ""),
])
def test_incomplete_provenance_is_unknown_and_can_recover(
    hierarchy: Hierarchy, relative_file: str, contents: str,
) -> None:
    witness = probe()
    assert witness.read().status == "known"
    path = hierarchy.mount.parent / relative_file
    original = path.read_text()
    path.write_text(contents)
    assert witness.read().status == "unknown"
    path.write_text(original)
    assert witness.read().status == "known"


@pytest.mark.parametrize("other", ["/service/outside", "/service/envelope/worker"])
def test_ending_membership_change_is_loss_even_after_an_unknown_counter(
    hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch, other: str,
) -> None:
    witness = probe()
    assert witness.read().status == "known"
    (hierarchy.mount / "service/envelope/worker/memory.current").unlink()
    read = pressure._read
    member = hierarchy.proc / "cgroup"
    member_reads = 0

    def migrated(path: Path) -> str | None:
        nonlocal member_reads
        if path == member:
            member_reads += 1
            if member_reads == 2:
                return f"0::{other}\n"
        return read(path)

    monkeypatch.setattr(pressure, "_read", migrated)
    assert witness.read().status == "lost"
    hierarchy.group("service/envelope/worker", 101, 200)
    assert witness.read().status == "known"


def test_ending_same_device_overlay_is_loss(
    hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch,
) -> None:
    witness = probe()
    assert witness.read().status == "known"
    read = pressure._read
    info = hierarchy.proc / "mountinfo"
    reads = 0

    def mounted(path: Path) -> str | None:
        nonlocal reads
        if path == info:
            reads += 1
            if reads == 2:
                worker = hierarchy.mount / "service/envelope/worker"
                return hierarchy.mountinfo + (
                    f"20 19 {hierarchy.device} /foreign {worker} rw - cgroup2 cgroup rw\n"
                )
        return read(path)

    monkeypatch.setattr(pressure, "_read", mounted)
    assert witness.read().status == "lost"


def test_non_domain_topology_at_end_is_loss(
    hierarchy: Hierarchy, monkeypatch: pytest.MonkeyPatch,
) -> None:
    witness = probe()
    assert witness.read().status == "known"
    worker = hierarchy.mount / "service/envelope/worker"
    read = pressure._checked_read

    def change_type(directory: int, name: str, device: int) -> tuple[str, pressure.Identity]:
        result = read(directory, name, device)
        if os.fstat(directory).st_ino == worker.stat().st_ino and name == "memory.current":
            (worker / "cgroup.type").write_text("domain threaded\n")
        return result

    monkeypatch.setattr(pressure, "_checked_read", change_type)
    assert witness.read().status == "lost"


def test_monitor_spaces_capture_starts_and_preserves_an_overwritten_loss(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    second = pressure._SECOND_NS
    now = 2 * second - 2
    starts: list[int] = []
    readings = iter((pressure._UNKNOWN, pressure._LOST, pressure.CgroupMemoryReading("known", (1, 2))))

    class ScriptedStop:
        stopped = False

        def is_set(self) -> bool:
            return self.stopped

        def wait(self, delay: float) -> None:
            nonlocal now
            now += round(delay * second)
            self.stopped = len(starts) == 3

    class ScriptedProbe(pressure.CgroupMemoryProbe):
        def read(self) -> pressure.CgroupMemoryReading:
            nonlocal now
            starts.append(now)
            now += 1
            return next(readings)

    witness = ScriptedProbe(PurePosixPath("/service"), (PurePosixPath("/service"),))
    monitor = pressure.CgroupPressureMonitor(witness)
    monkeypatch.setattr(pressure, "monotonic_ns", lambda: now)
    monkeypatch.setattr(monitor, "_stop", ScriptedStop())
    monitor._run()
    assert starts == [2 * second - 2, 3 * second - 2, 4 * second - 2]
    assert monitor.latest() == pressure.PressureCapture(
        3 * second, 4 * second - 1, pressure.CgroupMemoryReading("known", (1, 2)),
        3 * second - 1, 4 * second - 2,
    )


def test_monitor_can_close_before_start() -> None:
    monitor = pressure.CgroupPressureMonitor(probe())
    monitor.close()
    monitor.start()
    monitor.close()
    assert monitor.latest() is None


def test_monitor_reports_blocked_close_and_disposes_the_late_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = Event()
    unblock = Event()

    class BlockedProbe(pressure.CgroupMemoryProbe):
        def read(self) -> pressure.CgroupMemoryReading:
            entered.set()
            unblock.wait()
            return pressure._LOST

    witness = BlockedProbe(PurePosixPath("/service"), (PurePosixPath("/service"),))
    monitor = pressure.CgroupPressureMonitor(witness)
    monitor.start()
    try:
        assert entered.wait(2)
        monkeypatch.setattr(pressure, "_JOIN_TIMEOUT_SECONDS", 0)
        with pytest.raises(TimeoutError, match="did not stop"):
            monitor.close()
    finally:
        unblock.set()
        monkeypatch.setattr(pressure, "_JOIN_TIMEOUT_SECONDS", 2)
        monitor.close()
    assert monitor.latest() is None
