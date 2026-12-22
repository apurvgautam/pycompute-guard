"""Exercise the Kubernetes example without containers, listeners or a ledger."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import ssl
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import pytest

from examples.shared_compose.verify_mounts import FILES as COMPOSE_FILES
from examples.shared_kubernetes import provision, workload
from pycompute_guard._coordinator_config import SharedConfig, parse_coordinator_config


EXAMPLE = Path(__file__).resolve().parents[1] / "examples/shared_kubernetes"
DUMMY_APP = {"ca.pem": b"dummy-ca", "shared.json": b"{}", "slot.token": b"a" * 64}
NONROOT = pytest.mark.skipif(sys.platform not in {"darwin", "linux"} or getattr(os, "geteuid", lambda: 0)() == 0,
                             reason="receiver requires a non-root Darwin or Linux identity")


@pytest.fixture
def scratch():
    with TemporaryDirectory(prefix=".pcg-kube-test-", dir=Path.home()) as temporary:
        yield Path(temporary).resolve()


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.lstat().st_mode)


def _run(script: str, *args: str, stdin: bytes | None = None) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-I", str(EXAMPLE / script), *args], input=stdin,
                          capture_output=True, timeout=30)


def test_docker_context_allows_only_workload_source():
    assert (EXAMPLE / "Dockerfile.dockerignore").read_text(encoding="ascii") == (
        "**\n!examples/shared_kubernetes/workload.py\n"
    )


@pytest.mark.parametrize("address", [
    "None", "coordinator", "10.96.0.020", "10.96.20", "10.96.0.20 ", "10.96.0.20:8743",
    "::ffff:10.96.0.20", "0.0.0.0", "127.0.0.1", "10.97.0.20",
    "10.96.0.0", "10.96.0.1", "10.96.0.10", "10.96.255.255",
])
def test_cluster_ip_rejects_noncanonical_and_reserved_addresses(address: str):
    with pytest.raises(ValueError, match="ClusterIP"):
        workload.service_ip(address)


@pytest.mark.parametrize("cidr", ["10.96.0.1/16", "10.96.0.0/255.255.0.0", "10.96.0.0/17", "::/0"])
def test_cluster_ip_rejects_unreviewed_cidr(cidr: str):
    with pytest.raises(ValueError, match="CIDR"):
        workload.service_ip("10.96.0.20", cidr)


@NONROOT
def test_provision_binds_one_numeric_origin_and_separates_roles(scratch: Path):
    if not shutil.which("openssl"):
        pytest.skip("OpenSSL unavailable")
    root = scratch.resolve() / "enrollment"
    result = _run("provision.py", str(root), "--cluster-ip", "10.96.0.20")
    assert (result.returncode, result.stdout, result.stderr) == (0, b"", b"")
    assert _mode(root) == 0o700
    assert {p.name for p in root.iterdir()} == {f"{role}.json" for role in workload.ROLES}
    packets = {}
    for role in workload.ROLES:
        path = root / f"{role}.json"
        assert _mode(path) == 0o600 and path.stat().st_nlink == 1
        packets[role] = workload.decode_packet(role, path.read_bytes())

    server = packets["coordinator"]
    assert server.keys() == COMPOSE_FILES["coordinator"]
    same_bootstrap = server == packets["bootstrap"]
    assert same_bootstrap
    assert packets["peer"] == packets["sink"] == {}
    config = parse_coordinator_config(server["config.json"])
    config_dict = json.loads(server["config.json"])
    assert config.state_dir == "/ledger"
    assert config.global_limit == 1 and config.global_queue_limit == 2
    assert config_dict["transport"]["bind_host"] == "0.0.0.0"
    assert len(config.projects) == 2
    for project in config.projects:
        assert project.cap == project.queue_limit == len(project.slots) == 1
        assert project.slots[0].lanes == project.slots[0].queue_limit == 1
    for name, port in provision.PORTS.items():
        assert config_dict["transport"][f"{name}_authorities"] == [f"10.96.0.20:{port}"]
    for letter in ("a", "b"):
        app = packets[f"app-{letter}"]
        assert app.keys() == COMPOSE_FILES["app"]
        shared = SharedConfig(**json.loads(app["shared.json"]))
        assert shared.slot_id == f"slot-{letter}" and shared.domain_id == config.domain_id
        assert shared.dns_profile_file is None and shared.credential_file == "/enrollment/slot.token"
        for name, port in provision.PORTS.items():
            assert getattr(shared, f"{name}_url") == f"https://10.96.0.20:{port}"
        same_slot = app["slot.token"] == server[f"slot-{letter}.token"]
        assert same_slot

    operator = packets["operator"]
    assert operator.keys() == COMPOSE_FILES["operator"]
    assert packets["app-a"]["ca.pem"] == packets["app-b"]["ca.pem"] == operator["ca.pem"]
    assert json.loads(operator["observe.json"]) == {
        "domain_id": config.domain_id, "observe_url": "https://10.96.0.20:8744",
    }
    same_admin = operator["admin.token"] == server["admin.token"]
    assert same_admin
    distinct_count = len({server["slot-a.token"], server["slot-b.token"], server["admin.token"]})
    assert distinct_count == 3
    signing = scratch / "certificate-check"
    signing.mkdir(mode=0o700)
    ca = signing / "ca.pem"
    ca.write_bytes(operator["ca.pem"])
    (signing / "server.pem").write_bytes(server["server.pem"])
    provision.write(signing / "server.key", server["server.key"])
    provision._verify_tls(signing, "10.96.0.20", ca_file=ca)
    with pytest.raises(ssl.SSLCertVerificationError, match="mismatch"):
        provision._verify_tls(signing, "10.96.0.21", ca_file=ca)
    assert _run("provision.py", str(root), "--cluster-ip", "10.96.0.21").returncode != 0


@NONROOT
@pytest.mark.parametrize("nested", [False, True])
def test_provision_rejects_source_directory_aliases(scratch: Path, monkeypatch, nested: bool):
    source = scratch / "checkout"
    alias = scratch / "CHECKOUT"
    parent = alias / "nested" if nested else alias
    parent.mkdir(mode=0o700, parents=True)
    original_stat = Path.stat

    def stat_alias(path: Path, *args, **kwargs):
        return original_stat(alias if path == source else path, *args, **kwargs)

    def unexpected_workspace(**_kwargs):
        pytest.fail("Source tree alias reached workspace creation")

    monkeypatch.setattr(provision, "REPO_ROOT", source)
    monkeypatch.setattr(provision, "TemporaryDirectory", unexpected_workspace)
    monkeypatch.setattr(Path, "stat", stat_alias)
    root = parent / "packets"
    assert not root.is_relative_to(source)
    with pytest.raises(ValueError, match="outside the source tree"):
        provision.provision(root, "10.96.0.20")
    assert not list(parent.iterdir())


@NONROOT
def test_dedicated_receiver_delivers_only_protected_files(scratch: Path, monkeypatch):
    path = scratch.resolve() / "stage"
    path.mkdir(mode=0o700)
    raw = workload.encode_packet("app-a", DUMMY_APP)
    result = _run("workload.py", "receive", "app-a", "--offline-stage", str(path), stdin=raw)
    assert (result.returncode, result.stdout, result.stderr) == (0, b"", b"")
    material = path / "material"
    assert _mode(material) == 0o700
    assert {p.name for p in path.iterdir()} == {"material"}
    for name, dummy in DUMMY_APP.items():
        file = material / name
        info = file.lstat()
        assert _mode(file) == 0o600
        assert stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
        assert file.read_bytes() == dummy
    with pytest.raises(ValueError, match="read-only"):
        workload.verify_enrollment(material, "app-a")
    monkeypatch.setattr(workload.os, "fstatvfs", lambda _fd: SimpleNamespace(f_flag=os.ST_RDONLY))
    workload.verify_enrollment(material, "app-a")


@pytest.mark.parametrize(("offline", "owner", "mode", "device", "error"), [
    (False, 0, 0o1777, 2, None),
    (False, 0, 0o1777, 1, "separate staging mount"),
    (False, 0, 0o777, 2, "staging directory owner or mode"),
    (False, 10002, 0o1777, 2, "staging directory owner or mode"),
    (False, 10002, 0o700, 2, "staging directory owner or mode"),
    (True, 10002, 0o700, 1, None),
    (True, 0, 0o1777, 2, "staging directory owner or mode"),
])
def test_receiver_stage_policy_without_mounts(monkeypatch, offline, owner, mode, device, error):
    stage_fd, parent_fd = 7000, 7001
    metadata = {
        stage_fd: SimpleNamespace(st_uid=owner, st_mode=stat.S_IFDIR | mode, st_dev=device),
        parent_fd: SimpleNamespace(st_dev=1),
    }

    @contextmanager
    def open_mock_directory(path: Path):
        if path == workload.STAGE:
            yield stage_fd
        else:
            assert path == workload.STAGE.parent and not offline
            yield parent_fd

    class StagingStarted(Exception):
        pass

    def check_write(_name: str, mode: int, *, dir_fd: int):
        assert (mode, dir_fd) == (0o700, stage_fd)
        raise StagingStarted

    monkeypatch.setattr(workload, "open_directory", open_mock_directory)
    monkeypatch.setattr(workload, "os", SimpleNamespace(
        fstat=metadata.__getitem__,
        geteuid=lambda: 10002,
        getegid=lambda: 22222 if offline else 10002,
        mkdir=check_write,
    ))
    raw = workload.encode_packet("app-a", DUMMY_APP)
    if error is None:
        with pytest.raises(StagingStarted):
            workload.receive("app-a", raw, offline=offline)
    else:
        with pytest.raises(ValueError, match=error):
            workload.receive("app-a", raw, offline=offline)


@pytest.mark.parametrize(("role", "uid", "gid", "stage"), [
    ("app-a", 0, 10002, workload.STAGE),
    ("app-a", 10003, 10002, workload.STAGE),
    ("app-a", 10002, 10003, workload.STAGE),
    ("app-b", 10002, 10002, workload.STAGE),
    ("app-a", 10002, 10002, Path("/other-stage")),
])
def test_receiver_requires_role_identity_and_default_stage(monkeypatch, role, uid, gid, stage):
    def unexpected_directory(_path: Path):
        pytest.fail("Invalid identity or stage reached directory traversal")

    monkeypatch.setattr(workload, "open_directory", unexpected_directory)
    monkeypatch.setattr(workload, "os", SimpleNamespace(geteuid=lambda: uid, getegid=lambda: gid))
    with pytest.raises(ValueError, match="receiver identity"):
        workload.receive(role, workload.encode_packet(role, DUMMY_APP), stage=stage)


@pytest.mark.parametrize(("filename", "cap"), [("ca.pem", 8192), ("shared.json", 4096), ("slot.token", 64)])
def test_packet_enforces_per_file_size_caps(filename: str, cap: int):
    files = dict(DUMMY_APP, **{filename: b"a" * cap})
    assert workload.decode_packet("app-a", workload.encode_packet("app-a", files)) == files
    files[filename] += b"a"
    with pytest.raises(ValueError, match="file size"):
        workload.encode_packet("app-a", files)


@NONROOT
@pytest.mark.parametrize("mutation", [
    lambda raw: raw.replace(b'"ca.pem"', b'"../secret"'),
    lambda raw: raw.replace(b'"ca.pem"', b'"slot.token"'),
    lambda raw: raw.replace(b'"app-a"', b'"app-b"'),
    lambda raw: raw.replace(b'"version":1', b'"version":true'),
    lambda raw: raw.replace(b'"version":1', b'"version":1,"version":1'),
    lambda raw: raw.replace(b'"ZHVtbXktY2E="', b'"**"'),
    lambda raw: raw[:-1],
    lambda raw: b" " * (workload.MAX_PACKET_BYTES + 1),
    lambda raw: b"[" * 10000,
])
def test_bad_packets_create_nothing(scratch: Path, mutation):
    path = scratch.resolve() / "stage"
    path.mkdir(mode=0o700)
    raw = mutation(workload.encode_packet("app-a", DUMMY_APP))
    result = _run("workload.py", "receive", "app-a", "--offline-stage", str(path), stdin=raw)
    assert result.returncode != 0 and result.stdout == b""
    assert result.stderr == b"Enrollment receiver refused fixture input.\n"
    assert not list(path.iterdir())


@NONROOT
@pytest.mark.parametrize("collision", ["empty-directory", "link"])
def test_receiver_never_replaces_existing_material(scratch: Path, collision: str):
    path = scratch.resolve() / "stage"
    path.mkdir(mode=0o700)
    target = path / "material"
    if collision == "empty-directory":
        target.mkdir(mode=0o700)
    else:
        target.symlink_to(path.parent, target_is_directory=True)
    before = target.lstat()
    with pytest.raises(FileExistsError):
        workload.receive("app-a", workload.encode_packet("app-a", DUMMY_APP), stage=path, offline=True)
    assert [p.name for p in path.iterdir()] == ["material"]
    assert target.lstat().st_ino == before.st_ino


@NONROOT
def test_concurrent_receiver_publishes_exactly_once(scratch: Path):
    path = scratch.resolve() / "stage"
    path.mkdir(mode=0o700)
    raw = workload.encode_packet("app-a", DUMMY_APP)

    def attempt() -> bool:
        try:
            workload.receive("app-a", raw, stage=path, offline=True)
        except FileExistsError:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: attempt(), range(2)))
    assert sorted(results) == [False, True]
    assert [p.name for p in path.iterdir()] == ["material"]


@NONROOT
def test_interrupt_at_publish_keeps_complete_material(scratch: Path, monkeypatch):
    path = scratch / "stage"
    path.mkdir(mode=0o700)
    original = workload.publish_directory

    def interrupt_after_publish(*args):
        original(*args)
        raise KeyboardInterrupt

    monkeypatch.setattr(workload, "publish_directory", interrupt_after_publish)
    with pytest.raises(KeyboardInterrupt):
        workload.receive("app-a", workload.encode_packet("app-a", DUMMY_APP), stage=path, offline=True)
    material = path / "material"
    assert [p.name for p in path.iterdir()] == ["material"]
    assert {p.name: p.read_bytes() for p in material.iterdir()} == DUMMY_APP


@NONROOT
def test_protected_receiver_rejects_modified_mount_material(scratch: Path):
    path = scratch.resolve() / "stage"
    path.mkdir(mode=0o700)
    link = path.with_name("symlink-stage")
    link.symlink_to(path, target_is_directory=True)
    raw = workload.encode_packet("app-a", DUMMY_APP)
    with pytest.raises(OSError):
        workload.receive("app-a", raw, stage=link, offline=True)
    path.chmod(0o777)
    with pytest.raises(ValueError, match="staging"):
        workload.receive("app-a", raw, stage=path, offline=True)
    path.chmod(0o700)
    workload.receive("app-a", raw, stage=path, offline=True)
    material = path / "material"
    slot = material / "slot.token"
    slot.chmod(0o644)
    with pytest.raises(ValueError, match="mode"):
        workload.verify_enrollment(material, "app-a")
    slot.unlink()
    with pytest.raises(ValueError, match="Incomplete"):
        workload.verify_enrollment(material, "app-a")
    slot.symlink_to(material / "ca.pem")
    with pytest.raises(ValueError, match="type"):
        workload.verify_enrollment(material, "app-a")
    slot.unlink()
    os.link(material / "ca.pem", slot)
    with pytest.raises(ValueError, match="links"):
        workload.verify_enrollment(material, "app-a")
    slot.unlink()
    provision.write(slot, DUMMY_APP["slot.token"] + b"a")
    with pytest.raises(ValueError, match="size"):
        workload.verify_enrollment(material, "app-a")
    slot.unlink()
    provision.write(slot, DUMMY_APP["slot.token"])
    (material / "unexpected").touch()
    with pytest.raises(ValueError, match="file set"):
        workload.verify_enrollment(material, "app-a")


@pytest.mark.parametrize("role", workload.ROLES)
def test_pod_and_init_commands_are_inert(role: str):
    for command in ("pod", "wait"):
        result = _run("workload.py", command, role)
        assert result.returncode != 0 and result.stdout == b""
        assert b"requires separate qualification" in result.stderr


def test_work_and_signals_are_bounded_and_bound_to_inputs():
    result = workload.synthetic_work("job-one", 100)
    assert result == workload.synthetic_work("job-one", 100)
    assert result["worker_pid"] == os.getpid()
    assert result["checksum"] != workload.synthetic_work("job-two", 100)["checksum"]
    with pytest.raises(ValueError, match="work"):
        workload.synthetic_work("job-one", workload.MAX_WORK_ITERATIONS + 1)
    expected = dict(run="review", recipient_uid="01234567-89ab-cdef-0123-456789abcdef",
                    generation=3, step=5, kind="challenge")

    def payload(**changes) -> bytes:
        value = dict(expected, value="local-nonsecret-marker")
        value.update(changes)
        return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")

    assert workload.parse_signal(payload(), **expected) == "local-nonsecret-marker"
    for changes in ({"step": 4}, {"step": 6}, {"generation": True}, {"generation": 4},
                    {"run": "other"}, {"recipient_uid": "other"}, {"kind": "authorize"},
                    {"value": "x" * 129}, {"value": "x\nsecret"}, {"extra": "x"}):
        with pytest.raises(ValueError):
            workload.parse_signal(payload(**changes), **expected)
