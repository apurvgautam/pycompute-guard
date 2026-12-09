"""The integrated local smoke owns only new protected, bounded fixtures."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import signal
import sys

import pytest

from benchmarks import shared_load, shared_smoke as smoke


def test_hash_excludes_all_private_provisioning_and_ledger_bytes(tmp_path):
    public = tmp_path / "mode-5" / "project-a"
    public.mkdir(parents=True)
    raw = public / "server.jsonl"
    raw.write_text("synthetic row\n")
    private = tmp_path / "mode-5" / "fixture-private" / "ledger"
    private.mkdir(parents=True)
    secret = private / "secret"
    secret.write_text("never hash this")
    smoke._hash_public_evidence(tmp_path)
    assert json.loads((tmp_path / "sha256.json").read_text()) == {
        str(Path("mode-5") / "project-a" / "server.jsonl"): hashlib.sha256(raw.read_bytes()).hexdigest()
    }


def test_stops_after_invalid_mode_keeps_frozen_trace(tmp_path, monkeypatch):
    # Isolate orchestration from platform/permission preflight; no fixture
    # creation or traffic is mocked as a real completed observation.
    monkeypatch.setattr(smoke, "_check_output", lambda p: None)
    monkeypatch.setattr(os, "sched_getaffinity", lambda _: {0, 1}, raising=False)
    modes = []

    def fail_mode(mode_dir, trace_dir, mode, digest, stop):
        assert not stop()
        modes.append(mode)
        _, manifest = shared_load.load_trace(trace_dir)
        assert manifest["trace_sha256"] == digest
        mode_dir.mkdir()
        (mode_dir / "partial.log").write_text("partial")
        return {"valid": False, "invalid_reasons": ["synthetic_validation_failure"]}

    monkeypatch.setattr(smoke, "_run_mode", fail_mode)
    out = tmp_path / "smoke"
    result = smoke.run_smoke(out)
    assert modes == [1]
    assert result["valid"] is False
    assert result["reference_certified"] is False
    assert result["six_mode_complete"] is False
    assert result["child_os_controls_applied"] is False
    assert set(result["modes_not_executed"]) == {"2", "3", "4", "5", "6"}
    assert (out / "mode-1" / "partial.log").read_text() == "partial"
    assert (out / "summary.json").is_file()
    assert (out / "sha256.json").is_file()


def test_interrupted_before_freeze_retains_failure_summary(tmp_path, monkeypatch):
    monkeypatch.setattr(smoke, "_check_output", lambda p: None)
    monkeypatch.setattr(os, "sched_getaffinity", lambda _: {0, 1}, raising=False)
    out = tmp_path / "interrupted"
    summary = smoke.run_smoke(out, lambda: True)
    assert summary["valid"] is False
    assert not (out / "trace").exists()
    assert set(summary["modes_not_executed"]) == set(map(str, range(1, 7)))
    assert (out / "summary.json").is_file()


@pytest.mark.skipif(os.name != "posix", reason="owned Unix process session")
def test_owned_process_shutdown_and_physical_group_observation(tmp_path):
    process = smoke._OwnedProcess([sys.executable, "-c", "import time; time.sleep(60)"],
                                  tmp_path / "owned.log")
    try:
        assert process.running()
        process.request_stop()
        process.finish()
        evidence = process.evidence
        assert evidence["requested_sigterm_shutdown"] is True
        assert evidence["returncode"] == -signal.SIGTERM
        assert evidence["final_group_state"] == "gone"
        assert evidence["process_group_gone_observed"] is True
        assert evidence["forced_group_cleanup"] is False
    finally:
        if process.running():
            process.process.kill()
            process.process.wait(timeout=5)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux-specific protected fixture policy")
def test_preflight_rejects_relative_unprotected_and_existing_output(tmp_path):
    # Even a valid existing output cannot be overwritten. /tmp and its
    # descendants must be system-policy refused independent of this test UID.
    for path in (Path("relative"), Path("/tmp") / "shared-smoke-refusal", tmp_path):
        with pytest.raises((OSError, ValueError)):
            smoke._check_output(path)


@pytest.mark.skipif(sys.platform == "linux", reason="non-Linux rejection")
def test_preflight_refuses_non_linux():
    with pytest.raises(ValueError):
        smoke._check_output(Path("/not-created"))

@pytest.mark.skipif(sys.platform != "linux" or getattr(os, "geteuid", lambda: 0)() == 0,
                    reason="non-root Linux synthetic fixture")
def test_fresh_three_project_synthetic_fixture_and_no_state_reuse():
    import shutil
    import stat
    import tempfile

    home = Path.home()
    if not shutil.which("openssl") or not home.is_dir() or not smoke._parent_is_protected(home):
        pytest.skip("requires OpenSSL and protected home")
    with tempfile.TemporaryDirectory(dir=home) as temporary:
        base = Path(temporary)
        previous = os.umask(0o077)
        try:
            fixture = base / "fixture"
            config = smoke._provision(fixture, smoke._coordinator_ports())
            original = config.read_bytes()
            settings = json.loads(original)
            assert settings["global_limit"] == 1
            assert settings["global_queue_limit"] == 3
            assert {project["id"] for project in settings["projects"]} == set(smoke.PROJECTS)
            for project in settings["projects"]:
                assert project["cap"] == project["queue_limit"] == 1
                assert len(project["slots"]) == 1
                assert project["slots"][0]["lanes"] == project["slots"][0]["queue_limit"] == 1
            assert len({(fixture / project / "credential").read_bytes() for project in smoke.PROJECTS}) == 3
            assert not list((fixture / "server" / "state").iterdir())
            assert all(stat.S_IMODE(path.stat().st_mode) == (0o700 if path.is_dir() else 0o600)
                       for path in fixture.rglob("*"))
            with pytest.raises(FileExistsError):
                smoke._provision(fixture, smoke._coordinator_ports())
            assert config.read_bytes() == original
            assert not list((fixture / "server" / "state").iterdir())
        finally:
            os.umask(previous)
