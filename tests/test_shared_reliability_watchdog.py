"""The external watchdog is independent of the trial's asyncio event loop."""
from __future__ import annotations

import os
import hashlib
import json
from pathlib import Path
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from benchmarks import shared_reliability as soak


@pytest.mark.parametrize("phase", ["startup", "exercise", "cleanup"])
@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() == 0,
                    reason="owned Linux non-root session fixture only")
def test_watchdog_stops_blocked_child_in_each_phase(tmp_path: Path, monkeypatch, phase):
    # A real independently blocked synchronous child cannot cooperate with
    # an asyncio cancellation deadline. Limit only this unit fixture's plan.
    monkeypatch.setattr(soak, "STARTUP_TIMEOUT", .5)
    monkeypatch.setattr(soak, "WAVE_TIMEOUT", .2)
    monkeypatch.setattr(soak, "CLEANUP_TIMEOUT", .5)
    if phase == "exercise":
        (tmp_path / "process-baseline.json").touch()
    if phase == "cleanup":
        (tmp_path / "cleanup-start.json").touch()
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"],
                               start_new_session=True)
    started = time.monotonic()
    try:
        issues, evidence = soak._watchdog(process, tmp_path, {"seconds": .2}, lambda: False)
        assert f"watchdog:{phase}_timeout" in issues
        assert evidence["forced_cleanup"]
        assert evidence["child_exitcode"] == -signal.SIGKILL
        assert not evidence["remaining_owned_children"]
        assert evidence["initial_child"]["pid"] == process.pid
        assert evidence["initial_child"]["start_ticks"] > 0
        assert time.monotonic() - started < 4
    finally:
        if process.poll() is None:
            process.kill()  # only this test's exact direct child
            process.wait(timeout=5)


@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() == 0,
                    reason="owned Linux non-root session fixture only")
def test_watchdog_does_not_signal_shared_process_group(tmp_path: Path, monkeypatch):
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(1)"])
    signals = []
    monkeypatch.setattr(os, "killpg", lambda *args: signals.append(args))
    try:
        with pytest.raises(soak.EvidenceError, match="watchdog_group_unconfirmed"):
            soak._watchdog(process, tmp_path, {"seconds": .2}, lambda: True)
        assert not signals
    finally:
        process.wait(timeout=5)


@pytest.mark.skipif(sys.platform != "linux" or os.geteuid() == 0,
                    reason="owned Linux non-root session fixture only")
def test_supervisor_hashes_partial_public_evidence_on_startup_timeout(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(soak.fixture, "_check_output", lambda _: None)  # isolated unit fixture
    monkeypatch.setattr(soak, "STARTUP_TIMEOUT", .8)
    real_popen = subprocess.Popen
    out = tmp_path / "fresh"

    def blocked_child(command, **kwargs):
        # Fixed synthetic child, no actual service or external target. Simulate
        # a startup that wrote raw evidence and then became non-cooperative.
        body = ("from pathlib import Path; import sys,time; "
                "out=Path(sys.argv[1]); private=out/'fixture-private'; private.mkdir(); "
                "(private/'credential').write_text('private-only'); "
                "(private/'call-1-a-slot-a-10.jsonl').write_text("
                "'{\"event\":\"started\",\"pid\":22,\"value\":10,\"t\":1.0}\\n'); "
                "(out/'checkpoints.jsonl').write_text('{\"synthetic_unit\":true}\\n'); "
                "time.sleep(30)")
        return real_popen([sys.executable, "-c", body, str(out)], **kwargs)

    monkeypatch.setattr(soak.subprocess, "Popen", blocked_child)
    summary = soak.supervise(out, "churn", True)
    assert not summary["valid"] and not summary["sustained"]
    assert "watchdog:startup_timeout" in summary["issues"]
    evidence = json.loads((out / "watchdog.json").read_text())
    assert evidence["forced_cleanup"] and not evidence["remaining_owned_children"]
    assert (out / "checkpoints.jsonl").read_text() == '{"synthetic_unit":true}\n'
    index = json.loads((out / "sha256.json").read_text())
    assert index["checkpoints.jsonl"] == hashlib.sha256((out / "checkpoints.jsonl").read_bytes()).hexdigest()
    assert not any("fixture-private" in name for name in index)
    assert set(index) == {*soak.PUBLIC_FILES, "watchdog.json"}
    worker = json.loads((out / "workers.jsonl").read_text())
    assert worker == {"wave": 1, "name": "a", "slot": "slot-a", "value": 10,
                      "events": [{"event": "started", "pid": 22, "value": 10, "t": 1.0}]}
    assert all(index[name] == hashlib.sha256((out / name).read_bytes()).hexdigest() for name in index)


def test_cleanup_uses_identity_and_only_exact_tracker_is_allowed(monkeypatch):
    own = {"pid": os.getpid(), "start_ticks": 11}
    original = {"pid": 123, "start_ticks": 12}
    recycled = {"pid": 123, "start_ticks": 13}
    tracker = {"pid": 124, "start_ticks": 14}
    orphan = {"pid": 125, "start_ticks": 15}
    new_child = {"pid": 126, "start_ticks": 16}
    rows = {row["pid"]: row for row in [own, recycled, tracker, orphan, new_child]}
    monkeypatch.setattr(soak, "_proc_rows", lambda: rows)
    monkeypatch.setattr(soak, "process_tree", lambda: [own, tracker, new_child])
    observed = soak.cleanup_processes([own, original, tracker, orphan], soak._identity(tracker))
    assert observed["remaining_owned_children"] == [orphan, new_child]
    assert observed["allowed_resource_tracker"] == tracker
    assert recycled not in observed["remaining_owned_children"]


def test_cleanup_does_not_allow_reused_tracker_pid(monkeypatch):
    own = {"pid": os.getpid(), "start_ticks": 11}
    tracker = {"pid": 124, "start_ticks": 14}
    recycled = {"pid": 124, "start_ticks": 15}
    monkeypatch.setattr(soak, "_proc_rows", lambda: {own["pid"]: own, 124: recycled})
    monkeypatch.setattr(soak, "process_tree", lambda: [own, recycled])
    observed = soak.cleanup_processes([own, tracker], soak._identity(tracker))
    assert observed["remaining_owned_children"] == [recycled]
    assert observed["allowed_resource_tracker"] is None


def test_unconfirmed_cleanup_does_not_publish_child_summary_or_hash(tmp_path, monkeypatch):
    monkeypatch.setattr(soak.fixture, "_check_output", lambda _: None)
    out = tmp_path / "fresh"

    def hypothetical_child(*_, **__):
        # Report a provisional success, but the supervisor cannot prove that
        # all writers have stopped. No real child is created in this unit test.
        summary = {**soak.plan("churn", True), "valid": True, "sustained": False, "issues": []}
        soak.atomic_json_file(out / soak.CHILD_SUMMARY, summary)
        return SimpleNamespace(returncode=0)

    def unavailable(*_):
        raise soak.EvidenceError("watchdog_group_unconfirmed")

    monkeypatch.setattr(soak.subprocess, "Popen", hypothetical_child)
    monkeypatch.setattr(soak, "_watchdog", unavailable)
    summary = soak.supervise(out, "churn", True)
    assert not summary["valid"]
    assert "watchdog:cleanup_unconfirmed" in summary["issues"]
    assert not (out / "summary.json").exists()
    assert not (out / "sha256.json").exists()
