"""Pure evidence/plan checks for C12's bounded local runner."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from benchmarks import shared_reliability as soak
from pycompute_guard._shared_trace import _SharedClientTrace


def test_fixed_plan_distinguishes_smoke_from_sustained():
    sustained = soak.plan("churn", False)
    short = soak.plan("churn", True)
    assert sustained["seconds"] == 1800
    assert sustained["wave_kinds"] == ["churn", "healthy"]
    assert short["seconds"] == soak.SMOKE_DURATION < 1800
    assert sustained["wave_limit"] == short["wave_limit"] == soak.WAVE_LIMIT
    assert not sustained["reference_certified"] and not sustained["os_controls_verified"]
    assert soak.plan("healthy", False)["wave_kinds"] == ["healthy"]
    with pytest.raises(soak.EvidenceError, match="invalid_plan"):
        soak.plan("other", False)


def _samples():
    return [{"elapsed": second, "pids": [1, 2, 3], "rss_bytes": 100 * 1024**2}
            for second in range(0, 1800, 5)]


def test_memory_assessment_blocks_missing_identity_or_coverage():
    samples = _samples()
    assert soak.memory_assessment(samples, False)["status"] == "pass"
    assert soak.memory_assessment(samples, True)["status"] == "short_fixture_only"
    assert soak.memory_assessment(samples[:50], False)["status"] == "blocked"
    changed = [dict(s, pids=[1, 2, 4]) if s["elapsed"] >= 1500 else s for s in samples]
    assert soak.memory_assessment(changed, False)["status"] == "blocked"
    gap = [s for s in samples if not 1600 <= s["elapsed"] <= 1640]
    assert soak.memory_assessment(gap, False)["status"] == "blocked"
    grown = [dict(s, rss_bytes=140 * 1024**2) if s["elapsed"] >= 1500 else s for s in samples]
    assert soak.memory_assessment(grown, False)["status"] == "fail"


@pytest.mark.skipif(not hasattr(os.stat_result, "st_blocks"),
                    reason="allocated storage accounting requires POSIX st_blocks")
def test_storage_missing_unexpected_or_overbound_fails(tmp_path: Path):
    (tmp_path / "owner.lock").write_bytes(b"lock")
    with pytest.raises(soak.EvidenceError, match="persistent_storage_missing"):
        soak.storage(tmp_path)
    database = tmp_path / "ledger.db"
    database.write_bytes(b"db")
    assert soak.storage(tmp_path)["ledger.db"]["bytes"] == 2
    (tmp_path / "ledger.db-wal").touch()
    with pytest.raises(soak.EvidenceError, match="unexpected_storage"):
        soak.storage(tmp_path)
    (tmp_path / "ledger.db-wal").unlink()
    with database.open("ab") as stream:
        stream.truncate(soak.PAGE_SIZE * soak.MAX_PAGES + 1)
    with pytest.raises(soak.EvidenceError, match="storage_bound"):
        soak.storage(tmp_path)


def test_dropped_trace_invalidates_even_if_empty(tmp_path: Path):
    trace = _SharedClientTrace(1)
    trace._drop()
    with pytest.raises(soak.EvidenceError, match="incomplete_rpc_trace"):
        soak.drain(SimpleNamespace(_shared_trace=trace), tmp_path / "trace.jsonl")


def test_failed_fixture_summary_redacts_dependency_exception(tmp_path: Path, monkeypatch):
    # Unit-only refusal fixture. Real runs pass the protected Linux check.
    monkeypatch.setattr(soak.fixture, "_check_output", lambda _: None)

    def fail(*_):
        raise ValueError("not public evidence")
    monkeypatch.setattr(soak, "Run", fail)
    out = tmp_path / "fresh"
    summary = asyncio.run(soak.run(out, "churn", False))
    assert summary["issues"] == ["exercise:ValueError"]
    assert not summary["valid"] and not summary["sustained"]
    assert "not public evidence" not in (out / "summary.json").read_text()
    assert set(json.loads((out / "sha256.json").read_text())) == set(soak.PUBLIC_FILES)
    assert all((out / name).read_bytes() == b"" for name in soak.PUBLIC_STREAMS)


def _public_rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def _marker_fixture(tmp_path):
    trial = soak.Run.__new__(soak.Run)
    trial.output = tmp_path
    trial.private = tmp_path / soak.fixture.PRIVATE
    trial.private.mkdir()
    trial.wave = 1
    trial.markers = {
        name: (soak.marker_path(trial.private, 1, name, slot, 10+i), 10+i, slot)
        for i, (name, slot) in enumerate(zip(("a", "b", "c"), soak.SLOTS))
    }
    trial.marker_exported = {}
    return trial


def test_partial_worker_events_exported_before_validation_and_deduplicated(tmp_path):
    trial = _marker_fixture(tmp_path)
    first, second, third = (trial.markers[name][0] for name in ("a", "b", "c"))
    started = {"event": "started", "pid": 22, "value": 10, "t": 1.0}
    soak.append(first, started)
    soak.append(second, {"event": "started", "pid": 24, "value": 999, "t": 1.0})
    with second.open("a") as stream:
        stream.write('{"secret": "do not publish"}\n')
    soak.append(third, {"event": "started", "pid": 26, "value": 12, "t": 1.0})
    with pytest.raises(soak.EvidenceError, match="malformed_worker_marker"):
        trial.observe_workers()
    workers = tmp_path / "workers.jsonl"
    rows = _public_rows(workers)
    assert [row["name"] for row in rows] == ["a", "b", "c"]
    assert rows[0]["events"] == [started]
    assert rows[1]["events"][0]["value"] == 999
    assert "do not publish" not in workers.read_text()
    with pytest.raises(soak.EvidenceError, match="malformed_worker_marker"):
        trial.observe_workers()
    assert _public_rows(workers) == rows
    finished = {"event": "finished", "pid": 22, "value": 10, "t": 2.0, "checksum": 17}
    soak.append(first, finished)
    # A stopped supervisor can recover the same later event without Run state.
    with pytest.raises(soak.EvidenceError, match="malformed_worker_marker"):
        soak.export_partial_markers(tmp_path)
    late = _public_rows(workers)
    assert late[:3] == rows
    assert late[3]["name"] == "a" and late[3]["event_offset"] == 1
    assert late[3]["events"] == [finished]
    with pytest.raises(soak.EvidenceError, match="malformed_worker_marker"):
        soak.export_partial_markers(tmp_path)
    assert _public_rows(workers) == late
    assert not list(tmp_path.glob("call-*"))


def test_wave_mismatch_retains_other_workers_and_traces(tmp_path, monkeypatch):
    trial = _marker_fixture(tmp_path)
    trial.guards = {slot: SimpleNamespace(_shared_trace=_SharedClientTrace(8)) for slot in soak.SLOTS}
    trial.workers = dict(zip(soak.SLOTS, (22, 24, 26)))
    trial.config = SimpleNamespace(state_dir=str(tmp_path))
    trial.initial_storage = {}
    monkeypatch.setattr(soak, "storage", lambda _: {})
    async def checkpoint(*_):
        return {}
    trial.checkpoint = checkpoint
    for name, (marker, value, slot) in trial.markers.items():
        # Deliberately wrong pid in the first marker, then correct later rows.
        pid = 111 if name == "a" else trial.workers[slot]
        soak.append(marker, {"event": "started", "pid": pid, "value": value, "t": 1.0})
        soak.append(marker, {"event": "finished", "pid": pid, "value": value, "t": 2.0,
                             "checksum": sum(soak.PAYLOAD) + value})
        _append_trace(trial.guards[slot]._shared_trace, slot)
    with pytest.raises(soak.EvidenceError, match="worker_call_accounting"):
        asyncio.run(trial.audit_wave({"a", "b", "c"}))
    rows = _public_rows(tmp_path / "workers.jsonl")
    assert len(rows) == 3 and rows[0]["events"][0]["pid"] == 111
    for slot in soak.SLOTS:
        assert len(_public_rows(tmp_path / f"{slot}-trace.jsonl")) == 1


def _append_trace(trace, slot, active=0):
    trace._append(1.0, None, "synthetic", None, "open", 0, active, 0, slot, None,
                  None, None, None, None, None, None, None, None, None)


def test_drain_all_preserves_every_raw_observation_even_first_invalid(tmp_path):
    guards = {slot: SimpleNamespace(_shared_trace=_SharedClientTrace(8)) for slot in soak.SLOTS}
    _append_trace(guards[soak.SLOTS[0]]._shared_trace, soak.SLOTS[0], active=2)
    for slot in soak.SLOTS:
        _append_trace(guards[slot]._shared_trace, slot)
    with pytest.raises(soak.EvidenceError, match="trace_owner_bound"):
        soak.drain_all(guards, tmp_path)
    assert [len(_public_rows(tmp_path / f"{slot}-trace.jsonl"))
            for slot in soak.SLOTS] == [2, 1, 1]
    assert all(not guard._shared_trace.drain() for guard in guards.values())


@pytest.mark.skipif(not hasattr(os.stat_result, "st_blocks"),
                    reason="allocated storage accounting requires POSIX st_blocks")
def test_storage_one_lstat_and_disappearing_journal(tmp_path, monkeypatch):
    for name in ("owner.lock", "ledger.db", "ledger.db-journal"):
        (tmp_path / name).touch()
    real = Path.lstat
    calls = []
    def lstat(path):
        calls.append(path.name)
        if path.name == "ledger.db-journal":
            raise FileNotFoundError
        return real(path)
    monkeypatch.setattr(Path, "lstat", lstat)
    assert set(soak.storage(tmp_path)) == {"owner.lock", "ledger.db"}
    assert sorted(calls) == ["ledger.db", "ledger.db-journal", "owner.lock"]


def test_public_hash_matches_explicit_allowlist(tmp_path):
    import hashlib
    soak.initialize_public_streams(tmp_path)
    for name in ("plan.json", "summary.json", *soak.OPTIONAL_PUBLIC_FILES):
        (tmp_path / name).write_text("{}\n")
    (tmp_path / "unrecognized.txt").write_text("private")
    private = tmp_path / soak.fixture.PRIVATE
    private.mkdir()
    (private / "credential").write_text("private")
    soak.hash_public_evidence(tmp_path)
    index = json.loads((tmp_path / "sha256.json").read_text())
    assert index == {name: hashlib.sha256((tmp_path / name).read_bytes()).hexdigest()
                     for name in (*soak.PUBLIC_FILES, *soak.OPTIONAL_PUBLIC_FILES)}


def test_failed_exercise_preserves_partial_raw_evidence_before_and_after_close(tmp_path, monkeypatch):
    monkeypatch.setattr(soak.fixture, "_check_output", lambda _: None)
    real_run = soak.Run
    cleanup = {"remaining_owned_children": [], "allowed_resource_tracker": None}
    monkeypatch.setattr(soak, "cleanup_processes", lambda *_: cleanup)

    class FailingTrial:
        observe_workers = real_run.observe_workers

        def __init__(self, output, *_):
            self.output = output
            self.private = output / soak.fixture.PRIVATE
            self.private.mkdir()
            self.wave = 1
            slot = soak.SLOTS[0]
            marker = soak.marker_path(self.private, 1, "a", slot, 10)
            self.markers = {"a": (marker, 10, slot)}
            self.marker_exported = {}
            self.guards = {slot: SimpleNamespace(_shared_trace=_SharedClientTrace(8))}
            self.wave_kinds = self.counts = self.latencies = {}
            self.samples = []
            self.baseline = []
            self.tracker = None

        async def exercise(self, _):
            marker = self.markers["a"][0]
            soak.append(marker, {"event": "started", "pid": 22, "value": 10, "t": 1.0})
            slot = soak.SLOTS[0]
            _append_trace(self.guards[slot]._shared_trace, slot)
            raise soak.EvidenceError("deliberate_failure")

        async def close(self):
            slot = soak.SLOTS[0]
            assert len(_public_rows(self.output / "workers.jsonl")) == 1
            assert len(_public_rows(self.output / f"{slot}-trace.jsonl")) == 1
            soak.append(self.markers["a"][0], {"event": "finished", "pid": 22, "value": 10,
                        "t": 2.0, "checksum": 17})
            _append_trace(self.guards[slot]._shared_trace, slot)
            raise ValueError("private error")

    monkeypatch.setattr(soak, "Run", FailingTrial)
    out = tmp_path / "failed"
    summary = asyncio.run(soak.run(out, "churn", True))
    assert not summary["valid"] and summary["issues"] == ["exercise:deliberate_failure", "cleanup:ValueError"]
    rows = _public_rows(out / "workers.jsonl")
    assert [row["events"][0]["event"] for row in rows] == ["started", "finished"]
    assert len(_public_rows(out / f"{soak.SLOTS[0]}-trace.jsonl")) == 2
    assert summary["cleanup"] == cleanup
    assert set(json.loads((out / "sha256.json").read_text())) == {
        *soak.PUBLIC_FILES, "cleanup-start.json"}


@pytest.mark.skipif(not hasattr(os, "geteuid"),
                    reason="prepared output verification requires POSIX ownership and mode bits")
def test_supervised_child_defers_hash_until_supervisor_verifies_exit(tmp_path, monkeypatch):
    out = tmp_path / "reserved"
    out.mkdir(mode=0o700)
    soak.fixture._json_file(out / "plan.json", soak.plan("churn", True))

    def fail(*_):
        raise ValueError("private-only")
    monkeypatch.setattr(soak, "Run", fail)
    summary = asyncio.run(soak.run(out, "churn", True, prepared=True))
    assert not summary["valid"]
    assert set(p.name for p in out.iterdir()) == {"plan.json", *soak.PUBLIC_STREAMS, soak.CHILD_SUMMARY}
    assert all((out / name).read_bytes() == b"" for name in soak.PUBLIC_STREAMS)
    assert json.loads((out / soak.CHILD_SUMMARY).read_text()) == summary
    assert not (out / "summary.json").exists()
    assert not (out / "sha256.json").exists()
