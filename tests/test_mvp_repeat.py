"""Fast checks of the repetition evidence contract, never 100 real repeats."""
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import subprocess

import pytest

from scripts import mvp_repeat as repeat


def test_exact_frozen_plan_and_full_counts():
    race, real, model = repeat.plan(False)
    assert (race.repetitions, real.repetitions, model.repetitions) == (100, 10, 1)
    assert (len(race.nodes), len(real.nodes), len(model.nodes)) == (57, 10, 10)
    assert sum(len(group.nodes) * group.repetitions for group in (race, real, model)) == 5810
    all_nodes = [node for group in (race, real, model) for node in group.nodes]
    assert len(set(all_nodes)) == len(all_nodes)
    assert any(node.endswith("::test_foreign_event_loop_cannot_run_or_close_guard") for node in race.nodes)
    assert [node.rsplit("[", 1)[-1] for node in race.nodes if "::test_disconnect_receipt_to_abandonment_orders[" in node] == [
        "abandon_queued]", "withdraw]", "handoff]", "result]",
    ]
    assert {node.split("::")[1] for node in real.nodes} == {
        "test_spawn_roundtrip_and_user_errors", "test_spawn_crash", "test_spawn_crash_with_live_peer",
        "test_spawn_repeated_running_abandonment_drains_before_reuse",
        "test_trace_real_spawn_running_abandonment", "test_real_uvicorn_chunked_requests_and_disconnects",
        "test_real_spawn_exception_serialization_and_closure_rejection",
        "test_real_partial_startup_retirement[after-launch]",
        "test_real_partial_startup_retirement[before-manager]",
        "test_real_partial_startup_retirement[initializer-crash]",
    }
    assert [node.rsplit("[", 1)[-1] for node in model.nodes] == [f"{seed}]" for seed in range(10)]
    for group, smoke in zip(repeat.plan(False), repeat.plan(True), strict=True):
        assert smoke == replace(group, repetitions=1)
        assert group.timeout > 0


SOURCE_HASH = "f" * 64


def events_for(nodes):
    origin = str(repeat.ROOT / "src" / "pycompute_guard" / "__init__.py")
    proof = {"origin": origin, "source_sha256": SOURCE_HASH, "modules": {"pycompute_guard": origin}}
    return [
        {"event": "source-before", "proof": proof.copy()},
        {"event": "collection", "nodes": list(nodes),
         "paths": [str((repeat.ROOT / node.split("::")[0]).resolve()) for node in nodes]},
        *[
            {"event": "phase", "node": node, "when": when, "outcome": "passed", "xfail": False}
            for node in nodes for when in ("setup", "call", "teardown")
        ],
        {"event": "session_end", "exitstatus": 0},
        {"event": "source-after", "proof": proof.copy()},
    ]


def write_rows(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


@pytest.mark.parametrize("fault", [
    None, "skip", "failed", "xfail", "missing-phase", "extra-phase", "collection", "collection-path",
    "missing-end", "nonzero", "bad-json", "missing-file", "wrong-source", "wrong-origin", "missing-proof",
])
def test_report_must_prove_all_nodes_even_if_exit_zero(tmp_path, fault):
    path = tmp_path / "record.jsonl"
    nodes = ("path.py::test_a", "path.py::test_b")
    rows = events_for(nodes)
    exit_code = 0
    if fault == "skip":
        rows[2]["outcome"] = "skipped"
    elif fault == "failed":
        rows[4]["outcome"] = "failed"  # teardown
    elif fault == "xfail":
        rows[3]["xfail"] = True       # unexpected pass
    elif fault == "missing-phase":
        rows.pop(3)
    elif fault == "extra-phase":
        rows.insert(3, rows[2])
    elif fault == "collection":
        rows[1]["nodes"] = [nodes[0]]
    elif fault == "collection-path":
        rows[1]["paths"][0] = "outside.py"
    elif fault == "missing-end":
        rows.pop(-2)
    elif fault == "wrong-source":
        rows[-1]["proof"]["source_sha256"] = "0" * 64
    elif fault == "wrong-origin":
        rows[0]["proof"]["origin"] = "installed.py"
    elif fault == "missing-proof":
        rows.pop(0)
    elif fault == "nonzero":
        exit_code = 1
    if fault != "missing-file":
        write_rows(path, rows)
    if fault == "bad-json":
        path.write_text("not json", encoding="utf-8")
    verdict, count, reason = repeat.verify(path, nodes, exit_code, SOURCE_HASH)
    assert verdict is (fault is None)
    if fault is None:
        assert count == 2
        assert reason == "pass"
    else:
        assert reason != "pass"


def test_driver_preserves_first_failure_and_counts_unstarted(tmp_path, monkeypatch):
    full = repeat.plan(False)
    # No real repetitions: force first iteration to pass, then fail.
    calls = []

    def fake_repeat(group, index, output, expected_hash):
        assert expected_hash == SOURCE_HASH
        calls.append((group.name, index))
        (output / f"raw-{index}.log").write_text("synthetic result", encoding="utf-8")
        return {
            "group": group.name, "index": index, "pass": index == 1,
            "passed": len(group.nodes) if index == 1 else 0,
            "reason": "pass" if index == 1 else "missing-duplicate-or-nonpassing-phase",
        }

    info = {
        "revision": "a" * 40, "os": "Linux", "kernel": "6.1", "machine": "x86_64",
        "platform": "Linux-6.1", "kernel_version": "test-kernel",
        "python": "3.11.9", "implementation": "CPython", "gil_disabled_build": False,
        "gil_enabled": True, "dependencies": [],
    }
    monkeypatch.delenv("GITHUB_SHA", raising=False)
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.setattr(repeat, "environment", lambda: info)
    monkeypatch.setattr(repeat, "snapshot", lambda: {"revision": info["revision"], "clean": True, "source_sha256": SOURCE_HASH})
    monkeypatch.setattr(repeat, "repeat", fake_repeat)
    output = tmp_path / "results"
    args = ["--output", str(output), "--os", "Linux", "--machine", "x86_64", "--python", "3.11"]
    assert repeat.main(args) == 1
    assert calls == [("race", 1), ("race", 2)]
    summary = json.loads((output / "summary.json").read_text())
    assert summary["passed"] is False
    assert summary["mode"] == "local-full-noncertifying"
    assert summary["ci_evidence_eligible"] is False
    assert summary["groups"]["race"] == {
        "nodes": len(full[0].nodes), "required_repetitions": 100,
        "attempted_repetitions": 2, "passing_repetitions": 1,
        "required_instances": 5700, "passed_instances": 57,
    }
    assert summary["groups"]["real"]["attempted_repetitions"] == 0
    assert summary["groups"]["model"]["attempted_repetitions"] == 0
    manifest = (output / "manifest.sha256").read_text()
    names = set()
    for line in manifest.splitlines():
        digest, name = line.split("  ", 1)
        assert sha256((output / name).read_bytes()).hexdigest() == digest
        names.add(name)
    assert names == {path.name for path in output.iterdir()} - {"manifest.sha256"}
    with pytest.raises(FileExistsError):
        repeat.main(args)  # raw results may not be silently overwritten


@pytest.mark.parametrize("field,value", [
    ("implementation", "PyPy"), ("python", "3.15.0"), ("python", "3.12.1"),
    ("gil_disabled_build", True), ("gil_enabled", False), ("machine", "arm64"),
    ("os", "Darwin"), ("revision", "b" * 40),
])
def test_wrong_environment_is_not_accepted(monkeypatch, field, value):
    info = {
        "revision": "a" * 40, "os": "Linux", "machine": "x86_64",
        "python": "3.11.9", "implementation": "CPython",
        "gil_disabled_build": False, "gil_enabled": True,
    }
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setenv("GITHUB_SHA", info["revision"])
    assert repeat.validate_environment(info, "Linux", "x86_64", "3.11")
    assert not repeat.validate_environment(info | {field: value}, "Linux", "x86_64", "3.11")


def test_timeout_is_failure_even_if_report_would_pass(tmp_path, monkeypatch):
    calls = []
    group = repeat.plan(True)[0]

    class Hung:
        returncode = -9

        def wait(self, timeout):
            raise repeat.subprocess.TimeoutExpired("pytest", timeout)

    monkeypatch.setattr(repeat.subprocess, "Popen", lambda *args, **kw: Hung())
    monkeypatch.setattr(repeat, "kill_timed_out", lambda proc, log: calls.append(proc))
    monkeypatch.setattr(repeat, "verify", lambda *args: pytest.fail("timeout must not verify as pass"))
    result = repeat.repeat(group, 1, tmp_path, SOURCE_HASH)
    assert len(calls) == 1
    assert result["reason"] == "watchdog-timeout"
    assert result["pass"] is False and result["passed"] == 0
    assert "UNCONFIRMED" in (tmp_path / result["log"]).read_text()


def test_public_environment_annotations_are_single_line(monkeypatch, capsys):
    info = {
        "revision": "a" * 40, "os": "Linux", "kernel": "6.1", "machine": "x86_64",
        "platform": "Linux-6.1\n::error::bad", "kernel_version": "test-kernel",
        "python": "3.11.9", "implementation": "CPython", "gil_disabled_build": False,
        "gil_enabled": True, "dependencies": [{"name": "pytest", "version": "9.2.0"}],
    }
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    repeat.print_environment(info)
    output = capsys.readouterr().out
    assert len(output.splitlines()) == 4
    assert "::error::bad" not in output
    assert "::notice title=MVP reliability dependencies::pytest==9.2.0" in output


def test_ci_requires_environment_sha(monkeypatch):
    info = {
        "revision": "a" * 40, "os": "Linux", "machine": "x86_64",
        "python": "3.11.9", "implementation": "CPython",
        "gil_disabled_build": False, "gil_enabled": True,
    }
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.delenv("GITHUB_SHA", raising=False)
    assert not repeat.validate_environment(info, "Linux", "x86_64", "3.11")
    monkeypatch.setenv("GITHUB_SHA", info["revision"])
    assert repeat.validate_environment(info, "Linux", "x86_64", "3.11")


@pytest.fixture
def candidate(tmp_path, monkeypatch):
    root = tmp_path / "candidate"
    root.mkdir()
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root, text=True)
    git("init", "-q")
    git("config", "user.email", "fixture@example.invalid")
    git("config", "user.name", "Test fixture")
    git("config", "commit.gpgsign", "false")
    for name, contents in [
        ("src/pycompute_guard/__init__.py", "candidate = True\n"),
        ("tests/test_candidate.py", "def test_a(): pass\n"),
        ("scripts/mvp_repeat.py", "# candidate runner\n"),
        ("pyproject.toml", "[tool.pytest.ini_options]\n"),
        (".gitignore", "__pycache__/\n*.pyc\n"),
    ]:
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents, encoding="utf-8")
    git("add", ".")
    git("commit", "-qm", "test fixture")
    monkeypatch.setattr(repeat, "ROOT", root.resolve())
    return root, git


def test_snapshot_proves_working_inputs_against_head(candidate):
    root, git = candidate
    initial = repeat.snapshot()
    assert initial["clean"] and initial["matches_head"]
    source = root / "src/pycompute_guard/__init__.py"
    source.write_text("candidate = False\n", encoding="utf-8")
    changed = repeat.snapshot()
    assert not changed["clean"] and not changed["matches_head"]
    assert changed["source_sha256"] != initial["source_sha256"]
    assert changed["revision"] == initial["revision"]
    # A hidden assume-unchanged modification still fails the blob comparison.
    git("update-index", "--assume-unchanged", "src/pycompute_guard/__init__.py")
    changed = repeat.snapshot()
    assert changed["git_status"] == []
    assert not changed["clean"] and not changed["matches_head"]


def test_snapshot_detects_untracked_tests_and_script_changes(candidate):
    root, git = candidate
    initial = repeat.snapshot()
    (root / "tests/new.py").write_text("x = 1", encoding="utf-8")
    changed = repeat.snapshot()
    assert not changed["clean"]
    assert changed["inputs_sha256"] != initial["inputs_sha256"]
    assert changed["source_sha256"] == initial["source_sha256"]
    (root / "tests/new.py").unlink()
    (root / "scripts/mvp_repeat.py").write_text("# alternate", encoding="utf-8")
    git("add", "scripts/mvp_repeat.py")
    assert not repeat.snapshot()["clean"]


@pytest.mark.parametrize("dirty,mutate", [(True, False), (False, True)])
def test_full_run_blocks_dirty_or_changed_candidate(candidate, tmp_path, monkeypatch, dirty, mutate):
    root, _ = candidate
    if dirty:
        (root / "tests/test_candidate.py").write_text("# changed", encoding="utf-8")
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    info = repeat.environment()
    info.update(os="Linux", machine="x86_64", python="3.11.9",
                implementation="CPython", gil_disabled_build=False, gil_enabled=True)
    monkeypatch.setattr(repeat, "environment", lambda: info)
    one = repeat.Group("race", ("test.py::test_a",), 1, 120)
    monkeypatch.setattr(repeat, "plan", lambda smoke: (one,))
    calls = []

    def fake_repeat(group, index, output, expected_hash):
        calls.append(index)
        if mutate:
            (root / "tests/test_candidate.py").write_text("# changed", encoding="utf-8")
        return {"group": group.name, "index": index, "pass": True, "passed": 1, "reason": "pass"}

    monkeypatch.setattr(repeat, "repeat", fake_repeat)
    output = tmp_path / "results"
    assert repeat.main(["--output", str(output), "--os", "Linux", "--machine", "x86_64", "--python", "3.11"]) == 1
    summary = json.loads((output / "summary.json").read_text())
    assert not summary["passed"] and not summary["ci_evidence_eligible"]
    assert summary["reason"] == ("candidate-checkout-not-clean" if dirty else "candidate-provenance-changed")
    assert calls == ([] if dirty else [1])
    assert (output / "source-before.json").is_file()
    assert (output / "source-after.json").is_file()


def test_worker_environment_replaces_stale_pythonpath(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", "/stale/installed/package")
    monkeypatch.setenv("PYTHONHOME", "/wrong")
    seen = []

    class Process:
        def wait(self, timeout):
            return 0

    def fake_popen(*args, **kwargs):
        seen.append(kwargs["env"])
        assert kwargs["env"]["PYTHONPATH"] == str(repeat.ROOT / "src")
        assert "PYTHONHOME" not in kwargs["env"]
        assert kwargs["env"]["PYTHONDONTWRITEBYTECODE"] == "1"
        assert Path(kwargs["env"]["PYTHONPYCACHEPREFIX"]).is_dir()
        return Process()

    monkeypatch.setattr(repeat.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(repeat, "verify", lambda *args: (True, 1, "pass"))
    assert repeat.repeat(repeat.plan(True)[0], 1, tmp_path, SOURCE_HASH)["pass"] is True
    assert len(seen) == 1


def test_origin_probe_rejects_installed_package(tmp_path, monkeypatch):
    # The actual host may already have the package imported; spoof the origin
    # probe explicitly, not the runner's origin validity logic.
    class Spec:
        origin = str(tmp_path / "site-packages" / "pycompute_guard" / "__init__.py")
    monkeypatch.setattr(repeat, "find_spec", lambda name: Spec())
    with pytest.raises(ValueError, match="origin mismatch"):
        repeat.origin_proof()


@pytest.mark.parametrize("ci", [False, True])
def test_clean_full_result_has_explicit_evidence_eligibility(candidate, tmp_path, monkeypatch, ci):
    info = repeat.environment()
    info.update(os="Linux", machine="x86_64", python="3.11.9",
                implementation="CPython", gil_disabled_build=False, gil_enabled=True)
    if ci:
        monkeypatch.setenv("GITHUB_ACTIONS", "true")
        monkeypatch.setenv("GITHUB_SHA", info["revision"])
        monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    else:
        monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.setattr(repeat, "environment", lambda: info)
    one = repeat.Group("race", ("test.py::test_a",), 1, 120)
    monkeypatch.setattr(repeat, "plan", lambda smoke: (one,))
    monkeypatch.setattr(repeat, "repeat", lambda group, index, output, expected_hash: {
        "group": group.name, "index": index, "pass": True, "passed": 1, "reason": "pass",
    })
    output = tmp_path / "results"
    assert repeat.main(["--output", str(output), "--os", "Linux", "--machine", "x86_64", "--python", "3.11"]) == 0
    summary = json.loads((output / "summary.json").read_text())
    assert summary["passed"] is True
    assert summary["mode"] == ("ci-full" if ci else "local-full-noncertifying")
    assert summary["ci_evidence_eligible"] is ci
    assert json.loads((output / "source-before.json").read_text()) == json.loads((output / "source-after.json").read_text())
