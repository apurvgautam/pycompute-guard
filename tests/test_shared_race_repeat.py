"""Evidence-contract tests; synthetic phases never count as actual repetitions."""
from hashlib import sha256
import json
import subprocess

import pytest

from scripts import shared_race_repeat as runner


HASH = "f" * 64
ATTEMPT = "1" * 32


def test_frozen_orderings_have_distinct_full_parameter_identities():
    assert runner.REPETITIONS == 100
    assert len(runner.NODES) == len(set(runner.NODES)) == 94
    assert {name: sum(node.startswith(f"tests/unit/{name}.py::") for node in runner.NODES)
            for name in ("test_shared_guard", "test_shared_lane", "test_shared_reconnect",
                         "test_shared_registration_driver")} == {
        "test_shared_guard": 23, "test_shared_lane": 42, "test_shared_reconnect": 9,
        "test_shared_registration_driver": 20,
    }
    assert {
        node.split("::")[1] for node in runner.NODES if "test_exact_owner_apply_deadline" in node
    } == {f"test_exact_owner_apply_deadline_and_no_wait_exception[{zero}-{queue}]"
          for zero in (False, True) for queue in (0, 1)}
    assert runner.REPEAT_TIMEOUT_SECONDS < runner.RUN_BUDGET_SECONDS
    assert any("test_cancel_pending_control_command_uses_lock_proof" in node for node in runner.NODES)
    assert any("test_cancel_after_handoff_then_retire" in node for node in runner.NODES)
    assert any("test_retirement_during_scan_invalidates_lane" in node for node in runner.NODES)


@pytest.fixture
def small_plan(monkeypatch):
    nodes = ("tests/test_a.py::test_a", "tests/test_b.py::test_b[x]")
    monkeypatch.setattr(runner, "NODES", nodes)
    return nodes


def events_for(nodes, index=1, attempt=ATTEMPT):
    origin = str(runner.ROOT / "src" / "pycompute_guard" / "__init__.py")
    proof = {"origin": origin, "source_sha256": HASH, "modules": {"pycompute_guard": origin}}
    return [
        {"event": "source-before", "proof": proof.copy(), "index": index, "attempt_id": attempt},
        {"event": "collection", "nodes": list(nodes),
         "paths": [str(runner.ROOT / node.split("::")[0]) for node in nodes]},
        *({"event": "phase", "node": node, "when": phase, "outcome": "passed", "xfail": False}
          for node in nodes for phase in ("setup", "call", "teardown")),
        {"event": "session_end", "exitstatus": 0},
        {"event": "source-after", "proof": proof.copy(), "index": index, "attempt_id": attempt},
    ]


def write_events(path, events):
    path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")


@pytest.mark.parametrize("fault", [
    None, "skip", "xfail", "fail", "missing", "extra", "order", "collection",
    "wrong-source", "wrong-path", "wrong-attempt", "wrong-index", "session-end",
    "nonzero-exit", "truncated-json",
])
def test_raw_proof_checks_every_exact_node_and_attempt(tmp_path, small_plan, fault):
    events = events_for(small_plan)
    code = 0
    if fault == "skip":
        events[3]["outcome"] = "skipped"
    elif fault == "xfail":
        events[3]["xfail"] = True
    elif fault == "fail":
        events[4]["outcome"] = "failed"
    elif fault == "missing":
        events.pop(4)
    elif fault == "extra":
        events.insert(3, events[2].copy())
    elif fault == "order":
        events[2], events[3] = events[3], events[2]
    elif fault == "collection":
        events[1]["nodes"] = events[1]["nodes"][:1]
    elif fault == "wrong-source":
        events[-1]["proof"]["source_sha256"] = "0" * 64
    elif fault == "wrong-path":
        events[1]["paths"][0] = "/outside/test_a.py"
    elif fault == "wrong-attempt":
        events[-1]["attempt_id"] = "another-attempt"
    elif fault == "wrong-index":
        events[0]["index"] = 2
    elif fault == "session-end":
        events.pop(-2)
    elif fault == "nonzero-exit":
        code = 1
    path = tmp_path / "record.jsonl"
    write_events(path, events)
    if fault == "truncated-json":
        path.write_text('{"event":', encoding="utf-8")
    verdict, count, reason = runner.verify_report(path, code, HASH, 1, ATTEMPT)
    assert verdict is (fault is None)
    if verdict:
        assert count == len(small_plan)
        assert reason == "pass"


def raw_row(output, nodes, index, attempt):
    prefix = f"c06-{index:03d}"
    report, log = output / f"{prefix}.jsonl", output / f"{prefix}.log"
    write_events(report, events_for(nodes, index, attempt))
    log.write_text("synthetic test fixture only", encoding="utf-8")
    return {
        "index": index, "attempt_id": attempt, "exit_code": 0, "pass": True, "passed": len(nodes),
        "report": report.name, "log": log.name,
        "report_sha256": sha256(report.read_bytes()).hexdigest(),
    }


@pytest.mark.parametrize("fault", [
    None, "incomplete", "duplicate-index", "duplicate-attempt", "same-report",
    "copied-report", "tampered-hash", "missing-log", "nonpassing-row",
    "extra-row", "bad-row-count",
])
def test_aggregate_rechecks_files_distinct_attempts_and_counts(tmp_path, small_plan, fault):
    rows = [raw_row(tmp_path, small_plan, index, str(index) * 32) for index in (1, 2)]
    later = rows[1]
    report = tmp_path / later["report"]
    if fault == "incomplete":
        rows.pop()
    elif fault == "duplicate-index":
        later["index"] = 1
    elif fault == "duplicate-attempt":
        later["attempt_id"] = rows[0]["attempt_id"]
    elif fault == "same-report":
        later["report"] = rows[0]["report"]
    elif fault == "copied-report":
        report.write_bytes((tmp_path / rows[0]["report"]).read_bytes())
        later["report_sha256"] = sha256(report.read_bytes()).hexdigest()
    elif fault == "tampered-hash":
        later["report_sha256"] = "0" * 64
    elif fault == "missing-log":
        (tmp_path / later["log"]).unlink()
    elif fault == "nonpassing-row":
        later["pass"] = False
    elif fault == "extra-row":
        rows.append(raw_row(tmp_path, small_plan, 3, "3" * 32))
    elif fault == "bad-row-count":
        later["passed"] = 1
    passed, counts = runner.verify_rows(tmp_path, rows, HASH, 2)
    assert passed is (fault is None)
    if passed:
        assert counts == {node: 2 for node in small_plan}


def test_timeout_cannot_count_pass_even_if_worker_leaves_report(tmp_path, monkeypatch, small_plan):
    killed = []

    class Hung:
        returncode = -9

        def wait(self, timeout):
            raise subprocess.TimeoutExpired("pytest", timeout)

    monkeypatch.setattr(runner.subprocess, "Popen", lambda *args, **kwargs: Hung())
    monkeypatch.setattr(runner.evidence, "kill_timed_out", lambda proc, log: killed.append(proc))
    monkeypatch.setattr(runner, "verify_report", lambda *args: pytest.fail("timeout cannot pass"))
    row = runner.repeat(1, tmp_path, HASH, 1)
    assert len(killed) == 1
    assert not row["pass"] and row["passed"] == 0 and row["reason"] == "watchdog-timeout"
    assert "UNCONFIRMED" in (tmp_path / row["log"]).read_text()


@pytest.fixture
def candidate(tmp_path, monkeypatch):
    root = tmp_path / "candidate"
    root.mkdir()

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root, text=True)

    git("init", "-q")
    git("config", "user.email", "fixture@example.invalid")
    git("config", "user.name", "Fixture")
    git("config", "commit.gpgsign", "false")
    for name, content in {
        "src/pycompute_guard/__init__.py": "candidate = True\n",
        "tests/test_original.py": "def test_a(): pass\n",
        ".gitignore": "__pycache__/\nignored*.py\n",
        "pyproject.toml": "[tool.pytest.ini_options]\n",
    }.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    git("add", ".")
    git("commit", "-qm", "fixture")
    monkeypatch.setattr(runner, "ROOT", root.resolve())
    monkeypatch.setattr(runner.evidence, "ROOT", root.resolve())
    return root, git


def test_candidate_provenance_staged_exact_only(candidate):
    root, git = candidate
    baseline = runner.candidate_snapshot()
    assert baseline["clean"] and baseline["matches_index"]
    new_script = root / "tests/test_staged.py"
    new_script.write_text("def test_b(): pass\n", encoding="utf-8")
    assert not runner.candidate_snapshot()["matches_index"]
    git("add", "tests/test_staged.py")
    staged = runner.candidate_snapshot()
    assert not staged["clean"] and staged["matches_index"]
    assert staged["candidate_tree"] != baseline["candidate_tree"]
    new_script.write_text("def test_b(): assert False\n", encoding="utf-8")
    assert not runner.candidate_snapshot()["matches_index"]
    git("checkout", "--", "tests/test_staged.py")
    shadow = root / "tests/ignored_shadow.py"
    shadow.write_text("x = 5", encoding="utf-8")
    assert not runner.candidate_snapshot()["matches_index"]


def configure_environment(monkeypatch):
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    info = runner.evidence.environment()
    monkeypatch.setattr(runner.evidence, "environment", lambda: info)


@pytest.mark.parametrize("fault", [None, "failed-repetition", "raw-tamper", "mutation"])
def test_driver_stops_first_failure_and_never_certifies(tmp_path, candidate, monkeypatch, small_plan, fault):
    root, _ = candidate
    configure_environment(monkeypatch)
    monkeypatch.setattr(runner, "REPETITIONS", 3)
    calls = []

    def fake_repeat(index, output, expected_hash, timeout):
        assert timeout > 0
        calls.append(index)
        row = raw_row(output, small_plan, index, str(index) * 32)
        # Bind synthetic proof to the fixture source, not a real candidate run.
        report = output / row["report"]
        events = events_for(small_plan, index, row["attempt_id"])
        for event in (events[0], events[-1]):
            event["proof"]["source_sha256"] = expected_hash
        write_events(report, events)
        row["report_sha256"] = sha256(report.read_bytes()).hexdigest()
        if fault == "failed-repetition" and index == 2:
            row.update({"pass": False, "passed": 0, "reason": "test-failure"})
        if fault == "raw-tamper" and index == 3:
            (output / "c06-001.jsonl").write_text("invalid", encoding="utf-8")
        if fault == "mutation":
            (root / "tests/test_original.py").write_text("changed", encoding="utf-8")
        return row

    monkeypatch.setattr(runner, "repeat", fake_repeat)
    output = tmp_path / "output"
    result = runner.main(["--output", str(output)])
    summary = json.loads((output / "summary.json").read_text())
    assert (result == 0) is (fault is None)
    assert summary["passed"] is (fault is None)
    assert summary["mode"] == "local-full-noncertifying"
    assert summary["full_selected_repetitions_passed"] is (fault is None)
    assert calls == ([1, 2] if fault == "failed-repetition" else [1, 2, 3])
    for line in (output / "manifest.sha256").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert digest == sha256((output / name).read_bytes()).hexdigest()
    with pytest.raises(FileExistsError):
        runner.main(["--output", str(output)])


def test_staged_tree_requires_explicit_opt_in_and_unstaged_always_blocks(
    candidate, tmp_path, monkeypatch,
):
    root, git = candidate
    configure_environment(monkeypatch)
    path = root / "tests/test_original.py"
    path.write_text("# staged fixture", encoding="utf-8")
    git("add", "tests/test_original.py")
    monkeypatch.setattr(runner, "repeat", lambda *args: pytest.fail("dirty tree must not run"))
    assert runner.main(["--output", str(tmp_path / "unstaged-opt-in-required")]) == 1
    path.write_text("# unstaged fixture", encoding="utf-8")
    assert runner.main(["--staged", "--output", str(tmp_path / "staged-mismatch")]) == 1
