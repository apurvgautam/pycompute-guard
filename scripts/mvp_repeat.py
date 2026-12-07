"""Bounded, auditable MVP repetition runner (not the normal pytest suite).

Exact collected node IDs are deliberately frozen; changes require review.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import dataclass, replace
from hashlib import sha256
from importlib.metadata import distributions
from importlib.util import find_spec
import json
import os
from pathlib import Path
import platform
import re
import signal
import subprocess
import sys
import sysconfig
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
RUN_BUDGET_SECONDS = 45 * 60

RACE_NODES = (
    "tests/unit/test_engine.py::test_fifo_saturation_and_abandonment",
    "tests/unit/test_engine.py::test_deadlines_close_and_failure_retirement",
    "tests/unit/test_engine.py::test_queue_expiry_and_zero_waiting",
    "tests/unit/test_engine.py::test_inflight_submission_and_pending_withdrawal",
    "tests/unit/test_engine.py::test_graceful_close_aborts_queue_but_drains_active",
    "tests/unit/test_engine.py::test_close_while_starting_and_cancelled_close_waiter",
    "tests/unit/test_engine.py::test_ambiguous_submission_failed_retains_slot_on_unproven_join",
    "tests/unit/test_engine.py::test_failed_context_entry_cancellation_waits_for_retirement",
    "tests/unit/test_engine.py::test_lane_constructor_failure_sanitized_and_close_safe",
    "tests/unit/test_engine.py::test_launcher_startup_mismatch_invalidates_budget",
    "tests/unit/test_engine.py::test_runtime_worker_mismatch_preserves_slots_and_invalidates_report",
    "tests/unit/test_engine.py::test_runtime_launcher_mismatch_invalidates_report",
    "tests/unit/test_engine.py::test_positive_queue_deadline_releases_only_waiting_entry",
    "tests/unit/test_engine.py::test_graceful_close_delivers_elapsed_deadline_before_unavailable[0-0-QueueTimeoutError]",
    "tests/unit/test_engine.py::test_graceful_close_delivers_elapsed_deadline_before_unavailable[0--1-ResponseTimeoutError]",
    "tests/unit/test_engine.py::test_graceful_close_delivers_elapsed_deadline_before_unavailable[-1-0-QueueTimeoutError]",
    "tests/unit/test_engine.py::test_graceful_close_delivers_elapsed_deadline_before_unavailable[1-0-ResponseTimeoutError]",
    "tests/unit/test_engine.py::test_exact_deadline_at_promotion_prevents_submission",
    "tests/unit/test_engine.py::test_immediate_backend_completion_and_slot_reuse",
    "tests/unit/test_engine.py::test_promotion_before_queue_deadline_disarms_queue_timeout",
    "tests/unit/test_engine.py::test_close_pending_dispatch_checks_response_deadline",
    "tests/unit/test_engine.py::test_failed_startup_without_cancellation_joins_before_return",
    "tests/unit/test_engine.py::test_concurrent_launcher_and_worker_mismatches_merge_owner_evidence[True]",
    "tests/unit/test_engine.py::test_concurrent_launcher_and_worker_mismatches_merge_owner_evidence[False]",
    "tests/unit/test_engine.py::test_early_timer_fire_rearms_exact_deadline[queue]",
    "tests/unit/test_engine.py::test_early_timer_fire_rearms_exact_deadline[response]",
    "tests/unit/test_engine.py::test_repeated_abandonment_bursts_bound_independent_backend_ledger",
    "tests/unit/test_engine.py::test_unsolicited_backend_cancellation_retains_payload_until_confirmed_join",
    "tests/unit/test_guard_trace.py::test_trace_fifo_cancellation_and_independent_retained_backend",
    "tests/unit/test_guard_trace.py::test_trace_distinct_queue_transitions_can_share_clock_tick",
    "tests/unit/test_guard_trace.py::test_trace_pending_and_command_withdrawals",
    "tests/unit/test_guard_trace.py::test_trace_inflight_handoff_observable_before_ack_and_close",
    "tests/unit/test_guard_trace.py::test_trace_deterministic_expiry_and_pre_admission_rejection",
    "tests/unit/test_guard_trace.py::test_trace_proven_submission_failure[error0-serialization_failed]",
    "tests/unit/test_guard_trace.py::test_trace_proven_submission_failure[error1-submission_failed]",
    "tests/unit/test_guard_trace.py::test_trace_uncertain_after_backend_failure_never_retires_on_late_result[True]",
    "tests/unit/test_guard_trace.py::test_trace_uncertain_after_backend_failure_never_retires_on_late_result[False]",
    "tests/unit/test_guard_trace.py::test_trace_ambiguous_submission_keeps_reservation",
    "tests/unit/test_guard_trace.py::test_trace_bounded_drain_redaction_and_disabled",
    "tests/unit/test_guard_trace.py::test_trace_control_lane_dispatch_failure_before_take",
    "tests/unit/test_guard_trace.py::test_trace_cancellation_in_delivery_to_caller_gap",
    "tests/unit/test_guard_trace.py::test_trace_backend_future_already_done_at_callback_registration",
    "tests/unit/test_guard_trace.py::test_trace_lane_deadline_recheck_prevents_submission",
    "tests/integration/test_fastapi_adapter.py::test_lifespan_composition_and_partial_failure",
    "tests/integration/test_fastapi_adapter.py::test_body_integrity_success_and_plain_run_no_receive",
    "tests/integration/test_fastapi_adapter.py::test_unconsumed_empty_get_body_is_misuse_and_watcher_stops",
    "tests/integration/test_fastapi_adapter.py::test_timeout_and_saturation_cleanup_and_retry_after",
    "tests/integration/test_fastapi_adapter.py::test_repeated_external_cancellation_joins_watcher_before_return",
    "tests/integration/test_fastapi_adapter.py::test_disconnect_receipt_to_abandonment_orders[abandon_queued]",
    "tests/integration/test_fastapi_adapter.py::test_disconnect_receipt_to_abandonment_orders[withdraw]",
    "tests/integration/test_fastapi_adapter.py::test_disconnect_receipt_to_abandonment_orders[handoff]",
    "tests/integration/test_fastapi_adapter.py::test_disconnect_receipt_to_abandonment_orders[result]",
    "tests/integration/test_fastapi_adapter.py::test_completed_disconnect_wins_over_already_delivered_outcome[False]",
    "tests/integration/test_fastapi_adapter.py::test_completed_disconnect_wins_over_already_delivered_outcome[True]",
    "tests/integration/test_fastapi_adapter.py::test_asgi_send_order_after_result_and_watcher_join[False]",
    "tests/integration/test_fastapi_adapter.py::test_asgi_send_order_after_result_and_watcher_join[True]",
    "tests/unit/test_mvp_reliability.py::test_foreign_event_loop_cannot_run_or_close_guard",
)

REAL_NODES = (
    "tests/integration/test_spawn_engine.py::test_spawn_roundtrip_and_user_errors",
    "tests/integration/test_spawn_engine.py::test_spawn_crash",
    "tests/integration/test_spawn_engine.py::test_spawn_crash_with_live_peer",
    "tests/integration/test_spawn_engine.py::test_spawn_repeated_running_abandonment_drains_before_reuse",
    "tests/unit/test_guard_trace.py::test_trace_real_spawn_running_abandonment",
    "tests/integration/test_fastapi_adapter.py::test_real_uvicorn_chunked_requests_and_disconnects",
    "tests/unit/test_mvp_reliability.py::test_real_spawn_exception_serialization_and_closure_rejection",
    "tests/integration/test_partial_startup.py::test_real_partial_startup_retirement[after-launch]",
    "tests/integration/test_partial_startup.py::test_real_partial_startup_retirement[before-manager]",
    "tests/integration/test_partial_startup.py::test_real_partial_startup_retirement[initializer-crash]",
)

MODEL_NODES = (
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[0]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[1]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[2]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[3]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[4]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[5]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[6]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[7]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[8]",
    "tests/unit/test_mvp_reliability.py::test_seeded_ownership_model[9]",
)


@dataclass(frozen=True)
class Group:
    name: str
    nodes: tuple[str, ...]
    repetitions: int
    timeout: int


def plan(smoke: bool) -> tuple[Group, ...]:
    return (
        Group("race", RACE_NODES, 1 if smoke else 100, 120),
        Group("real", REAL_NODES, 1 if smoke else 10, 180),
        Group("model", MODEL_NODES, 1, 180),
    )


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def git(*args: str, input_data: bytes | None = None) -> bytes:
    return subprocess.check_output(
        ["git", *args], cwd=ROOT, input=input_data, timeout=30,
    )


def digest_map(files: dict[str, str]) -> str:
    return sha256(json.dumps(files, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def source_files() -> dict[str, str]:
    package = ROOT / "src" / "pycompute_guard"
    files = {}
    for path in sorted(package.rglob("*")):
        if path.is_file() and "__pycache__" not in path.parts and path.suffix not in {".pyc", ".pyo"}:
            if path.is_symlink() or not path.resolve().is_relative_to(package.resolve()):
                raise ValueError("source symlink")
            files[path.relative_to(ROOT).as_posix()] = sha256(path.read_bytes()).hexdigest()
    if "src/pycompute_guard/__init__.py" not in files:
        raise ValueError("missing candidate package")
    return files


def snapshot() -> dict:
    """Hash the actual checkout and compare Git-normalized blobs to HEAD."""
    revision = git("rev-parse", "HEAD").decode().strip()
    status = git("status", "--porcelain=v1", "-z", "--untracked-files=all").decode("utf-8", "replace")
    scopes = ("src", "tests", "scripts", "benchmarks", "examples", "pyproject.toml",
              "conftest.py", "pytest.ini", ".pytest.ini", "setup.cfg", "tox.ini")
    head = {}
    for item in git("ls-tree", "-r", "-z", "HEAD").split(b"\0"):
        if item:
            meta, name = item.decode("utf-8").split("\t", 1)
            mode, kind, blob = meta.split()
            if kind != "blob" or mode not in {"100644", "100755"}:
                raise ValueError("nonregular candidate input")
            head[name] = blob
    actual_paths = set(head)
    actual_paths.update(
        name.decode("utf-8") for name in
        git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split(b"\0")
        if name
    )
    # An ignored extra Python source/conftest must not shadow a tracked import.
    for name in scopes:
        path = ROOT / name
        if path.is_file():
            actual_paths.add(name)
        elif path.is_dir():
            actual_paths.update(p.relative_to(ROOT).as_posix() for p in path.rglob("*.py"))
    files = {}
    for name in sorted(actual_paths):
        path = ROOT / name
        if path.is_symlink() or not path.resolve().is_relative_to(ROOT):
            raise ValueError("nonregular candidate input")
        if path.is_file():
            files[name] = sha256(path.read_bytes()).hexdigest()
    matches_head = set(files) == set(head)
    if matches_head:
        # Git's canonical hashing handles CRLF checkouts on Windows. The raw
        # SHA-256 map also records the exact bytes used on this runner.
        names = sorted(files)
        if any("\n" in name or "\r" in name for name in names):
            raise ValueError("unsupported candidate path")
        blobs = git("hash-object", "--stdin-paths", input_data=("\n".join(names) + "\n").encode()).decode().splitlines()
        matches_head = blobs == [head[name] for name in names]
    sources = source_files()
    matches_head = matches_head and all(files.get(name) == value for name, value in sources.items())
    return {
        "revision": revision, "git_status": status.split("\0")[:-1],
        "matches_head": matches_head, "clean": not status and matches_head,
        "inputs_sha256": digest_map(files), "inputs": files,
        "source_sha256": digest_map(sources), "source_files": sources,
    }


def origin_proof() -> dict:
    """Observe import origin and exact source digest in the actual pytest process."""
    package = ROOT / "src" / "pycompute_guard"
    expected = package / "__init__.py"
    spec = find_spec("pycompute_guard")
    if spec is None or spec.origin is None or Path(spec.origin).resolve() != expected:
        raise ValueError("candidate import origin mismatch")
    import pycompute_guard

    if Path(pycompute_guard.__file__).resolve() != expected:
        raise ValueError("candidate import origin mismatch")
    sources = source_files()
    modules = {}
    for name, module in tuple(sys.modules.items()):
        if name == "pycompute_guard" or name.startswith("pycompute_guard."):
            path = Path(module.__file__).resolve()
            if (not path.is_relative_to(package) or not path.is_file()
                    or path.relative_to(ROOT).as_posix() not in sources):
                raise ValueError("candidate module origin mismatch")
            modules[name] = str(path)
    return {
        "origin": str(expected), "modules": modules,
        "source_sha256": digest_map(sources),
    }


def valid_origin(proof: dict, expected_hash: str) -> bool:
    package = ROOT / "src" / "pycompute_guard"
    expected = str(package / "__init__.py")
    return (
        proof["origin"] == expected
        and proof["source_sha256"] == expected_hash
        and proof["modules"].get("pycompute_guard") == expected
        and all(Path(path).is_relative_to(package) for path in proof["modules"].values())
    )


class RecordPlugin:
    """Record actual collection, all three phases and session exit incrementally."""

    def __init__(self, path: Path, nodes: tuple[str, ...]):
        self.path = path
        self.nodes = nodes

    def emit(self, event: str, **data: object) -> None:
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps({"event": event, **data}, sort_keys=True) + "\n")

    def pytest_collection_finish(self, session):
        import pytest

        collected = tuple(item.nodeid for item in session.items)
        paths = tuple(str(item.path.resolve()) for item in session.items)
        self.emit("collection", nodes=collected, paths=paths)
        expected_paths = tuple(str((ROOT / node.split("::", 1)[0]).resolve()) for node in self.nodes)
        if collected != self.nodes or paths != expected_paths or session.config.rootpath.resolve() != ROOT:
            pytest.exit("MVP exact node collection mismatch", returncode=4)

    def pytest_runtest_logreport(self, report):
        self.emit(
            "phase", node=report.nodeid, when=report.when,
            outcome=report.outcome, xfail=hasattr(report, "wasxfail"),
        )

    def pytest_sessionfinish(self, session, exitstatus):
        self.emit("session_end", exitstatus=int(exitstatus))


def worker(group_name: str, path: Path, expected_hash: str) -> int:
    group = next(group for group in plan(False) if group.name == group_name)
    plugin = RecordPlugin(path, group.nodes)
    try:
        before = origin_proof()
        plugin.emit("source-before", proof=before)
        if not valid_origin(before, expected_hash):
            return 4
        import pytest

        # Do not let inherited options/plugins or outer conftests change selection.
        os.environ.pop("PYTEST_ADDOPTS", None)
        os.environ.pop("PYTEST_PLUGINS", None)
        code = int(pytest.main(
            ["-q", "-ra", "--color=no", "-c", str(ROOT / "pyproject.toml"),
             "--confcutdir", str(ROOT), *group.nodes],
            plugins=[plugin],
        ))
        after = origin_proof()
        plugin.emit("source-after", proof=after)
        return code if valid_origin(after, expected_hash) else 4
    except (AttributeError, OSError, ImportError, ValueError) as exc:
        plugin.emit("source-error", error=type(exc).__name__)
        return 4


def verify(report: Path, nodes: tuple[str, ...], exit_code: int, expected_hash: str) -> tuple[bool, int, str]:
    """Return verdict, wholly passed nodes, reason. Green aggregate is insufficient."""
    try:
        events = [json.loads(line) for line in report.read_text(encoding="utf-8").splitlines()]
        collected = [event["nodes"] for event in events if event["event"] == "collection"]
        paths = [event["paths"] for event in events if event["event"] == "collection"]
        before = [event["proof"] for event in events if event["event"] == "source-before"]
        after = [event["proof"] for event in events if event["event"] == "source-after"]
        ended = [event["exitstatus"] for event in events if event["event"] == "session_end"]
        reports = [event for event in events if event["event"] == "phase"]
        if any(event["event"] == "source-error" for event in events) or not (
            len(before) == len(after) == 1
            and valid_origin(before[0], expected_hash) and valid_origin(after[0], expected_hash)
        ):
            return False, 0, "source-provenance-mismatch"
        if any(event["event"] not in {"collection", "session_end", "phase", "source-before", "source-after"} for event in events):
            return False, 0, "unknown-event"
        expected = Counter((node, when) for node in nodes for when in ("setup", "call", "teardown"))
        actual = Counter((event["node"], event["when"]) for event in reports)
        good = Counter(
            (event["node"], event["when"]) for event in reports
            if event["outcome"] == "passed" and event["xfail"] is False
        )
        passed = sum(
            all(actual[node, phase] == good[node, phase] == 1 for phase in ("setup", "call", "teardown"))
            for node in nodes
        )
        expected_paths = [str((ROOT / node.split("::", 1)[0]).resolve()) for node in nodes]
        if collected != [list(nodes)] or paths != [expected_paths]:
            return False, passed, "collection-mismatch"
        if exit_code != 0 or ended != [0]:
            return False, passed, "pytest-nonzero-or-incomplete"
        if expected != actual or expected != good:
            return False, passed, "missing-duplicate-or-nonpassing-phase"
        return True, passed, "pass"
    except (OSError, UnicodeError, ValueError, KeyError, TypeError, AttributeError):
        return False, 0, "missing-or-invalid-report"


def kill_timed_out(proc: subprocess.Popen, log) -> None:
    """Best-effort safety watchdog, NEVER a witness of successful guard teardown."""
    log.flush()
    try:
        if os.name == "nt":
            result = subprocess.run(
                ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                stdout=log, stderr=subprocess.STDOUT, timeout=15, check=False,
            )
            log.write(f"watchdog taskkill exit={result.returncode}\n".encode())
        else:
            os.killpg(proc.pid, signal.SIGKILL)
            log.write(b"watchdog sent SIGKILL to process group\n")
    except (OSError, subprocess.TimeoutExpired) as exc:
        log.write(f"watchdog tree kill error={type(exc).__name__}\n".encode())
    try:
        proc.kill()
        proc.wait(timeout=15)
    except (OSError, subprocess.TimeoutExpired) as exc:
        log.write(f"watchdog direct cleanup error={type(exc).__name__}\n".encode())


def repeat(group: Group, index: int, output: Path, expected_hash: str) -> dict:
    prefix = f"{group.name}-{index:03d}"
    log_path = output / f"{prefix}.log"
    report = output / f"{prefix}.jsonl"
    command = [sys.executable, str(Path(__file__).resolve()), "--worker", group.name, str(report), expected_hash]
    start = time.monotonic()
    row = {
        "group": group.name, "index": index, "expected": len(group.nodes),
        "timeout_seconds": group.timeout, "log": log_path.name, "report": report.name,
        "command": command,
    }
    with log_path.open("wb") as log, tempfile.TemporaryDirectory(prefix="mvp-repeat-pycache-") as cache:
        # Use the candidate checkout (not a stale installed wheel or inherited
        # path); a fresh cache directory also prevents stale bytecode reads.
        env = os.environ.copy()
        env.pop("PYTHONHOME", None)
        env.update(PYTHONPATH=str(ROOT / "src"), PYTHONPYCACHEPREFIX=cache, PYTHONDONTWRITEBYTECODE="1")
        options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}
        try:
            proc = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT, **options)
        except OSError as exc:
            log.write(f"worker launch error={type(exc).__name__}\n".encode())
            return {
                **row, "pass": False, "passed": 0, "reason": "worker-launch-failed",
                "exit_code": None, "elapsed_seconds": time.monotonic() - start,
            }
        try:
            exit_code = proc.wait(timeout=group.timeout)
        except subprocess.TimeoutExpired:
            log.write(b"watchdog timeout: guard cleanup UNCONFIRMED\n")
            kill_timed_out(proc, log)
            return {
                **row, "pass": False, "passed": 0, "reason": "watchdog-timeout",
                "exit_code": proc.returncode, "elapsed_seconds": time.monotonic() - start,
            }
        except BaseException:
            kill_timed_out(proc, log)
            raise
    passed, count, reason = verify(report, group.nodes, exit_code, expected_hash)
    return {
        **row, "pass": passed, "passed": count, "reason": reason,
        "exit_code": exit_code, "elapsed_seconds": time.monotonic() - start,
    }


def environment() -> dict:
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True, timeout=15
    ).strip()
    return {
        "revision": commit, "os": platform.system(), "platform": platform.platform(),
        "kernel": platform.release(), "kernel_version": platform.version(),
        "machine": platform.machine(),
        "python": platform.python_version(), "implementation": platform.python_implementation(),
        "gil_disabled_build": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
        "gil_enabled": getattr(sys, "_is_gil_enabled", lambda: True)(),
        # Record package names and versions, not potentially credential-bearing URLs.
        "dependencies": sorted(
            [{"name": dist.metadata["Name"], "version": dist.version} for dist in distributions()],
            key=lambda item: (item["name"], item["version"]),
        ),
    }


def validate_environment(info: dict, expected_os: str | None, expected_machine: str | None,
                         expected_minor: str | None) -> bool:
    actual_minor = ".".join(info["python"].split(".")[:2])
    expected_sha = os.environ.get("GITHUB_SHA")
    is_ci = os.environ.get("GITHUB_ACTIONS") == "true"
    return (
        info["implementation"] == "CPython"
        and not info["gil_disabled_build"] and info["gil_enabled"]
        and actual_minor in ("3.11", "3.12", "3.13", "3.14")
        and (expected_os is None or info["os"] == expected_os)
        and (expected_machine is None or info["machine"] == expected_machine)
        and (expected_minor is None or actual_minor == expected_minor)
        and (not is_ci or (expected_sha is not None and info["revision"] == expected_sha))
    )


def print_environment(info: dict) -> None:
    # Do not print arbitrary strings into workflow command annotations.
    def token(value: object) -> str:
        return re.sub(r"[^a-zA-Z0-9._+-]", "_", str(value))[:128]

    fields = ("revision", "os", "platform", "kernel", "kernel_version", "machine",
              "python", "implementation", "gil_disabled_build", "gil_enabled")
    message = " ".join(f"{name}={token(info[name])}" for name in fields)
    print(message, flush=True)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::notice title=MVP reliability environment::{message}", flush=True)
    dependencies = [
        f"{token(item['name'])}=={token(item['version'])}" for item in info["dependencies"]
    ]
    for item in dependencies:
        print(f"dependency {item}", flush=True)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print("::notice title=MVP reliability dependencies::" + " ".join(dependencies), flush=True)


def manifest(output: Path) -> str:
    lines = [
        f"{sha256(path.read_bytes()).hexdigest()}  {path.name}\n"
        for path in sorted(output.iterdir()) if path.is_file() and path.name != "manifest.sha256"
    ]
    contents = "".join(lines).encode("utf-8")
    (output / "manifest.sha256").write_bytes(contents)
    return sha256(contents).hexdigest()


def summarize(output: Path, groups: tuple[Group, ...], rows: list[dict], mode: str,
              info: dict, reason: str) -> bool:
    counts = {}
    for group in groups:
        observed = [row for row in rows if row["group"] == group.name]
        counts[group.name] = {
            "nodes": len(group.nodes), "required_repetitions": group.repetitions,
            "attempted_repetitions": len(observed),
            "passing_repetitions": sum(row["pass"] for row in observed),
            "required_instances": len(group.nodes) * group.repetitions,
            "passed_instances": sum(row["passed"] for row in observed),
        }
    passed = reason == "pass" and all(
        count["required_repetitions"] == count["passing_repetitions"] == count["attempted_repetitions"]
        and count["required_instances"] == count["passed_instances"]
        for count in counts.values()
    )
    write_json(output / "summary.json", {
        "passed": passed, "mode": mode, "reason": reason, "environment": info,
        "ci_evidence_eligible": passed and mode == "ci-full",
        "groups": counts, "rows": rows,
    })
    digest = manifest(output)
    # Fixed-format public annotation contains only verdict, counts and digest.
    result = "PASS" if passed else "INCOMPLETE_OR_FAILED"
    totals = ", ".join(
        f"{name} {count['passing_repetitions']}/{count['required_repetitions']} repeats "
        f"({count['attempted_repetitions']} attempted), "
        f"{count['passed_instances']}/{count['required_instances']} nodes"
        for name, count in counts.items()
    )
    message = f"MVP {mode} {result}: {totals}; reason={reason}; manifest_sha256={digest}"
    print(message, flush=True)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print(f"::{'notice' if passed else 'error'} title=MVP reliability repetition::{message}", flush=True)
        step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if step_summary:
            with Path(step_summary).open("a", encoding="utf-8") as stream:
                stream.write(f"## MVP reliability repetition\n\n{message}\n")
    return passed


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) == 4 and args[0] == "--worker":
        return worker(args[1], Path(args[2]), args[3])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--smoke", action="store_true", help="one repeat/group, not release evidence")
    parser.add_argument("--os", choices=("Linux", "Darwin", "Windows"))
    parser.add_argument("--machine", choices=("x86_64", "arm64", "AMD64"))
    parser.add_argument("--python", choices=("3.11", "3.12", "3.13", "3.14"))
    parsed = parser.parse_args(args)
    if not parsed.smoke and not (parsed.os and parsed.machine and parsed.python):
        parser.error("full repetition requires --os, --machine and --python")
    if not parsed.smoke and (parsed.os, parsed.machine) not in {
        ("Linux", "x86_64"), ("Darwin", "arm64"), ("Windows", "AMD64"),
    }:
        parser.error("unsupported OS/architecture combination")
    output = parsed.output.resolve()
    if output.is_relative_to(ROOT):
        parser.error("repetition evidence requires output outside the candidate checkout")
    mode = ("smoke-noncertifying" if parsed.smoke else
            "ci-full" if os.environ.get("GITHUB_ACTIONS") == "true" else "local-full-noncertifying")
    output.mkdir(parents=True, exist_ok=False)  # Never overwrite a previous result.
    groups = plan(parsed.smoke)
    write_json(output / "plan.json", {
        "run_budget_seconds": RUN_BUDGET_SECONDS,
        "groups": [
            {"group": group.name, "nodes": group.nodes, "repetitions": group.repetitions,
             "timeout_seconds": group.timeout}
            for group in groups
        ],
    })
    rows: list[dict] = []
    info: dict = {}
    deadline = time.monotonic() + RUN_BUDGET_SECONDS
    reason = "incomplete"
    before = None
    try:
        info = environment()
        write_json(output / "environment.json", info)
        print_environment(info)
        before = snapshot()
        write_json(output / "source-before.json", before)
        if not validate_environment(info, parsed.os, parsed.machine, parsed.python):
            reason = "environment-mismatch"
        elif before["revision"] != info["revision"] or (not parsed.smoke and not before["clean"]):
            reason = "candidate-checkout-not-clean"
        else:
            # Fail-closed on first incomplete/failed repetition. No retries which
            # could hide failures; do not start more subprocesses after a timeout.
            reason = "pass"
            for group in groups:
                for index in range(1, group.repetitions + 1):
                    left = int(deadline - time.monotonic())
                    if left < 1:
                        reason = "overall-watchdog-budget-exhausted"
                        break
                    row = repeat(replace(group, timeout=min(group.timeout, left)), index, output, before["source_sha256"])
                    rows.append(row)
                    write_json(output / "progress.json", rows)
                    if not row["pass"]:
                        reason = row["reason"]
                        break
                if reason != "pass":
                    break
    except KeyboardInterrupt:
        reason = "interrupted"
    except (OSError, subprocess.SubprocessError, ValueError, TypeError) as exc:
        reason = "runner-error"
        write_json(output / "runner-error.json", {"type": type(exc).__name__})
    finally:
        if before is not None:
            try:
                after = snapshot()
                write_json(output / "source-after.json", after)
                if after != before:
                    write_json(output / "source-changed.json", {"reason_before_check": reason})
                    reason = "candidate-provenance-changed"
            except (OSError, subprocess.SubprocessError, ValueError, TypeError) as exc:
                write_json(output / "source-after-error.json", {"type": type(exc).__name__, "reason_before_check": reason})
                reason = "candidate-provenance-unconfirmed"
    return 0 if summarize(output, groups, rows, mode, info, reason) else 1


if __name__ == "__main__":
    raise SystemExit(main())
