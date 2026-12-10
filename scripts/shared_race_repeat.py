"""Repeat frozen C06-related deterministic fixtures in fresh pytest processes.

This is local deterministic-ordering evidence, not a C06 or P2-G certificate.
Guard/lane/registration tests use fake boundaries; reconnect tests additionally
exercise a real durable owner with controlled RPC and fake executor. No live
network, process failure, deployment or physical-resource claims are made.
"""
from __future__ import annotations

import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

if __package__:
    from . import mvp_repeat as evidence
else:
    import mvp_repeat as evidence

ROOT = Path(__file__).resolve().parents[1]
REPETITIONS = 100
REPEAT_TIMEOUT_SECONDS = 60
RUN_BUDGET_SECONDS = 20 * 60

# Freeze parameter identities, not merely function names or a -k selection.
NODES = (
    "tests/unit/test_shared_guard.py::test_claim_wait_overlap_full_q_forces_nowait_and_terminal_join",
    "tests/unit/test_shared_guard.py::test_fifo_no_reuse_until_terminal_ack_and_physical_join",
    "tests/unit/test_shared_guard.py::test_exact_owner_apply_deadline_and_no_wait_exception[False-0]",
    "tests/unit/test_shared_guard.py::test_exact_owner_apply_deadline_and_no_wait_exception[False-1]",
    "tests/unit/test_shared_guard.py::test_exact_owner_apply_deadline_and_no_wait_exception[True-0]",
    "tests/unit/test_shared_guard.py::test_exact_owner_apply_deadline_and_no_wait_exception[True-1]",
    "tests/unit/test_shared_guard.py::test_cancel_preclaim_late_grant_no_submit_until_settled",
    "tests/unit/test_shared_guard.py::test_unavailable_closes_gate_no_fallback_and_joins_before_cancel",
    "tests/unit/test_shared_guard.py::test_unconfirmed_join_never_reclaims_even_terminal_ack",
    "tests/unit/test_shared_guard.py::test_queue_disarmed_at_application_not_control_take[0]",
    "tests/unit/test_shared_guard.py::test_queue_disarmed_at_application_not_control_take[1]",
    "tests/unit/test_shared_guard.py::test_cancel_pending_control_command_uses_lock_proof",
    "tests/unit/test_shared_guard.py::test_cancel_after_handoff_then_retire_and_retry_identical_complete",
    "tests/unit/test_shared_guard.py::test_ambiguous_backend_future_only_settles_after_generation_join",
    "tests/unit/test_shared_guard.py::test_cross_lane_fence_disarms_all_preclaims",
    "tests/unit/test_shared_guard.py::test_unproven_backend_shutdown_never_completes_grant",
    "tests/unit/test_shared_guard.py::test_queue_poll_and_restart_disarms_other_claims",
    "tests/unit/test_shared_guard.py::test_zero_response_and_explicit_no_pair_no_rpc",
    "tests/unit/test_shared_guard.py::test_ambiguous_submit_ack_drops_payload_without_retirement[True]",
    "tests/unit/test_shared_guard.py::test_ambiguous_submit_ack_drops_payload_without_retirement[False]",
    "tests/unit/test_shared_guard.py::test_unproven_shutdown_applies_owner_response_deadline[False]",
    "tests/unit/test_shared_guard.py::test_unproven_shutdown_applies_owner_response_deadline[True]",
    "tests/unit/test_shared_guard.py::test_late_accepted_ack_drops_payload_only_after_control_returns",
    "tests/unit/test_shared_reconnect.py::test_restart_reconciles_running_queued_and_all_idle_lanes",
    "tests/unit/test_shared_reconnect.py::test_lost_grant_cancel_complete_and_idle_read_join",
    "tests/unit/test_shared_reconnect.py::test_recovery_permanent_stop_and_close_waits_for_scan[fence]",
    "tests/unit/test_shared_reconnect.py::test_recovery_permanent_stop_and_close_waits_for_scan[close]",
    "tests/unit/test_shared_reconnect.py::test_recovery_permanent_stop_and_close_waits_for_scan[bad_history]",
    "tests/unit/test_shared_reconnect.py::test_recovery_permanent_stop_and_close_waits_for_scan[bad_identity]",
    "tests/unit/test_shared_reconnect.py::test_recovery_permanent_stop_and_close_waits_for_scan[unjoined]",
    "tests/unit/test_shared_reconnect.py::test_retirement_during_scan_invalidates_lane_and_prioritizes_settlement",
    "tests/unit/test_shared_reconnect.py::test_runtime_status_uncertainty_invalidates_late_scan_receipt",
    "tests/unit/test_shared_lane.py::test_queue_grant_one_shot_retire_and_join_before_reuse",
    "tests/unit/test_shared_lane.py::test_unseen_never_releases_and_late_grant_after_abandon",
    "tests/unit/test_shared_lane.py::test_seal_unsent_identity_while_fenced_and_terminal_highwater",
    "tests/unit/test_shared_lane.py::test_terminal_without_grant_allows_reuse[row0]",
    "tests/unit/test_shared_lane.py::test_terminal_without_grant_allows_reuse[row1]",
    "tests/unit/test_shared_lane.py::test_terminal_without_grant_allows_reuse[row2]",
    "tests/unit/test_shared_lane.py::test_unseen_with_exact_previous_terminal_and_immutable_wait",
    "tests/unit/test_shared_lane.py::test_monotone_uncertainty_and_late_active_reply_after_fence",
    "tests/unit/test_shared_lane.py::test_current_read_cannot_erase_or_incompatibly_replace_queued[row0-prior0]",
    "tests/unit/test_shared_lane.py::test_current_read_cannot_erase_or_incompatibly_replace_queued[row1-None]",
    "tests/unit/test_shared_lane.py::test_current_read_cannot_erase_or_incompatibly_replace_queued[row2-None]",
    "tests/unit/test_shared_lane.py::test_current_read_cannot_erase_or_incompatibly_replace_queued[row3-None]",
    "tests/unit/test_shared_lane.py::test_current_read_cannot_erase_or_incompatibly_replace_queued[row4-None]",
    "tests/unit/test_shared_lane.py::test_unretired_grant_cannot_be_released_by_current_read[row0-ACTIVE]",
    "tests/unit/test_shared_lane.py::test_unretired_grant_cannot_be_released_by_current_read[row1-CLOSED]",
    "tests/unit/test_shared_lane.py::test_unretired_grant_cannot_be_released_by_current_read[row2-ACTIVE]",
    "tests/unit/test_shared_lane.py::test_unretired_grant_cannot_be_released_by_current_read[row3-ACTIVE]",
    "tests/unit/test_shared_lane.py::test_reason_fixed_on_lost_reply_and_read_reconciles_exact_reason",
    "tests/unit/test_shared_lane.py::test_current_identity_mismatch_fails_closed[domain_id-00000000000000000000000000000000]",
    "tests/unit/test_shared_lane.py::test_current_identity_mismatch_fails_closed[boot_nonce-00000000000000000000000000000000]",
    "tests/unit/test_shared_lane.py::test_current_identity_mismatch_fails_closed[slot_id-other]",
    "tests/unit/test_shared_lane.py::test_current_identity_mismatch_fails_closed[generation-5]",
    "tests/unit/test_shared_lane.py::test_current_identity_mismatch_fails_closed[lane-2]",
    "tests/unit/test_shared_lane.py::test_current_identity_mismatch_fails_closed[seq-2]",
    "tests/unit/test_shared_lane.py::test_current_conflict_is_not_terminal_proof[STALE]",
    "tests/unit/test_shared_lane.py::test_current_conflict_is_not_terminal_proof[CONFLICT]",
    "tests/unit/test_shared_lane.py::test_transient_reply_neither_releases_nor_permanently_fails[UNAVAILABLE]",
    "tests/unit/test_shared_lane.py::test_transient_reply_neither_releases_nor_permanently_fails[RATE_LIMITED]",
    "tests/unit/test_shared_lane.py::test_idle_reconciliation_checks_exact_previous_row",
    "tests/unit/test_shared_lane.py::test_current_unseen_checks_previous_row",
    "tests/unit/test_shared_lane.py::test_exhaustion_does_not_wrap",
    "tests/unit/test_shared_lane.py::test_allocate_validates_wait_without_consuming_identity[-1]",
    "tests/unit/test_shared_lane.py::test_allocate_validates_wait_without_consuming_identity[30001]",
    "tests/unit/test_shared_lane.py::test_allocate_validates_wait_without_consuming_identity[True]",
    "tests/unit/test_shared_lane.py::test_one_record_retained_across_many_sequences",
    "tests/unit/test_shared_lane.py::test_delayed_callback_same_sequence_cannot_roll_back_current_history",
    "tests/unit/test_shared_lane.py::test_local_abandon_before_grant_application_never_rearms",
    "tests/unit/test_shared_lane.py::test_existing_authorization_survives_fence_but_needs_real_proof",
    "tests/unit/test_shared_lane.py::test_uncertain_grant_does_not_regress_on_current_active_read",
    "tests/unit/test_shared_lane.py::test_cancel_after_queue_commits_matching_terminal",
    "tests/unit/test_shared_lane.py::test_no_acquire_issued_cannot_authorize_grant",
    "tests/unit/test_shared_lane.py::test_client_settled_without_complete_attempt_retains_proof_and_claim",
    "tests/unit/test_shared_registration_driver.py::test_joined_registration_and_close_need_both_receipt_and_join",
    "tests/unit/test_shared_registration_driver.py::test_lost_register_exact_status_recovery_then_close",
    "tests/unit/test_shared_registration_driver.py::test_ambiguous_register_during_shutdown_retries_exact_cas",
    "tests/unit/test_shared_registration_driver.py::test_unavailable_initial_status_never_registers",
    "tests/unit/test_shared_registration_driver.py::test_status_unavailable_after_register_can_only_reconcile_for_cleanup",
    "tests/unit/test_shared_registration_driver.py::test_close_before_register_does_not_wait_for_startup_to_join",
    "tests/unit/test_shared_registration_driver.py::test_exact_close_retry_and_late_reply_cannot_substitute_for_join",
    "tests/unit/test_shared_registration_driver.py::test_close_refuses_to_send_without_both_local_proofs[False-True]",
    "tests/unit/test_shared_registration_driver.py::test_close_refuses_to_send_without_both_local_proofs[True-False]",
    "tests/unit/test_shared_registration_driver.py::test_close_refuses_to_send_without_both_local_proofs[False-False]",
    "tests/unit/test_shared_registration_driver.py::test_unconfirmed_join_is_permanent_even_with_matching_response[status]",
    "tests/unit/test_shared_registration_driver.py::test_unconfirmed_join_is_permanent_even_with_matching_response[register]",
    "tests/unit/test_shared_registration_driver.py::test_unconfirmed_join_is_permanent_even_with_matching_response[close]",
    "tests/unit/test_shared_registration_driver.py::test_startup_late_receipt_never_succeeds_and_join_is_not_deadline",
    "tests/unit/test_shared_registration_driver.py::test_timely_registration_receipt_with_late_cleanup_fails_startup",
    "tests/unit/test_shared_registration_driver.py::test_mismatched_registration_status_never_adopts",
    "tests/unit/test_shared_registration_driver.py::test_mismatched_close_remains_unresolved",
    "tests/unit/test_shared_registration_driver.py::test_owner_deadline_fires_without_response_and_never_releases_attempt",
    "tests/unit/test_shared_registration_driver.py::test_cancelled_start_awaiter_leaves_register_owned",
    "tests/unit/test_shared_registration_driver.py::test_late_close_receipt_is_not_ack_even_if_cleanup_joins",
)


def candidate_snapshot() -> dict:
    """Prove actual bytes against the exact index tree, including staged runs.

    A staged-tree run allows a new runner to be exercised prior to committing
    it. It is never represented as a clean HEAD run. No unstaged/untracked
    input, including ignored Python import shadows, may enter the evidence.
    """
    snapshot = evidence.snapshot()
    tree = evidence.git("write-tree").decode().strip()
    blobs = {}
    for item in evidence.git("ls-tree", "-r", "-z", tree).split(b"\0"):
        if item:
            meta, name = item.decode("utf-8").split("\t", 1)
            mode, kind, blob = meta.split()
            if kind != "blob" or mode not in {"100644", "100755"}:
                raise ValueError("nonregular candidate input")
            blobs[name] = blob
    names = sorted(snapshot["inputs"])
    if any("\n" in name or "\r" in name for name in names):
        raise ValueError("unsupported candidate path")
    matches_index = set(names) == set(blobs) and (
        evidence.git("hash-object", "--stdin-paths",
                     input_data=("\n".join(names) + "\n").encode()).decode().splitlines()
        == [blobs[name] for name in names]
    )
    matches_index = matches_index and all(
        snapshot["inputs"].get(name) == digest
        for name, digest in snapshot["source_files"].items()
    )
    return snapshot | {"candidate_tree": tree, "matches_index": matches_index}


def worker(report: Path, source_hash: str, index: int, attempt_id: str) -> int:
    plugin = evidence.RecordPlugin(report, NODES)
    # An existing record can never stand in for this worker.
    with report.open("x", encoding="utf-8"):
        pass
    try:
        before = evidence.origin_proof()
        plugin.emit("source-before", proof=before, index=index, attempt_id=attempt_id)
        if not evidence.valid_origin(before, source_hash):
            return 4
        os.environ.pop("PYTEST_ADDOPTS", None)
        os.environ.pop("PYTEST_PLUGINS", None)
        os.environ["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
        import pytest

        code = int(pytest.main([
            "-q", "-ra", "--color=no", "-p", "pytest_asyncio.plugin",
            "-c", str(ROOT / "pyproject.toml"), "--confcutdir", str(ROOT),
            *NODES,
        ], plugins=[plugin]))
        after = evidence.origin_proof()
        plugin.emit("source-after", proof=after, index=index, attempt_id=attempt_id)
        return code if evidence.valid_origin(after, source_hash) else 4
    except (AttributeError, OSError, ImportError, ValueError) as exc:
        plugin.emit("source-error", error=type(exc).__name__)
        return 4


def verify_report(report: Path, exit_code: int, source_hash: str,
                  index: int, attempt_id: str) -> tuple[bool, int, str]:
    """Require actual collection and one ordered passing phase triple/node."""
    verdict, count, reason = evidence.verify(report, NODES, exit_code, source_hash)
    if not verdict:
        return False, count, reason
    try:
        events = [json.loads(line) for line in report.read_text(encoding="utf-8").splitlines()]
        expected = ["source-before", "collection", *(
            "phase" for _ in range(3 * len(NODES))
        ), "session_end", "source-after"]
        if [event["event"] for event in events] != expected:
            return False, 0, "event-order-mismatch"
        for event in (events[0], events[-1]):
            if event["index"] != index or event["attempt_id"] != attempt_id:
                return False, 0, "attempt-identity-mismatch"
        if [(event["node"], event["when"]) for event in events[2:-2]] != [
            (node, phase) for node in NODES for phase in ("setup", "call", "teardown")
        ]:
            return False, 0, "phase-order-mismatch"
    except (OSError, UnicodeError, ValueError, KeyError, TypeError):
        return False, 0, "missing-or-invalid-report"
    return True, len(NODES), "pass"


def repeat(index: int, output: Path, source_hash: str, timeout: int) -> dict:
    prefix = f"c06-{index:03d}"
    log_path = output / f"{prefix}.log"
    report = output / f"{prefix}.jsonl"
    attempt_id = secrets.token_hex(16)
    command = [sys.executable, str(Path(__file__).resolve()), "--worker",
               str(report), source_hash, str(index), attempt_id]
    row = {
        "index": index, "attempt_id": attempt_id, "timeout_seconds": timeout,
        "log": log_path.name, "report": report.name, "command": command,
    }
    start = time.monotonic()

    def result(passed: bool, count: int, reason: str, code: int | None) -> dict:
        return row | {
            "pass": passed, "passed": count, "reason": reason, "exit_code": code,
            "elapsed_seconds": time.monotonic() - start,
            "report_sha256": sha256(report.read_bytes()).hexdigest() if report.is_file() else None,
        }

    with log_path.open("xb") as log, tempfile.TemporaryDirectory(prefix="shared-race-pycache-") as cache:
        env = os.environ.copy()
        env.pop("PYTHONHOME", None)
        env.update(PYTHONPATH=str(ROOT / "src"), PYTHONPYCACHEPREFIX=cache,
                   PYTHONDONTWRITEBYTECODE="1", PYTEST_DISABLE_PLUGIN_AUTOLOAD="1")
        options = ({"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
                   if os.name == "nt" else {"start_new_session": True})
        try:
            proc = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log,
                                    stderr=subprocess.STDOUT, **options)
        except OSError as exc:
            log.write(f"worker launch failed: {type(exc).__name__}\n".encode())
            return result(False, 0, "worker-launch-failed", None)
        try:
            code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            log.write(b"watchdog timeout: guard cleanup UNCONFIRMED\n")
            evidence.kill_timed_out(proc, log)
            return result(False, 0, "watchdog-timeout", proc.returncode)
        except BaseException:
            evidence.kill_timed_out(proc, log)
            raise
    passed, count, reason = verify_report(report, code, source_hash, index, attempt_id)
    return result(passed, count, reason, code)


def verify_rows(output: Path, rows: list[dict], source_hash: str,
                required: int) -> tuple[bool, Counter]:
    """Re-read raw records; don't accept row totals or duplicated attempts."""
    counts: Counter[str] = Counter()
    ids = set()
    for index, row in enumerate(rows, 1):
        prefix = f"c06-{index:03d}"
        if (row["index"] != index or row["attempt_id"] in ids
                or row["report"] != f"{prefix}.jsonl" or row["log"] != f"{prefix}.log"
                or row["pass"] is not True or row["passed"] != len(NODES)):
            return False, counts
        ids.add(row["attempt_id"])
        report = output / row["report"]
        log = output / row["log"]
        if (not report.is_file() or not log.is_file() or not log.stat().st_size
                or sha256(report.read_bytes()).hexdigest() != row["report_sha256"]
                or not verify_report(report, row["exit_code"], source_hash,
                                     index, row["attempt_id"])[0]):
            return False, counts
        counts.update(NODES)
    return len(rows) == required and all(counts[node] == required for node in NODES), counts


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) == 5 and args[0] == "--worker":
        return worker(Path(args[1]), args[2], int(args[3]), args[4])
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true", help="one repetition, not full evidence")
    parser.add_argument("--staged", action="store_true",
                        help="explicitly permit a byte-verified staged candidate tree (not a committed candidate)")
    parsed = parser.parse_args(args)
    output = parsed.output.resolve()
    if output.is_relative_to(ROOT):
        parser.error("output must be outside candidate checkout")
    output.mkdir(parents=True, exist_ok=False)
    required = 1 if parsed.smoke else REPETITIONS
    evidence.write_json(output / "plan.json", {
        "nodes": NODES, "repetitions_per_node": required, "full_repetitions_per_node": REPETITIONS,
        "repeat_timeout_seconds": REPEAT_TIMEOUT_SECONDS, "run_budget_seconds": RUN_BUDGET_SECONDS,
        "scope": "selected local deterministic fixtures; not full C06/P2-G coverage",
        "allow_staged_tree": parsed.staged,
    })
    rows: list[dict] = []
    counts: Counter[str] = Counter()
    info: dict = {}
    before = None
    deadline = time.monotonic() + RUN_BUDGET_SECONDS
    reason = "incomplete"
    try:
        info = evidence.environment()
        evidence.write_json(output / "environment.json", info)
        before = candidate_snapshot()
        evidence.write_json(output / "source-before.json", before)
        if not evidence.validate_environment(info, None, None, None):
            reason = "environment-mismatch"
        elif (before["revision"] != info["revision"] or not before["matches_index"]
              or (not before["clean"] and not parsed.staged)):
            reason = "candidate-provenance-mismatch"
        elif len(NODES) != len(set(NODES)) or not NODES:
            reason = "invalid-plan"
        else:
            reason = "pass"
            for index in range(1, required + 1):
                left = int(deadline - time.monotonic())
                if left < 1:
                    reason = "overall-watchdog-budget-exhausted"
                    break
                row = repeat(index, output, before["source_sha256"],
                             min(REPEAT_TIMEOUT_SECONDS, left))
                rows.append(row)
                evidence.write_json(output / "progress.json", rows)
                if not row["pass"]:
                    reason = row["reason"]
                    break
            valid, counts = verify_rows(output, rows, before["source_sha256"], required)
            if not valid and reason == "pass":
                reason = "raw-evidence-incomplete-or-invalid"
    except KeyboardInterrupt:
        reason = "interrupted"
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError) as exc:
        reason = "runner-error"
        evidence.write_json(output / "runner-error.json", {"type": type(exc).__name__})
    finally:
        if before is not None:
            try:
                after = candidate_snapshot()
                evidence.write_json(output / "source-after.json", after)
                if before != after:
                    reason = "candidate-provenance-changed"
            except (OSError, subprocess.SubprocessError, ValueError, TypeError):
                reason = "candidate-provenance-unconfirmed"
    passed = reason == "pass" and all(counts[node] == required for node in NODES)
    summary = {
        "passed": passed, "reason": reason,
        "mode": "smoke-noncertifying" if parsed.smoke else "local-full-noncertifying",
        "full_selected_repetitions_passed": passed and not parsed.smoke,
        "candidate_tree": before["candidate_tree"] if before else None,
        "committed_candidate": bool(before and before["clean"]),
        "environment": info, "required_repetitions_per_node": required,
        "attempted_repetitions": len(rows),
        "node_counts": {node: counts[node] for node in NODES},
        "required_instances": required * len(NODES),
        "passed_instances": sum(counts.values()),
        "rows": rows,
    }
    evidence.write_json(output / "summary.json", summary)
    manifest_hash = evidence.manifest(output)
    print(f"C06 selected deterministic fixtures: {summary['passed_instances']}/"
          f"{summary['required_instances']} verified instances; {reason}; "
          f"mode={summary['mode']}; manifest_sha256={manifest_hash}", flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
