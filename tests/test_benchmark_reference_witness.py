"""In-memory P1 fixtures. No process, host, clock, traffic or file access."""
from __future__ import annotations

from copy import deepcopy

import pytest

from benchmarks.reference_witness import Replay, validate_attempt

NS = 10**9
ATTEMPT_ID = "a" * 32
ORDER = ["unmanaged", "protected", "uvicorn", "bounded"]
# Logical seconds relative to setup. Origin 10, measure 70, stop 250.
STEPS = (
    ("prepare", "supervisor", 0),
    ("app_launch", "application", 1),
    ("generator_launch", "generator", 2),
    ("ready", "application", 3),
    ("verified", "generator", 4),
    ("release", "supervisor", 5),
    ("warmup", "generator", 10),
    ("workers", "supervisor", 69),
    ("measure", "generator", 70),
    ("stop", "generator", 250),
    ("drain", "supervisor", 370),
    ("close", "application", 371),
    ("app_exit", "supervisor", 372),
    ("generator_exit", "supervisor", 373),
    ("cleanup", "supervisor", 374),
    ("seal", "supervisor", 375),
)


def pins(position):
    base = position * 1000
    roles = {
        role: dict(pid=base + i, process_sha256=f"{base + i:064x}", inventory_sha256=f"{500 + i:064x}")
        for i, role in enumerate(("application", "generator", "supervisor"))
    }
    proofs = {event: f"{base + i + 10:064x}" for i, (event, _, _) in enumerate(STEPS)}
    proofs["abort"] = f"{base + 50:064x}"
    return dict(schema_version=1, attempt_id=ATTEMPT_ID, trial_id=f"{base + 1:032x}",
                trial_sha256=f"{base + 5:064x}", boot_id="b" * 32, port=41000 + position,
                prepare_ns=base * NS, origin_ns=(base + 10) * NS, teardown_ns=(base + 380) * NS,
                seal_ns=(base + 390) * NS, roles=roles, proofs=proofs)


def witnesses(block, expected, position, steps=STEPS):
    trial = expected[position - 1]
    sequence = dict.fromkeys(trial["roles"], 0)
    for event, role, offset in steps:
        sequence[role] += 1
        yield dict(schema_version=1, block_sha256=block["block_sha256"],
                   trace_sha256=block["trace_sha256"], position=position, mode=ORDER[position - 1],
                   **{k: trial[k] for k in ("attempt_id", "trial_id", "trial_sha256", "port", "boot_id")},
                   event=event, role=role, sequence=sequence[role],
                   at_ns=trial["prepare_ns"] + offset * NS, **trial["roles"][role],
                   proof_sha256=trial["proofs"][event], reason=None)


@pytest.fixture()
def attempt():
    block = dict(schema_version=1, block_id="primary-H-0.7R-rep-01", modes=ORDER.copy(),
                 block_sha256="c" * 64, trace_sha256="d" * 64, duration_s=180)
    expected = [pins(i) for i in range(1, 5)]
    rows = [row for i in range(1, 5) for row in witnesses(block, expected, i)]
    return block, rows, expected, rows[-1]["at_ns"]


def test_every_prefix_and_exact_completion(attempt):
    block, rows, expected, now = attempt
    before = deepcopy(attempt)
    for index, row in enumerate(rows):
        result = validate_attempt(block, rows[:index], expected, row["at_ns"])
        assert result == Replay("INCOMPLETE", index // 16, rows[index - 1]["event"] if index else None,
                                ("missing " + row["event"],), "UNKNOWN", row["event"])
    assert validate_attempt(block, rows, expected, now) == Replay(
        "RECORDED_PENDING_REVIEW", 4, "seal", (), "RECORDED", None)
    assert attempt == before


@pytest.mark.parametrize("index,field,value", [
    (0, "schema_version", True), (0, "block_sha256", "f" * 64), (0, "trace_sha256", "f" * 64),
    (0, "position", 1.0), (1, "inventory_sha256", "0" * 64), (1, "process_sha256", "e" * 64),
    (2, "pid", 1000), (2, "role", "application"), (2, "proof_sha256", None),
    (3, "trial_sha256", "e" * 64), (3, "trial_id", "0" * 32), (3, "attempt_id", "0" * 32),
    (4, "boot_id", "a" * 32), (4, "port", 41002), (4, "sequence", 1), (4, "event", "ready"),
    (5, "reason", "unknown"), (7, "proof_sha256", "0" * 64), (7, "at_ns", True),
    (9, "event", "offer"), (10, "extra", True), (11, "reason", "owned_work"),
    (14, "proof_sha256", "0" * 64), (15, "reason", "trace_loss"), (16, "mode", "bounded"),
    (34, "position", 1), (60, "sequence", 12),
])
def test_mismatch_never_advances(attempt, index, field, value):
    _, rows, _, _ = attempt
    rows[index][field] = value
    result = validate_attempt(*attempt)
    assert result.sealed_positions == index // 16
    assert result.last_phase == (rows[index - 1]["event"] if index else None)
    assert result.status == ("BLOCKED" if index % 16 < 6 else "INVALID")
    assert result.cleanup == "UNKNOWN" and result.reasons and result.next_phase is None


@pytest.mark.parametrize("index", range(len(STEPS)))
def test_no_skipped_phase_or_missing_role(attempt, index):
    _, rows, _, _ = attempt
    del rows[index]
    assert validate_attempt(*attempt).sealed_positions == 0


@pytest.mark.parametrize("index,offset_ns", [
    (1, -1), (4, 2 * NS), (5, 10 * NS), (6, 10 * NS - 1), (6, 10 * NS + 1),
    (7, 70 * NS), (8, 70 * NS - 1), (9, 250 * NS + 1), (9, 250 * NS - 1),
    (10, 370 * NS + 1), (14, 380 * NS + 1), (15, 390 * NS + 1),
])
def test_logical_windows(attempt, index, offset_ns):
    _, rows, expected, _ = attempt
    rows[index]["at_ns"] = expected[0]["prepare_ns"] + offset_ns
    assert validate_attempt(*attempt).sealed_positions == 0


def test_expired_prefix_and_future_event(attempt):
    block, rows, expected, _ = attempt
    origin = expected[0]["origin_ns"]
    result = validate_attempt(block, rows[:5], expected, origin)
    assert result == Replay("BLOCKED", 0, "verified", ("expired release",), "UNKNOWN", None)
    assert validate_attempt(block, rows, expected, origin - 1).last_phase == "release"
    assert validate_attempt(block, rows[:10], expected, origin + 360 * NS + 1).status == "INVALID"


@pytest.mark.parametrize("key,value", [
    ("boot_id", "c" * 32), ("trial_id", pins(1)["trial_id"]),
    ("trial_sha256", pins(1)["trial_sha256"]), ("roles", pins(1)["roles"]),
    ("proofs", pins(1)["proofs"]), ("origin_ns", True), ("prepare_ns", 1000 * NS),
    ("seal_ns", 2**63), ("teardown_ns", 2370 * NS), ("port", 65536), ("unexpected", None),
])
def test_invalid_operator_pins_checked_before_replay(attempt, key, value):
    attempt[2][1][key] = value
    assert validate_attempt(*attempt).last_phase is None


def test_changed_attempt_id_rejected_before_replay(attempt):
    block, rows, expected, now = attempt
    expected[1]["attempt_id"] = "e" * 32
    assert validate_attempt(block, rows, expected, now) == Replay(
        "BLOCKED", 0, None, ("attempt_id",), "UNKNOWN", None)


@pytest.mark.parametrize("index", range(4))
def test_trial_id_cannot_reuse_attempt_id(attempt, index):
    block, rows, expected, now = attempt
    expected[index]["trial_id"] = ATTEMPT_ID
    assert validate_attempt(block, rows, expected, now) == Replay(
        "BLOCKED", 0, None, ("reused identity or proof",), "UNKNOWN", None)


def test_pinned_runtime_cannot_be_replaced_by_generator_evidence(attempt):
    _, rows, expected, _ = attempt
    rows[1]["inventory_sha256"] = expected[0]["roles"]["generator"]["inventory_sha256"]
    assert validate_attempt(*attempt).reasons == ("inventory_sha256",)
    expected[0]["roles"]["generator"]["pid"] = 1000
    assert validate_attempt(*attempt).last_phase is None


@pytest.mark.parametrize("change", [
    lambda b, r, e: b.update(modes=ORDER[::-1]), lambda b, r, e: b.update(modes=ORDER * 2),
    lambda b, r, e: b.update(duration_s=180.0), lambda b, r, e: b.update(block_id="smoke"),
    lambda b, r, e: b.update(trace_sha256="A" * 64), lambda b, r, e: r.append(r[-1]),
    lambda b, r, e: r[0].pop("proof_sha256"), lambda b, r, e: r.__setitem__(0, []),
    lambda b, r, e: e.pop(), lambda b, r, e: e[0]["proofs"].pop("workers"),
])
def test_bounded_exact_shapes(attempt, change):
    change(*attempt[:3])
    assert validate_attempt(*attempt).last_phase is None


@pytest.mark.parametrize("reason", [
    "runtime_mismatch", "affinity_overlap", "hidden_ancestors", "readiness_failed",
    "placement_drift", "worker_coverage", "cap", "cutoff", "transport", "terminal_gap",
    "trace_loss", "generator_gap", "owned_work", "leftover_children", "forced_cleanup",
    "unexpected_exit", "timeout", "unknown",
])
def test_abort_stops_immediately_then_requires_cleanup_without_continuation(attempt, reason):
    block, rows, expected, now = attempt
    steps = STEPS[:7] + (("abort", "supervisor", 18),) + tuple(
        (event, role, offset - 232) for event, role, offset in STEPS[9:15])
    aborted = list(witnesses(block, expected, 2, steps))
    aborted[7]["reason"] = reason
    prefix = rows[:16] + aborted
    result = validate_attempt(block, prefix, expected, now)
    assert result == Replay("INVALID", 1, "cleanup", (reason,), "RECORDED", None)
    for stop in range(8, len(aborted)):
        partial = validate_attempt(block, rows[:16] + aborted[:stop], expected, aborted[stop]["at_ns"])
        assert partial.cleanup == "UNKNOWN" and partial.next_phase == aborted[stop]["event"]
    continued = validate_attempt(block, prefix + rows[32:], expected, now)
    assert continued.reasons == (reason, "continuation after abort")
    assert continued.sealed_positions == 1 and continued.last_phase == "cleanup"
    aborted[9]["at_ns"] += 1
    assert validate_attempt(block, prefix, expected, now).cleanup == "UNKNOWN"


@pytest.mark.parametrize("reason,status", [
    ("runtime_mismatch", "BLOCKED"), ("affinity_overlap", "BLOCKED"),
    ("hidden_ancestors", "BLOCKED"), ("readiness_failed", "BLOCKED"),
    ("placement_drift", "BLOCKED"), ("worker_coverage", "INVALID"),
    ("cap", "INVALID"), ("cutoff", "INVALID"), ("transport", "INVALID"),
    ("terminal_gap", "INVALID"), ("trace_loss", "INVALID"), ("generator_gap", "INVALID"),
    ("owned_work", "INVALID"), ("unknown", "INVALID"),
    ("forced_cleanup", "INVALID"), ("timeout", "INVALID"),
    ("unexpected_exit", "INVALID"), ("leftover_children", "INVALID"),
])
def test_early_abort_only_started_role_exits(attempt, reason, status):
    block, later_rows, expected, now = attempt
    steps = STEPS[:2] + (("abort", "supervisor", 2), ("close", "application", 3),
                         ("app_exit", "supervisor", 4), ("cleanup", "supervisor", 5))
    rows = list(witnesses(block, expected, 1, steps))
    rows[2]["reason"] = reason
    assert validate_attempt(block, rows, expected, now) == Replay(
        status, 0, "cleanup", (reason,), "RECORDED", None)
    assert validate_attempt(block, rows[:3], expected, rows[3]["at_ns"]) == Replay(
        status, 0, "abort", (reason, "missing close"), "UNKNOWN", "close")
    continued = validate_attempt(block, rows + later_rows[16:], expected, now)
    assert continued.sealed_positions == 0
    assert continued.reasons == (reason, "continuation after abort")


def test_expired_or_late_close_after_early_abort_is_invalid(attempt):
    block, _, expected, _ = attempt
    steps = STEPS[:2] + (("abort", "supervisor", 2), ("close", "application", 132))
    rows = list(witnesses(block, expected, 1, steps))
    rows[2]["reason"] = "readiness_failed"
    deadline = rows[3]["at_ns"]
    assert validate_attempt(block, rows[:3], expected, deadline) == Replay(
        "BLOCKED", 0, "abort", ("readiness_failed", "missing close"), "UNKNOWN", "close")
    assert validate_attempt(block, rows, expected, deadline).last_phase == "close"
    rows[3]["at_ns"] += 1
    invalid = Replay("INVALID", 0, "abort", ("readiness_failed", "expired close"), "UNKNOWN", None)
    assert validate_attempt(block, rows[:3], expected, deadline + 1) == invalid
    assert validate_attempt(block, rows, expected, deadline + 1) == invalid


def test_failed_cleanup_after_early_abort_is_invalid(attempt):
    block, _, expected, now = attempt
    steps = STEPS[:2] + (("abort", "supervisor", 2), ("close", "application", 3),
                         ("app_exit", "supervisor", 4), ("cleanup", "supervisor", 5))
    rows = list(witnesses(block, expected, 1, steps))
    rows[2]["reason"] = "readiness_failed"
    rows[-1]["proof_sha256"] = "e" * 64
    assert validate_attempt(block, rows, expected, now) == Replay(
        "INVALID", 0, "app_exit", ("readiness_failed", "proof_sha256"), "UNKNOWN", None)
    assert validate_attempt(block, rows[:-1], expected, now) == Replay(
        "INVALID", 0, "app_exit", ("readiness_failed", "expired cleanup"), "UNKNOWN", None)


def test_abort_after_stop_never_restarts_the_drain_budget(attempt):
    block, _, expected, now = attempt
    steps = STEPS[:10] + (("abort", "supervisor", 300),) + STEPS[10:15]
    rows = list(witnesses(block, expected, 1, steps))
    rows[10]["reason"] = "owned_work"
    assert validate_attempt(block, rows, expected, now).cleanup == "RECORDED"
    rows[11]["at_ns"] += 1
    assert validate_attempt(block, rows, expected, now) == Replay(
        "INVALID", 0, "abort", ("owned_work", "expired drain"), "UNKNOWN", None)


def test_late_contradiction_cannot_reuse_prior_cleanup(attempt):
    block, _, expected, now = attempt
    steps = STEPS[:15] + (("abort", "supervisor", 375),)
    rows = list(witnesses(block, expected, 1, steps))
    rows[-1]["reason"] = "leftover_children"
    assert validate_attempt(block, rows, expected, now) == Replay(
        "INVALID", 0, "cleanup", ("leftover_children", "abort after cleanup"), "UNKNOWN", None)


def test_duplicate_readiness_and_old_observation(attempt):
    block, rows, expected, now = attempt
    assert validate_attempt(block, rows[:4] + rows[3:16], expected, now).last_phase == "ready"
    rows[19]["proof_sha256"] = rows[3]["proof_sha256"]
    assert validate_attempt(*attempt).sealed_positions == 1


@pytest.mark.parametrize("clock", [True, -1, 1.0, None, 2**63])
def test_clock_must_be_a_bounded_integer(attempt, clock):
    assert validate_attempt(*attempt[:3], clock).last_phase is None
