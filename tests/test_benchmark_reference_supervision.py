"""Bind a real offline materialization to a synthetic witness replay."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
import os

import pytest

from benchmarks import matrix, reference_block, reference_supervision as supervision, reference_witness
from test_benchmark_reference_block import HEAD, evidence  # noqa: F401 (pytest fixture)
from test_benchmark_reference_witness import ATTEMPT_ID, NS, STEPS, pins, witnesses

pytestmark = pytest.mark.skipif(os.name != "posix", reason="reference materializer fixture requires POSIX")


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(row):
    return matrix.json_bytes(row)


def trial_digest(request, block, position, trial, duration):
    end = trial["origin_ns"] + (60 + duration) * NS
    return digest(encode(dict(
        schema_version=1, request_sha256=digest(encode(request)),
        attempt_id=trial["attempt_id"], trial_id=trial["trial_id"], boot_id=trial["boot_id"],
        position=position, mode=block["modes"][position - 1], block_id=block["block_id"],
        block_sha256=block["block_sha256"], trace_sha256=block["trace_sha256"],
        prepare_ns=trial["prepare_ns"], origin_ns=trial["origin_ns"], end_ns=end,
        drain_ns=end + 120 * NS, teardown_ns=trial["teardown_ns"], seal_ns=trial["seal_ns"],
    )))


def bundle_bytes(bundle):
    return encode({"schema_version": 1, "trials": bundle})


def schedule(request, block, duration):
    trials = [pins(i) for i in range(1, 5)]
    delta = duration - 180
    for position, trial in enumerate(trials, 1):
        start = (1000 + (position - 1) * (391 + delta)) * NS
        trial.update(prepare_ns=start, origin_ns=start + 10 * NS,
                     teardown_ns=start + (380 + delta) * NS, seal_ns=start + (390 + delta) * NS)
        trial["trial_sha256"] = trial_digest(request, block, position, trial, duration)
    steps = tuple((event, role, offset + (delta if offset >= 250 else 0))
                  for event, role, offset in STEPS)
    records = [dict(row, mode=block["modes"][i - 1]) for i in range(1, 5)
               for row in witnesses(block, trials, i, steps)]
    return trials, records


@pytest.fixture
def frozen(evidence):
    plan_dir, workloads, rates, output, plan, _ = evidence
    block = reference_block.materialize(plan_dir, workloads, rates, output)
    files = {path.relative_to(output).as_posix(): path.read_bytes() for path in output.rglob("*.json")}
    row, = [row for row in plan["blocks"] if row["id"] == reference_block.BLOCK_ID]
    projection = dict(schema_version=1, block_id=block["block_id"], block_sha256=digest(files["block.json"]),
                      trace_sha256=block["trace_sha256"], modes=row["mode_order"],
                      duration_s=row["measurement_seconds"])
    request = dict(schema_version=1, candidate_git_head=HEAD, attempt_id=ATTEMPT_ID, boot_id="b" * 32,
                   block_sha256=projection["block_sha256"], index_sha256=digest(files["sha256.json"]),
                   wheel_sha256="d" * 64, role_inventory_sha256={
                       role: value["inventory_sha256"] for role, value in pins(1)["roles"].items()
                   }, setup_budget_ns=11 * NS, teardown_budget_ns=11 * NS,
                   verification_budget_ns=11 * NS, storage_budget_bytes=2**30, file_budget_bytes=2**26,
                   **{f"{key}_sha256": f"{i:064x}" for i, key in enumerate(
                       ("environment", "calibration", "scope", "observation", "ownership", "cleanup"), 1)})
    return files, request, projection


def replay(files, request, trials, records, now, *, external=None):
    request_raw = encode(request) if type(request) is dict else request
    bundle_raw = bundle_bytes(trials) if type(trials) is list else trials
    if external is None:
        external = supervision.Pins(digest(request_raw), digest(bundle_raw), HEAD, ATTEMPT_ID, "b" * 32)
    return supervision.replay_sealed_attempt(files, request_raw, bundle_raw, external, records, now)


def test_real_materializer_binds_all_four_witness_windows(frozen):
    files, request, projection = frozen
    assert projection["duration_s"] == 1429
    assert len(files["trace.json"]) == 2_877_103
    sources = json.loads(files["block.json"])["candidate_source_hashes"]
    assert "benchmarks/reference_supervision.py" in sources
    trials, records = schedule(request, projection, 1429)
    before = deepcopy((files, request, trials, records))
    now = records[-1]["at_ns"]
    result = replay(files, request, trials, records, now)
    assert result == reference_witness.Replay("RECORDED_PENDING_REVIEW", 4, "seal", (), "RECORDED", None)
    assert result == reference_witness.validate_attempt(projection, records, trials, now)
    assert (files, request, trials, records) == before


def test_real_block_refuses_180_second_setup_and_witnesses(frozen):
    files, request, projection = frozen
    old_trials, old_records = schedule(request, projection, 180)
    result = replay(files, request, old_trials, old_records, old_records[-1]["at_ns"])
    assert result == reference_witness.Replay("BLOCKED", 0, None, ("teardown budget",), "UNKNOWN", None)
    trials, records = schedule(request, projection, 1429)
    legacy_stop = records[:9] + [dict(records[9], at_ns=old_records[9]["at_ns"])]
    rejected = replay(files, request, trials, legacy_stop, records[-1]["at_ns"])
    assert rejected == reference_witness.Replay("INVALID", 0, "measure", ("early stop",), "UNKNOWN", None)


@pytest.fixture
def no_replay(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("binding failure entered witness replay")

    monkeypatch.setattr(reference_witness, "validate_attempt", unexpected)


def blocked(result, reason):
    assert result == reference_witness.Replay("BLOCKED", 0, None, (reason,), "UNKNOWN", None)


def reindex(files, request):
    files["sha256.json"] = encode({name: digest(raw) for name, raw in files.items() if name != "sha256.json"})
    request.update(block_sha256=digest(files["block.json"]), index_sha256=digest(files["sha256.json"]))


def edit_json(files, name, update):
    row = json.loads(files[name])
    update(row)
    files[name] = encode(row)


def resolve_plan(files, request, update):
    edit_json(files, "plan.json", update)
    files["plan-sha256.json"] = encode({"plan.json": digest(files["plan.json"])})
    edit_json(files, "block.json", lambda row: row.update(plan_sha256=digest(files["plan.json"]),
                                                         plan_index_sha256=digest(files["plan-sha256.json"])))
    reindex(files, request)


def external_pins(request, trials):
    return supervision.Pins(digest(encode(request)), digest(bundle_bytes(trials)), HEAD, ATTEMPT_ID, "b" * 32)


def test_stale_independent_pins_after_reindexing(frozen, no_replay):
    files, request, projection = frozen
    trials, _ = schedule(request, projection, 1429)
    external = external_pins(request, trials)
    files["trace.json"] += b"\n"
    edit_json(files, "block.json", lambda row: row.update(trace_sha256=digest(files["trace.json"])))
    reindex(files, request)
    blocked(replay(files, request, trials, [], 0, external=external), "request pin mismatch")
    changed_trials = deepcopy(trials)
    changed_trials[0]["port"] += 1
    blocked(replay(files, request, changed_trials, [], 0, external=external_pins(request, trials)),
            "expected trials pin mismatch")
    request["index_sha256"] = "e" * 64
    blocked(replay(files, request, trials, [], 0), "sealed index pin mismatch")


@pytest.mark.parametrize(("action", "reason"), [
    (lambda files: files.pop("trace.json"), "sealed file inventory"),
    (lambda files: files.update({"more.json": b"{}\n"}), "sealed file inventory"),
    (lambda files: files.update({"trace.json": b""}), "sealed file size"),
    (lambda files: files.update({"trace.json": bytearray(files["trace.json"])}), "sealed file size"),
    (lambda files: files.update({"trace.json": b"wrong"}), "sealed file digest mismatch"),
])
def test_sealed_bytes_fail_closed(frozen, no_replay, action, reason):
    files, request, _ = frozen
    action(files)
    blocked(replay(files, request, [], [], 0), reason)


@pytest.mark.parametrize(("field", "value", "reason"), [
    ("schema_version", True, "request identity"), ("candidate_git_head", "e" * 40, "request identity"),
    ("attempt_id", "e" * 32, "request identity"), ("boot_id", "e" * 32, "request identity"),
    ("setup_budget_ns", False, "request budgets"), ("setup_budget_ns", 1.0, "request budgets"),
    ("verification_budget_ns", 0, "request budgets"), ("storage_budget_bytes", 0, "request budgets"),
    ("file_budget_bytes", 2**31, "request budgets"), ("wheel_sha256", "A" * 64, "request digests"),
    ("extension", "present", "request fields"),
])
def test_request_fields_fail_closed(frozen, no_replay, field, value, reason):
    files, request, _ = frozen
    request[field] = value
    blocked(replay(files, request, [], [], 0), reason)


@pytest.mark.parametrize(("raw", "reason"), [
    (b'{"key":0,"key":1}', "duplicate JSON key"), (b'{"key":NaN}', "nonfinite JSON number"),
    (b'{"key":1e999}', "nonfinite JSON number"), (b'{"key":9223372036854775808}', "JSON integer range"),
    (b'{"key":' + b'[' * 32 + b'0' + b']' * 32 + b'}', "JSON nesting limit"),
    (b'{"key":"\xff"}', "invalid JSON"), (b'{}', "noncanonical JSON"),
])
def test_bounded_json_for_both_pin_documents(frozen, no_replay, raw, reason):
    files, request, _ = frozen
    blocked(replay(files, raw, [], [], 0), reason)
    blocked(replay(files, request, raw, [], 0), reason)


def test_size_gates_before_hashing(frozen, no_replay, monkeypatch):
    files, request, projection = frozen
    trials, _ = schedule(request, projection, 1429)
    assert supervision._PIN_LIMIT == 64 * 1024
    assert supervision._METADATA_LIMIT == 2 * 1024 * 1024
    assert supervision._TRACE_LIMIT == 32 * 1024 * 1024
    original = supervision._sha
    hashed = []

    def track(raw):
        hashed.append(len(raw))
        return original(raw)

    monkeypatch.setattr(supervision, "_sha", track)
    blocked(replay(files, b" " * (supervision._PIN_LIMIT + 1), trials, [], 0), "pin document size")
    blocked(replay(files, request, b" " * (supervision._PIN_LIMIT + 1), [], 0), "pin document size")
    assert hashed == []
    blocked(replay(files, b" " * supervision._PIN_LIMIT, trials, [], 0), "invalid JSON")
    assert hashed[0] == supervision._PIN_LIMIT
    for name, limit in (("trace.json", supervision._TRACE_LIMIT), ("block.json", supervision._METADATA_LIMIT)):
        for extra, expected in ((0, "sealed file digest mismatch"), (1, "sealed file size")):
            hashed.clear()
            altered = files | {name: b" " * (limit + extra)}
            blocked(replay(altered, request, trials, [], 0), expected)
            assert (limit in hashed) == (extra == 0)


def test_duplicate_target_across_all_plan_rows(frozen, no_replay):
    files, request, projection = frozen
    def duplicate(plan):
        assert plan["block_counts"] == {"BLOCKED_RUNNER_LIMIT": 173, "PLANNED_NOT_AUTHORIZED": 37}
        blocked_row = next(row for row in plan["blocks"] if row["status"] == "BLOCKED_RUNNER_LIMIT")
        blocked_row["id"] = projection["block_id"]

    resolve_plan(files, request, duplicate)
    blocked(replay(files, request, [], [], 0), "unique selected row required")


@pytest.mark.parametrize(("field", "value", "reason"), [
    ("policy_off", True, "selected plan row"), ("abandonment", True, "selected plan row"),
    ("cap", True, "selected plan row"), ("measurement_seconds", 180, "selected measurement duration"),
    ("mode_order", ["bounded", "protected", "uvicorn", "unmanaged"], "blocked run descriptors"),
    ("offered_counts", {"total": True}, "selected offered counts"),
])
def test_reindexed_selected_plan_metadata(frozen, no_replay, field, value, reason):
    files, request, projection = frozen
    def update(plan):
        row, = [row for row in plan["blocks"] if row["id"] == projection["block_id"]]
        row[field] = value

    resolve_plan(files, request, update)
    blocked(replay(files, request, [], [], 0), reason)


@pytest.mark.parametrize(("name", "update", "reason"), [
    ("plan-sha256.json", lambda row: row.update({"plan.json": "e" * 64}), "embedded plan index"),
    ("block.json", lambda row: row.update(executed=True), "sealed block metadata"),
    ("block.json", lambda row: row.update(environment_controls_verified=0), "sealed block metadata"),
    ("block.json", lambda row: row.update(roadmap_sha256="e" * 64), "sealed block metadata"),
    ("block.json", lambda row: row["candidate_source_hashes"].clear(), "sealed block metadata"),
    ("block.json", lambda row: row["calibration"].update(rate_multiplier=1.0), "selected calibration provenance"),
    ("calibration-inputs/workload/workloads.json", lambda row: row.update(seed=123), "calibration snapshot digest"),
    ("calibration-inputs/rates/sha256.json", lambda row: row.update({"rates.json": "e" * 64}),
     "calibration snapshot digest"),
])
def test_reindexed_sealed_metadata(frozen, no_replay, name, update, reason):
    files, request, _ = frozen
    edit_json(files, name, update)
    reindex(files, request)
    blocked(replay(files, request, [], [], 0), reason)


def test_reindexed_mismatched_calibration_copy(frozen, no_replay):
    files, request, _ = frozen
    rates = "calibration-inputs/rates/"
    edit_json(files, rates + "input-workloads.json", lambda row: row.update(seed=123))
    edit_json(files, rates + "sha256.json", lambda row: row.update(
        {"input-workloads.json": digest(files[rates + "input-workloads.json"])}))
    reindex(files, request)
    blocked(replay(files, request, [], [], 0), "calibration workload copies")


@pytest.mark.parametrize(("change", "reason"), [
    (lambda trials: [trial.update(boot_id="e" * 32) for trial in trials], "trial identity"),
    (lambda trials: [trial.update(attempt_id="e" * 32) for trial in trials], "trial identity"),
    (lambda trials: trials[0]["roles"]["application"].update(inventory_sha256="a" * 64),
     "trial role inventory mismatch"),
    (lambda trials: trials[0]["roles"]["generator"].update(inventory_sha256=
        trials[0]["roles"]["application"]["inventory_sha256"]), "trial role inventory mismatch"),
    (lambda trials: trials[0].update(origin_ns=trials[0]["origin_ns"] + 1), "trial header digest mismatch"),
    (lambda trials: trials.reverse(), "adjacent trial deadlines"),
    (lambda trials: trials[0].update(schema_version=True), "trial pins: schema_version"),
    (lambda trials: trials[0].update(prepare_ns=False), "trial deadline range"),
    (lambda trials: trials.pop(), "four trial profiles"),
])
def test_trial_binding_before_replay(frozen, no_replay, change, reason):
    files, request, projection = frozen
    trials, _ = schedule(request, projection, 1429)
    change(trials)
    blocked(replay(files, request, trials, [], 0), reason)


def test_last_profile_header_is_bound_to_position_and_mode(frozen, no_replay):
    files, request, projection = frozen
    trials, _ = schedule(request, projection, 1429)
    trials[3]["trial_sha256"] = trial_digest(request, projection, 1, trials[3], 1429)
    blocked(replay(files, request, trials, [], 0), "trial header digest mismatch")


@pytest.mark.parametrize(("change", "reason"), [
    (lambda rows: rows[0].update(origin_ns=rows[0]["prepare_ns"]), "setup budget"),
    (lambda rows: rows[0].update(origin_ns=rows[0]["prepare_ns"] + 11 * NS + 1), "setup budget"),
    (lambda rows: rows[0].update(teardown_ns=rows[0]["origin_ns"] + 1609 * NS), "teardown budget"),
    (lambda rows: rows[0].update(teardown_ns=rows[0]["origin_ns"] + 1620 * NS + 1), "teardown budget"),
    (lambda rows: rows[0].update(seal_ns=rows[0]["teardown_ns"]), "verification budget"),
    (lambda rows: rows[0].update(seal_ns=rows[0]["teardown_ns"] + 11 * NS + 1), "verification budget"),
    (lambda rows: rows[1].update(prepare_ns=rows[0]["seal_ns"]), "adjacent trial deadlines"),
    (lambda rows: rows[-1].update(origin_ns=2**63 - 1), "derived trial deadline overflow"),
    (lambda rows: rows[-1].update(seal_ns=2**63), "JSON integer range"),
])
def test_trial_timing_rejects_outside_boundaries(frozen, no_replay, change, reason):
    files, request, projection = frozen
    trials, _ = schedule(request, projection, 1429)
    change(trials)
    blocked(replay(files, request, trials, [], 0), reason)


@pytest.mark.parametrize("name", ["setup_budget_ns", "teardown_budget_ns", "verification_budget_ns"])
def test_each_time_budget_allows_equality(frozen, name):
    files, request, projection = frozen
    request[name] = 10 * NS
    trials, records = schedule(request, projection, 1429)
    assert replay(files, request, trials, records, records[-1]["at_ns"]).sealed_positions == 4


def test_total_span_at_and_above_limit(frozen):
    files, request, projection = frozen
    trials, _ = schedule(request, projection, 1429)
    limit = 4 * (11 + 60 + 1429 + 120 + 11 + 11) * NS
    slack = limit - (trials[-1]["seal_ns"] - trials[0]["prepare_ns"])
    for move in (slack, 1):
        for field in ("prepare_ns", "origin_ns", "teardown_ns", "seal_ns"):
            trials[-1][field] += move
        trials[-1]["trial_sha256"] = trial_digest(request, projection, 4, trials[-1], 1429)
        result = replay(files, request, trials, [], trials[0]["prepare_ns"])
        if move == slack:
            assert result.status == "INCOMPLETE"
        else:
            blocked(result, "attempt span budget")
    request["setup_budget_ns"] = 2**63 - 1
    blocked(replay(files, request, trials, [], 0), "position span overflow")


def test_abort_and_continuation_preserve_replay_results(frozen):
    files, request, projection = frozen
    trials, records = schedule(request, projection, 1429)
    early_abort = STEPS[:2] + (("abort", "supervisor", 2), ("close", "application", 3),
                               ("app_exit", "supervisor", 4), ("cleanup", "supervisor", 5))
    aborted = [dict(row, mode=projection["modes"][1]) for row in witnesses(projection, trials, 2, early_abort)]
    aborted[2]["reason"] = "readiness_failed"
    prefix = records[:16] + aborted[:3]
    result = replay(files, request, trials, prefix, aborted[3]["at_ns"])
    assert result == reference_witness.Replay("BLOCKED", 1, "abort", ("readiness_failed", "missing close"),
                                               "UNKNOWN", "close")
    complete = records[:16] + aborted
    result = replay(files, request, trials, complete, records[-1]["at_ns"])
    assert result == reference_witness.Replay("BLOCKED", 1, "cleanup", ("readiness_failed",), "RECORDED", None)
    result = replay(files, request, trials, complete + records[32:], records[-1]["at_ns"])
    assert result == reference_witness.Replay("INVALID", 1, "cleanup", ("readiness_failed", "continuation after abort"),
                                               "UNKNOWN", None)


def test_pure_replay_with_filesystem_and_clock_unavailable(frozen, monkeypatch):
    import builtins
    import io
    from pathlib import Path
    import time

    files, request, projection = frozen
    trials, records = schedule(request, projection, 1429)
    def unexpected(*args, **kwargs):
        pytest.fail("pure replay attempted an external effect")

    with monkeypatch.context() as guard:
        guard.setattr(builtins, "open", unexpected)
        guard.setattr(io, "open", unexpected)
        guard.setattr(os, "open", unexpected)
        guard.setattr(os, "stat", unexpected)
        guard.setattr(Path, "resolve", unexpected)
        guard.setattr(time, "monotonic_ns", unexpected)
        result = replay(files, request, trials, records, records[-1]["at_ns"])
    assert result.sealed_positions == 4
