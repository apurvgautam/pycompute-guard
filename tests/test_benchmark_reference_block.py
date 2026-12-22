"""Offline reconstruction using synthetic observations and no launched roles."""
from collections import Counter
from dataclasses import asdict, replace
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import socket
import subprocess
import sys

import pytest

from benchmarks import calibrate as c, inputs, matrix, reference_block as rb, run

pytestmark = pytest.mark.skipif(os.name != "posix", reason="reference block materialization requires POSIX")

HEAD = "d9dba04939380837bf1e0826968cd910ca4ce2a9"
SEED = 3457
NS = 1_000_000_000


def _records(path, rows):
    path.write_bytes(b"".join((json.dumps(row, sort_keys=True) + "\n").encode() for row in rows))


def _rate_trial(directory, profile, items, order, measured_count, start_ns):
    directory.mkdir(parents=True)
    warm_start = start_ns + NS
    measure_start = warm_start + 60 * NS
    measure_end = measure_start + 180 * NS
    pids = [101, 102, 103]
    rows = []
    submitted = retired = 0
    counts = Counter()

    def submit(at):
        nonlocal submitted
        rows.append({"event": "submit", "id": submitted,
                     "class": c.class_for(profile, submitted, order), "submitted_ns": at})
        submitted += 1

    def complete(at, phase):
        nonlocal retired
        name = c.class_for(profile, retired, order)
        rows.append({"event": "complete", "id": retired, "class": name, "received_ns": at,
                     "phase": phase, "pid": pids[retired % 3], "started_ns": at - 10,
                     "finished_ns": at - 1, "cpu_ns": 8, "checksum": items[name].expected})
        retired += 1
        if phase == "measure":
            counts[name] += 1

    for _ in range(9):
        submit(start_ns)
    for start, count, phase in ((warm_start, 3, "warmup"), (measure_start, measured_count, "measure"),
                                (measure_end, 9, "drain")):
        for index in range(count):
            at = start + index * 1000
            complete(at, phase)
            if phase != "drain":
                submit(at)
    _records(directory / "calls.jsonl", rows)
    summary = c.rate_summary(counts, 180 * NS)
    c.write_json(directory / "summary.json", {
        **summary, "profile": profile, "slots": 3, "queue": 6, "peak_outstanding": 9,
        "submitted": submitted, "retired": retired,
        "warmup_start_ns": warm_start, "measurement_start_ns": measure_start,
        "measurement_end_ns": measure_end, "trial_end_ns": measure_end + NS,
        "warm_worker_pids": pids, "all_worker_pids": pids,
        "phase_completions": {"warmup": 3, "measure": measured_count, "drain": 9},
        "valid": True, "invalid_reasons": [],
    })
    return summary


def _stage_manifest(stage, settings, sources):
    return {
        "schema_version": 1, "stage": stage, "purpose": "calibration candidate; environment not certified",
        "reference_certified": False, "started_unix": 1., "command": [sys.executable, "-m",
            "benchmarks.calibrate", stage], "settings": settings, "start_method": "spawn",
        "python": sys.version, "platform": platform.platform(), "machine": platform.machine(),
        "cpu_logical": os.cpu_count(), "process_affinity": (
            [0] if stage == "workload" else sorted(os.sched_getaffinity(0))
        ),
        "host_memory_bytes": None, "git_head": HEAD, "git_status": "", "dependencies": {},
        "source_hashes": sources, "thread_environment": c.THREAD_ENV,
        "environment_controls_verified": False,
    }


def _make_stages(directory, sources):
    work = directory / "workload"
    rates = directory / "rates"
    work.mkdir()
    rates.mkdir()
    items = {name: c.spec(name, 100_000) for name in c.TARGET_MS}
    first = random.Random(SEED).choice(("short", "long"))
    order = [first, "long" if first == "short" else "short"]
    rows = []
    start = 0
    for name, item in items.items():
        ns = c.TARGET_MS[name] * 1_000_000
        for batch, count in (("pilot-0", 3), ("final", c.SAMPLES)):
            for index in range(count):
                rows.append({"profile": name, "batch": batch, "index": index, **asdict(item),
                             "pid": 3, "checksum": item.expected, "cpu_ns": ns,
                             "submitted_ns": start, "started_ns": start,
                             "finished_ns": start + ns, "received_ns": start + ns})
                start += ns
    _records(work / "cpu-samples.jsonl", rows)
    workload = {"schema_version": 1, "valid": True, "invalid_reasons": [], "smoke": False,
                "reference_certified": False, "workload_source_sha256": sources["benchmarks/workload.py"],
                "seed": SEED, "payload_byte": 7, "mixed_alternating_order": order, "worker_pids": [3],
                "profiles": {name: asdict(item) | {"target_cpu_ms": c.TARGET_MS[name],
                             "median_cpu_ms": float(c.TARGET_MS[name]), "samples": c.SAMPLES}
                             for name, item in items.items()}}
    c.write_json(work / "workloads.json", workload)
    c.write_json(work / "workload-result.json", workload)
    c.write_json(work / "manifest.json", _stage_manifest("workload", {
        "seed": SEED, "samples": c.SAMPLES, "target_ms": c.TARGET_MS,
        "target_relative_tolerance": c.TARGET_RELATIVE_TOLERANCE}, sources))
    c.hash_evidence(work)
    for name in ("workloads.json", "manifest.json", "sha256.json"):
        (rates / f"input-{name}").write_bytes((work / name).read_bytes())
    profiles = {}
    trial_start = 0
    for profile in c.PROFILES:
        for number in range(1, c.REPETITIONS + 1):
            summary = _rate_trial(rates / profile / f"run-{number}", profile, items, order,
                                  180 if profile == "primary" else 4, trial_start)
            trial_start += 242 * NS
        rate = summary["correct_completions_per_second"]
        profiles[profile] = {"run_rates": [rate] * c.REPETITIONS, "valid": True,
                             "median_saturated_rate": rate, "median_rate_by_class": {
                                 name: result["correct_completions_per_second"]
                                 for name, result in summary["per_class"].items()}}
    report = {"schema_version": 1, "valid": True, "invalid_reasons": [], "smoke": False,
              "reference_certified": False, "deployment": "native", "envelope": "primary",
              "slots": 3, "queue": 6, "profiles": profiles}
    c.write_json(rates / "rates.json", report)
    c.write_json(rates / "rates-result.json", report)
    c.write_json(rates / "manifest.json", _stage_manifest("rates", {
        "deployment": "native", "envelope": "primary", "slots": 3, "queue": 6,
        "warmup_seconds": 60., "measurement_seconds": 180., "repetitions": c.REPETITIONS,
        "max_calls_per_run": c.MAX_CALLS_PER_RUN, "frozen_input": str(work / "workloads.json"),
    }, sources))
    c.hash_evidence(rates)
    return work / "workloads.json", rates / "rates.json"


@pytest.fixture
def evidence(tmp_path, monkeypatch):
    tmp_path = tmp_path.resolve()
    sources = matrix.source_hashes()
    monkeypatch.setattr(matrix, "source_hashes", lambda: sources)
    monkeypatch.setattr(rb.metadata, "distributions", lambda: [])
    monkeypatch.setattr(platform, "platform", lambda: "Synthetic-Offline")
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: {0, 1, 2, 3}, raising=False)
    monkeypatch.chdir(matrix.ROOT)
    calls = []

    def git(args, *, cwd, text):
        assert cwd == matrix.ROOT and text
        calls.append(args)
        assert args in (
            ["git", "rev-parse", "HEAD"],
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "rev-parse", "HEAD"],
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "status", "--porcelain",
             "--untracked-files=all", "--ignore-submodules=none"],
        )
        return HEAD if args[-1] == "HEAD" else ""

    def unexpected(*args, **kwargs):
        pytest.fail("offline materialization attempted to start a process or open a socket")

    monkeypatch.setattr(subprocess, "check_output", git)
    monkeypatch.setattr(subprocess, "Popen", unexpected)
    monkeypatch.setattr(socket, "socket", unexpected)
    monkeypatch.setattr(c, "pool", unexpected)
    workloads, rates = _make_stages(tmp_path, {k: v for k, v in sources.items() if k.startswith("benchmarks/")})
    frozen = inputs.load(workloads, rates, profile="primary", deployment="native", envelope="primary",
                         multiplier=1., smoke=False)
    plan_dir = tmp_path / "plan"
    plan_dir.mkdir()
    plan = matrix.build_plan(frozen, plan_dir, SEED)
    matrix.write_new(plan_dir / "plan.json", plan)
    c.hash_evidence(plan_dir)
    calls.clear()
    return plan_dir, workloads, rates, tmp_path / "block", plan, calls


def test_materialize_real_load_and_canonical_bytes(evidence):
    plan_dir, workloads, rates, output, plan, calls = evidence
    block = rb.materialize(plan_dir, workloads, rates, output)
    index = inputs.verify_index(output)
    assert calls[0][-1] == "--ignore-submodules=none"
    assert block["block_id"] == rb.BLOCK_ID
    assert block["calibration"]["reference_rate"] == 1
    assert plan["calibration"]["rate_multiplier"] == 1
    assert block["calibration"]["rate_multiplier"] == block["calibration"]["offered_rate"] == .7
    assert block["trace_sha256"] == index["trace.json"]
    assert block["plan_sha256"] == index["plan.json"]
    assert block["plan_index_sha256"] == index["plan-sha256.json"]
    assert block["arrival_count"] == 15_932
    assert block["runs"] == [
        {"position": i, "mode": mode, "status": "BLOCKED_NOT_RUN"}
        for i, mode in enumerate(("unmanaged", "protected", "uvicorn", "bounded"), 1)
    ]
    assert all(block[key] is False for key in ("executed", "reference_certified", "acceptance_authorized",
                                               "environment_controls_verified", "generator_isolation_verified"))
    assert (output.stat().st_mode & 0o077) == 0
    second = output.with_name("second")
    assert rb.materialize(plan_dir, workloads, rates, second) == block
    assert (second / "sha256.json").read_bytes() == (output / "sha256.json").read_bytes()
    with pytest.raises(ValueError, match="fresh output"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert inputs.verify_index(output) == index


@pytest.mark.parametrize("field,value", [
    ("status", "PLANNED_NOT_AUTHORIZED"),
    ("id", rb.BLOCK_ID),
    ("mode_order", ["protected"] * 4),
    ("cap", 513),
    ("seed", True),
    ("argv", ["/usr/bin/false", "--independent"]),
    ("policy_off", True),
])
def test_reindexed_edit_to_another_plan_row(evidence, field, value):
    plan_dir, workloads, rates, output, plan, _ = evidence
    row = next(row for row in plan["blocks"] if row["id"] == "short-H-0.25R-rep-01")
    row[field] = value
    c.write_json(plan_dir / "plan.json", plan)
    c.hash_evidence(plan_dir)
    with pytest.raises(ValueError, match="reconstructed"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize(("field", "new", "message"), [
    ("settings", {"deployment": "native"}, "mistyped evidence"),
    ("dependencies", {"foreign": "1"}, "producer/runtime"),
    ("command", ["/foreign", "-m", "benchmarks.calibrate", "rates"], "producer/runtime"),
    ("start_method", "fork", "producer/runtime"),
    ("git_head", "b" * 40, "producer/runtime"),
    ("git_status", " M benchmarks/calibrate.py", "producer/runtime"),
    ("source_hashes", {}, "missing workload source digest"),
    ("reference_certified", True, "rate manifest mismatch"),
    ("extension", {}, "mistyped evidence"),
])
def test_reindexed_foreign_calibration_stage(evidence, field, new, message):
    plan_dir, workloads, rates, output, plan, _ = evidence
    directory = rates.parent
    path = directory / "manifest.json"
    manifest = inputs.read_json(path)
    manifest[field] = new
    c.write_json(path, manifest)
    c.hash_evidence(directory)
    plan["calibration"]["rate_index_sha256"] = matrix.digest(directory / "sha256.json")
    c.write_json(plan_dir / "plan.json", plan)
    c.hash_evidence(plan_dir)
    with pytest.raises(ValueError, match=message):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize("variant", ["extra", "hardlink", "symlink", "fifo", "oversized", "traversal", "trial"])
def test_path_and_file_guards(evidence, variant):
    plan_dir, workloads, rates, output, _, _ = evidence
    calls = rates.parent / "primary" / "run-1" / "calls.jsonl"
    if variant == "extra":
        (rates.parent / "unexpected").mkdir()
    elif variant == "hardlink":
        os.link(calls, output.with_name("alias"))
    elif variant == "symlink":
        calls.rename(output.with_name("original"))
        calls.symlink_to(output.with_name("original"))
    elif variant == "fifo":
        calls.unlink()
        os.mkfifo(calls)
    elif variant == "oversized":
        with calls.open("r+b") as stream:
            stream.truncate(rb.CALLS_LIMIT + 1)
    elif variant == "traversal":
        workloads = workloads.parent / ".." / workloads.parent.name / workloads.name
    elif variant == "trial":
        output = plan_dir.with_name(plan_dir.name + "-trials")
    with pytest.raises(ValueError, match="unexpected evidence|bounded regular|traversal|overlaps"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize(("bad_data", "message"), [
    (b'{"a": 1, "a": 2}\n', "duplicate JSON key"),
    (b'{"a": 1e9999}\n', "nonfinite"),
    (b'{"id": true}\n', "mistyped"),
])
def test_malformed_calibration_jsonl(evidence, bad_data, message):
    plan_dir, workloads, rates, output, _, _ = evidence
    calls = rates.parent / "primary" / "run-1" / "calls.jsonl"
    calls.write_bytes(bad_data)
    c.hash_evidence(rates.parent)
    with pytest.raises(ValueError, match=message):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize(("variant", "message"), [
    ("reused-window", "invalid rate submission time"),
    ("backward-submit", "invalid rate submission time"),
    ("backward-completion", "invalid rate completion time"),
])
def test_reindexed_rate_timing(evidence, variant, message):
    plan_dir, workloads, rates, output, _, _ = evidence
    first = rates.parent / "short" / "run-1"
    second = rates.parent / "short" / "run-2"
    if variant == "reused-window":
        for name in ("calls.jsonl", "summary.json"):
            (second / name).write_bytes((first / name).read_bytes())
    else:
        calls = second / "calls.jsonl"
        rows = [json.loads(line) for line in calls.read_bytes().splitlines()]
        if variant == "backward-submit":
            submission = next(row for row in rows if row["event"] == "submit" and row["id"] == 9)
            submission["submitted_ns"] -= 1
        else:
            completions = [row for row in rows if row["event"] == "complete"]
            completions[2]["received_ns"] = completions[1]["received_ns"] - 1
        _records(calls, rows)
    c.hash_evidence(rates.parent)
    with pytest.raises(ValueError, match=message):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize(("variant", "message"), [
    ("reused-interval", "invalid workload observation timing"),
    ("missing-pilots", "incomplete workload pilot batches"),
    ("skipped-pilot", "invalid workload pilot or final sample order"),
])
def test_reindexed_workload_observations(evidence, variant, message):
    plan_dir, workloads, rates, output, _, _ = evidence
    samples = workloads.parent / "cpu-samples.jsonl"
    rows = [json.loads(line) for line in samples.read_bytes().splitlines()]
    if variant == "reused-interval":
        rows[4] = rows[3] | {"index": 1}
    elif variant == "missing-pilots":
        del rows[:3]
    else:
        for row in rows[:3]:
            row["batch"] = "pilot-1"
    _records(samples, rows)
    c.hash_evidence(workloads.parent)
    (rates.parent / "input-sha256.json").write_bytes(
        (workloads.parent / "sha256.json").read_bytes()
    )
    c.hash_evidence(rates.parent)
    with pytest.raises(ValueError, match=message):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


def _rebuild_reindexed_plan(plan_dir, workloads, rates, seed):
    frozen = inputs.load(workloads, rates, profile="primary", deployment="native", envelope="primary",
                         multiplier=1., smoke=False)
    (plan_dir / "plan.json").unlink()
    matrix.write_new(plan_dir / "plan.json", matrix.build_plan(frozen, plan_dir, seed))
    c.hash_evidence(plan_dir)


@pytest.mark.parametrize(("pilots", "message", "mixed_iterations"), [
    ([(100_000, 5), (200_000, 20), (100_000, 10)], None, False),
    ([(100_000, 5), (200_000, 20)] * 3, None, False),
    ([(100_000, 0.05), (20_000_000, 5)], "final workload iterations differ", False),
    ([(90_000, 10)], "invalid workload pilot iterations", False),
    ([(100_000, 5), (190_000, 10)], "invalid workload pilot iterations", False),
    ([(100_000, 10), (100_000, 10)], "unexpected workload pilot after selection", False),
    ([(100_000, 5)], "workload pilots ended before selection", False),
    ([(100_000, 5), (200_000, 10)], "final workload iterations differ", False),
    ([(100_000, 10)], "invalid workload pilot iterations", True),
])
def test_reindexed_pilot_selection(evidence, pilots, message, mixed_iterations):
    plan_dir, workloads, rates, output, plan, _ = evidence
    samples = workloads.parent / "cpu-samples.jsonl"
    rows = [json.loads(line) for line in samples.read_bytes().splitlines()]
    pilot_rows = []
    for batch, (iterations, cpu_ms) in enumerate(pilots):
        for index, factor in enumerate((1.5, 1, 0.9)):
            item = c.spec("short", iterations)
            if mixed_iterations and index == 1:
                item = c.spec("short", iterations + 1)
            ns = round(cpu_ms * factor * 1e6)
            pilot_rows.append(rows[index] | asdict(item) | {
                "batch": f"pilot-{batch}", "checksum": item.expected, "cpu_ns": ns,
            })
    rows = pilot_rows + rows[3:]
    start = 0
    for row in rows:
        end = start + row["cpu_ns"]
        row.update(submitted_ns=start, started_ns=start, finished_ns=end, received_ns=end)
        start = end
    _records(samples, rows)
    c.hash_evidence(workloads.parent)
    (rates.parent / "input-sha256.json").write_bytes(
        (workloads.parent / "sha256.json").read_bytes()
    )
    c.hash_evidence(rates.parent)
    _rebuild_reindexed_plan(plan_dir, workloads, rates, plan["seed"])
    if message is None:
        rb.materialize(plan_dir, workloads, rates, output)
        assert output.is_dir()
    else:
        with pytest.raises(ValueError, match=message):
            rb.materialize(plan_dir, workloads, rates, output)
        assert not output.exists()


def test_reindexed_rate_initial_refill(evidence):
    plan_dir, workloads, rates, output, plan, _ = evidence
    calls = rates.parent / "short" / "run-1" / "calls.jsonl"
    rows = [json.loads(line) for line in calls.read_bytes().splitlines()]
    late_submission = rows.pop(8)
    late_submission["submitted_ns"] = rows[8]["received_ns"]
    rows.insert(9, late_submission)
    _records(calls, rows)
    c.hash_evidence(rates.parent)
    _rebuild_reindexed_plan(plan_dir, workloads, rates, plan["seed"])
    with pytest.raises(ValueError, match="incomplete initial rate refill"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize(("variant", "message"), [
    ("warm-start", "invalid rate completion time"),
    ("short-refill", "incomplete rate refill before cutoff"),
    ("unordered-batch", "unordered rate completion batch"),
    ("batch-refill", None),
    ("cutoff-refill", None),
    ("unordered-drain", None),
])
def test_reindexed_rate_refill_and_completion_order(evidence, variant, message):
    plan_dir, workloads, rates, output, plan, _ = evidence
    directory = rates.parent / "short" / "run-1"
    calls = directory / "calls.jsonl"
    rows = [json.loads(line) for line in calls.read_bytes().splitlines()]
    first, submit_first, second, submit_second, third, submit_third = rows[9:15]
    if variant == "warm-start":
        first["received_ns"] += 1
        submit_first["submitted_ns"] += 1
    elif variant == "short-refill":
        submit_first["submitted_ns"] = second["received_ns"]
        submit_second["submitted_ns"] = third["received_ns"]
        rows[9:15] = [first, second, submit_first, third, submit_second, submit_third]
    elif variant in {"unordered-batch", "batch-refill"}:
        if variant == "unordered-batch":
            first["id"], second["id"] = second["id"], first["id"]
        submit_first["submitted_ns"] = second["received_ns"]
        rows[9:13] = [first, second, submit_first, submit_second]
    elif variant == "cutoff-refill":
        first, submit_first, second, submit_second = rows[-13:-9]
        submit_first["submitted_ns"] = second["received_ns"]
        rows[-13:-9] = [first, second, submit_first]
        assert rows[-1]["id"] == submit_second["id"]
        rows.pop()
        summary_path = directory / "summary.json"
        summary = json.loads(summary_path.read_bytes())
        summary["submitted"] -= 1
        summary["retired"] -= 1
        summary["phase_completions"]["drain"] -= 1
        c.write_json(summary_path, summary)
    else:
        rows[-9]["id"], rows[-8]["id"] = rows[-8]["id"], rows[-9]["id"]

    _records(calls, rows)
    c.hash_evidence(rates.parent)
    _rebuild_reindexed_plan(plan_dir, workloads, rates, plan["seed"])
    if message is None:
        rb.materialize(plan_dir, workloads, rates, output)
        assert output.is_dir()
    else:
        with pytest.raises(ValueError, match=message):
            rb.materialize(plan_dir, workloads, rates, output)
        assert not output.exists()


def test_initial_pin_rechecked_before_publish(evidence, monkeypatch):
    plan_dir, workloads, rates, output, _, _ = evidence
    original_trace = rb._trace

    def trace_then_drift(row, selected):
        trace = original_trace(row, selected)
        calls = rates.parent / "primary" / "run-1" / "calls.jsonl"
        calls.write_bytes(calls.read_bytes() + b"\n")
        c.hash_evidence(rates.parent)
        return trace

    monkeypatch.setattr(rb, "_trace", trace_then_drift)
    with pytest.raises(ValueError, match="calibration index changed"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


def test_reject_mutated_trace_and_reproduce_contract_fixture(evidence, monkeypatch):
    _, workloads, rates, _, _, _ = evidence
    frozen = inputs.load(workloads, rates, profile="primary", deployment="native", envelope="primary",
                         multiplier=.7, smoke=False)
    primary = replace(frozen, rate=21., inputs=frozen.inputs | {"primary": c.spec("primary", 20)})
    seed = matrix.balanced_seeds(SEED, "primary")[0]
    row = matrix.make_block(profile="primary", lane="H", multiplier=.7, abandonment=False,
                            policy_off=False, repetition=1, seed=seed, reference_rate=30.,
                            frozen=primary, output=Path("/unused"))
    trace = rb._trace(row, primary)
    assert seed == 181972167386493
    assert len(trace) == 7440
    assert hashlib.sha256(matrix.json_bytes(trace)).hexdigest() == (
        "e3edcb590ae7770695689699c77364784817940068eb2dde53cf9740d6fb1f81")
    real_trace = run.make_trace

    def changed(*args, **kwargs):
        arrivals = real_trace(*args, **kwargs)
        arrivals[0] = replace(arrivals[0], offset=arrivals[0].offset + 0.000001)
        return arrivals

    monkeypatch.setattr(run, "make_trace", changed)
    with pytest.raises(ValueError, match="invalid .* trace arrival"):
        rb._trace(row, primary)


@pytest.mark.parametrize("field,value", [
    ("calibration_smoke", True),
    ("seed", True),
    ("deployment", "compose"),
    ("acceptance_authorized", True),
])
def test_reject_unsupported_plan_before_calibration_load(evidence, monkeypatch, field, value):
    plan_dir, workloads, rates, output, plan, _ = evidence
    plan[field] = value
    c.write_json(plan_dir / "plan.json", plan)
    c.hash_evidence(plan_dir)

    def unexpected(*args, **kwargs):
        pytest.fail("unsupported plan reached the calibration loader")

    monkeypatch.setattr(inputs, "load", unexpected)
    with pytest.raises(ValueError, match="reference plan"):
        rb.materialize(plan_dir, workloads, rates, output)


def test_reindexed_affinity_mismatch_rejected(evidence, monkeypatch):
    plan_dir, workloads, rates, output, _, _ = evidence
    monkeypatch.setattr(os, "sched_getaffinity", lambda _pid: {0})
    with pytest.raises(ValueError, match="runtime environment mismatch"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert not output.exists()


@pytest.mark.parametrize("rate", [.5, 450])
def test_bounds_checked_before_trace_allocation(evidence, monkeypatch, rate):
    _, workloads, rates, _, _, _ = evidence
    frozen = inputs.load(workloads, rates, profile="primary", deployment="native", envelope="primary",
                         multiplier=.7, smoke=False)
    primary = replace(frozen, rate=rate)
    row = matrix.make_block(profile="primary", lane="H", multiplier=.7, abandonment=False,
                            policy_off=False, repetition=1, seed=1, reference_rate=rate / .7,
                            frozen=primary, output=Path("/unused"))
    row["offered_compute_per_second"] = rate

    def unexpected(*args, **kwargs):
        pytest.fail("unbounded row reached the trace allocator")

    monkeypatch.setattr(run, "make_trace", unexpected)
    with pytest.raises(ValueError, match="duration, counts or caps"):
        rb._trace(row, primary)


def test_exclusive_publication_preserves_existing_destination(evidence, monkeypatch):
    plan_dir, workloads, rates, output, _, _ = evidence
    trace = rb._trace

    def create_destination(row, selected):
        output.mkdir()
        (output / "owner").write_bytes(b"previous writer")
        return trace(row, selected)

    monkeypatch.setattr(rb, "_trace", create_destination)
    with pytest.raises(FileExistsError):
        rb.materialize(plan_dir, workloads, rates, output)
    assert sorted(path.name for path in output.iterdir()) == ["owner"]
    assert (output / "owner").read_bytes() == b"previous writer"


def test_interrupted_publication_has_no_final_index(evidence, monkeypatch):
    plan_dir, workloads, rates, output, _, _ = evidence
    write_new = matrix.write_new

    def interrupt(path, value):
        if path.name == "sha256.json":
            raise OSError("interrupted")
        write_new(path, value)

    monkeypatch.setattr(matrix, "write_new", interrupt)
    with pytest.raises(OSError, match="interrupted"):
        rb.materialize(plan_dir, workloads, rates, output)
    assert (output / "block.json").is_file()
    assert not (output / "sha256.json").exists()
    with pytest.raises(ValueError, match="fresh output"):
        rb.materialize(plan_dir, workloads, rates, output)
