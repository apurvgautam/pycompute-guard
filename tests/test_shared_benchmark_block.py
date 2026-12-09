"""Offline recipe contracts using explicitly invented calibration observations.

The synthetic evidence below exercises the real calibration reader, not a
worker, HTTP fixture, performance threshold or reference environment.
"""
from collections import Counter
from dataclasses import asdict
import json
from pathlib import Path
import random
import subprocess
import sys

import pytest

from benchmarks import calibrate as c, inputs, shared_block as block, shared_load as load, shared_matrix as matrix


def synthetic_calibration(base, deployment, envelope):
    work, rates = base / "workload", base / "rates"
    work.mkdir()
    rates.mkdir()
    specs = {name: c.spec(name, 10) for name in c.TARGET_MS}
    seed = 12
    first = random.Random(seed).choice(("short", "long"))
    order = [first, "long" if first == "short" else "short"]
    profiles = {}
    with (work / "cpu-samples.jsonl").open("w") as stream:
        for name, target in c.TARGET_MS.items():
            item = specs[name]
            cpu = target * 1_000_000
            for i in range(c.SAMPLES):
                c.write_row(stream, {"profile": name, "batch": "final", "index": i,
                    **asdict(item), "pid": 1, "submitted_ns": 0, "started_ns": 1,
                    "finished_ns": cpu + 1, "received_ns": cpu + 2, "cpu_ns": cpu,
                    "checksum": item.expected})
            profiles[name] = {**asdict(item), "target_cpu_ms": target,
                              "median_cpu_ms": target, "samples": c.SAMPLES}
    data = {"schema_version": 1, "smoke": False, "reference_certified": False, "valid": True,
            "invalid_reasons": [], "workload_source_sha256": c.sha(Path("benchmarks/workload.py")),
            "seed": seed, "payload_byte": 7, "profiles": profiles,
            "mixed_alternating_order": order, "worker_pids": [1]}
    for name in ("workloads.json", "workload-result.json"):
        c.write_json(work / name, data)
    c.write_json(work / "manifest.json", c.metadata("workload", False, seed=seed, samples=c.SAMPLES)
                 | {"purpose": "invented synthetic test observations"})
    c.hash_evidence(work)
    for name in ("workloads.json", "manifest.json", "sha256.json"):
        (rates / f"input-{name}").write_bytes((work / name).read_bytes())

    slots = 1 if envelope == "constrained" else 3
    cap = slots * 3
    c.write_json(rates / "manifest.json", c.metadata("rates", False, deployment=deployment,
                 envelope=envelope, slots=slots, queue=2 * slots, repetitions=c.REPETITIONS,
                 warmup_seconds=60., measurement_seconds=180.)
                 | {"purpose": "invented synthetic test observations"})
    # Invent a 2/s rate for every profile to exercise all the calibrated
    # readers with compact but complete evidence. Warm every PID and hit
    # the reference outstanding cap; never launch a workload process.
    start = 60_000_000_000
    end = start + 180_000_000_000
    profiles = {}
    for profile in c.PROFILES:
        for rep in range(1, c.REPETITIONS + 1):
            trial = rates / profile / f"run-{rep}"
            trial.mkdir(parents=True)
            counts = Counter()
            with (trial / "calls.jsonl").open("w") as stream:
                number = 0
                for batch in range(1 + 360 // cap):
                    sent = 0 if batch == 0 else start + (batch - 1) * 1_000_000_000
                    for i in range(cap):
                        name = c.class_for(profile, number + i, order)
                        c.write_row(stream, {"event": "submit", "id": number + i,
                                             "class": name, "submitted_ns": sent})
                    for i in range(cap):
                        name = c.class_for(profile, number + i, order)
                        began = sent + i // slots * 1_000_000 + 1
                        phase = "warmup" if batch == 0 else "measure"
                        c.write_row(stream, {"event": "complete", "id": number + i,
                            "class": name, "received_ns": began + 2, "phase": phase,
                            "pid": i % slots + 2, "started_ns": began, "finished_ns": began + 1,
                            "cpu_ns": 1, "checksum": specs[name].expected})
                        if phase == "measure":
                            counts[name] += 1
                    number += cap
            result = c.rate_summary(counts, end - start)
            pids = list(range(2, slots + 2))
            c.write_json(trial / "summary.json", {"profile": profile, "slots": slots, "queue": 2 * slots,
                "peak_outstanding": cap, "submitted": number, "retired": number,
                "measurement_start_ns": start, "measurement_end_ns": end,
                "warm_worker_pids": pids, "all_worker_pids": pids,
                "phase_completions": {"warmup": cap, "measure": 360},
                "valid": True, "invalid_reasons": [], **result})
        profiles[profile] = {"valid": True, "run_rates": [2.] * c.REPETITIONS,
            "median_saturated_rate": 2., "median_rate_by_class": {
                name: item["correct_completions_per_second"] for name, item in result["per_class"].items()}}
    report = {"schema_version": 1, "reference_certified": False, "valid": True, "invalid_reasons": [],
              "deployment": deployment, "envelope": envelope, "smoke": False,
              "slots": slots, "queue": 2 * slots, "profiles": profiles}
    for name in ("rates.json", "rates-result.json"):
        c.write_json(rates / name, report)
    c.hash_evidence(rates)
    return work / "workloads.json", rates / "rates.json"


def write_plan(directory, data):
    directory.mkdir(exist_ok=True)
    (directory / "plan.json").write_bytes(matrix.json_bytes(data))
    (directory / "sha256.json").write_bytes(matrix.json_bytes({"plan.json": matrix.digest(directory / "plan.json")}))


@pytest.fixture
def recipe(tmp_path):
    def build(deployment="native", envelope="primary", linked=True):
        workloads, rates = synthetic_calibration(tmp_path, deployment, envelope)
        frozen = inputs.load(workloads, rates, profile="primary", deployment=deployment, envelope=envelope,
                             multiplier=1., smoke=False)
        plan = matrix.build_plan(deployment, envelope, 348, frozen=frozen if linked else None)
        directory = tmp_path / "plan"
        write_plan(directory, plan)
        return directory, plan, {"workloads": workloads, "rates": rates, "duration": 750., "cap": 256}
    return build


def select(plan, lane="H", distribution="equal", profile="primary", multiplier=.7):
    return next(b for b in plan["blocks"] if b["lane"] == lane and b["profile"] == profile
                and b["distribution"] == distribution and b["rate_multiplier"] == multiplier)


@pytest.mark.parametrize("deployment,envelope", [("native", "primary"), ("compose", "primary"),
                                                  ("native", "matched-worker"), ("compose", "matched-worker"),
                                                  ("native", "constrained")])
def test_six_ordered_requested_modes_share_one_trace(tmp_path, recipe, deployment, envelope):
    directory, plan, settings = recipe(deployment, envelope)
    selected = select(plan)
    output = tmp_path / "first"
    before = {p: p.read_bytes() for p in directory.iterdir()}
    manifest = block.materialize_block(directory, selected["id"], output, **settings)
    assert manifest["reference_status"] == "BLOCKED"
    assert all(manifest[key] is False for key in ("reference_certified", "executed",
               "acceptance_authorized", "generator_isolation_verified", "environment_controls_verified"))
    arrivals, trace = load.load_trace(output / "trace")
    assert manifest["trace_sha256"] == trace["trace_sha256"]
    assert trace["settings"]["smoke"] is False and trace["settings"]["seed"] == selected["seed"]
    assert trace["settings"]["rate"] == 1.4 and trace["settings"]["cap"] == settings["cap"]
    assert manifest["original_block"] == selected and manifest["arrival_count"] == len(arrivals)
    assert {p: p.read_bytes() for p in directory.iterdir()} == before
    assert (output / "plan.json").read_bytes() == before[directory / "plan.json"]
    assert (output / "plan-sha256.json").read_bytes() == before[directory / "sha256.json"]
    assert inputs.verify_index(output)[str(Path("trace") / "trace.json")] == manifest["trace_sha256"]
    assert [r["position"] for r in manifest["runs"]] == list(range(1, 7))
    ordered = [r["mode_settings_requested"]["mode"] for r in manifest["runs"]]
    assert ordered == selected["mode_order"]
    assert sorted(ordered) == list(matrix.MODES)
    for r in manifest["runs"]:
        mode = r["mode_settings_requested"]["mode"]
        assert r["mode_settings_requested"] == matrix.mode_settings(envelope, mode)
        assert r["parent_envelope_requested"] == matrix.envelope_settings(envelope)
        assert r["trace_directory"] == "trace" and r["trace_sha256"] == manifest["trace_sha256"]
        assert r["trace_index_sha256"] == matrix.digest(output / "trace/sha256.json")
        assert r["os_controls_verified"] is False and r["status"] == "BLOCKED_NOT_RUN"
        assert r["policy_requested"]["queue_deadline_seconds"] == (1 if mode >= 4 else None)
        assert r["policy_requested"]["response_deadline_seconds"] == (3 if mode >= 4 else None)
        assert r["client_requested"]["hard_deadline_seconds"] == 5
        assert r["client_requested"]["common_outstanding_cap"] == settings["cap"]
    by_mode = {r["mode_settings_requested"]["mode"]: r["mode_settings_requested"] for r in manifest["runs"]}
    assert [by_mode[m]["pool_workers_per_application"] for m in matrix.MODES] == (
        [3, 1, 3, 3, 3, 1] if envelope == "primary" else [1] * 6)
    if deployment == "native" and envelope == "primary":
        same = tmp_path / "same"
        assert block.materialize_block(directory, selected["id"], same, **settings) == manifest
        assert inputs.verify_index(output) == inputs.verify_index(same)
        with pytest.raises(ValueError, match="fresh output"):
            block.materialize_block(directory, selected["id"], output, **settings)


def test_A_offsets_and_policy_off(tmp_path, recipe):
    directory, plan, settings = recipe()
    a = select(plan, lane="A")
    off = select(plan, lane="H-policy-off")
    with pytest.raises(ValueError, match="abandonment offset"):
        block.materialize_block(directory, a["id"], tmp_path / "missing", **settings)
    with pytest.raises(ValueError, match="abandonment offset"):
        block.materialize_block(directory, off["id"], tmp_path / "extra", abandon_after=.1, **settings)
    output = tmp_path / "abandon"
    manifest = block.materialize_block(directory, a["id"], output, abandon_after=.2, **settings)
    arrivals, _ = load.load_trace(output / "trace")
    for phase in ("warmup", "measure"):
        compute = [r for r in arrivals if r.phase == phase and r.kind == "compute"]
        assert sum(r.abandon_after == .2 for r in compute) == len(compute) // 10
    assert all(r["client_requested"]["abandon_after_seconds"] == .2 for r in manifest["runs"])
    manifest = block.materialize_block(directory, off["id"], tmp_path / "off", **settings)
    assert all(r["policy_requested"]["queue_deadline_seconds"] is None
               and r["policy_requested"]["response_deadline_seconds"] is None
               and r["policy_requested"]["policy_off_lane"]
               and r["client_requested"]["hard_deadline_seconds"] == 5 for r in manifest["runs"])
    assert all(r["mode_settings_requested"]["guard"] for r in manifest["runs"]
               if r["mode_settings_requested"]["mode"] >= 4)


def test_shift_mixed_overload(tmp_path, recipe):
    directory, plan, settings = recipe()
    selected = select(plan, lane="O", distribution="shift", profile="mixed", multiplier=2.)
    output = tmp_path / "shift"
    with pytest.raises(ValueError, match="shift phases"):
        block.materialize_block(directory, selected["id"], output, **settings)
    phases = [{"start_offset": a, "end_offset": b, "weights": dict(zip(matrix.PROJECTS, w))}
              for a, b, w in zip((0, 200, 500), (200, 500, 810), ((1, 0, 0), (1, 1, 1), (0, 1, 1)))]
    with pytest.raises(ValueError, match="contiguous"):
        block.materialize_block(directory, selected["id"], output, **settings,
                                shift_phases=[phases[0], phases[1] | {"start_offset": 201}, phases[2]])
    block.materialize_block(directory, selected["id"], output, **settings, shift_phases=phases)
    arrivals, manifest = load.load_trace(output / "trace")
    assert manifest["settings"]["phases"] == phases
    for p in phases:
        assert {r.project for r in arrivals if r.kind == "compute" and
                p["start_offset"] <= r.offset < p["end_offset"]} == {k for k, w in p["weights"].items() if w}
    assert Counter(r.workload_class for r in arrivals if r.kind == "compute" and r.phase == "measure") == {
        "short": 1500, "long": 1500}


def test_invalid_settings_and_unsupported_lanes(tmp_path, recipe):
    directory, plan, settings = recipe()
    selected = select(plan)
    output = tmp_path / "blocked"
    for override in ({"duration": 179.9}, {"duration": float("nan")}, {"duration": 1801},
                     {"cap": 0}, {"cap": True}, {"cap": load.MAX_CAP + 1}):
        with pytest.raises(ValueError, match="unsafe"):
            block.materialize_block(directory, selected["id"], output, **(settings | override))
    with pytest.raises(load.BlockedTrace, match="offered minima"):
        block.materialize_block(directory, selected["id"], output, **(settings | {"duration": 180}))
    for lane in ("F", "cold-start", "isolated-single-active", "T", "H-30min"):
        selected = next(b for b in plan["blocks"] if b["lane"] == lane)
        with pytest.raises(ValueError, match="unsupported block"):
            block.materialize_block(directory, selected["id"], output, **settings)
    with pytest.raises(ValueError, match="not found"):
        block.materialize_block(directory, "does-not-exist", output, **settings)
    with pytest.raises(ValueError, match="must not modify input evidence"):
        block.materialize_block(directory, "does-not-exist", directory / "bad", **settings)
    assert not output.exists()


def test_plan_tampering_rehashed_or_truncated_rejected(tmp_path, recipe):
    directory, plan, settings = recipe()
    selected = select(plan)
    output = tmp_path / "blocked"
    (directory / "plan.json").write_bytes(b"{")
    with pytest.raises(ValueError, match="hash mismatch"):
        block.materialize_block(directory, selected["id"], output, **settings)
    # Rehashing a modified recipe does not authorize materialization.
    for changed in (
        plan | {"blocks": [selected]},
        plan | {"candidate_git_head": "deadbeef"},
        plan | {"candidate_source_hashes": {}},
        plan | {"blocks": [r | {"seed": 0} if r == selected else r for r in plan["blocks"]]},
        plan | {"mode_settings": []},
    ):
        write_plan(directory, changed)
        with pytest.raises(ValueError, match="reconstructed"):
            block.materialize_block(directory, selected["id"], output, **settings)
    assert not output.exists()


def test_calibration_missing_truncated_and_rehashed_rejected(tmp_path, recipe):
    directory, plan, settings = recipe()
    selected = select(plan)
    output = tmp_path / "blocked"
    with pytest.raises(ValueError, match="expected original frozen filenames"):
        block.materialize_block(directory, selected["id"], output, **(settings | {"workloads": tmp_path / "workload/wrong"}))
    raw = settings["rates"].parent / "primary/run-1/calls.jsonl"
    original = raw.read_bytes()
    raw.write_bytes(original.splitlines(keepends=True)[0])
    with pytest.raises(ValueError, match="hash mismatch"):
        block.materialize_block(directory, selected["id"], output, **settings)
    c.hash_evidence(settings["rates"].parent)
    with pytest.raises(ValueError, match="raw accounting"):
        block.materialize_block(directory, selected["id"], output, **settings)
    raw.unlink()
    c.hash_evidence(settings["rates"].parent)
    with pytest.raises(ValueError, match="raw call evidence missing"):
        block.materialize_block(directory, selected["id"], output, **settings)
    assert not output.exists()


def test_unlinked_plan_hybrid_and_cli_missing_selection(tmp_path, recipe):
    directory, plan, settings = recipe(linked=False)
    selected = select(plan)
    output = tmp_path / "blocked"
    with pytest.raises(ValueError, match="linked non-smoke"):
        block.materialize_block(directory, selected["id"], output, **settings)
    write_plan(directory, matrix.build_plan("hybrid", "primary", 1))
    with pytest.raises(ValueError, match="unsupported deployment"):
        block.materialize_block(directory, selected["id"], output, **settings)
    result = subprocess.run([sys.executable, "-m", "benchmarks.shared_block", "materialize", "--plan", str(directory),
                             "--output", str(output)], capture_output=True)
    assert result.returncode == 2
    assert not output.exists()


def test_linked_preflight_and_cli_success(tmp_path, recipe):
    directory, plan, settings = recipe()
    preflight = tmp_path / "preflight"
    preflight.mkdir()
    c.write_json(preflight / "preflight.json", {
        "requested_deployment_not_verified": "native", "requested_envelope": "primary",
        "assessment": {"status": "blocked"},
    })
    c.hash_evidence(preflight)
    linked = matrix.preflight_record(preflight, "native", "primary")
    write_plan(directory, plan | {"preflight": linked})
    output = tmp_path / "materialized"
    selected = select(plan, lane="midpoint", multiplier=1.)
    with pytest.raises(ValueError, match="original preflight"):
        block.materialize_block(directory, selected["id"], output, **settings)
    cmd = [sys.executable, "-m", "benchmarks.shared_block", "materialize", "--plan", str(directory),
           "--block-id", selected["id"], "--workloads", str(settings["workloads"]), "--rates",
           str(settings["rates"]), "--preflight", str(preflight), "--duration", str(settings["duration"]),
           "--cap", str(settings["cap"]), "--output", str(output)]
    result = subprocess.run(cmd, capture_output=True, check=True)
    assert json.loads(result.stdout)["executed"] is False
    assert inputs.verify_index(output)[str(Path("trace") / "trace.json")] == json.loads(result.stdout)["trace_sha256"]
    assert subprocess.run(cmd, capture_output=True).returncode == 2
    c.write_json(preflight / "preflight.json", {
        "requested_deployment_not_verified": "native", "requested_envelope": "primary",
        "assessment": {"status": "changed"},
    })
    c.hash_evidence(preflight)
    with pytest.raises(ValueError, match="reconstructed"):
        block.materialize_block(directory, selected["id"], tmp_path / "other", preflight=preflight, **settings)
