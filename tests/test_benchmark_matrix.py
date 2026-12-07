"""Deterministic matrix planning and integrity, no reference measurements."""
from collections import Counter
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys

import pytest

from benchmarks import calibrate, inputs, matrix, run


def frozen(*, smoke=False, rates=None):
    rates = rates or {"short": 290., "primary": 30., "long": 6., "mixed": 10., "serialization": 29.}
    p = {"workloads_path": "/frozen/workloads.json", "rates_path": "/frozen/rates.json",
         "deployment": "native", "envelope": "constrained", "smoke": smoke,
         "workloads_sha256": "a", "rates_sha256": "b", "workload_index_sha256": "c", "rate_index_sha256": "d"}
    return inputs.CalibratedInputs({name: calibrate.spec(name, 10) for name in calibrate.TARGET_MS},
        ["short", "long"], "primary", rates["primary"], 1., 1, 2, p, {
            "rates/rates.json": json.dumps({"profiles": {name: {"median_saturated_rate": r}
                                                        for name, r in rates.items()}}).encode()})


def test_balanced_order_matches_runner():
    for profile in calibrate.PROFILES:
        seeds = matrix.balanced_seeds(3457, profile)
        assert seeds == matrix.balanced_seeds(3457, profile)
        assert len(set(seeds)) == 5
        orders = [matrix.shuffled(seed) for seed in seeds]
        for position in range(4):
            assert sorted(Counter(order[position] for order in orders).values()) == [1, 1, 1, 2]
        assert orders != [matrix.shuffled(seed) for seed in matrix.balanced_seeds(3458, profile)]


def test_finite_preregistered_coverage_and_repeat_pairing(tmp_path):
    out = tmp_path / "plan"
    artifact = frozen()
    plan = matrix.build_plan(artifact, out, 3457)
    assert plan == matrix.build_plan(artifact, out, 3457)
    assert plan["reference_certified"] is plan["acceptance_authorized"] is False
    assert len(plan["blocks"]) == 5 * (8 * 5 + 2)
    assert len(set(row["id"] for row in plan["blocks"])) == len(plan["blocks"])
    assert sum(plan["block_counts"].values()) == len(plan["blocks"])
    assert {entry["lane"] for entry in plan["unavailable_coverage"]} == {
        "F", "cold-start", "non-HTTP", "fractional-quota", "reference-environments"}
    for profile in calibrate.PROFILES:
        blocks = [row for row in plan["blocks"] if row["profile"] == profile]
        ordinary = [row for row in blocks if row["lane"] not in ("T", "H-30min")]
        for rep in range(1, 6):
            rows = [row for row in ordinary if row["repetition"] == rep]
            assert {(r["lane"], r["multiplier"], r["abandonment"], r["policy_off"]) for r in rows} == set(matrix.LANES)
            assert len({r["seed"] for r in rows}) == 1
        for row in blocks:
            assert row["mode_order"] == matrix.shuffled(row["seed"])
            assert row["abandonment"] == (row["lane"] in ("A", "T"))
            assert row["policy_off"] == (row["lane"] == "H-policy-off")
            assert row["warmup_seconds"] == 60 and row["drain_seconds"] == 120
            if row["lane"] in ("T", "H-30min"):
                assert row["measurement_seconds"] == 1800
            if row["blocked_reasons"]:
                assert row["status"] == "BLOCKED_RUNNER_LIMIT" and row["argv"] is None
            else:
                assert row["status"] == "PLANNED_NOT_AUTHORIZED"
                assert row["argv"][:3] == [sys.executable, "-m", "benchmarks.run"]
                assert Path(row["argv"][4]).parent == tmp_path / "plan-trials"
                assert min(row["offered_counts"]["measurement_compute_by_class"].values()) >= 1000
                assert row["offered_counts"]["measurement_light"] >= 1000
                assert row["measurement_seconds"] <= 1800
    assert not out.exists()


def test_extension_and_explicit_caps(tmp_path):
    plan = matrix.build_plan(frozen(), tmp_path / "plan", 1)
    def find(profile, lane, multiplier):
        return next(r for r in plan["blocks"] if r["profile"] == profile and r["lane"] == lane
                    and r["multiplier"] == multiplier)
    assert find("long", "H", .25)["measurement_seconds"] == 667
    mixed = find("mixed", "H", .25)
    assert mixed["measurement_seconds"] == 800
    assert mixed["offered_counts"]["measurement_compute_by_class"] == {"short": 1000, "long": 1000}
    assert find("short", "O", 2.)["argv"] is None
    assert "offered_rate_outside_runner_or_smoke_bounds" in find("short", "O", 2.)["blocked_reasons"]
    assert "trace_over_100000_arrival_safety_ceiling" in find("short", "T", 1.5)["blocked_reasons"]
    assert matrix.duration_for("mixed", .25) == 8000
    assert matrix.offered_counts("mixed", .55, 3, 10, ["short", "long"])["measurement_compute_by_class"] == {
        "long": 3, "short": 2}
    slow = matrix.build_plan(frozen(rates={name: 1. for name in calibrate.PROFILES}), tmp_path / "slow", 1)
    row = next(r for r in slow["blocks"] if r["profile"] == "mixed" and r["lane"] == "H")
    assert row["argv"] is None and "minimum_offered_samples_require_more_than_1800_seconds" in row["blocked_reasons"]


@pytest.fixture(params=[None, "\r\n"], ids=["platform-default", "simulated-windows-text-io"])
def text_io_newline(request, monkeypatch):
    if request.param is not None:
        original = Path.write_text

        def translated(path, data, encoding=None, errors=None, newline=None):
            # Reproduce TextIOWrapper's platform-default write translation on
            # POSIX too; explicit newline choices and binary writes are exempt.
            return original(path, data, encoding=encoding, errors=errors,
                            newline=request.param if newline is None else newline)

        monkeypatch.setattr(Path, "write_text", translated)


def test_runner_canonical_json_bytes(tmp_path, text_io_newline):
    path = tmp_path / "trace.json"
    value = {"z": "a\r\nb", "a": "café"}
    run.write_json(path, value)
    expected = b'{\n  "a": "caf\\u00e9",\n  "z": "a\\r\\nb"\n}\n'
    assert path.read_bytes() == expected == matrix.json_bytes(value)


def test_smoke_recipes_and_trace_hash(tmp_path, text_io_newline):
    artifact = frozen(smoke=True)
    plan = matrix.build_plan(artifact, tmp_path, 42, smoke_execution=True)
    assert len(plan["blocks"]) == 2
    assert {r["profile"] for r in plan["blocks"]} == {"long", "mixed"}
    for row in plan["blocks"]:
        f = replace(artifact, profile=row["profile"], rate=row["offered_compute_per_second"], multiplier=.25)
        trace = run.make_trace(1., 2., f.rate, row["seed"], None, None, False, frozen=f)
        path = tmp_path / f"{row['profile']}.json"
        run.write_json(path, [run.arrival_record(a) for a in trace])
        assert row["trace_sha256_expected"] == matrix.digest(path)
        assert row["measurement_seconds"] == 2 and row["warmup_seconds"] == 1 and row["cap"] == 256
        assert "--calibration-smoke" in row["argv"]
    with pytest.raises(ValueError, match="fixed two-block smoke"):
        matrix.execute_smoke(tmp_path, matrix.build_plan(artifact, tmp_path, 42))


def test_smoke_retains_invalid_and_stops_if_cleanup_uncertain(tmp_path, monkeypatch):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    matrix.write_new(tmp_path / "plan.json", plan)
    monkeypatch.setattr(matrix, "verify_inputs_and_candidate", lambda p: None)
    commands = []
    def launch(argv, **kwargs):
        commands.append(argv)
        return subprocess.CompletedProcess(argv, 1)
    monkeypatch.setattr(matrix.subprocess, "run", launch)
    monkeypatch.setattr(matrix, "examine_result", lambda *a: (["runner_exit:1", "cleanup_not_confirmed"], False))
    assert not matrix.execute_smoke(tmp_path, plan)
    data = inputs.read_json(tmp_path / "results.json")
    assert len(commands) == 1
    assert [r["status"] for r in data["blocks"]] == ["INVALID_LOCAL", "NOT_RUN"]
    assert data["plan_sha256"] == matrix.digest(tmp_path / "plan.json")
    assert data["blocks"][0]["invalid_reasons"] == ["runner_exit:1", "cleanup_not_confirmed"]
    with pytest.raises(FileExistsError):
        matrix.write_new(tmp_path / "plan.json", {})
    assert inputs.read_json(tmp_path / "plan.json") == plan


def test_smoke_continues_invalid_but_clean_trial(tmp_path, monkeypatch):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    matrix.write_new(tmp_path / "plan.json", plan)
    monkeypatch.setattr(matrix, "verify_inputs_and_candidate", lambda p: None)
    monkeypatch.setattr(matrix.subprocess, "run", lambda *a, **kw: subprocess.CompletedProcess(a, 1))
    monkeypatch.setattr(matrix, "examine_result", lambda *a: (["runner_exit:1"], True))
    assert not matrix.execute_smoke(tmp_path, plan)
    assert [r["status"] for r in inputs.read_json(tmp_path / "results.json")["blocks"]] == ["INVALID_LOCAL"] * 2


def test_incomplete_evidence_blocks_continue(tmp_path):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    reasons, confirmed = matrix.examine_result(tmp_path / "missing", plan["blocks"][0], plan, 0)
    assert not confirmed and reasons[0].startswith("incomplete_or_invalid_runner_evidence")


def write_smoke_evidence(output, row, plan, *, invalid=False, corrupt=None, schema=6):
    """Minimal complete indexed orchestration fixture; not a benchmark run."""
    path = output / "trials" / row["id"]
    path.mkdir(parents=True)
    f = replace(frozen(smoke=True), profile=row["profile"], rate=row["offered_compute_per_second"], multiplier=.25)
    trace = run.make_trace(1., 2., f.rate, row["seed"], None, None, False, frozen=f)
    run.write_json(path / "trace.json", [run.arrival_record(a) for a in trace])
    settings = {key: row[value] for key, value in (
        ("seed", "seed"), ("profile", "profile"), ("rate", "offered_compute_per_second"),
        ("rate_multiplier", "multiplier"), ("warmup", "warmup_seconds"),
        ("duration", "measurement_seconds"), ("drain", "drain_seconds"),
        ("cap", "cap"), ("policy_off", "policy_off"), ("abandonment", "abandonment"),
    )}
    settings.update({key: plan[key] for key in ("deployment", "envelope", "slots", "queue", "calibration_smoke")})
    matrix.write_new(path / "manifest.json", {
        "schema_version": schema,
        "mode_order": row["mode_order"], "settings": settings, "calibrated_inputs": plan["calibration"],
        "candidate_source_hashes": plan["candidate_source_hashes"],
        "trace_sha256": matrix.digest(path / "trace.json"),
    })
    comparison = {}
    for mode in row["mode_order"]:
        mode_path = path / mode
        mode_path.mkdir()
        counts = row["offered_counts"]
        summary = {
            "classes": {"compute": {"offered": sum(counts["measurement_compute_by_class"].values())},
                        "light": {"offered": counts["measurement_light"]}},
            "invalid_reasons": ["ordinary_local_invalidation"] if invalid else [],
            "execution_observations": {"actual_worker_started": 1},
            "resource_observations": {"sample_count_measurement": 1},
            "workload_classes": {name: {"offered": count} for name, count in counts["measurement_compute_by_class"].items()},
            "trial_timing": {"process_group_gone_observed": True},
        }
        if schema == 7:
            # Mirror the trace-enabled runner's protected object and explicit
            # comparator null, using representative replay fields only.
            summary["guard_trace"] = {"valid": True, "invalid_reasons": [],
                                      "observed_event_count": 42,
                                      "measurement_attempt_counts": {"admitted": 4}} if mode == "protected" else None
        if corrupt == "paired_offered_counts" and mode == row["mode_order"][0]:
            summary["classes"]["compute"]["offered"] += 1
        matrix.write_new(mode_path / "summary.json", summary)
        comparison[mode] = {key: summary[source] for key, source in (
            ("classes", "classes"), ("invalid_reasons", "invalid_reasons"),
            ("execution", "execution_observations"), ("resources", "resource_observations"),
            ("workload_classes", "workload_classes"),
        )}
        if schema == 7:
            comparison[mode]["guard_trace"] = summary["guard_trace"]
        if corrupt in comparison[mode] and mode == row["mode_order"][0]:
            # Mutate the copied projection, not the summary; reindex all files
            # below so a valid checksum index cannot hide this disagreement.
            comparison[mode][corrupt] = [] if corrupt == "invalid_reasons" else {"changed": 1}
            if corrupt == "classes":
                comparison[mode][corrupt] = {"compute": {"offered": -1}, "light": {"offered": 20}}
    matrix.write_new(path / "comparison.json", comparison)
    matrix.write_new(path / "sha256.json", {str(p.relative_to(path)): matrix.digest(p)
                                            for p in path.rglob("*") if p.is_file()})
    return path


@pytest.mark.parametrize("schema", [6, 7])
@pytest.mark.parametrize("corrupt", ["classes", "invalid_reasons", "execution", "resources",
                                    "workload_classes", "paired_offered_counts"])
def test_indexed_projection_disagreement_prevents_continuation(tmp_path, monkeypatch, corrupt, schema):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    matrix.write_new(tmp_path / "plan.json", plan)
    monkeypatch.setattr(matrix, "verify_inputs_and_candidate", lambda plan: None)
    first = plan["blocks"][0]
    evidence = write_smoke_evidence(tmp_path, first, plan, invalid=True, corrupt=corrupt, schema=schema)
    assert inputs.verify_index(evidence)
    reasons, confirmed = matrix.examine_result(evidence, first, plan, 1)
    assert not confirmed
    assert any(reason.endswith("summary_offered_counts_mismatch" if corrupt == "paired_offered_counts"
                               else "comparison_summary_mismatch") for reason in reasons)
    calls = []
    def launch(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1)
    monkeypatch.setattr(matrix.subprocess, "run", launch)
    assert not matrix.execute_smoke(tmp_path, plan)
    assert len(calls) == 1
    results = inputs.read_json(tmp_path / "results.json")
    assert [r["status"] for r in results["blocks"]] == ["INVALID_LOCAL", "NOT_RUN"]


@pytest.mark.parametrize("schema", [6, 7])
def test_indexed_ordinary_invalid_block_cleanup_confirmed(tmp_path, monkeypatch, schema, text_io_newline):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    matrix.write_new(tmp_path / "plan.json", plan)
    monkeypatch.setattr(matrix, "verify_inputs_and_candidate", lambda plan: None)
    first, second = plan["blocks"]
    evidence = write_smoke_evidence(tmp_path, first, plan, invalid=True, schema=schema)
    write_smoke_evidence(tmp_path, second, plan, schema=schema)
    reasons, confirmed = matrix.examine_result(evidence, first, plan, 1)
    assert confirmed and reasons[0] == "runner_exit:1"
    calls = []
    def launch(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 1 if len(calls) == 1 else 0)
    monkeypatch.setattr(matrix.subprocess, "run", launch)
    assert not matrix.execute_smoke(tmp_path, plan)
    assert len(calls) == 2
    results = inputs.read_json(tmp_path / "results.json")
    assert [r["status"] for r in results["blocks"]] == ["INVALID_LOCAL", "VALID_LOCAL_ONLY"]
    assert all(r["cleanup_confirmed"] for r in results["blocks"])


def test_exit_summary_disagreement_prevents_continuation(tmp_path):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    row = plan["blocks"][0]
    evidence = write_smoke_evidence(tmp_path, row, plan)
    reasons, confirmed = matrix.examine_result(evidence, row, plan, 1)
    assert not confirmed and "runner_exit_summary_mismatch" in reasons


@pytest.mark.parametrize("schema,corrupt,expected", [
    (7, "missing_summary_trace", "incomplete_or_invalid_runner_evidence:KeyError"),
    (7, "missing_comparison_trace", "protected:comparison_summary_mismatch"),
    (7, "nested_trace_mismatch", "protected:comparison_summary_mismatch"),
    (7, "protected_null", "protected:guard_trace_type_mismatch"),
    (7, "protected_array", "protected:guard_trace_type_mismatch"),
    (7, "comparator_object", "bounded:guard_trace_type_mismatch"),
    (6, "unexpected_summary_trace", "protected:unexpected_guard_trace_for_v6"),
    (6, "unexpected_comparison_trace", "protected:comparison_summary_mismatch"),
    (6, "missing_schema", "incomplete_or_invalid_runner_evidence:ValueError"),
    (6, "unknown_schema", "incomplete_or_invalid_runner_evidence:ValueError"),
    (6, "float_schema", "incomplete_or_invalid_runner_evidence:ValueError"),
])
def test_schema_specific_trace_integrity_stops_smoke(tmp_path, monkeypatch, schema, corrupt, expected):
    plan = matrix.build_plan(frozen(smoke=True), tmp_path, 42, smoke_execution=True)
    matrix.write_new(tmp_path / "plan.json", plan)
    first = plan["blocks"][0]
    path = write_smoke_evidence(tmp_path, first, plan, schema=schema)
    mode = "bounded" if corrupt == "comparator_object" else "protected"
    summary_path = path / mode / "summary.json"
    summary = inputs.read_json(summary_path)
    comparison_path = path / "comparison.json"
    comparison = inputs.read_json(comparison_path)
    manifest_path = path / "manifest.json"
    manifest = inputs.read_json(manifest_path)
    if corrupt == "missing_summary_trace":
        del summary["guard_trace"]
    elif corrupt == "missing_comparison_trace":
        del comparison[mode]["guard_trace"]
    elif corrupt == "nested_trace_mismatch":
        comparison[mode]["guard_trace"]["measurement_attempt_counts"]["admitted"] += 1
    elif corrupt in ("protected_null", "protected_array", "comparator_object"):
        value = {"protected_null": None, "protected_array": [], "comparator_object": {}}[corrupt]
        summary["guard_trace"] = comparison[mode]["guard_trace"] = value
    elif corrupt == "unexpected_summary_trace":
        summary["guard_trace"] = {}
    elif corrupt == "unexpected_comparison_trace":
        comparison[mode]["guard_trace"] = {}
    elif corrupt == "missing_schema":
        del manifest["schema_version"]
    elif corrupt == "unknown_schema":
        manifest["schema_version"] = 8
    elif corrupt == "float_schema":
        manifest["schema_version"] = 6.0
    for target, data in ((summary_path, summary), (comparison_path, comparison), (manifest_path, manifest)):
        run.write_json(target, data)
    (path / "sha256.json").unlink()
    matrix.write_new(path / "sha256.json", {str(p.relative_to(path)): matrix.digest(p)
                                            for p in path.rglob("*") if p.is_file()})
    assert inputs.verify_index(path)
    reasons, safe = matrix.examine_result(path, first, plan, 0)
    assert not safe and any(reason.startswith(expected) for reason in reasons)
    monkeypatch.setattr(matrix, "verify_inputs_and_candidate", lambda plan: None)
    calls = []
    def launch(argv, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0)
    monkeypatch.setattr(matrix.subprocess, "run", launch)
    assert not matrix.execute_smoke(tmp_path, plan)
    assert len(calls) == 1
    assert [r["status"] for r in inputs.read_json(tmp_path / "results.json")["blocks"]] == ["INVALID_LOCAL", "NOT_RUN"]
