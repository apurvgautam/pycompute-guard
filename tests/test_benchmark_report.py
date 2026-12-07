"""Synthetic indexed inputs only; no benchmark execution or timing assertions."""
from copy import deepcopy
from pathlib import PureWindowsPath

import pytest

from benchmarks import inputs, matrix, report


def index(path):
    matrix.write_new(path / "sha256.json", {
        str(p.relative_to(path)): matrix.digest(p) for p in path.rglob("*") if p.is_file()})


def data(offered=1000, *, successes=None, p95=20):
    successes = offered if successes is None else successes
    outcomes = {"correct_success": successes}
    if successes < offered:
        outcomes["overload_rejection"] = offered-successes
    return dict(offered=offered, sent=offered, missing_or_duplicate_records=0,
                correct_goodput_per_second=successes / 10,
                outcomes=outcomes, latency_by_outcome={
                    key: {basis: dict(n=n, p50=p95 / 2, p95=p95, p99=p95 * 1.5)
                          for basis in ("from_send_ms", "from_planned_ms")}
                    for key, n in outcomes.items()})


def row(ident, *, lane="H-policy-off", rep=1, blocked=False):
    return {"id": ident, "profile": "primary", "lane": lane,
            "multiplier": .7 if lane != "O" else 1.5, "repetition": rep, "seed": rep,
            "reference_rate": 10, "offered_compute_per_second": 7 if lane != "O" else 15,
            "policy_off": lane == "H-policy-off", "abandonment": False, "mode_order": list(report.MODES),
            "warmup_seconds": 1, "measurement_seconds": 10, "drain_seconds": 20, "cap": 256,
            "trace_recipe": {"injected_abort_count": 0},
            "offered_counts": {"measurement_compute_by_class": {"primary": 2}, "measurement_light": 2,
                               "warmup_compute": 0, "warmup_light": 0, "total": 4},
            "blocked_reasons": ["runner limit"] if blocked else []}


def fixture(tmp_path, rows):
    directory = tmp_path / "plan"
    trials = tmp_path / "trials"
    directory.mkdir()
    trials.mkdir()
    files = {"workloads_sha256": "workload/workloads.json", "rates_sha256": "rates/rates.json",
             "workload_index_sha256": "workload/sha256.json", "rate_index_sha256": "rates/sha256.json"}
    calibration = {key: __import__("hashlib").sha256(name.encode()).hexdigest() for key, name in files.items()}
    plan = {"schema_version": 1, "reference_certified": False, "acceptance_authorized": False,
            "blocks": rows, "candidate_git_head": "abc", "candidate_source_hashes": {"benchmarks/run.py": "frozen"},
            "deployment": "native", "envelope": "primary", "calibration_smoke": False,
            "slots": 3, "queue": 6, "calibration": calibration, "roadmap_sha256": "roadmap",
            "trial_root": str(trials), "python": "python", "platform": "platform",
            "unavailable_coverage": [{"lane": "F", "reason": "not implemented"}]}
    matrix.write_new(directory / "plan.json", plan)
    index(directory)

    def evidence(r, *, invalid=None, censor=False, schema=6, mutate=None):
        path = trials / r["id"]
        path.mkdir()
        for name in files.values():
            p = path / "calibration-inputs" / name
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(name)
        trace = [{"id": f"{kind}-{i}", "phase": "measure", "kind": kind, "abandon_after": None,
                  "workload_class": "primary" if kind == "compute" else None}
                 for kind in ("compute", "light") for i in range(2)]
        matrix.write_new(path / "trace.json", trace)
        settings = {**{key: r[key] for key in ("seed", "profile", "cap", "policy_off", "abandonment")},
                    "rate": r["offered_compute_per_second"], "rate_multiplier": r["multiplier"],
                    "warmup": r["warmup_seconds"], "duration": r["measurement_seconds"], "drain": r["drain_seconds"],
                    **{k: plan[k] for k in ("deployment", "envelope", "slots", "queue", "calibration_smoke")}}
        manifest = {"schema_version": schema, "mode_order": r["mode_order"], "candidate_source_hashes": plan["candidate_source_hashes"],
                    "git_head": plan["candidate_git_head"], "python": plan["python"], "platform": plan["platform"],
                    "dependencies": {}, "cpu_logical": 4, "host_memory_bytes": 4096, "machine": "test",
                    "settings": settings, "trace_sha256": matrix.digest(path / "trace.json"),
                    "calibrated_inputs": {**calibration, "profile": r["profile"], "reference_rate": r["reference_rate"],
                                          "rate_multiplier": r["multiplier"], "offered_rate": r["offered_compute_per_second"]}}
        if mutate:
            mutate(manifest)
        matrix.write_new(path / "manifest.json", manifest)
        comparison = {}
        for mode in report.MODES:
            sub = path / mode
            sub.mkdir()
            c = data(2)
            if censor and mode == "protected":
                c["sent"] = 1
                c["outcomes"] = {"correct_success": 1, "unsent_safety_cap": 1}
                c["correct_goodput_per_second"] = .1
                for dist in c["latency_by_outcome"]["correct_success"].values():
                    dist["n"] = 1
                c["latency_by_outcome"]["unsent_safety_cap"] = {
                    basis: dict(n=0, p50=None, p95=None, p99=None) for basis in ("from_send_ms", "from_planned_ms")}
            summary = {"mode": mode, "policy": {k: settings[k] for k in ("slots", "queue", "policy_off")},
                       "invalid_reasons": [invalid] if invalid and mode == "protected" else [],
                       "trial_timing": {"process_group_gone_observed": True}, "server_clean_close_observed": True,
                       "classes": {"compute": c, "light": data(2)}, "workload_classes": {"primary": c},
                       "execution_observations": {"checksum_failure_ids": []}, "resource_observations": {}}
            if schema == 7:
                summary["guard_trace"] = None
                if mode == "protected":
                    metadata = {"collection_finalized": True, "dropped": 0, "written_events": 2}
                    summary["guard_trace"] = {
                        "valid": True, "invalid_reasons": [], "metadata": metadata,
                        "observed_final_state": "closed", "failed_state_observed": False,
                        "shutdown_proven_observed": True, "shutdown_unproven_observed": False,
                        "unresolved_replayed_attempts": [], "observed_uncertain_unresolved_attempts": [],
                        "observed_sequence_gaps": 0, "trailing_missing_sequences_from_metadata": 0,
                        "cumulative_dropped_events": 0, "observed_event_count": 2, "last_observed_sequence": 2,
                    }
                    raw, meta, account = (sub / name for name in report.GUARD_FILES)
                    raw.write_text('{"sequence": 1}\n{"sequence": 2}\n')
                    matrix.write_new(meta, metadata)
                    # Synthetic replay output, not an actual instrumentation execution.
                    matrix.write_new(account, [{"id": a["id"], "phase": a["phase"],
                                               "client_outcomes": ["correct_success"]}
                                              for a in trace if a["kind"] == "compute"])
            matrix.write_new(sub / "summary.json", summary)
            for name in ("requests.jsonl", "server.jsonl", "resources.jsonl", "execution-accounting.json",
                         "client-accounting.json", "reconciliation.json"):
                (sub / name).write_text("")
            comparison[mode] = {key: summary[value] for key, value in report.PROJECTION.items()}
            if schema == 7:
                comparison[mode]["guard_trace"] = summary["guard_trace"]
        matrix.write_new(path / "comparison.json", comparison)
        index(path)
        return path

    return directory, trials, evidence


def test_indexed_report_preserves_statuses_and_excludes_invalid_whole_blocks(tmp_path):
    rows = [row("good"), row("bad", rep=2), row("censored", rep=3),
            row("missing", rep=4), row("blocked", rep=5, blocked=True)]
    directory, trials, evidence = fixture(tmp_path, rows)
    evidence(rows[0])
    evidence(rows[1], invalid="invariant_violation")
    evidence(rows[2], censor=True)
    (trials / "extra").mkdir()
    result = report.build_report(directory)
    assert result["reference_gate"]["status"] == "BLOCKED"
    assert result["block_status_counts"] == {"VALID_LOCAL_ONLY": 1, "INVALID": 1, "CENSORED": 1, "MISSING": 1, "BLOCKED": 1}
    group = result["aggregates"][0]
    assert group["eligible_block_ids"] == ["good"]
    assert group["paired_goodput_ratio"] == {"n_repetitions": 1, "median": 1., "min": 1., "max": 1.}
    assert group["descriptive_criteria"]["goodput_ratio"]["status"] == "BLOCKED_INCOMPLETE"
    assert result["blocks"][0]["modes"]["protected"]["guard_trace_availability"] == "unavailable"
    assert result["blocks"][2]["modes"]["protected"]["classes"]["compute"]["outcomes"]["unsent_safety_cap"] == 1
    assert result["unplanned_trial_directories"] == ["extra"]
    assert "Reference gate: BLOCKED" in report.markdown(result)
    assert inputs.verify_index(directory)
    assert inputs.verify_index(trials / "good")


def test_plan_and_trial_identity_integrity_v7(tmp_path):
    rows = [row("valid"), row("wrong-seed", rep=2), row("tampered", rep=3)]
    directory, trials, evidence = fixture(tmp_path, rows)
    evidence(rows[0], schema=7)
    evidence(rows[1], mutate=lambda m: m["settings"].update(seed=999))
    path = evidence(rows[2])
    (path / "trace.json").write_text("changed")
    result = report.build_report(directory, trials)
    assert result["block_status_counts"] == {"VALID_LOCAL_ONLY": 1, "INVALID": 2}
    assert result["blocks"][0]["modes"]["protected"]["guard_trace_availability"] == "observed"
    assert "seed" in result["blocks"][1]["reasons"][0]
    assert "hash mismatch" in result["blocks"][2]["reasons"][0]
    (directory / "plan.json").write_text("{}")
    with pytest.raises(ValueError, match="hash mismatch"):
        report.build_report(directory)


def test_criteria_and_pairing_do_not_pool_percentiles_or_missing_samples():
    def block(rep, lane):
        c = report.class_metrics(data(), 1000, 10)
        return {"id": f"{lane}-{rep}", "profile": "primary", "lane": lane, "seed": rep,
                "repetition": rep, "status": report.VALID, "reference_rate": 10,
                "observed_environment_sha256": "env", "policy_off": lane == "H-policy-off",
                "abandonment": False, "modes": {"protected": {"classes": {"compute": c, "light": c},
                    "guard_trace": {"valid": True}, "execution": {"checksum_failure_ids": []}},
                    "bounded": {"classes": {"compute": deepcopy(c)}}}}

    group = [block(i, "H-policy-off") for i in range(1, 6)]
    plan = {"envelope": "primary", "deployment": "native", "calibration_smoke": False}
    pairs = report.paired(group, {})
    evaluated = report.evaluate(group, pairs, plan)
    assert evaluated["goodput_ratio"]["status"] == "OBSERVED_MEETS"
    assert evaluated["success_p95_ratio"]["status"] == "OBSERVED_MEETS"
    assert evaluated["cpu_per_correct_invocation_ratio"]["status"] == "BLOCKED_UNAVAILABLE"
    pairs[0]["success_p95_samples"] = [10, 1000]
    assert report.evaluate(group, pairs, plan)["success_p95_ratio"]["status"] == "BLOCKED_INCOMPLETE"
    assert report.criterion([1., 1., 1., 1., 2.6], 1.25, "max", 5, paired=True)["status"] == "OBSERVED_DOES_NOT_MEET"
    assert report.criterion([1., 1., 1., 1., .4], .9, "min", 5, paired=True)["status"] == "OBSERVED_DOES_NOT_MEET"
    h = block(1, "H")
    o = block(1, "O")
    assert report.paired([o], {("primary", 1, 1): h})[0]["goodput_ratio"] == 1
    assert report.paired([o], {("primary", 2, 1): h})[0]["goodput_ratio"] is None
    h["observed_environment_sha256"] = "other"
    assert report.paired([o], {("primary", 1, 1): h})[0]["goodput_ratio"] is None
    classes = [report.class_metrics(data(p95=10), 1000, 10),
               report.class_metrics(data(2000, p95=30), 2000, 10)]
    agg = report.aggregate_classes(classes)["latency_by_outcome"]["correct_success"]["from_send_ms"]
    assert agg["p95"] == {"n_repetitions": 2, "median": 20., "min": 10, "max": 30}
    assert agg["n"]["median"] == 1500


def test_orchestration_not_run_and_report_outputs_are_immutable(tmp_path, monkeypatch):
    rows = [row("good"), row("stopped", rep=2)]
    directory, trials, evidence = fixture(tmp_path, rows)
    evidence(rows[0])
    (directory / "sha256.json").unlink()
    matrix.write_new(directory / "results.json", {
        "schema_version": 1, "plan_sha256": matrix.digest(directory / "plan.json"),
        "reference_certified": False,
        "blocks": [
            {"id": "good", "status": "VALID_LOCAL_ONLY", "returncode": 0,
             "cleanup_confirmed": True, "invalid_reasons": []},
            {"id": "stopped", "status": "NOT_RUN", "invalid_reasons": ["earlier cleanup uncertain"]},
        ]})
    index(directory)
    output = tmp_path / "report"
    monkeypatch.setattr("sys.argv", ["report", "--plan", str(directory), "--output", str(output)])
    report.main()
    assert inputs.verify_index(output)
    complete = inputs.read_json(output / "report.json")
    assert complete["block_status_counts"] == {"VALID_LOCAL_ONLY": 1, "NOT_RUN": 1}
    assert complete["plan"]["results_sha256"] == matrix.digest(directory / "results.json")
    before = matrix.digest(output / "report.json")
    with pytest.raises(SystemExit):
        report.main()
    assert matrix.digest(output / "report.json") == before
    assert inputs.verify_index(directory)
    assert inputs.verify_index(trials / "good")


def test_exact_healthy_threshold_boundary():
    compute = report.class_metrics(data(successes=990), 1000, 10)
    light = report.class_metrics(data(), 1000, 10)
    group = [{"id": f"H-{i}", "profile": "primary", "lane": "H", "seed": i,
              "repetition": i, "status": report.VALID, "observed_environment_sha256": "env",
              "modes": {"protected": {"classes": {"compute": compute, "light": light},
                                     "execution": {"checksum_failure_ids": []}}}}
             for i in range(1, 6)]
    plan = {"envelope": "primary", "deployment": "native", "calibration_smoke": False}
    evaluated = report.evaluate(group, [], plan)
    assert compute["correct_fraction_of_offered"] == .99
    assert compute["unsuccessful_fraction_of_offered"] == .01
    assert evaluated["correct_fraction_of_offered"]["status"] == "OBSERVED_MEETS"
    assert evaluated["unsuccessful_fraction_of_offered"]["status"] == "OBSERVED_MEETS"
    group[0]["modes"]["protected"]["classes"]["compute"] = report.class_metrics(data(successes=989), 1000, 10)
    evaluated = report.evaluate(group, [], plan)
    assert evaluated["correct_fraction_of_offered"]["status"] == "OBSERVED_DOES_NOT_MEET"
    assert evaluated["unsuccessful_fraction_of_offered"]["status"] == "OBSERVED_DOES_NOT_MEET"


@pytest.mark.parametrize("problem", ["absent", "null", "non_dict", "failed", "comparator", "missing_raw",
                                    "missing_metadata", "missing_accounting", "metadata_mismatch",
                                    "accounting_mismatch", "contradictory_replay"])
def test_v7_invalid_replay_cannot_be_locally_valid(tmp_path, problem):
    rows = [row("trial")]
    directory, trials, evidence = fixture(tmp_path, rows)
    path = evidence(rows[0], schema=7)
    mode = "bounded" if problem == "comparator" else "protected"
    summary_path = path / mode / "summary.json"
    summary = inputs.read_json(summary_path)
    comparison_path = path / "comparison.json"
    comparison = inputs.read_json(comparison_path)
    trace = summary["guard_trace"]
    if problem == "null":
        trace = None
    elif problem == "non_dict":
        trace = [True]
    elif problem in ("failed", "contradictory_replay"):
        trace["valid" if problem == "failed" else "invalid_reasons"] = False if problem == "failed" else ["issue"]
    elif problem == "comparator":
        trace = {"valid": True}
    elif problem.startswith("missing_"):
        filename = dict(zip(("missing_raw", "missing_metadata", "missing_accounting"), report.GUARD_FILES))[problem]
        (path / mode / filename).unlink()
    elif problem == "metadata_mismatch":
        (path / mode / report.GUARD_FILES[1]).write_text('{"collection_finalized":false}')
    elif problem == "accounting_mismatch":
        (path / mode / report.GUARD_FILES[2]).write_text('[]')
    if problem == "absent":
        del summary["guard_trace"]
        del comparison[mode]["guard_trace"]
    else:
        summary["guard_trace"] = comparison[mode]["guard_trace"] = trace
    # Reindex internally consistent mutated evidence: these are replay
    # adequacy cases, not simply hash mismatch tests.
    for file, content in ((summary_path, summary), (comparison_path, comparison)):
        file.unlink()
        matrix.write_new(file, content)
    (path / "sha256.json").unlink()
    index(path)
    result = report.build_report(directory)
    assert result["block_status_counts"] == {"INVALID": 1}
    group = result["aggregates"][0]
    assert group["eligible_block_ids"] == []
    assert group["paired_goodput_ratio"]["n_repetitions"] == 0
    assert "guard_trace" in " ".join(result["blocks"][0]["reasons"])


@pytest.mark.parametrize(("schema", "missing", "reason"), [
    (6, None, None),
    (7, None, None),
    (6, "requests.jsonl", "missing_raw_observations"),
    (7, "guard-trace.jsonl", "missing_guard_trace_evidence"),
])
def test_native_windows_relative_index_membership(tmp_path, monkeypatch, schema, missing, reason):
    rows = [row("trial")]
    directory, trials, evidence = fixture(tmp_path, rows)
    path = evidence(rows[0], schema=schema)
    if missing:
        (path / "protected" / missing).unlink()
        (path / "sha256.json").unlink()
        index(path)
    plan = inputs.read_json(directory / "plan.json")
    verify_index = inputs.verify_index

    def windows_index(directory):
        # Real on-disk integrity verification first; only simulate the native
        # Windows spelling of returned relative keys, not cross-OS copying or
        # acceptance of incomplete/hash-mismatched indexes.
        validated = verify_index(directory)
        return {str(PureWindowsPath(name)): digest for name, digest in validated.items()}

    monkeypatch.setattr(report.inputs, "verify_index", windows_index)
    monkeypatch.setattr(report, "Path", PureWindowsPath)
    # examine receives a real platform-native filesystem directory, but
    # relative index membership now uses Windows path spelling.
    result = report.examine(path, rows[0], plan, None)
    assert "protected\\summary.json" in windows_index(path)
    if missing:
        assert result["status"] == "INVALID"
        assert reason in result["modes"]["protected"]["reasons"]
    else:
        assert result["status"] == report.VALID
