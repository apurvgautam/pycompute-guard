"""Dry shared preregistration contracts; synthetic inputs only, no service or load."""
from collections import Counter
import hashlib
import json
from pathlib import Path, PureWindowsPath
import subprocess
import sys

import pytest

from benchmarks import calibrate, inputs, shared_matrix as matrix


@pytest.mark.parametrize("envelope,workers,g", [
    ("primary", [3, 1, 3, 3, 3, 1], 3),
    ("constrained", [1] * 6, 1),
    ("matched-worker", [1] * 6, 3),
])
def test_mode_budgets_and_controls(envelope, workers, g):
    raw = [matrix.mode_settings(envelope, mode) for mode in matrix.MODES]
    assert [m["pool_workers_per_application"] for m in raw] == workers
    assert [m["child_os"]["kind"] for m in raw] == [
        "parent-only", "fixed-equal", "equal-relative-weights",
        "parent-only", "parent-only", "fixed-equal",
    ]
    assert raw[1]["child_os"] == raw[5]["child_os"]
    parent = matrix.envelope_settings(envelope)
    assert parent["cpu_quota_equivalents"] == parent["logical_cpus"] == (2 if envelope == "constrained" else 4)
    assert parent["memory_hard_bytes"] == parent["logical_cpus"] * 2**30
    assert raw[1]["child_os"]["cpu_quota_target"] == {
        "numerator": parent["logical_cpus"], "denominator": 3,
    }
    assert raw[1]["child_os"]["memory_target_bytes"] == {
        "numerator": parent["memory_hard_bytes"], "denominator": 3,
    }
    assert raw[1]["child_os"]["effective_kernel_values"] is None
    assert raw[2]["child_os"]["relative_weights"] == [1, 1, 1]
    assert raw[2]["child_os"]["child_hard_cpu_quota"] is None
    for mode, m, n in zip(matrix.MODES, raw, workers):
        assert m["applications"] == 3 and m["server_workers_per_application"] == 1
        assert m["total_pool_workers"] == 3 * n
        assert m["coordinator_processes"] == int(mode >= 5)
        for p in m["projects"]:
            assert p["pool_workers"] == n
            assert p["S_i"] == (n if mode >= 4 else None)
            assert p["Q_i"] == (2 * n if mode >= 4 else None)
            expected = (g, 1, n, n, n) if mode >= 5 else (None,) * 5
            assert tuple(p[k] for k in ("P_p", "I_p", "L_i", "B_i", "B_p")) == expected
        if mode >= 5:
            assert m["global"] == {"G": g, "B": 3 * n, "budget_source": "operator-explicit"}
            assert m["expected_fixed_db_lane_rows"] == 3 * n
        else:
            assert m["global"] is None and m["expected_fixed_db_lane_rows"] is None


def test_primary_determinism_coverage_and_paired_lanes():
    plan = matrix.build_plan("native", "primary", 43)
    assert plan == matrix.build_plan("native", "primary", 43)
    assert plan["reference_status"] == "BLOCKED"
    assert not plan["reference_certified"] and not plan["acceptance_authorized"]
    assert plan["calibration"]["status"] == "BLOCKED_MISSING_CALIBRATION"
    assert plan["calibration"]["rates"] == dict.fromkeys(calibrate.PROFILES)
    blocks = plan["blocks"]
    assert len(set(r["id"] for r in blocks)) == len(blocks)
    assert all(r["status"] == "BLOCKED_NOT_RUN" and r["trace_sha256"] is None for r in blocks)
    assert all(r["reference_rate"] is None for r in blocks)
    assert len([r for r in blocks if r["lane"] == "F"]) == len(matrix.FAULTS) * 10
    assert len([r for r in blocks if r["lane"] == "cold-start"]) == 10
    assert len([r for r in blocks if r["lane"] == "isolated-single-active"]) == 5
    for profile in calibrate.PROFILES:
        for distribution in matrix.DISTRIBUTIONS:
            rows = [r for r in blocks if r["profile"] == profile and r["distribution"] == distribution]
            assert len(rows) == 8 * 5 + 2
            ordinary = [r for r in rows if r["lane"] not in ("T", "H-30min")]
            for repetition in range(1, 6):
                pair = [r for r in ordinary if r["repetition"] == repetition]
                assert len({r["seed"] for r in pair}) == len({tuple(r["mode_order"]) for r in pair}) == 1
                assert {(r["lane"], r["rate_multiplier"]) for r in pair} == set(matrix.LANES)
            for r in ordinary:
                assert sorted(r["mode_order"]) == list(matrix.MODES)
                assert r["measurement_seconds_min"] == 180 and r["measurement_seconds_planned"] is None
            soak = {r["lane"]: r for r in rows if r["lane"] in ("T", "H-30min")}
            assert all(r["measurement_seconds_min"] == 1800 for r in soak.values())
            assert sorted(soak["T"]["mode_order"]) == list(matrix.MODES)
            assert sorted(soak["H-30min"]["mode_order"]) == [4, 5, 6]
    for r in blocks:
        assert r["fixed_10_percent_abandonment"] == (r["lane"] in ("A", "T"))
        assert r["policy_off"] == (r["lane"] == "H-policy-off")
        if r["lane"] != "cold-start":
            assert r["warmup_seconds"] == 60
        assert r["drain_observation_seconds_max"] == 120


def test_five_of_six_balanced_random_order():
    repeats = matrix.repeat_order(1, "key", matrix.MODES, 5)
    assert repeats != matrix.repeat_order(2, "key", matrix.MODES, 5)
    assert len({r["seed"] for r in repeats}) == 5
    for pos in range(6):
        counts = Counter(r["mode_order"][pos] for r in repeats)
        assert sorted(counts.values()) == [1] * 5


@pytest.mark.parametrize("deployment", ("native", "compose"))
def test_matched_scope_and_recovery(deployment):
    p = matrix.build_plan(deployment, "matched-worker", 4)
    normal = [r for r in p["blocks"] if r["profile"] is not None]
    assert {r["profile"] for r in normal} == {"primary"}
    assert {r["distribution"] for r in normal} == {"equal"}
    assert len(normal) == 7 * 5 + 2
    assert set(r["lane"] for r in normal) == {"H", "O", "midpoint", "A", "T", "H-30min"}
    assert p["calibration"]["reference_slots"] == 3
    for fault in matrix.FAULTS:
        rows = [r for r in p["blocks"] if r["fault"] == fault]
        assert len(rows) == 10
        assert all(sorted(r["mode_order"]) == [5, 6] and r["rate_multiplier"] == .7
                   and r["profile"] is None and r["distribution"] is None for r in rows)
        assert Counter(r["mode_order"][0] for r in rows) == {5: 5, 6: 5}
    assert not any(r["lane"] == "isolated-single-active" for r in p["blocks"])
    assert "no new comparative performance threshold" in p["thresholds"]["matched_worker"]


def test_secondary_hybrid_and_fractional_explicit_pending():
    p = matrix.build_plan("hybrid", "constrained", 91)
    assert p["calibration"]["reference_slots"] == 1
    assert [m["mode"] for m in p["mode_settings"]] == [5, 6]
    assert all(sorted(r["mode_order"]) == [5, 6] for r in p["blocks"])
    coverage = p["required_coverage"]
    assert len(coverage) == 9
    assert coverage[-1]["cpu_equivalents"] == 1.5 and coverage[-1]["status"] == "BLOCKED_PENDING_OPERATOR_INPUT"
    with pytest.raises(ValueError, match="native and Compose"):
        matrix.build_plan("hybrid", "matched-worker", 1)


def test_gates_are_unchanged_and_scope_distinct():
    t = matrix.THRESHOLDS
    assert t["reference_load_scope"] == {
        "deployments": ["native", "compose"], "envelope": "primary", "profile": "primary",
        "distribution": "equal", "modes": [5, 6], "note": "primary quota-aware only, not supplementary matched-worker",
    }
    assert t["H"]["correct_offered_fraction_min"] == .99
    assert t["H/O"]["coordinator_successful_rpc_operations"] == ["ACQUIRE", "READ", "COMPLETE"]
    assert [t["H/O"][k] for k in ("light_p95_ms_max", "light_p99_ms_max",
                                "coordinator_rpc_p95_ms_max_each", "coordinator_peak_memory_mib_max")] == [100, 250, 50, 128]
    assert t["O"]["goodput_vs_same_mode_H_0.7R_min"] == .8
    assert t["O"]["outcomes_accounted_fraction"] == 1.
    assert t["H-policy-off"]["goodput_ratio_min"] == .9
    assert t["H-policy-off"]["successful_p95_ratio_max"] == t["H-policy-off"]["total_cpu_seconds_per_correct_invocation_ratio_max"] == 1.25
    assert t["paired_ratios"]["individual_pairs_required"] == 4
    assert t["C05"]["controlled_opportunities_min"] == 120
    assert t["benchmark_fairness"]["qualifying_opportunities_per_trial_min"] == 120
    assert t["benchmark_fairness"]["jain_min"] == .95
    assert t["benchmark_fairness"]["consecutive_other_grants_skipped_max"] == 2
    assert t["demand_shift"]["newly_eligible_grant_within_opportunities_max"] == 3
    assert t["F"]["outage_seconds"] == 60
    assert t["F"]["healthy_evidence_backed_reconcile_after_connectivity_seconds_max"] == 10
    assert t["F"]["first_eligible_grant_after_proven_authority_capacity_and_backed_demand_seconds_max"] == 5
    assert t["F"]["reclaim_deadline"] is None
    assert t["C12_storage"]["sqlite_main_db_cap_mib"] == 64


def test_synthetic_calibration_link_not_certification():
    rates = dict(zip(calibrate.PROFILES, [290., 30., 6., 29., 10.]))
    raw = json.dumps({"profiles": {name: {"median_saturated_rate": r} for name, r in rates.items()}}).encode()
    f = inputs.CalibratedInputs(
        {name: calibrate.spec(name, 10) for name in calibrate.TARGET_MS}, ["long", "short"], "primary",
        rates["primary"], 1., 3, 6,
        {"deployment": "native", "envelope": "matched-worker", "smoke": False,
         "reference_certified": False}, {"rates/rates.json": raw},
    )
    p = matrix.build_plan("native", "matched-worker", 2, frozen=f)
    assert not p["reference_certified"] and p["reference_status"] == "BLOCKED"
    assert p["calibration"]["status"] == "LINKED_UNCERTIFIED"
    assert p["calibration"]["snapshot_sha256"]["rates/rates.json"] == hashlib.sha256(raw).hexdigest()
    assert p["calibration"]["rates"] == rates
    assert p["calibration"]["workloads"]["serialization"]["payload_size"] == 65536
    assert all(r["offered_compute_per_second"] == r["rate_multiplier"] * rates["primary"]
               for r in p["blocks"] if r["profile"] == "primary")
    with pytest.raises(ValueError, match="mismatch"):
        matrix.build_plan("compose", "matched-worker", 2, frozen=f)


def test_source_hashes_use_posix_paths_with_windows_relative_paths(monkeypatch):
    relative_to = Path.relative_to

    def windows_relative_to(path, *other):
        return PureWindowsPath(*relative_to(path, *other).parts)

    monkeypatch.setattr(Path, "relative_to", windows_relative_to)
    hashes = matrix.source_hashes()
    assert hashes["docs/design/06-validation-roadmap.md"] == matrix.digest(
        matrix.ROOT / "docs/design/06-validation-roadmap.md")
    assert all("\\" not in path for path in hashes)


def test_preflight_index_bound_and_no_bypass(tmp_path):
    preflight = tmp_path / "preflight"
    preflight.mkdir()
    artifact = {"requested_deployment_not_verified": "compose",
                "requested_envelope": "primary", "assessment": {"status": "blocked"}}
    data = preflight / "preflight.json"
    data.write_bytes(matrix.json_bytes(artifact))
    (preflight / "sha256.json").write_bytes(matrix.json_bytes({"preflight.json": matrix.digest(data)}))
    linked = matrix.preflight_record(preflight, "compose", "matched-worker")
    assert linked["observation_assessment"] == {"status": "blocked"}
    assert not linked["reference_certified"]
    with pytest.raises(ValueError, match="mismatch"):
        matrix.preflight_record(preflight, "native", "primary")
    out = tmp_path / "dry"
    cmd = [sys.executable, "-m", "benchmarks.shared_matrix", "plan", "--deployment", "compose",
           "--envelope", "matched-worker", "--output", str(out), "--preflight", str(preflight)]
    subprocess.run(cmd, cwd=matrix.ROOT, check=True, capture_output=True)
    assert inputs.verify_index(out) == {"plan.json": matrix.digest(out / "plan.json")}
    p = inputs.read_json(out / "plan.json")
    assert p["preflight"] == linked
    assert p["candidate_source_hashes"]["docs/design/06-validation-roadmap.md"] == matrix.digest(
        matrix.ROOT / "docs/design/06-validation-roadmap.md")
    assert subprocess.run(cmd, cwd=matrix.ROOT, capture_output=True).returncode != 0
    assert subprocess.run(cmd + ["--force"], cwd=matrix.ROOT, capture_output=True).returncode != 0
    data.write_bytes(b"tampered\n")
    with pytest.raises(ValueError, match="hash mismatch"):
        matrix.preflight_record(preflight, "compose", "primary")
