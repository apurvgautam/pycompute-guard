"""Generate a dry, reference-blocked P2-06 preregistration recipe.

This module neither launches services nor generates traffic. Observed calibration
and preflight inputs may be linked, but are not reference certification.
"""
from __future__ import annotations

import argparse
from collections import Counter
from dataclasses import asdict
import hashlib
import json
import math
from pathlib import Path
import random
import subprocess
from typing import Any

from benchmarks import calibrate, inputs

ROOT = Path(__file__).resolve().parents[1]
PROJECTS = ("project-a", "project-b", "project-c")
MODES = (1, 2, 3, 4, 5, 6)
SHARED = (5, 6)
GIB = 2**30
REPETITIONS = 5
LANES = (
    ("H", .25), ("H", .7), ("midpoint", 1.), ("O", 1.5), ("O", 2.),
    ("A", .7), ("A", 1.5), ("H-policy-off", .7),
)
DISTRIBUTIONS = {
    "equal": {"relative_demand": [1, 1, 1]},
    "skew": {"relative_demand": [8, 1, 1]},
    "shift": {"active_project_counts": [1, 3, 2], "relative_demand": None,
              "pending": "freeze phase times, project identities and demand splits before trace generation"},
}
FAULTS = {
    "coordinator-shutdown-restart": "approved service process shutdown and restart with durable state",
    "coordinator-unavailable-60s": "C12 unavailable 60 s followed by restored connectivity",
    "client-disconnection": "controlled recovery scenario; not ordinary A-lane injected abandonment",
    "controlled-child-loss": "C07 real child loss while peer runs; delay confirmed whole-pool join",
    "controlled-parent-loss": "C07 parent loss with independently surviving child; verified operator containment required",
}
# All thresholds are copied from approved roadmap §4 and integration §6.
# No scoring or inference from absent samples is implemented here.
THRESHOLDS = {
    "status": "NOT_EVALUATED",
    "correctness": {
        "cases": [f"C{i:02}" for i in range(1, 13)],
        "violations_max": 0, "unauthorized_success_max": 0, "cross_project_leakage_max": 0,
        "unsafe_release_max": 0, "uncertain_permits_retained_until_proof_fraction_min": 1.,
        "C10_deployments": ["native", "compose", "hybrid"],
        "C10_cases": ["C01", "C03", "C04", "C06", "C08"],
    },
    "reference_load_scope": {
        "deployments": ["native", "compose"], "envelope": "primary",
        "profile": "primary", "distribution": "equal", "modes": [5, 6],
        "note": "primary quota-aware only, not supplementary matched-worker",
    },
    "H": {"multipliers": [.25, .7], "correct_offered_fraction_min": .99,
          "unsuccessful_offered_fraction_max": .01, "incorrect_checksums_max": 0},
    "H/O": {"light_p95_ms_max": 100, "light_p99_ms_max": 250, "unexpected_http_500s_max": 0,
            "coordinator_successful_rpc_operations": ["ACQUIRE", "READ", "COMPLETE"],
            "coordinator_rpc_p95_ms_max_each": 50, "coordinator_peak_memory_mib_max": 128},
    "O": {"multipliers": [1.5, 2.], "outcomes_accounted_fraction": 1.,
          "goodput_vs_same_mode_H_0.7R_min": .80, "immediate_rejection_p95_ms_max_if_observed": 100},
    "H-policy-off": {"multiplier": .7, "treatment_mode": 5, "comparator_mode": 4,
                     "goodput_ratio_min": .90, "successful_p95_ratio_max": 1.25,
                     "total_cpu_seconds_per_correct_invocation_ratio_max": 1.25},
    "paired_ratios": {"median_paired_block_must_pass": True, "individual_pairs_required": 4,
                      "pairs_total": 5, "individual_violation_limit_multiple": 2,
                      "rule": "no individual >2x its ratio limit"},
    "A": {"intentional_disconnects_report_separately": True, "extra_unintended_errors_max": 0,
          "full_lifetime_accounting": True},
    "C12_storage": {"fixed_row_cardinality_per_configuration": True,
                    "max_projects": 16, "max_slots": 256, "max_lanes": 16384,
                    "max_latest_recovery_rows": 256, "domain_rows": 1,
                    "sqlite_page_size_bytes": 4096, "sqlite_max_pages": 16384,
                    "sqlite_main_db_cap_mib": 64, "exclusive_state_volume_mib_min_at_max_config": 256,
                    "no_growth_with_completed_sequences": True},
    "T/H-30min": {"bounded_counts": True, "live_records_after_confirmed_drain_max": 0,
                  "children_after_confirmed_drain_max": 0, "memory_window_minutes": 5,
                  "memory_growth_max": "max(10% of first stabilized 5-min median, 32 MiB)",
                  "combined_process_tree": True, "C12_fixed_db_lane_rows_and_storage_bounds": True},
    "C05": {"global_G": 1, "continually_eligible_projects": 3, "controlled_opportunities_min": 120,
            "max_inter_grant_gap_inclusive": 3, "full_round_count_difference_max": 1,
            "no_free_slot_with_eligible_demand_after_owner_scheduling": True},
    "benchmark_fairness": {"lane": "O", "multiplier": 2., "same_as_reference_load_scope": True,
                           "equal_duration": True, "all_projects_continuously_eligible": True,
                           "qualifying_opportunities_per_trial_min": 120, "jain_min": .95,
                           "consecutive_other_grants_skipped_max": 2,
                           "insufficient": "BLOCKED P2-G; extend uniformly, never change S/eligibility or substitute C05"},
    "demand_shift": {"deployments": ["native", "compose"], "envelope": "primary", "profile": "primary", "multiplier": 2., "modes": [5, 6],
                     "newly_eligible_grant_within_opportunities_max": 3,
                     "must_remain_continuously_eligible": True,
                     "no_free_slot_with_eligible_demand_after_owner_scheduling": True,
                     "not_a_wall_clock_guarantee": True},
    "F": {"outage_seconds": 60, "healthy_evidence_backed_reconcile_after_connectivity_seconds_max": 10,
          "first_eligible_grant_after_proven_authority_capacity_and_backed_demand_seconds_max": 5,
          "reclaim_deadline": None, "no_unsafe_admission_during_outage": True,
          "no_proof": "censored, admissions closed"},
    "matched_worker": "mandatory safety, completeness and reproducibility; no new comparative performance threshold",
    "other_cells": "correctness and raw-report requirements; no extra quantitative performance threshold",
    "missing_or_insufficient": "BLOCKED, never PASS",
}

PROTOCOL = {
    "warmup_seconds": 60, "ordinary_measurement_seconds_min": 180, "drain_observation_seconds_max": 120,
    "sustained_measurement_seconds": 1800, "ordinary_repetitions": REPETITIONS,
    "cold_fresh_starts": 10, "recovery_repetitions_per_supported_scenario_min": 10,
    "minimum_offered_per_populated_workload_class": 1000, "minimum_offered_light": 1000,
    "measurement_extension": "uniform across compared modes for offered sample minima and fairness; freeze trace before any mode",
    "light_requests_per_second": 10, "light_rate_scope": "same traffic in every HTTP condition; freeze per-project routing", "queue_deadline_seconds": 1, "response_deadline_seconds": 3,
    "client_hard_deadline_seconds": 5, "policy_off_queue_deadline_seconds": None,
    "policy_off_response_deadline_seconds": None, "abandonment_fraction": .10,
    "arrival_miss_fraction_max": .01, "resource_sample_seconds": 1, "client_retries": False,
    "server_workers_per_project": 1, "pool_start_method": "spawn", "fresh_processes_per_trial": True,
    "numeric_library_threads": 1, "detached_subprocesses": False,
    "uncertain_drain": "preserve reservation; record remaining work and external approved cleanup, never force release",
    "generator_saturation_invalidates": True,
    "trace": "absolute open-loop scheduled arrivals, freeze shared trace and checksum before first mode",
    "pending": [
        "fixed disclosed common outstanding request cap sufficient for trace",
        "connection capacity, HTTP routing/server/connection settings and fixed injected abandonment offsets",
        "uniform trace/duration extension method including minimum qualifying fairness opportunities",
        "fault timing/containment approval; cold-start and single-active-project probe scope and settings",
        "exact dependency lock, images, kernel controls, storage policy, command and environment evidence",
    ],
}

REPORT_REQUIREMENTS = [
    "per-trial/project/class offered, sent, admitted, started, finished, rejected, abandonment and client outcome reconciliation",
    "correct goodput before deadline vs execution throughput incl post-abandonment; all offered denominator",
    "success, rejection, timeout and light p50/p95/p99 planned-send and actual-send latencies, sample counts",
    "local admission->reservation/claim, claim->owner valid grant application, separate receipt->owner application",
    "zero-wait handshake elapsed vs zero policy queue time; no late grant as successful admission",
    "coordinator-local receipt->durable commit, client-side per-operation per-attempt send->receipt RPC p50/p95/p99",
    "dispatch->submit acknowledgment, actual worker start/finish, delivery vs retirement; no subtraction of unsynchronized clocks",
    "no fabricated zeros; grant/RPC N/A modes 1-4, policy queue wait N/A modes 1-3; unavailable observations and exclusions explicit",
    "event-loop lag, process-tree CPU and peak memory labeled method, throttle, process/thread counts, retained submissions, abandoned CPU",
    "independent worker/claim/permit/queue/DB row/storage ledger including uncertain occupancy and coordinator process cost",
    "per-project eligibility windows, grant gap, Jain, CPU seconds and offered/accepted/success fractions",
    "fault, detection, confirmed retirement, reconciliation, first safe admission, stable throughput; censored recovery when unproven",
    "per-run percentile/sample counts, median/range across five, paired ratio range, no pooled percentile",
    "manifest, install/launch commands, raw per-request/event logs, per-second resources, checksums, hash index, invalid/failed/censored evidence",
]


def envelope_settings(envelope: str) -> dict[str, Any]:
    if envelope not in inputs.ENVELOPES:
        raise ValueError("unknown six-mode envelope")
    constrained = envelope == "constrained"
    cpu = 2 if constrained else 4
    memory = cpu * GIB
    return {"logical_cpus": cpu, "cpu_quota_equivalents": cpu, "memory_hard_bytes": memory,
            "affinity_cpus": None, "affinity_rule": "same logical CPUs and hard quota in all compared modes",
            "isolated_load_generator_required": True, "coordinator_inside_parent_envelope": True,
            "exact_kernel_controls": None}


def mode_settings(envelope: str, mode: int) -> dict[str, Any]:
    parent = envelope_settings(envelope)
    if mode not in MODES:
        raise ValueError("unknown shared benchmark mode")
    local = 1 if envelope != "primary" or mode in (2, 6) else 3
    guarded = mode >= 4
    coordinator = mode in SHARED
    global_limit = 1 if envelope == "constrained" else 3
    if mode in (2, 6):
        controls = {"kind": "fixed-equal", "cpu_quota_target": {"numerator": parent["logical_cpus"], "denominator": 3},
                    "memory_target_bytes": {"numerator": parent["memory_hard_bytes"], "denominator": 3},
                    "cpu_weights": None, "effective_kernel_values": None,
                    "pending": "freeze actual equal fractional quota and rounded memory controls; validate launch context before startup"}
    elif mode == 3:
        controls = {"kind": "equal-relative-weights", "child_hard_cpu_quota": None,
                    "child_hard_memory_limit": None, "relative_weights": [1, 1, 1],
                    "effective_kernel_values": None}
    else:
        controls = {"kind": "parent-only"}
    return {
        "mode": mode, "name": ("uncoordinated", "fixed-os-limits", "os-weights", "standalone",
                               "shared", "shared-plus-os-enforcement")[mode - 1],
        "applications": len(PROJECTS), "server_workers_per_application": 1,
        "pool_workers_per_application": local, "total_pool_workers": local * len(PROJECTS),
        "coordinator_processes": int(coordinator), "child_os": controls, "guard": guarded,
        "global": {"G": global_limit, "B": local * len(PROJECTS), "budget_source": "operator-explicit"} if coordinator else None,
        "expected_fixed_db_lane_rows": local * len(PROJECTS) if coordinator else None,
        "projects": [
            {"project": project, "pool_workers": local, "S_i": local if guarded else None,
             "Q_i": 2 * local if guarded else None, "P_p": global_limit if coordinator else None,
             "I_p": 1 if coordinator else None, "L_i": local if coordinator else None,
             "B_i": local if coordinator else None, "B_p": local if coordinator else None}
            for project in PROJECTS
        ],
        "validation": "verify credible effective launch bounds before starting; no oversized local pool or bypass",
        "deadlines": "guard queue/response policy" if guarded else "N/A; client deadline still applies",
    }


def repeat_order(seed: int, key: str, modes: tuple[int, ...], count: int) -> list[dict[str, Any]]:
    """Randomized Latin-square rotations, sampled without replacement per cycle.

    Five-of-six gives each mode/position 0 or 1 occurrences, not a promise
    of exact balance that is mathematically impossible with five repeats.
    """
    rng = random.Random(f"p2-06-shared-plan-v1:{seed}:{key}")
    base = list(modes)
    rng.shuffle(base)
    orders: list[list[int]] = []
    while len(orders) < count:
        cycle = [base[i:] + base[:i] for i in range(len(base))]
        rng.shuffle(cycle)
        orders.extend(cycle)
    trace_seeds = rng.sample(range(2**48), count)
    return [{"repetition": i + 1, "mode_order": order, "seed": trace_seeds[i]}
            for i, order in enumerate(orders[:count])]


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def json_bytes(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n").encode("utf-8")


def source_hashes() -> dict[str, str]:
    paths = [*(ROOT / "benchmarks").glob("*.py"), *(ROOT / "src/pycompute_guard").rglob("*.py"),
             *(ROOT / "docs/design").glob("*.md"), ROOT / "pyproject.toml", ROOT / "benchmarks/requirements.txt",
             ROOT / "CHECKLIST.md"]
    return {p.relative_to(ROOT).as_posix(): digest(p) for p in sorted(paths)}


def calibration_record(frozen: inputs.CalibratedInputs | None, deployment: str, envelope: str) -> dict[str, Any]:
    slots = 1 if envelope == "constrained" else 3
    base = {"reference_slots": slots, "reference_queue": slots * 2,
            "median_cpu_calls_per_profile": 100, "saturated_warmed_rate_runs": 5,
            "separate_by": ["deployment", "envelope", "workload"],
            "reference_certified": False}
    if frozen is None:
        return dict(base, status="BLOCKED_MISSING_CALIBRATION", provenance=None, workloads=None,
                    rates={name: None for name in calibrate.PROFILES}, mixed_order=None)
    p = frozen.provenance
    if p["deployment"] != deployment or p["envelope"] != envelope or frozen.slots != slots or frozen.queue != 2 * slots:
        raise ValueError("calibration block mismatch")
    if p["smoke"]:
        raise ValueError("smoke calibration cannot serve reference recipe")
    rate_report = json.loads(frozen.snapshots["rates/rates.json"])
    rates = {name: rate_report["profiles"][name]["median_saturated_rate"] for name in calibrate.PROFILES}
    if any(type(r) not in (int, float) or not math.isfinite(r) or r <= 0 for r in rates.values()):
        raise ValueError("invalid rate")
    return dict(base, status="LINKED_UNCERTIFIED", provenance=p,
                snapshot_sha256={name: hashlib.sha256(data).hexdigest() for name, data in sorted(frozen.snapshots.items())},
                workloads={name: asdict(item) for name, item in frozen.inputs.items()}, rates=rates,
                mixed_order=frozen.order)


def preflight_record(directory: Path, deployment: str, envelope: str) -> dict[str, Any]:
    index = inputs.verify_index(directory)
    data = inputs.read_json(directory / "preflight.json")
    if (data["requested_deployment_not_verified"] != deployment
            or data["requested_envelope"] != ("primary" if envelope == "matched-worker" else envelope)):
        raise ValueError("preflight recipe mismatch")
    return {"path": str(directory.resolve()), "index_sha256": digest(directory / "sha256.json"),
            "file_hashes": index, "observation_assessment": data["assessment"],
            "reference_certified": False}


def coverage() -> list[dict[str, Any]]:
    return [
        {"deployment": deployment, "envelope": envelope, "modes": list(SHARED if deployment == "hybrid" else MODES),
         "status": "BLOCKED_REFERENCE_EVIDENCE"}
        for deployment in inputs.DEPLOYMENTS for envelope in inputs.ENVELOPES
        if not (deployment == "hybrid" and envelope == "matched-worker")
    ] + [{"deployment": None, "envelope": "fractional-quota", "cpu_equivalents": 1.5,
          "status": "BLOCKED_PENDING_OPERATOR_INPUT",
          "pending": "separate experiment's exact controls, legal integer slot policy/override, mode/deployment scope and own calibration"}]


def build_plan(deployment: str, envelope: str, seed: int, *,
               frozen: inputs.CalibratedInputs | None = None, preflight: dict[str, Any] | None = None) -> dict[str, Any]:
    if deployment not in inputs.DEPLOYMENTS or envelope not in inputs.ENVELOPES:
        raise ValueError("unknown deployment or envelope")
    if deployment == "hybrid" and envelope == "matched-worker":
        raise ValueError("matched-worker block is native and Compose only")
    modes = SHARED if deployment == "hybrid" else MODES
    matched = envelope == "matched-worker"
    calibration = calibration_record(frozen, deployment, envelope)
    blocks: list[dict[str, Any]] = []
    prefix = f"{deployment}-{envelope}"

    def add(profile: str | None, distribution: str | None, lane: str, multiplier: float | None,
            repeat: dict[str, Any], *, fault: str | None = None) -> None:
        rate = calibration["rates"][profile] if profile is not None else None
        offered = rate * multiplier if rate is not None and multiplier is not None else None
        blocks.append({
            "id": f"{prefix}-{profile}-{distribution}-{lane}-{multiplier}-{fault}-r{repeat['repetition']}",
            "profile": profile, "distribution": distribution, "lane": lane, "rate_multiplier": multiplier,
            "reference_rate": rate, "offered_compute_per_second": offered,
            "fault": fault, "fixed_10_percent_abandonment": lane in ("A", "T"),
            "policy_off": lane == "H-policy-off", **repeat,
            "warmup_seconds": None if lane == "cold-start" else 60,
            "measurement_seconds_min": None if lane == "cold-start" else 1800 if lane in ("T", "H-30min") else 180,
            "measurement_seconds_planned": None, "drain_observation_seconds_max": 120,
            "trace_sha256": None, "trace_status": "PENDING_FROZEN_ARRIVALS" if lane != "cold-start" else "N/A",
            "status": "BLOCKED_NOT_RUN",
            "pending_settings": (["profile"] if profile is None else [])
                + (["distribution"] if distribution is None else [])
                + (["demand-shift phase boundaries and split"] if distribution == "shift" else [])
                + (["separate rate calibration"] if rate is None and multiplier is not None else [])
                + (["freeze uniform measurement window and arrival trace"] if lane != "cold-start" else ["cold probe settings"])
                + (["fault scenario fixture and approved timing/containment"] if fault else [])
                + (["selected active project and multiplier"] if lane == "isolated-single-active" else []),
        })

    for profile in ("primary",) if matched else calibrate.PROFILES:
        for distribution in ("equal",) if matched else DISTRIBUTIONS:
            key = f"{prefix}:{profile}:{distribution}"
            ordinary = repeat_order(seed, key, modes, REPETITIONS)
            for lane, multiplier in LANES:
                if lane == "H-policy-off" and matched:
                    continue
                for repeat in ordinary:
                    add(profile, distribution, lane, multiplier, repeat)
            add(profile, distribution, "T", 1.5, ordinary[0])
            protected_modes = tuple(mode for mode in modes if mode >= 4)
            add(profile, distribution, "H-30min", .7, repeat_order(seed, key + ":healthy-soak", protected_modes, 1)[0])
    # F profile/distribution and event offsets are not chosen by the approved
    # design. Freeze scope before a future runner builds actual arrival traces.
    for fault in FAULTS:
        for repeat in repeat_order(seed, prefix + ":" + fault, SHARED, 10):
            add(None, None, "F", .7, repeat, fault=fault)
    for repeat in repeat_order(seed, prefix + ":cold", modes, 10):
        add(None, None, "cold-start", None, repeat)
    if not matched:
        # Isolated-active-project obligation: exact rate/profile unspecified.
        for repeat in repeat_order(seed, prefix + ":single-active", modes, REPETITIONS):
            add(None, "single-active", "isolated-single-active", None, repeat)
    return {
        "schema_version": 1, "purpose": "dry shared six-mode preregistration, no execution",
        "reference_status": "BLOCKED", "reference_certified": False, "acceptance_authorized": False,
        "deployment": deployment, "envelope": envelope, "seed": seed,
        "candidate_git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "candidate_source_hashes": source_hashes(),
        "approval_record": {"decision": "D-04", "approved_design_commit": "e14feb5",
                            "checklist_sha256": digest(ROOT / "CHECKLIST.md"),
                            "binding": "design/06 original thresholds and design/08 integration §6"},
        "reference_host": {"system": "Linux", "architecture": "x86_64", "logical_cpus_min": 8,
                           "ram_bytes_min": 16 * GIB, "dedicated_otherwise_idle": True,
                           "generator": "separate machine or dedicated cores outside app envelope",
                           "required_observations": [
                               "physical topology/SMT, governors and frequency, kernel, runtime/container version",
                               "complete applicable v1/v2/hybrid cgroup hierarchy, actual paths/limits/weights, throttles",
                               "effective affinity/cpuset, hard memory/swap, worker launch and replacement context",
                               "network/loopback choice and transport, PID/thread counts and other processes",
                               "stable reserved load-generator capacity and actual scheduled arrival accuracy",
                           ]},
        "parent_envelope": envelope_settings(envelope), "mode_settings": [mode_settings(envelope, m) for m in modes],
        "comparison_limits": ["mode 2 vs 6 same child OS and one local worker; descriptive only",
                              "mode 4 vs 5 equivalent underload policy-off; overload intentionally differs",
                              "primary 1/3/4/5 vs 2/6 differing legal local concurrency, not pure scheduler overhead",
                              "matched-worker blocks separate from primary; coordinator only in 5/6 counted as treatment overhead",
                              "never pool native/Compose/hybrid or skew/idle/mixed/other envelopes"],
        "workload_requirements": {"cpu_target_ms": calibrate.TARGET_MS,
                                  "serialization_bytes": 65536, "mixed": "seeded alternating short/long",
                                  "small_inputs_results": True, "identical_checksum": True,
                                  "light_endpoint": "constant work without guard/executor"},
        "calibration": calibration, "preflight": preflight,
        "protocol": PROTOCOL, "distributions": DISTRIBUTIONS, "fault_scenarios": FAULTS,
        "paired_recipe_requirements": {"same_trace_bytes_within_block": True,
                                       "same_payloads_and_checksums": True,
                                       "same_common_envelope": True,
                                       "fresh_pool_and_app_per_mode": True,
                                       "fresh_coordinator_only_where_used": True,
                                       "warmup_must_exercise_all_workers": True,
                                       "no_rate_retune": True},
        "scenario_pending": {"F": "profile/distribution, fault timing, approved containment and supported scenarios; minimum ten per supported case per shared mode",
                             "cold-start": "freeze profile and readiness/first-correct result probe definition",
                             "isolated-single-active": "freeze project identity, workload, rate and isolated trace; one active of three apps"},
        "blocks": blocks, "block_counts": dict(Counter(b["lane"] for b in blocks)),
        "thresholds": THRESHOLDS, "report_requirements": REPORT_REQUIREMENTS, "required_coverage": coverage(),
        "reference_blockers": [
            "F-020/F-030 positive live resource and launch/worker completeness not certified",
            "F-043 deferred original P1 reference certification before P2-G",
            "F-045 preserve/investigate invalid comparator observation",
            "independent reference host, complete enforced common/child controls and generator isolation unverified",
            "actual shared runner, frozen traces, supported failure scenarios, deployment and storage evidence pending",
            "no actual fairness opportunities measured; mode 6 may be structurally insufficient, no alternative D-04 proposed",
            "operator-pending settings and approval not supplied; no local calibration or preflight can clear these blockers",
        ],
        "ordering": "seeded randomized rotations balanced as closely as five-of-six allows; repeat seed and mode order paired across ordinary lanes",
        "plan_not_results": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan",))
    parser.add_argument("--deployment", choices=inputs.DEPLOYMENTS, required=True)
    parser.add_argument("--envelope", choices=inputs.ENVELOPES, required=True)
    parser.add_argument("--seed", type=int, default=3457)
    parser.add_argument("--workloads", type=Path)
    parser.add_argument("--rates", type=Path)
    parser.add_argument("--preflight", type=Path, help="optional existing indexed preflight directory")
    parser.add_argument("--output", type=Path, required=True, help="new plan-only output directory")
    args = parser.parse_args()
    if bool(args.workloads) != bool(args.rates):
        parser.error("supply workloads and rates together, or neither")
    if args.output.exists():
        parser.error("output directory already exists")
    try:
        frozen = inputs.load(args.workloads, args.rates, profile="primary", deployment=args.deployment,
                             envelope=args.envelope, multiplier=1., smoke=False) if args.workloads else None
        preflight = preflight_record(args.preflight, args.deployment, args.envelope) if args.preflight else None
        plan = build_plan(args.deployment, args.envelope, args.seed, frozen=frozen, preflight=preflight)
        payload = json_bytes(plan)
    except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError, AttributeError) as exc:
        parser.error(f"invalid dry plan inputs: {exc}")
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output / "plan.json").write_bytes(payload)
    (args.output / "sha256.json").write_bytes(json_bytes({"plan.json": hashlib.sha256(payload).hexdigest()}))
    print(json.dumps({"output": str(args.output), "reference_status": "BLOCKED",
                      "block_counts": plan["block_counts"], "executed": False}))


if __name__ == "__main__":
    main()
