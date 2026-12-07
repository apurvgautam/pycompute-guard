"""Preregister bounded single-app blocks; execute only a fixed local smoke batch."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import subprocess
import sys
import time
from typing import Any

from benchmarks import calibrate, inputs
from benchmarks import run as runner

ROOT = Path(__file__).resolve().parents[1]
REPETITIONS = 5
MIN_OFFERED_PER_CLASS = 1000
WARMUP = 60
MEASUREMENT = 180
SOAK = 1800
DRAIN = 120
CAP = 512
ARRIVAL_LIMIT = 100_000
# All ordinary lanes use precisely the same repeat seeds for a profile.
LANES = (
    ("H", .25, False, False),
    ("H", .7, False, False),
    ("midpoint", 1., False, False),
    ("O", 1.5, False, False),
    ("O", 2., False, False),
    ("A", .7, True, False),
    ("A", 1.5, True, False),
    ("H-policy-off", .7, False, True),
)
THRESHOLDS = {
    "status": "proposed roadmap criteria; not evaluated by this tool",
    "scope": "primary profile, primary envelope, native and Compose, separate results",
    "all_trials": "zero invariant violations; retain all invalid/censored trials",
    "H": {"protected_correct_offered_fraction_min": .99,
          "protected_unsuccessful_offered_fraction_max": .01,
          "incorrect_checksums": 0, "light_p95_ms_max": 100, "light_p99_ms_max": 250},
    "H-policy-off": {"protected_to_bounded_goodput_min": .90,
                     "protected_to_bounded_success_p95_max": 1.25,
                     "protected_to_bounded_cpu_per_correct_invocation_max": 1.20,
                     "incremental_peak_memory_max": "max(20% of bounded peak, 32 MiB)"},
    "O": {"outcomes_accounted_fraction": 1., "protected_goodput_vs_paired_H_0.7R_min": .80,
          "unexpected_http_500s": 0, "immediate_rejection_p95_ms_max_if_observed": 100,
          "light_p95_ms_max": 100, "light_p99_ms_max": 250},
    "A": "intentional disconnect separate; no extra unintended errors; lifetime accounting",
    "T/H-30min": "bounded counts; zero live records/children after confirmed drain; last 5-min "
                 "median memory <= first stabilized 5-min median + max(10%, 32 MiB)",
    "paired_rule": "median paired block meets ratio, >=4/5 pairs pass, no individual >2x its ratio limit",
    "insufficient_or_missing": "BLOCKED; no manufactured tails or acceptance from a locally valid block",
}


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def json_bytes(value: Any) -> bytes:
    # Must match the runner's write_json encoding for smoke trace verification.
    return (json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")


def write_new(path: Path, value: Any) -> None:
    with path.open("xb") as stream:
        stream.write(json_bytes(value))


def source_hashes() -> dict[str, str]:
    paths = [*(ROOT / "benchmarks").glob("*.py"), *(ROOT / "src/pycompute_guard").glob("*.py")]
    return {str(p.relative_to(ROOT)): digest(p) for p in sorted(paths)}


def shuffled(seed: int) -> list[str]:
    order = list(runner.MODES)
    random.Random(seed).shuffle(order)
    return order


def balanced_seeds(seed: int, profile: str) -> list[int]:
    """Four randomized rotations balance every mode in every position; a fifth is extra.

    Search integer seeds (bounded) for the desired permutations, matching the
    runner's existing seed-to-mode-order contract rather than changing it.
    """
    rng = random.Random(f"p1-07-matrix-v1:{seed}:{profile}")
    order = list(runner.MODES)
    rng.shuffle(order)
    rotations = [order[i:] + order[:i] for i in range(len(order))]
    rng.shuffle(rotations)
    extra = list(order)
    rng.shuffle(extra)
    result: list[int] = []
    start = rng.randrange(2**48)
    for target in rotations + [extra]:
        for candidate in range(start, start + 10_000):
            if shuffled(candidate) == target:
                result.append(candidate)
                start = candidate + 1
                break
        else:
            raise ValueError("could not preregister balanced mode order")
    return result


def duration_for(profile: str, rate: float) -> int:
    """A common integer duration, based solely on *offered* sample counts."""
    needed_compute = MIN_OFFERED_PER_CLASS * (2 if profile == "mixed" else 1)
    # Frozen calibration rates are positive, and bounded below by one
    # verified completion in a calibration measurement window.
    duration = max(MEASUREMENT, math.ceil(MIN_OFFERED_PER_CLASS / 10),
                   math.ceil(needed_compute / rate))
    while int(rate * duration) < needed_compute:
        duration += 1
    return duration


def offered_counts(profile: str, rate: float, warmup: int, duration: int,
                   order: list[str]) -> dict[str, Any]:
    measure_count = int(rate * duration)
    warm_count = int(rate * warmup)
    classes = {profile: measure_count}
    if profile == "mixed":
        first, second = order[warm_count % 2], order[(warm_count + 1) % 2]
        classes = {first: (measure_count + 1) // 2, second: measure_count // 2}
    return {"measurement_compute_by_class": classes, "measurement_light": 10 * duration,
            "warmup_compute": warm_count, "warmup_light": 10 * warmup,
            "total": measure_count + warm_count + 10 * (duration + warmup)}


def block_id(profile: str, lane: str, multiplier: float, repetition: int) -> str:
    return f"{profile}-{lane}-{multiplier:g}R-rep-{repetition:02}"


def make_block(*, profile: str, lane: str, multiplier: float, abandonment: bool,
               policy_off: bool, repetition: int, seed: int, reference_rate: float,
               frozen: inputs.CalibratedInputs, output: Path, smoke_execution: bool = False) -> dict[str, Any]:
    rate = reference_rate * multiplier
    soak = lane in ("T", "H-30min")
    warmup = 1 if smoke_execution else WARMUP
    duration = 2 if smoke_execution else SOAK if soak else duration_for(profile, rate)
    drain = 20 if smoke_execution else DRAIN
    cap = 256 if smoke_execution else CAP
    counts = offered_counts(profile, rate, warmup, duration, frozen.order)
    ident = block_id(profile, lane, multiplier, repetition)
    reasons = []
    if not .1 <= rate <= (200 if smoke_execution else 500):
        reasons.append("offered_rate_outside_runner_or_smoke_bounds")
    if not 1 <= frozen.slots <= 4 or not 0 <= frozen.queue <= 32:
        reasons.append("slots_or_queue_outside_runner_bounds")
    if duration > SOAK:
        reasons.append("minimum_offered_samples_require_more_than_1800_seconds")
    if (rate + 10) * (warmup + duration) > ARRIVAL_LIMIT:
        reasons.append("trace_over_100000_arrival_safety_ceiling")
    if min(counts["measurement_compute_by_class"].values()) < 1:
        reasons.append("missing_offered_workload_class")
    if not smoke_execution and (min(counts["measurement_compute_by_class"].values()) < MIN_OFFERED_PER_CLASS
                                or counts["measurement_light"] < MIN_OFFERED_PER_CLASS):
        reasons.append("insufficient_offered_samples_at_planned_duration")
    provenance = frozen.provenance
    trial_root = output / "trials" if smoke_execution else output.with_name(output.name + "-trials")
    command = [sys.executable, "-m", "benchmarks.run", "--output", str(trial_root / ident),
               "--workloads", provenance["workloads_path"], "--rates", provenance["rates_path"],
               "--deployment", provenance["deployment"], "--envelope", provenance["envelope"],
               "--profile", profile, "--rate-multiplier", str(multiplier), "--warmup", str(warmup),
               "--duration", str(duration), "--drain", str(drain), "--cap", str(cap), "--seed", str(seed)]
    if provenance["smoke"]:
        command.append("--calibration-smoke")
    if abandonment:
        command.append("--abandonment")
    if policy_off:
        command.append("--policy-off")
    row: dict[str, Any] = {
        "id": ident, "profile": profile, "lane": lane, "multiplier": multiplier,
        "reference_rate": reference_rate, "offered_compute_per_second": rate,
        "repetition": repetition, "seed": seed, "mode_order": shuffled(seed),
        "abandonment": abandonment, "policy_off": policy_off,
        "warmup_seconds": warmup, "measurement_seconds": duration, "drain_seconds": drain,
        "cap": cap, "offered_counts": counts, "blocked_reasons": reasons,
        "status": "BLOCKED_RUNNER_LIMIT" if reasons else "PLANNED_NOT_AUTHORIZED",
        "argv": None if reasons else command,
        "trace_recipe": {"generator": "benchmarks.run.make_trace", "seed": seed,
                         "light_per_second": 10, "mixed_order": frozen.order,
                         "injected_abort_ms": 50 if abandonment else None,
                         "injected_abort_count": (counts["warmup_compute"] // 10 +
                                                  sum(counts["measurement_compute_by_class"].values()) // 10
                                                  if abandonment else 0)},
    }
    if smoke_execution and not reasons:
        profile_inputs = inputs.CalibratedInputs(frozen.inputs, frozen.order, profile, rate,
                                                  multiplier, frozen.slots, frozen.queue,
                                                  frozen.provenance, frozen.snapshots)
        trace = runner.make_trace(warmup, duration, rate, seed, None, None, abandonment, frozen=profile_inputs)
        row["trace_sha256_expected"] = hashlib.sha256(json_bytes([runner.arrival_record(a) for a in trace])).hexdigest()
    return row


def unavailable_coverage(deployment: str, envelope: str) -> list[dict[str, Any]]:
    return [
        {"lane": "F", "profiles": list(calibrate.PROFILES), "multiplier": .7,
         "required_repetitions": ">=10 per supported failure scenario",
         "status": "BLOCKED", "reason": "runner has no approved controlled failure/recovery facility"},
        {"lane": "cold-start", "profiles": list(calibrate.PROFILES), "required_repetitions": 10,
         "status": "BLOCKED", "reason": "runner lacks dedicated readiness/first-correct-result cold-start probe"},
        {"lane": "non-HTTP", "deployment": "native", "status": "BLOCKED",
         "reason": "matched standalone async direct-pool comparison not implemented"},
        {"lane": "fractional-quota", "quota_cpu": 1.5, "status": "BLOCKED",
         "reason": "fractional envelope and its independently validated calibration/slot setup unsupported"},
        {"lane": "reference-environments", "covered_label": f"{deployment}/{envelope}",
         "status": "BLOCKED", "reason": "each other required native/Compose primary/constrained envelope "
         "needs its own frozen rates, plan and verified controls; labels do not certify setup"},
    ]


def build_plan(frozen: inputs.CalibratedInputs, output: Path, seed: int, *,
               smoke_execution: bool = False) -> dict[str, Any]:
    p = frozen.provenance
    rate_report = json.loads(frozen.snapshots["rates/rates.json"])
    rates = {name: rate_report["profiles"][name]["median_saturated_rate"] for name in calibrate.PROFILES}
    rows = []
    if smoke_execution:
        # Two *small* locally bounded blocks: no caller-controlled duration,
        # concurrency, rate multiplier, modes, extra repetitions or target.
        for profile in ("long", "mixed"):
            rows.append(make_block(profile=profile, lane="smoke", multiplier=.25, abandonment=False,
                                   policy_off=True, repetition=1, seed=balanced_seeds(seed, profile)[0],
                                   reference_rate=rates[profile], frozen=frozen, output=output,
                                   smoke_execution=True))
    else:
        for profile in calibrate.PROFILES:
            seeds = balanced_seeds(seed, profile)
            for repetition, repeat_seed in enumerate(seeds, 1):
                for lane, multiplier, abandonment, policy_off in LANES:
                    rows.append(make_block(profile=profile, lane=lane, multiplier=multiplier,
                                           abandonment=abandonment, policy_off=policy_off, repetition=repetition,
                                           seed=repeat_seed, reference_rate=rates[profile], frozen=frozen, output=output))
            # One full four-mode block for each soak. This also runs the
            # comparators on healthy soak (the roadmap requires protected).
            for lane, multiplier, abandonment in (("T", 1.5, True), ("H-30min", .7, False)):
                rows.append(make_block(profile=profile, lane=lane, multiplier=multiplier,
                                       abandonment=abandonment, policy_off=False, repetition=1, seed=seeds[0],
                                       reference_rate=rates[profile], frozen=frozen, output=output))
    # All paths, seeds and candidate hashes are frozen before first invocation.
    return {
        "schema_version": 1, "purpose": "local smoke execution only" if smoke_execution else "reference recipe only",
        "reference_certified": False, "acceptance_authorized": False,
        "preflight_required": True, "environment_controls_verified": False,
        "seed": seed, "deployment": p["deployment"], "envelope": p["envelope"],
        "slots": frozen.slots, "queue": frozen.queue,
        "calibration_smoke": p["smoke"], "calibration": p, "profile_reference_rates": rates,
        "trial_root": str(output / "trials" if smoke_execution else output.with_name(output.name + "-trials")),
        "python": sys.version, "platform": platform.platform(), "python_executable": sys.executable,
        "candidate_source_hashes": source_hashes(),
        "candidate_git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "roadmap_sha256": digest(ROOT / "docs/design/06-validation-roadmap.md"),
        "repetition_rules": {"ordinary": REPETITIONS, "soak_per_profile": 1,
                             "minimum_offered_per_class_and_light": MIN_OFFERED_PER_CLASS,
                             "mode_order": "first four repeats are position-balanced; fifth is randomized extra"},
        "thresholds": THRESHOLDS,
        "blocks": rows, "block_counts": dict(Counter(row["status"] for row in rows)),
        "unavailable_coverage": unavailable_coverage(p["deployment"], p["envelope"]),
        "limitations": ["commands are recipes, not approval or environment validation",
                        "common trace generated and pinned by runner before first mode; recipe pinned here",
                        "warmup worker coverage and actual successful sample counts require observed evidence",
                        "fixed common safety cap can invalidate overload; never delete invalid runs",
                        "no matched-semantics acceptance or automatic P1-G scoring"],
    }


def verify_inputs_and_candidate(plan: dict[str, Any]) -> None:
    if source_hashes() != plan["candidate_source_hashes"]:
        raise ValueError("candidate source changed after plan freeze")
    p = plan["calibration"]
    for stage, file in (("workloads", "workloads.json"), ("rates", "rates.json")):
        path = Path(p[f"{stage}_path"])
        index_key = "workload_index_sha256" if stage == "workloads" else "rate_index_sha256"
        if (path.name != file or digest(path) != p[f"{stage}_sha256"]
                or digest(path.parent / "sha256.json") != p[index_key]):
            raise ValueError("frozen calibration changed after plan freeze")
        inputs.verify_index(path.parent)


def examine_result(path: Path, row: dict[str, Any], plan: dict[str, Any], returncode: int) -> tuple[list[str], bool]:
    """Check local block identity/integrity and whether sequential continuation is safe.

    A local runner failure is preserved even if its index is intact. Absence
    of cleanup evidence means stop, not 'try another block'.
    """
    reasons = [] if returncode == 0 else [f"runner_exit:{returncode}"]
    try:
        inputs.verify_index(path)
        manifest = inputs.read_json(path / "manifest.json")
        schema = manifest.get("schema_version")
        if type(schema) is not int or schema not in (6, 7):
            raise ValueError("unsupported runner manifest schema")
        comparison = inputs.read_json(path / "comparison.json")
        expected_modes = row["mode_order"]
        if manifest["mode_order"] != expected_modes or set(comparison) != set(expected_modes):
            reasons.append("mode_order_or_mode_set_mismatch")
        settings = manifest["settings"]
        for key, expected in (("seed", row["seed"]), ("profile", row["profile"]),
                              ("rate", row["offered_compute_per_second"]), ("rate_multiplier", row["multiplier"]),
                              ("warmup", row["warmup_seconds"]), ("duration", row["measurement_seconds"]),
                              ("drain", row["drain_seconds"]), ("cap", row["cap"]),
                              ("policy_off", row["policy_off"]), ("abandonment", row["abandonment"]),
                              ("deployment", plan["deployment"]), ("envelope", plan["envelope"]),
                              ("slots", plan["slots"]), ("queue", plan["queue"]), ("calibration_smoke", True)):
            if settings[key] != expected:
                reasons.append(f"manifest_setting_mismatch:{key}")
        provenance = manifest["calibrated_inputs"]
        for key in ("workloads_sha256", "rates_sha256", "workload_index_sha256", "rate_index_sha256"):
            if provenance[key] != plan["calibration"][key]:
                reasons.append(f"calibration_mismatch:{key}")
        if manifest["candidate_source_hashes"] != plan["candidate_source_hashes"]:
            reasons.append("candidate_hashes_mismatch")
        if not manifest["trace_sha256"] == digest(path / "trace.json") == row["trace_sha256_expected"]:
            reasons.append("trace_mismatch")
        # Separate evidence/cleanup failure from ordinary, corroborated
        # local invalid reasons. The latter need not prevent a subsequent
        # fresh smoke block when the runner has proved process cleanup.
        cleanup_confirmed = not any(r != f"runner_exit:{returncode}" for r in reasons)
        any_invalid = False
        for mode in expected_modes:
            summary = inputs.read_json(path / mode / "summary.json")
            invalid = summary["invalid_reasons"]
            if not isinstance(invalid, list) or not all(isinstance(reason, str) for reason in invalid):
                raise ValueError("invalid reason schema")
            projection = {key: summary[source] for key, source in (
                ("classes", "classes"), ("invalid_reasons", "invalid_reasons"),
                ("execution", "execution_observations"), ("resources", "resource_observations"),
                ("workload_classes", "workload_classes"),
            )}
            # The v7 runner adds the protected private trace report to the
            # projection; comparator modes explicitly record null. Historical
            # v6 evidence predates the field and uses the original projection.
            if schema == 7:
                trace_report = summary["guard_trace"]
                if (mode == "protected" and not isinstance(trace_report, dict)
                        or mode != "protected" and trace_report is not None):
                    cleanup_confirmed = False
                    reasons.append(f"{mode}:guard_trace_type_mismatch")
                projection["guard_trace"] = trace_report
            elif "guard_trace" in summary:
                cleanup_confirmed = False
                reasons.append(f"{mode}:unexpected_guard_trace_for_v6")
            # Compare the entire runner-defined projection, including its
            # shape and JSON value types, not just the copied invalid reasons.
            if json_bytes(comparison[mode]) != json_bytes(projection):
                cleanup_confirmed = False
                reasons.append(f"{mode}:comparison_summary_mismatch")
            expected_counts = row["offered_counts"]
            if (summary["classes"]["compute"]["offered"] != sum(expected_counts["measurement_compute_by_class"].values())
                    or summary["classes"]["light"]["offered"] != expected_counts["measurement_light"]
                    or {name: data["offered"] for name, data in summary["workload_classes"].items()}
                    != expected_counts["measurement_compute_by_class"]):
                cleanup_confirmed = False
                reasons.append(f"{mode}:summary_offered_counts_mismatch")
            any_invalid |= bool(invalid)
            reasons.extend(f"{mode}:{reason}" for reason in invalid)
            if summary["trial_timing"].get("process_group_gone_observed") is not True:
                cleanup_confirmed = False
                reasons.append(f"{mode}:cleanup_not_confirmed")
        if returncode != int(any_invalid):
            cleanup_confirmed = False
            reasons.append("runner_exit_summary_mismatch")
        return reasons, cleanup_confirmed
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
        reasons.append(f"incomplete_or_invalid_runner_evidence:{type(exc).__name__}:{exc}")
        return reasons, False


def execute_smoke(output: Path, plan: dict[str, Any]) -> bool:
    if (plan["purpose"] != "local smoke execution only" or not plan["calibration_smoke"]
            or plan["deployment"] != "native" or plan["envelope"] != "constrained"
            or plan["slots"] != 1 or plan["queue"] != 2 or len(plan["blocks"]) != 2):
        raise ValueError("only the internally constructed, fixed two-block smoke can execute")
    plan_sha = hashlib.sha256(json_bytes(plan)).hexdigest()
    results = []
    safe = True
    for row in plan["blocks"]:
        result: dict[str, Any] = {"id": row["id"], "invalid_reasons": list(row["blocked_reasons"])}
        results.append(result)
        if row["blocked_reasons"]:
            result["status"] = "BLOCKED_RUNNER_LIMIT"
            continue
        if not safe:
            result.update(status="NOT_RUN", invalid_reasons=["earlier_block_cleanup_or_execution_uncertain"])
            continue
        try:
            if digest(output / "plan.json") != plan_sha:
                raise ValueError("plan changed after freeze")
            verify_inputs_and_candidate(plan)
            # No supplied executable or arbitrary argv, and never dispatch a
            # saved plan. CLI creates these two recipes internally in memory.
            env = os.environ.copy()
            env["PYTHONPATH"] = str(ROOT / "src")
            result["started_at_unix"] = time.time()
            with (output / f"{row['id']}.log").open("xb") as log:
                completed = subprocess.run(row["argv"], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
            result["returncode"] = completed.returncode
            path = output / "trials" / row["id"]
            reasons, safe = examine_result(path, row, plan, completed.returncode)
            result["invalid_reasons"].extend(reasons)
            result["cleanup_confirmed"] = safe
            result["status"] = "INVALID_LOCAL" if reasons else "VALID_LOCAL_ONLY"
        except (OSError, ValueError, KeyError, TypeError, KeyboardInterrupt) as exc:
            safe = False
            result.update(status="INVALID_LOCAL", cleanup_confirmed=False,
                          invalid_reasons=[f"orchestration_error:{type(exc).__name__}:{exc}"])
        finally:
            result["finished_at_unix"] = time.time()
    valid = all(row["status"] == "VALID_LOCAL_ONLY" for row in results)
    write_new(output / "results.json", {"schema_version": 1, "plan_sha256": plan_sha,
                                       "reference_certified": False, "valid_local_only": valid, "blocks": results})
    return valid


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "smoke"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workloads", type=Path, required=True)
    parser.add_argument("--rates", type=Path, required=True)
    parser.add_argument("--deployment", choices=inputs.DEPLOYMENTS, required=True)
    parser.add_argument("--envelope", choices=("primary", "constrained"), required=True)
    parser.add_argument("--seed", type=int, default=3457)
    parser.add_argument("--calibration-smoke", action="store_true",
                        help="explicitly allow smoke calibration; required for smoke execution")
    args = parser.parse_args()
    if Path.cwd().resolve() != ROOT:
        parser.error("run from the repository root")
    if args.output.exists():
        parser.error("output directory already exists")
    if args.action == "plan" and args.output.with_name(args.output.name + "-trials").exists():
        parser.error("planned trial output directory already exists")
    smoke_execution = args.action == "smoke"
    if smoke_execution and (not args.calibration_smoke or args.deployment != "native"
                            or args.envelope != "constrained" or os.name != "posix"):
        parser.error("smoke requires native/constrained POSIX smoke calibrations")
    output = args.output.resolve()
    try:
        frozen = inputs.load(args.workloads.resolve(), args.rates.resolve(), profile="primary",
                             deployment=args.deployment, envelope=args.envelope, multiplier=1.,
                             smoke=args.calibration_smoke)
        plan = build_plan(frozen, output, args.seed, smoke_execution=smoke_execution)
    except (OSError, ValueError, KeyError, IndexError, TypeError, OverflowError, AttributeError) as exc:
        parser.error(f"invalid matrix inputs: {exc}")
    output.mkdir(parents=True)
    write_new(output / "plan.json", plan)
    valid = execute_smoke(output, plan) if smoke_execution else True
    hashes = {str(p.relative_to(output)): digest(p) for p in sorted(output.rglob("*")) if p.is_file()}
    write_new(output / "sha256.json", hashes)
    print(json.dumps({"output": str(output), "blocks": plan["block_counts"],
                      "reference_certified": False, "smoke_valid_local_only": valid if smoke_execution else None}))
    if not valid:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
