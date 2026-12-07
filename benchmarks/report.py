"""Read-only matrix evidence analysis; never dispatch recipes or certify hosts."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import hashlib
import math
from pathlib import Path
from statistics import median
from typing import Any

from benchmarks import inputs, matrix

MODES = ("unmanaged", "bounded", "uvicorn", "protected")
VALID = "VALID_LOCAL_ONLY"
MIN_TAIL_SAMPLES = 1000  # conservative reporter sufficiency rule, not a new release gate
PROJECTION = {"classes": "classes", "invalid_reasons": "invalid_reasons",
              "execution": "execution_observations", "resources": "resource_observations",
              "workload_classes": "workload_classes"}


def require(condition: bool, reason: str) -> None:
    inputs.require(condition, reason)


def finite(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def count(value: Any) -> bool:
    return type(value) is int and value >= 0


def read(path: Path) -> Any:
    return inputs.read_json(path)


def fingerprint(path: Path) -> str:
    return matrix.digest(path)


def class_metrics(data: dict[str, Any], offered: int, duration: float) -> dict[str, Any]:
    """Check sample denominators and distinguish missing observations from zero."""
    outcomes = data["outcomes"]
    missing = data["missing_or_duplicate_records"]
    sent = data["sent"]
    require(data["offered"] == offered and offered > 0 and count(missing) and count(sent)
            and sent <= offered and isinstance(outcomes, dict)
            and all(count(v) for v in outcomes.values())
            and sum(outcomes.values()) + missing == offered, "class accounting mismatch")
    success = outcomes.get("correct_success", 0)
    goodput = data["correct_goodput_per_second"]
    require(finite(goodput) and goodput == success / duration, "goodput mismatch")
    if "correct_success_samples" in data:
        require(data["correct_success_samples"] == success, "correct success sample mismatch")
    latencies = data["latency_by_outcome"]
    require(set(latencies) == set(outcomes), "outcome latency set mismatch")
    for outcome, distributions in latencies.items():
        require(set(distributions) == {"from_send_ms", "from_planned_ms"}, "latency basis mismatch")
        for dist in distributions.values():
            n = dist["n"]
            require(count(n) and n <= outcomes[outcome], "invalid latency sample count")
            values = [dist[f"p{p}"] for p in (50, 95, 99)]
            require(all(finite(v) for v in values) and values == sorted(values) if n else
                    all(v is None for v in values), "invalid latency percentile")
        require(distributions["from_send_ms"]["n"] == distributions["from_planned_ms"]["n"],
                "latency sample count mismatch")
    require(sum(v["from_send_ms"]["n"] for v in latencies.values()) == sent,
            "sent sample count mismatch")
    return {"offered": offered, "sent": sent, "missing_or_duplicate_records": missing,
            "outcomes": outcomes, "correct_goodput_per_second": goodput,
            "correct_fraction_of_offered": success / offered,
            "unsuccessful_fraction_of_offered": (offered - success) / offered,
            "latency_by_outcome": latencies}


def check_manifest(path: Path, row: dict[str, Any], plan: dict[str, Any]) -> dict[str, Any]:
    manifest = read(path / "manifest.json")
    require(manifest["schema_version"] in (6, 7), "unsupported trial schema")
    require(manifest["mode_order"] == row["mode_order"], "mode order mismatch")
    for field, value in (("candidate_source_hashes", plan["candidate_source_hashes"]),
                         ("git_head", plan["candidate_git_head"]), ("python", plan["python"]),
                         ("platform", plan["platform"])):
        require(manifest[field] == value, f"manifest mismatch: {field}")
    settings = manifest["settings"]
    for key, expected in (
        ("seed", row["seed"]), ("profile", row["profile"]), ("rate", row["offered_compute_per_second"]),
        ("rate_multiplier", row["multiplier"]), ("warmup", row["warmup_seconds"]),
        ("duration", row["measurement_seconds"]), ("drain", row["drain_seconds"]), ("cap", row["cap"]),
        ("policy_off", row["policy_off"]), ("abandonment", row["abandonment"]),
        ("deployment", plan["deployment"]), ("envelope", plan["envelope"]),
        ("slots", plan["slots"]), ("queue", plan["queue"]), ("calibration_smoke", plan["calibration_smoke"]),
    ):
        require(settings[key] == expected, f"manifest setting mismatch: {key}")
    provenance = manifest["calibrated_inputs"]
    for key, expected in (("profile", row["profile"]), ("reference_rate", row["reference_rate"]),
                         ("rate_multiplier", row["multiplier"]), ("offered_rate", row["offered_compute_per_second"])):
        require(provenance[key] == expected, f"calibration mismatch: {key}")
    for key, relative in (
        ("workloads_sha256", "workload/workloads.json"), ("rates_sha256", "rates/rates.json"),
        ("workload_index_sha256", "workload/sha256.json"), ("rate_index_sha256", "rates/sha256.json"),
    ):
        require(provenance[key] == plan["calibration"][key] == fingerprint(path / "calibration-inputs" / relative),
                f"calibration hash mismatch: {key}")
    trace_hash = fingerprint(path / "trace.json")
    require(manifest["trace_sha256"] == trace_hash == row.get("trace_sha256_expected", trace_hash),
            "trace hash mismatch")
    # Reference recipes pin a generator and seed, not precomputed trace bytes.
    # Check the runner's pinned trace counts as well as summary counts.
    trace = read(path / "trace.json")
    expected_counts = row["offered_counts"]
    classes = Counter(a["workload_class"] for a in trace if a["phase"] == "measure" and a["kind"] == "compute")
    require(len(trace) == expected_counts["total"] and len({a["id"] for a in trace}) == len(trace)
            and classes == expected_counts["measurement_compute_by_class"]
            and sum(a["phase"] == "measure" and a["kind"] == "light" for a in trace) == expected_counts["measurement_light"]
            and sum(a["phase"] == "warmup" and a["kind"] == "compute" for a in trace) == expected_counts["warmup_compute"]
            and sum(a["phase"] == "warmup" and a["kind"] == "light" for a in trace) == expected_counts["warmup_light"]
            and sum(a["abandon_after"] is not None for a in trace) == row["trace_recipe"]["injected_abort_count"],
            "trace count mismatch")
    return manifest


GUARD_FILES = ("guard-trace.jsonl", "guard-trace-metadata.json", "guard-trace-accounting.json")


def guard_replay_issues(path: Path, mode: str, replay: Any, index: dict[str, str],
                        compute: dict[str, Any]) -> list[str]:
    """Confirm v7 replay availability and a few directly corroborated facts.

    This is not a second event-level replay. An indexed but absent, failed,
    or contradictory replay must never qualify a locally valid v7 block.
    """
    present = {name for name in GUARD_FILES if str(Path(mode) / name) in index}
    if mode != "protected":
        return ["unexpected_comparator_guard_trace"] if replay is not None or present else []
    reasons = []
    if present != set(GUARD_FILES):
        reasons.append("missing_guard_trace_evidence")
    if not isinstance(replay, dict) or replay.get("valid") is not True:
        return [*reasons, "guard_trace_invalid_or_unavailable"]
    if reasons:
        return reasons
    try:
        require(replay["invalid_reasons"] == [] and replay["observed_final_state"] == "closed"
                and replay["failed_state_observed"] is False
                and replay["shutdown_proven_observed"] is True
                and replay["shutdown_unproven_observed"] is False
                and replay["unresolved_replayed_attempts"] == []
                and replay["observed_uncertain_unresolved_attempts"] == []
                and replay["observed_sequence_gaps"] == replay["trailing_missing_sequences_from_metadata"]
                == replay["cumulative_dropped_events"] == 0, "inconsistent valid replay")
        raw, meta_file, account_file = (path / mode / name for name in GUARD_FILES)
        metadata = read(meta_file)
        with raw.open("rb") as stream:
            raw_count = sum(1 for _ in stream)
        require(metadata == replay["metadata"] and metadata["collection_finalized"] is True
                and metadata["dropped"] == 0 and raw_count > 0
                and raw_count == metadata["written_events"] == replay["observed_event_count"]
                == replay["last_observed_sequence"], "guard replay metadata/event count mismatch")
        arrivals = {a["id"]: a["phase"] for a in read(path / "trace.json") if a["kind"] == "compute"}
        accounting = read(account_file)
        require(isinstance(accounting, list) and len(accounting) == len(arrivals)
                and {r["id"]: r["phase"] for r in accounting} == arrivals
                and all(isinstance(r["client_outcomes"], list) and len(r["client_outcomes"]) == 1
                        for r in accounting), "guard replay accounting coverage mismatch")
        outcomes = Counter(r["client_outcomes"][0] for r in accounting if r["phase"] == "measure")
        require(outcomes == compute["outcomes"], "guard replay accounting outcome mismatch")
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
        reasons.append(f"guard_trace_inconsistent:{type(exc).__name__}:{exc}")
    return reasons


def examine(path: Path, row: dict[str, Any], plan: dict[str, Any],
            recorded: dict[str, Any] | None) -> dict[str, Any]:
    block = {key: row[key] for key in ("id", "profile", "lane", "multiplier", "repetition", "seed",
                                       "policy_off", "abandonment", "reference_rate", "measurement_seconds")}
    block.update(status="MISSING", reasons=[], modes={}, recorded_result=recorded, evidence_index_sha256=None,
                 workload_names=sorted(row["offered_counts"]["measurement_compute_by_class"]),
                 offered_counts=row["offered_counts"], injected_abort_count_all_phases=row["trace_recipe"]["injected_abort_count"])
    if row["blocked_reasons"]:
        block.update(status="BLOCKED", reasons=row["blocked_reasons"])
        if path.exists():
            block["reasons"] = [*block["reasons"], "unexpected evidence for blocked recipe"]
        return block
    if not path.exists():
        if recorded and recorded["status"] != "NOT_RUN":
            block.update(status="INVALID", reasons=["recorded trial evidence missing"])
        elif recorded:
            block.update(status="NOT_RUN", reasons=recorded["invalid_reasons"])
        else:
            block["reasons"] = ["no trial directory"]
        return block
    try:
        index = inputs.verify_index(path)
        block["evidence_index_sha256"] = fingerprint(path / "sha256.json")
        manifest = check_manifest(path, row, plan)
        block["trace_sha256"] = manifest["trace_sha256"]
        block["observed_environment_sha256"] = hashlib.sha256(matrix.json_bytes({
            field: manifest[field] for field in ("dependencies", "python", "platform", "cpu_logical", "host_memory_bytes", "machine")
        })).hexdigest()
        comparison = read(path / "comparison.json")
        require(set(comparison) == set(MODES), "comparison mode set mismatch")
        expected = row["offered_counts"]
        duration = row["measurement_seconds"]
        for mode in MODES:
            summary = read(path / mode / "summary.json")
            require(summary["mode"] == mode and summary["policy"] == {
                "slots": plan["slots"], "queue": plan["queue"], "policy_off": row["policy_off"]},
                f"{mode}: summary identity mismatch")
            projection = {k: summary[v] for k, v in PROJECTION.items()}
            if "guard_trace" in summary:
                projection["guard_trace"] = summary["guard_trace"]
            require(manifest["schema_version"] != 7 or "guard_trace" in projection, "v7 missing guard_trace")
            require(matrix.json_bytes(comparison[mode]) == matrix.json_bytes(projection),
                    f"{mode}: comparison projection mismatch")
            reasons = summary["invalid_reasons"]
            require(isinstance(reasons, list) and all(isinstance(v, str) for v in reasons), "invalid reasons malformed")
            reasons = list(reasons)
            if summary["trial_timing"].get("process_group_gone_observed") is not True:
                reasons.append("cleanup_not_confirmed")
            if summary["server_clean_close_observed"] is not True:
                reasons.append("clean_close_not_confirmed")
            require(set(summary["classes"]) == {"compute", "light"} and
                    set(summary["workload_classes"]) == set(expected["measurement_compute_by_class"]),
                    "summary class mismatch")
            classes = {name: class_metrics(summary["classes"][name], offered, duration) for name, offered in (
                ("compute", sum(expected["measurement_compute_by_class"].values())),
                ("light", expected["measurement_light"]))}
            workload = {name: class_metrics(summary["workload_classes"][name], offered, duration)
                        for name, offered in expected["measurement_compute_by_class"].items()}
            combined = Counter()
            for data in workload.values():
                combined.update(data["outcomes"])
            require(combined == classes["compute"]["outcomes"], "workload outcome count mismatch")
            if any(c["missing_or_duplicate_records"] for c in classes.values()):
                reasons.append("incomplete_client_accounting")
            if any(c["outcomes"].get("incorrect_result", 0) for c in classes.values()) or summary["execution_observations"]["checksum_failure_ids"]:
                reasons.append("incorrect_result_or_checksum")
            # Require indexed raw observables, not just detached summary files.
            required = ("requests.jsonl", "server.jsonl", "resources.jsonl", "execution-accounting.json",
                        "client-accounting.json", "reconciliation.json")
            if not all(str(Path(mode) / name) in index for name in required):
                reasons.append("missing_raw_observations")
            guard_trace = summary.get("guard_trace")
            if manifest["schema_version"] == 7:
                reasons.extend(guard_replay_issues(path, mode, guard_trace, index, classes["compute"]))
            elif mode == "protected" and guard_trace is not None:
                # v6 has no replay schema. Do not interpret an unexpected trace
                # projection as confirmed guard evidence.
                reasons.append("unexpected_v6_guard_trace")
            censored = ("safety_cap" in reasons or any(c["outcomes"].get("unsent_safety_cap", 0) for c in classes.values()))
            block["modes"][mode] = {
                "status": "CENSORED" if censored else "INVALID" if reasons else VALID,
                "reasons": reasons, "classes": classes, "workload_classes": workload,
                "execution": summary["execution_observations"], "resources": summary["resource_observations"],
                "guard_trace": guard_trace,
                "guard_trace_availability": ("not_applicable" if mode != "protected" else
                                             "unavailable" if guard_trace is None or manifest["schema_version"] == 6 else "observed"),
            }
        statuses = [m["status"] for m in block["modes"].values()]
        block["status"] = "CENSORED" if "CENSORED" in statuses else "INVALID" if "INVALID" in statuses else VALID
        block["reasons"] = [f"{mode}:{reason}" for mode, data in block["modes"].items() for reason in data["reasons"]]
        if recorded:
            if recorded["status"] != "VALID_LOCAL_ONLY" or recorded.get("returncode") != 0 or recorded.get("cleanup_confirmed") is not True:
                block["reasons"].extend(recorded["invalid_reasons"] or ["orchestrator did not confirm valid completion"])
                if block["status"] == VALID:
                    block["status"] = "INVALID"
            elif block["status"] != VALID:
                block["reasons"].append("orchestrator status inconsistent with trial")
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, OverflowError) as exc:
        block.update(status="INVALID", reasons=[f"evidence validation: {type(exc).__name__}: {exc}"])
    block["reasons"] = list(dict.fromkeys(block["reasons"]))
    return block


def stats(values: list[Any]) -> dict[str, Any]:
    numbers = [value for value in values if value is not None]
    return {"n_repetitions": len(numbers), "median": median(numbers) if numbers else None,
            "min": min(numbers) if numbers else None, "max": max(numbers) if numbers else None}


def distribution(data: dict[str, Any], outcome: str, basis: str = "from_send_ms") -> dict[str, Any]:
    return data["latency_by_outcome"].get(outcome, {}).get(basis, {"n": 0, "p50": None, "p95": None, "p99": None})


def aggregate_classes(classes: list[dict[str, Any]]) -> dict[str, Any]:
    outcomes = sorted({outcome for data in classes for outcome in data["outcomes"]})
    return {
        **{key: stats([c[key] for c in classes]) for key in (
            "offered", "sent", "missing_or_duplicate_records", "correct_fraction_of_offered",
            "unsuccessful_fraction_of_offered", "correct_goodput_per_second")},
        "outcomes": {outcome: {"count": stats([c["outcomes"].get(outcome, 0) for c in classes]),
                               "fraction_of_offered": stats([c["outcomes"].get(outcome, 0) / c["offered"] for c in classes])}
                     for outcome in outcomes},
        "latency_by_outcome": {
            outcome: {basis: {key: stats([distribution(c, outcome, basis)[key] for c in classes])
                              for key in ("n", "p50", "p95", "p99")}
                      for basis in ("from_send_ms", "from_planned_ms")}
            for outcome in outcomes},
    }


def aggregate_observations(modes: list[dict[str, Any]], source: str) -> dict[str, Any]:
    # Aggregate only explicitly named scalar observations, never booleans or
    # metrics built from partial resource samples.
    keys = {
        "resources": ("sample_count_measurement", "sample_span_seconds",
                      "sampled_peak_summed_rss_bytes_not_unique_memory",
                      "peak_process_count", "peak_thread_count", "sampled_live_tree_cpu_seconds_delta",
                      "generator_cpu_max_sample_ratio"),
        "execution": ("actual_worker_started", "actual_worker_finished",
                      "execution_throughput_per_second_including_drain",
                      "abandoned_client_observed_overlapping_worker",
                      "observed_peak_concurrent_worker_invocations_all_phases",
                      "worker_workload_cpu_seconds", "observed_peak_active_comparator",
                      "observed_peak_waiting_comparator", "observed_peak_retained_direct"),
    }[source]
    return {key: stats([m[source].get(key) for m in modes if finite(m[source].get(key))]) for key in keys}


def aggregate(group: list[dict[str, Any]]) -> dict[str, Any]:
    valid = [b for b in group if b["status"] == VALID]
    return {"planned_repetitions": len(group), "block_status_counts": dict(Counter(b["status"] for b in group)),
            "eligible_block_ids": [b["id"] for b in valid],
            "modes": {
                mode: {"observed_mode_status_counts": dict(Counter(b["modes"].get(mode, {}).get("status", "UNAVAILABLE") for b in group)),
                       "sampled_resources": aggregate_observations([b["modes"][mode] for b in valid], "resources"),
                       "execution_observations": aggregate_observations([b["modes"][mode] for b in valid], "execution"),
                       "classes": {name: aggregate_classes([b["modes"][mode]["classes"][name] for b in valid])
                                   for name in ("compute", "light")},
                       "workload_classes": {name: aggregate_classes([b["modes"][mode]["workload_classes"][name] for b in valid])
                                            for name in group[0]["workload_names"]}}
                for mode in MODES}}


def criterion(values: list[Any], threshold: float, direction: str, required: int, *, paired: bool = False) -> dict[str, Any]:
    observed = [v for v in values if v is not None]
    result = {"threshold": threshold, "direction": direction, "observations": stats(observed),
              "required_repetitions": required, "status": "BLOCKED_INCOMPLETE"}
    if len(values) != required or len(observed) != required:
        return result
    passes = [v >= threshold if direction == "min" else v <= threshold for v in observed]
    result["individual_meeting"] = sum(passes)
    if paired:
        tail_ok = all(v >= threshold / 2 if direction == "min" else v <= threshold * 2 for v in observed)
        center_ok = median(observed) >= threshold if direction == "min" else median(observed) <= threshold
        met = center_ok and sum(passes) >= 4 and tail_ok
    else:
        met = all(passes)
    result["status"] = "OBSERVED_MEETS" if met else "OBSERVED_DOES_NOT_MEET"
    return result


def unavailable(reason: str) -> dict[str, Any]:
    return {"status": "BLOCKED_UNAVAILABLE", "reason": reason}


def paired(group: list[dict[str, Any]], healthy: dict[tuple[str, int, int], dict[str, Any]]) -> list[dict[str, Any]]:
    pairs = []
    for b in group:
        if b["lane"] not in ("H-policy-off", "O", "smoke"):
            continue
        off = b["lane"] != "O"
        h = b if off else healthy.get((b["profile"], b["seed"], b["repetition"]))
        pair = {"block_id": b["id"], "comparator_block_id": h["id"] if h else None,
                "kind": "protected/bounded" if off else "O/H_0.7R", "goodput_ratio": None,
                "success_p95_ratio": None, "success_p95_samples": None, "reason": None}
        pairs.append(pair)
        if b["status"] != VALID or h is None or h["status"] != VALID:
            pair["reason"] = "missing or invalid whole block"
            continue
        if b["abandonment"] or h["abandonment"] or b["policy_off"] != off or h["policy_off"] != off or b["reference_rate"] != h["reference_rate"] or b["observed_environment_sha256"] != h["observed_environment_sha256"]:
            pair["reason"] = "policy or rate provenance not comparable"
            continue
        p = b["modes"]["protected"]["classes"]["compute"]
        c = h["modes"]["bounded" if off else "protected"]["classes"]["compute"]
        if off and any(data["outcomes"].get("correct_success", 0) != data["offered"] for data in (p, c)):
            pair["reason"] = "policy-off comparisons require all offered correct results in both modes"
            continue
        if c["correct_goodput_per_second"] > 0:
            pair["goodput_ratio"] = p["correct_goodput_per_second"] / c["correct_goodput_per_second"]
        if off:
            pd, cd = (distribution(data, "correct_success") for data in (p, c))
            pair["success_p95_samples"] = [pd["n"], cd["n"]]
            if pd["p95"] is not None and cd["p95"]:
                pair["success_p95_ratio"] = pd["p95"] / cd["p95"]
        if pair["goodput_ratio"] is None:
            pair["reason"] = "zero comparator goodput"
    return pairs


def evaluate(group: list[dict[str, Any]], pairs: list[dict[str, Any]], plan: dict[str, Any]) -> dict[str, Any]:
    b0 = group[0]
    if (plan["calibration_smoke"] or plan["envelope"] != "primary" or plan["deployment"] not in ("native", "compose")
            or b0["profile"] != "primary" or b0["lane"] == "smoke"):
        return {"scope": {"status": "NOT_APPLICABLE", "reason": "outside proposed numeric reference scope"}}
    lane = b0["lane"]
    if lane == "midpoint":
        return {"scope": {"status": "NOT_APPLICABLE", "reason": "descriptive midpoint"}}
    required = 5
    if (lane not in ("T", "H-30min") and
            (len({b["seed"] for b in group}) != required or
             {b["repetition"] for b in group} != set(range(1, required + 1)))):
        return {"scope": unavailable("five independently seeded preregistered repetitions required")}
    if len({b.get("observed_environment_sha256") for b in group if b["status"] == VALID}) > 1:
        return {"scope": unavailable("observed dependency or environment metadata differ across eligible repetitions")}
    protected = [b["modes"]["protected"] if b["status"] == VALID else None for b in group]
    def sample(kind: str, outcome: str, percentile: str) -> list[Any]:
        values = []
        for mode in protected:
            if mode is None:
                values.append(None)
                continue
            dist = distribution(mode["classes"][kind], outcome)
            values.append(dist[percentile] if dist["n"] >= MIN_TAIL_SAMPLES else None)
        return values
    gates = {}
    if lane in ("H", "O"):
        for p, bound in (("p95", 100), ("p99", 250)):
            gates["light_" + p + "_ms"] = criterion(sample("light", "correct_success", p), bound, "max", required)
    if lane == "H":
        for key, bound, direction in (("correct_fraction_of_offered", .99, "min"),
                                      ("unsuccessful_fraction_of_offered", .01, "max")):
            gates[key] = criterion([m["classes"]["compute"][key] if m else None for m in protected], bound, direction, required)
        gates["incorrect_checksums"] = criterion([len(m["execution"]["checksum_failure_ids"]) +
            m["classes"]["compute"]["outcomes"].get("incorrect_result", 0) if m else None for m in protected], 0, "max", required)
    elif lane == "H-policy-off":
        gates["goodput_ratio"] = criterion([p["goodput_ratio"] for p in pairs], .90, "min", required, paired=True)
        gates["success_p95_ratio"] = criterion([p["success_p95_ratio"] if p["success_p95_samples"] and
            min(p["success_p95_samples"]) >= MIN_TAIL_SAMPLES else None for p in pairs], 1.25, "max", required, paired=True)
        gates["cpu_per_correct_invocation_ratio"] = unavailable("sampled live-tree CPU does not cover all invocation CPU and full measurement boundary")
        gates["incremental_peak_memory"] = unavailable("sampled summed RSS does not establish comparable full-window memory peaks")
    elif lane == "O":
        gates["goodput_vs_H_0.7R"] = criterion([p["goodput_ratio"] for p in pairs], .80, "min", required, paired=True)
        gates["all_client_and_guard_outcomes"] = criterion([
            1. if m and m["guard_trace"] and m["guard_trace"].get("valid") is True
            and not any(c["missing_or_duplicate_records"] for c in m["classes"].values()) else None
            for m in protected], 1., "min", required)
        gates["all_client_and_guard_outcomes"]["basis"] = "runner-reconciled client records and valid guard replay; not independent certification"
        gates["unexpected_http_500s"] = criterion([0 if m else None for m in protected], 0, "max", required)
        gates["unexpected_http_500s"]["basis"] = "valid runner summary implies no unexpected HTTP >=500 except recognized 503"
        rejection = sample("compute", "overload_rejection", "p95")
        zero = [b["id"] for b, m in zip(group, protected) if m and m["classes"]["compute"]["outcomes"].get("overload_rejection", 0) == 0]
        eligible = sum(v is not None for v in rejection) + len(zero)
        observed = [v for v in rejection if v is not None]
        gates["immediate_rejection_p95_ms_if_observed"] = {
            "status": ("BLOCKED_INCOMPLETE" if eligible != required else
                       "NOT_OBSERVED" if not observed else
                       "OBSERVED_MEETS" if all(v <= 100 for v in observed) else "OBSERVED_DOES_NOT_MEET"),
            "observations": stats(observed), "threshold": 100, "direction": "max",
            "required_repetitions": required, "zero_rejection_blocks": zero,
        }
    elif lane == "A":
        gates["lifetime_and_unintended_error_accounting"] = unavailable("requires independent lifetime and intentional-disconnect audit")
    elif lane in ("T", "H-30min"):
        gates["boundedness_and_drain"] = unavailable("requires independent lifetime/child audit")
        gates["stabilized_memory_trend"] = unavailable("stabilized five-minute windows and certified peak memory method unavailable")
    return gates


def build_report(plan_dir: Path, trials: Path | None = None) -> dict[str, Any]:
    inputs.verify_index(plan_dir)
    plan = read(plan_dir / "plan.json")
    require(plan["schema_version"] == 1 and plan["reference_certified"] is False and plan["acceptance_authorized"] is False,
            "unsupported plan or certification claims")
    plan_sha = fingerprint(plan_dir / "plan.json")
    trial_root = trials if trials is not None else Path(plan["trial_root"])
    rows = plan["blocks"]
    ids = [r["id"] for r in rows]
    require(len(ids) == len(set(ids)) and all(isinstance(i, str) and Path(i).name == i and i not in (".", "..") for i in ids),
            "invalid or duplicate plan block IDs")
    keys = [(r["profile"], r["lane"], r["multiplier"], r["repetition"]) for r in rows]
    require(len(keys) == len(set(keys)), "duplicate plan repetition")
    require(all(sorted(r["mode_order"]) == sorted(MODES) for r in rows), "invalid plan mode order")
    result_path = plan_dir / "results.json"
    results = {}
    if result_path.exists():
        result = read(result_path)
        require(result["schema_version"] == 1 and result["plan_sha256"] == plan_sha and
                result["reference_certified"] is False, "orchestration result/plan mismatch")
        results = {r["id"]: r for r in result["blocks"]}
        require(len(results) == len(result["blocks"]) and set(results) == set(ids), "orchestration result block set mismatch")
    blocks = [examine(trial_root / row["id"], row, plan, results.get(row["id"])) for row in rows]
    healthy = {(b["profile"], b["seed"], b["repetition"]): b for b in blocks if b["lane"] == "H" and b["multiplier"] == .7}
    groups: dict[tuple[str, str, float], list[dict[str, Any]]] = defaultdict(list)
    for block in blocks:
        groups[block["profile"], block["lane"], block["multiplier"]].append(block)
    aggregates = []
    for (profile, lane, multiplier), group in sorted(groups.items()):
        pair_list = paired(group, healthy)
        aggregates.append({"profile": profile, "lane": lane, "multiplier": multiplier, **aggregate(group),
                           "paired_repetitions": pair_list,
                           "paired_goodput_ratio": stats([p["goodput_ratio"] for p in pair_list]),
                           "paired_success_p95_ratio": stats([p["success_p95_ratio"] for p in pair_list]),
                           "descriptive_criteria": evaluate(group, pair_list, plan)})
    return {"schema_version": 1, "purpose": "descriptive evidence analysis only",
            "reference_gate": {"status": "BLOCKED", "reason": "actual certified host controls, approved protocol/thresholds, "
                "complete instrumentation and independent acceptance review required"},
            "plan": {"directory": str(plan_dir.resolve()), "sha256": plan_sha,
                     "index_sha256": fingerprint(plan_dir / "sha256.json"),
                     "results_sha256": fingerprint(result_path) if result_path.exists() else None,
                     "candidate_git_head": plan["candidate_git_head"], "candidate_source_hashes": plan["candidate_source_hashes"],
                     "deployment": plan["deployment"], "envelope": plan["envelope"], "calibration_smoke": plan["calibration_smoke"],
                     "roadmap_sha256": plan["roadmap_sha256"]},
            "trial_root": str(trial_root.resolve()), "reporter_sha256": fingerprint(Path(__file__)),
            "unavailable_coverage": plan["unavailable_coverage"],
            "block_status_counts": dict(Counter(b["status"] for b in blocks)), "blocks": blocks, "aggregates": aggregates,
            "unplanned_trial_directories": sorted(p.name for p in trial_root.iterdir() if p.is_dir() and p.name not in ids)
                if trial_root.is_dir() else [],
            "method": {"percentiles": "per-run nearest-rank; aggregate median/range of run percentiles, never pooled",
                       "tail_minimum_samples_for_descriptive_criteria": MIN_TAIL_SAMPLES,
                       "absolute_latency_basis": "actual send to outcome, correct light success or overload rejection",
                       "aggregation": "whole locally valid blocks only; retain all raw statuses/observations",
                       "cpu_memory": "sampled observations retained; no full CPU or memory ratio claimed",
                       "pair_rule": "median meets threshold, at least 4/5 meet, no ratio worse than 2x (or half a minimum)"}}


def format_stats(value: dict[str, Any]) -> str:
    if not value["n_repetitions"]:
        return "unavailable"
    return f"{value['median']:.4g} [{value['min']:.4g}, {value['max']:.4g}] (n={value['n_repetitions']})"


def markdown(report: dict[str, Any]) -> str:
    p = report["plan"]
    lines = ["# Matrix evidence report", "", "**Reference gate: BLOCKED.** " + report["reference_gate"]["reason"],
             "", f"Environment label: {p['deployment']}/{p['envelope']}; calibration smoke: {p['calibration_smoke']}.",
             f"Plan SHA-256: `{p['sha256']}`; candidate: `{p['candidate_git_head']}`.",
             "", "Block counts: " + ", ".join(f"{k}={v}" for k, v in report["block_status_counts"].items()),
             "", "Rates and latencies below are medians [minimum, maximum] across eligible repetitions (n = run count). "
             "Successful latency sample sizes are counts within each run. No pooled percentile or reference acceptance.",
             "", "## Blocks", "", "| Block | Status | Reasons |", "|---|---|---|"]
    for b in report["blocks"]:
        reasons = "; ".join(b["reasons"]).replace("|", "\\|").replace("\n", " ")
        lines.append(f"| {b['id']} | {b['status']} | {reasons or '—'} |")
    for group in report["aggregates"]:
        lines.extend(["", f"## {group['profile']} / {group['lane']} / {group['multiplier']:g}R",
                      "", f"Eligible blocks: {len(group['eligible_block_ids'])}/{group['planned_repetitions']}",
                      "", "| Mode / class | Offered | Correct/s | Outcome counts | Success samples | p95 send ms | p99 send ms |",
                      "|---|---|---|---|---|---|---|"])
        for mode, data in group["modes"].items():
            for name, c in (*data["classes"].items(), *data["workload_classes"].items()):
                d = c["latency_by_outcome"].get("correct_success", {}).get("from_send_ms")
                outcome_counts = "; ".join(f"{key}: {format_stats(v['count'])}" for key, v in c["outcomes"].items())
                tail = [format_stats(d[key]) if d else "unavailable" for key in ("n", "p95", "p99")]
                lines.append(f"| {mode} / {name} | {format_stats(c['offered'])} | {format_stats(c['correct_goodput_per_second'])} | "
                             f"{outcome_counts or 'unavailable'} | " + " | ".join(tail) + " |")
        if group["paired_repetitions"]:
            lines.extend(["", f"Paired goodput: {format_stats(group['paired_goodput_ratio'])}; "
                          f"paired success p95: {format_stats(group['paired_success_p95_ratio'])}.",
                          "", "| Block | Comparator | Goodput ratio | p95 ratio | Samples (p95) | Note |",
                          "|---|---|---|---|---|---|"])
            for pair in group["paired_repetitions"]:
                lines.append("| " + " | ".join(str(pair[key]) if pair[key] is not None else "—" for key in
                    ("block_id", "comparator_block_id", "goodput_ratio", "success_p95_ratio", "success_p95_samples", "reason")) + " |")
        lines.extend(["", "Descriptive criteria (not acceptance):"])
        for name, evidence in group["descriptive_criteria"].items():
            lines.append(f"- {name}: **{evidence['status']}**" + (f" — {evidence['reason']}" if "reason" in evidence else ""))
    lines.extend(["", "## Unavailable coverage", ""])
    for c in report["unavailable_coverage"]:
        lines.append(f"- {c['lane']}: {c['reason']}")
    lines.extend(["", "See report.json for per-mode/per-block observations and sample counts, both latency bases, "
                 "sampled resources, guard trace availability, pairing details, and source/index hashes.", ""])
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", required=True, type=Path, help="indexed matrix plan directory")
    parser.add_argument("--trials", type=Path, help="optional relocated trial directory (default: plan's trial_root)")
    parser.add_argument("--output", required=True, type=Path, help="new report directory outside evidence trees")
    args = parser.parse_args()
    try:
        result = build_report(args.plan.resolve(), args.trials.resolve() if args.trials else None)
        output = args.output.resolve()
        require(not output.exists(), "output directory already exists")
        require(not any(output.is_relative_to(p) for p in (args.plan.resolve(), Path(result["trial_root"]))),
                "report must be outside input evidence trees")
        output.mkdir(parents=True)
        matrix.write_new(output / "report.json", result)
        with (output / "report.md").open("x", encoding="utf-8") as stream:
            stream.write(markdown(result))
        matrix.write_new(output / "sha256.json", {name: fingerprint(output / name) for name in ("report.json", "report.md")})
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, OverflowError) as exc:
        parser.error(f"report evidence error: {exc}")
    print(f"{output}: reference gate BLOCKED; {result['block_status_counts']}")


if __name__ == "__main__":
    main()
