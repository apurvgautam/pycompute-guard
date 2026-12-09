"""Materialize one ordinary native/Compose shared matrix block, offline.

Use a linked plan from shared_matrix and the original non-smoke calibration
in its observed runtime context (including affinity). A candidate recipe
is not a generator-isolation check, deployment launch specification, actual
OS-control observation, fairness observation or acceptance result. Separate
calibration/generator contexts, hybrid, fault, cold-start, isolated-active
and sustained/stress lanes are not supported here. No service or client is
started, nor is any operating-system setting changed.

Run from the repository root. A changed HEAD/source tree requires a new plan.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
from typing import Any

from benchmarks import calibrate, inputs, shared_load, shared_matrix


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _inside(path: Path, directory: Path) -> bool:
    return path.resolve().is_relative_to(directory.resolve())


def materialize_block(plan_directory: Path, block_id: str, output: Path, *,
                      workloads: Path, rates: Path, duration: float, cap: int,
                      preflight: Path | None = None,
                      shift_phases: list[dict[str, Any]] | None = None,
                      abandon_after: float | None = None) -> dict[str, Any]:
    """Freeze a common trace and ordered requested-only run descriptors.

    The original indexed plan must be reproducible in full, not merely have
    a matching selected row or a matching hash index. Paths are caller inputs:
    never follow arbitrary calibration or preflight paths found in the plan.
    The output is a fresh indexed evidence directory, with its own nested trace
    directory compatible with the existing shared_load.load_trace verifier.
    """
    _require(not output.exists() and not output.is_symlink(), "fresh output required")
    _require(output.parent.is_dir(), "existing output parent required")
    _require(workloads is not None and rates is not None, "explicit original calibration paths required")
    protected = [plan_directory, workloads.parent, rates.parent]
    if preflight is not None:
        protected.append(preflight)
    _require(not any(_inside(output, p) for p in protected), "output must not modify input evidence")
    _require(shared_load._number(duration, 180, shared_load.MAX_DURATION)
             and shared_load._integer(cap, 1, shared_load.MAX_CAP),
             "unsafe or invalid measurement duration or outstanding cap")
    _require(type(block_id) is str and bool(block_id), "exact matrix block ID required")

    index = inputs.verify_index(plan_directory)
    _require(set(index) == {"plan.json"}, "expected original indexed dry plan")
    raw = (plan_directory / "plan.json").read_bytes()
    index_raw = (plan_directory / "sha256.json").read_bytes()
    plan = inputs.read_json(plan_directory / "plan.json")
    _require(_sha(raw) == index["plan.json"]
             and index_raw == shared_matrix.json_bytes(index),
             "plan index changed or differs from original format")
    _require(plan["deployment"] in ("native", "compose"), "unsupported deployment: native and Compose only")
    _require(plan["envelope"] in inputs.ENVELOPES and type(plan["seed"]) is int, "invalid matrix plan selection")
    _require(plan["calibration"]["status"] == "LINKED_UNCERTIFIED",
             "linked non-smoke calibration plan required")
    _require((plan["preflight"] is None) == (preflight is None), "supply the plan's original preflight, if linked")

    frozen = inputs.load(workloads, rates, profile="primary", deployment=plan["deployment"],
                         envelope=plan["envelope"], multiplier=1., smoke=False)
    linked = (shared_matrix.preflight_record(preflight, plan["deployment"], plan["envelope"])
              if preflight is not None else None)
    rebuilt = shared_matrix.build_plan(plan["deployment"], plan["envelope"], plan["seed"],
                                       frozen=frozen, preflight=linked)
    _require(raw == shared_matrix.json_bytes(rebuilt),
             "plan differs from reconstructed matrix, calibration, HEAD or source hashes")
    selected = [b for b in rebuilt["blocks"] if b["id"] == block_id]
    _require(len(selected) == 1, "exact matrix block ID not found")
    block = selected[0]
    _require((block["lane"], block["rate_multiplier"]) in shared_matrix.LANES and block["fault"] is None,
             "unsupported block: only ordinary H/O/midpoint/A/H-policy-off; no sustained, fault, cold or isolated-active lanes")
    _require((abandon_after is not None) == block["fixed_10_percent_abandonment"],
             "explicit abandonment offset required for A; forbidden in other lanes")
    _require((shift_phases is not None) == (block["distribution"] == "shift"),
             "explicit shift phases required for shift; forbidden in other distributions")

    # Freeze in a private sibling staging directory. Do not create the final
    # output for invalid inputs or overwrite any previously frozen trace.
    with tempfile.TemporaryDirectory(prefix=".shared-block-", dir=output.parent) as temporary:
        trace_dir = Path(temporary) / "trace"
        trace = shared_load.freeze_trace(
            trace_dir, warmup=block["warmup_seconds"], duration=duration,
            seed=block["seed"], distribution=block["distribution"], cap=cap,
            workloads=workloads, rates=rates, profile=block["profile"],
            deployment=rebuilt["deployment"], envelope=rebuilt["envelope"],
            multiplier=block["rate_multiplier"], shift_phases=shift_phases,
            abandon_after=abandon_after,
        )
        # freeze_trace independently validates the selected rate/profile.
        # Pin its complete calibration snapshots to the reconstructed plan as
        # well; never silently accept a different calibration between reads.
        expected_provenance = frozen.provenance | {
            "profile": block["profile"],
            "reference_rate": block["reference_rate"],
            "rate_multiplier": block["rate_multiplier"],
            "offered_rate": block["offered_compute_per_second"],
        }
        _require(trace["calibration"] == expected_provenance
                 and trace["settings"]["rate"] == block["offered_compute_per_second"]
                 and trace["settings"]["smoke"] is False
                 and all((trace_dir / "calibration" / name).read_bytes() == data
                         for name, data in frozen.snapshots.items()),
                 "trace calibration changed from plan inputs")
        trace_index = inputs.verify_index(trace_dir)
        trace_digest = trace["trace_sha256"]
        _require(trace_index["trace.json"] == trace_digest, "trace digest mismatch")
        # Recheck runtime/source/index provenance before publication. These are
        # evidence consistency checks, not authentication of hostile inputs.
        _require(shared_matrix.source_hashes() == rebuilt["candidate_source_hashes"]
                 and subprocess.check_output(["git", "rev-parse", "HEAD"],
                                             cwd=shared_matrix.ROOT, text=True).strip() == rebuilt["candidate_git_head"]
                 and (plan_directory / "plan.json").read_bytes() == raw
                 and (plan_directory / "sha256.json").read_bytes() == index_raw,
                 "source or plan changed during materialization")

        policy = rebuilt["protocol"]
        client = {
            "hard_deadline_seconds": policy["client_hard_deadline_seconds"],
            "retries": False, "common_outstanding_cap": cap,
            "connection_capacity_per_origin_requested": cap,
            "capacity_sufficiency_verified": False,
            "light_requests_per_second": policy["light_requests_per_second"],
            "injected_abandonment": block["fixed_10_percent_abandonment"],
            "abandon_after_seconds": abandon_after,
        }
        modes = {m["mode"]: m for m in rebuilt["mode_settings"]}
        runs = []
        for position, mode in enumerate(block["mode_order"], 1):
            settings = modes[mode]
            guarded = settings["guard"]
            deadlines = guarded and not block["policy_off"]
            runs.append({
                "position": position, "run_id": f"{block_id}-mode-{mode}",
                "status": "BLOCKED_NOT_RUN", "reference_certified": False,
                "deployment": rebuilt["deployment"], "envelope": rebuilt["envelope"],
                "parent_envelope_requested": rebuilt["parent_envelope"],
                "mode_settings_requested": settings, "os_controls_verified": False,
                "policy_requested": {
                    "guard_deadlines_applicable": guarded,
                    "policy_off_lane": block["policy_off"],
                    "queue_deadline_seconds": policy["queue_deadline_seconds"] if deadlines else None,
                    "response_deadline_seconds": policy["response_deadline_seconds"] if deadlines else None,
                    "semantics": ("N/A; no guard queue or response deadline" if not guarded else
                                  "unlimited" if block["policy_off"] else "guard deadlines enabled"),
                },
                "trace_directory": "trace", "trace_sha256": trace_digest,
                "trace_index_sha256": shared_matrix.digest(trace_dir / "sha256.json"),
                "client_requested": client,
                "fresh_app_and_pool_required": True,
                "pool_start_method_requested": policy["pool_start_method"],
                "numeric_library_threads_requested": policy["numeric_library_threads"],
                "detached_subprocesses": policy["detached_subprocesses"],
                "warmup_must_exercise_all_workers": True,
                "fresh_coordinator_required": bool(settings["coordinator_processes"]),
                "warmup_seconds": block["warmup_seconds"],
                "measurement_seconds": duration,
                "drain_observation_seconds_max": block["drain_observation_seconds_max"],
            })

        manifest = {
            "schema_version": 1,
            "purpose": "one ordinary matrix block materialized offline; requested settings only",
            "reference_status": "BLOCKED", "reference_certified": False,
            "acceptance_authorized": False, "executed": False,
            "generator_isolation_verified": False,
            "environment_controls_verified": False,
            "plan_sha256": _sha(raw), "plan_index_sha256": _sha(index_raw),
            "original_plan_directory": str(plan_directory.resolve()),
            "candidate_git_head": rebuilt["candidate_git_head"],
            "candidate_source_hashes": rebuilt["candidate_source_hashes"],
            "approval_record": rebuilt["approval_record"],
            "original_block": block,
            "trace_sha256": trace_digest, "arrival_count": trace["arrival_count"],
            "measurement_seconds": duration, "common_outstanding_cap": cap,
            "runs": runs,
            "reference_blockers": rebuilt["reference_blockers"] + [
                "calibration validation requires the original runtime/affinity; separate isolated generator replay remains blocked",
                "actual launch, OS controls, worker warmup, common connection/outstanding cap sufficiency, and drain unverified",
                "only one ordinary block frozen; independent repetitions, uniform fairness extension and actual grant opportunities unverified",
                "existing local client retains uncertainty credits after abandonments/timeouts; sustained safe replay is not established",
                "hybrid, F, cold-start, isolated-single-active, T and H-30min not materialized by this command",
            ],
        }
        # Exclusive final directory creation. Inputs are never edited; an
        # interrupted publication leaves partial evidence without a valid index.
        output.mkdir()
        shutil.copytree(trace_dir, output / "trace")
        (output / "plan.json").write_bytes(raw)
        (output / "plan-sha256.json").write_bytes(index_raw)
        (output / "manifest.json").write_bytes(shared_matrix.json_bytes(manifest))
        calibrate.hash_evidence(output)
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("materialize",))
    parser.add_argument("--plan", type=Path, required=True, help="original indexed linked plan directory")
    parser.add_argument("--block-id", required=True, help="exact plan block ID")
    parser.add_argument("--workloads", type=Path, required=True)
    parser.add_argument("--rates", type=Path, required=True)
    parser.add_argument("--preflight", type=Path, help="original preflight directory, only if linked in plan")
    parser.add_argument("--duration", type=float, required=True, help="uniform measurement duration in seconds")
    parser.add_argument("--cap", type=int, required=True, help="common outstanding-request cap")
    parser.add_argument("--shift-phases", type=Path, help="JSON array of explicit shift phase settings")
    parser.add_argument("--abandon-after", type=float, help="explicit A-lane abandonment offset in seconds")
    parser.add_argument("--output", type=Path, required=True, help="new output directory under an existing parent")
    args = parser.parse_args()
    try:
        phases = inputs.read_json(args.shift_phases) if args.shift_phases is not None else None
        _require(args.shift_phases is None or type(phases) is list, "shift phases must be a JSON array")
        manifest = materialize_block(
            args.plan, args.block_id, args.output, workloads=args.workloads,
            rates=args.rates, preflight=args.preflight, duration=args.duration,
            cap=args.cap, shift_phases=phases, abandon_after=args.abandon_after,
        )
    except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError, AttributeError) as exc:
        parser.error(f"invalid or blocked materialization: {exc}")
    print(json.dumps({"output": str(args.output), "reference_status": "BLOCKED",
                      "trace_sha256": manifest["trace_sha256"], "executed": False,
                      "runs": len(manifest["runs"])}))


if __name__ == "__main__":
    main()
