"""Validate and pin calibrated inputs for a single four-condition HTTP block.

Hashes are evidence-integrity aids, not authentication or environment certification.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
import json
import math
import os
from pathlib import Path
import platform
from statistics import median
import sys
from typing import Any

from benchmarks import calibrate as c

MULTIPLIERS = (.25, .7, 1., 1.5, 2.)
DEPLOYMENTS = ("native", "compose", "hybrid")
ENVELOPES = ("primary", "constrained", "matched-worker")


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_object)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def verify_index(directory: Path) -> dict[str, str]:
    index = read_json(directory / "sha256.json")
    # Compare only paths gathered under the real evidence directory, never
    # resolve an arbitrary filename from the provided index.
    files = {str(p.relative_to(directory)): p for p in directory.rglob("*")
             if p.is_file() and p != directory / "sha256.json"}
    require(isinstance(index, dict) and set(index) == set(files), "incomplete evidence hash index")
    for name, path in files.items():
        require(not path.is_symlink() and c.sha(path) == index[name], f"evidence hash mismatch: {name}")
    return index


def _positive(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def rows(path: Path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line, object_pairs_hook=_object)
            require(isinstance(row, dict), "malformed calibration observation")
            yield row


def validate_workload_samples(path: Path, inputs: dict[str, c.Input], report: dict[str, Any]) -> None:
    samples: dict[str, list[float]] = defaultdict(list)
    pids = set()
    for row in rows(path):
        name = row["profile"]
        require(name in inputs, "unknown workload sample class")
        item = c.spec(name, row["iterations"])
        require(all(type(row[key]) is int and row[key] == value for key, value in asdict(item).items()),
                "workload sample input mismatch")
        observation = c.Observation(**{key: row[key] for key in c.Observation.__dataclass_fields__})
        c.validate_observation(observation, item, row["submitted_ns"], row["received_ns"])
        pids.add(observation.pid)
        if row["batch"] == "final":
            require(item == inputs[name] and row["index"] == len(samples[name]), "frozen workload sample mismatch")
            samples[name].append(observation.cpu_ns / 1e6)
    require(len(pids) == 1 and sorted(pids) == report["worker_pids"], "workload worker coverage mismatch")
    for name, item in report["profiles"].items():
        require(len(samples[name]) == item["samples"] and median(samples[name]) == item["median_cpu_ms"],
                "frozen workload median mismatch")


def validate_rate_calls(path: Path, profile: str, inputs: dict[str, c.Input], order: list[str],
                        trial: dict[str, Any]) -> None:
    pending: dict[int, tuple[str, int]] = {}
    submitted = retired = peak = 0
    measured: Counter[str] = Counter()
    phases: Counter[str] = Counter()
    pids, warm_pids = set(), set()
    intervals: dict[int, list[tuple[int, int]]] = defaultdict(list)
    measure_start, measure_end = trial["measurement_start_ns"], trial["measurement_end_ns"]
    cap = trial["slots"] + trial["queue"]
    for row in rows(path):
        index = row["id"]
        name = row["class"]
        require(type(index) is int and 0 <= index < c.MAX_CALLS_PER_RUN
                and name == c.class_for(profile, index, order), "rate call input or sequence mismatch")
        if row["event"] == "submit":
            require(index == submitted and len(pending) < cap and row["submitted_ns"] < measure_end,
                    "rate submission mismatch")
            pending[index] = name, row["submitted_ns"]
            submitted += 1
            peak = max(peak, len(pending))
        else:
            require(row["event"] == "complete" and index in pending, "rate completion mismatch")
            submitted_name, sent = pending.pop(index)
            require(name == submitted_name, "rate completion class mismatch")
            observation = c.Observation(**{key: row[key] for key in c.Observation.__dataclass_fields__})
            c.validate_observation(observation, inputs[name], sent, row["received_ns"])
            received = row["received_ns"]
            phase = "warmup" if received < measure_start else "measure" if received < measure_end else "drain"
            require(phase == row["phase"], "rate completion phase mismatch")
            phases[phase] += 1
            retired += 1
            pids.add(observation.pid)
            intervals[observation.pid].append((observation.started_ns, observation.finished_ns))
            if phase == "warmup":
                warm_pids.add(observation.pid)
            elif phase == "measure":
                measured[name] += 1
    require(not pending and submitted == retired == trial["submitted"] == trial["retired"]
            and peak == cap == trial["peak_outstanding"] and dict(phases) == trial["phase_completions"]
            and len(pids) == len(warm_pids) == trial["slots"]
            and sorted(warm_pids) == trial["warm_worker_pids"] and sorted(pids) == trial["all_worker_pids"]
            and dict(measured) == {key: value["correct_completions"] for key, value in trial["per_class"].items()},
            "rate raw accounting mismatch")
    for observed in intervals.values():
        observed.sort()
        require(all(a[1] <= b[0] for a, b in zip(observed, observed[1:])), "rate worker intervals overlap")


@dataclass(frozen=True)
class CalibrationEvidence:
    """Reconstructed indexed evidence; not a live runtime match or certification."""

    inputs: dict[str, c.Input]
    order: list[str]
    profile: str
    rate: float
    multiplier: float
    slots: int
    queue: int
    provenance: dict[str, Any]
    snapshots: dict[str, bytes]


@dataclass(frozen=True)
class CalibratedInputs(CalibrationEvidence):
    """Calibration evidence loaded with the original strict runtime match."""


def audit_evidence(workloads: Path, rates: Path, *, profile: str, deployment: str,
                   envelope: str, multiplier: float, smoke: bool) -> CalibrationEvidence:
    """Reconstruct indexed raw calibration evidence offline.

    The recorded process facts are not compared with this process. This does
    not certify environment controls or qualify the evidence for live use.
    Use load() for execution inputs.
    """
    require(profile in c.PROFILES and deployment in DEPLOYMENTS and envelope in ENVELOPES
            and multiplier in MULTIPLIERS, "invalid calibrated block selection")
    require(workloads.name == "workloads.json" and rates.name == "rates.json", "expected original frozen filenames")
    wi, ri = verify_index(workloads.parent), verify_index(rates.parent)
    c.verify_frozen_evidence(workloads)
    data = read_json(workloads)
    inputs, order, _ = c.read_frozen(workloads, smoke)
    require(read_json(workloads.parent / "workload-result.json") == data, "workload result mismatch")
    for name, item in data["profiles"].items():
        require(all(type(item[key]) is int and item[key] == value for key, value in asdict(inputs[name]).items()),
                "frozen workload input type or value mismatch")
    validate_workload_samples(workloads.parent / "cpu-samples.jsonl", inputs, data)
    wm = read_json(workloads.parent / "manifest.json")
    require(wm["stage"] == "workload" and wm["schema_version"] == 1
            and wm["settings"]["seed"] == data["seed"] and wm["settings"]["samples"] == (5 if smoke else c.SAMPLES)
            and wm["source_hashes"]["benchmarks/workload.py"] == data["workload_source_sha256"], "workload manifest mismatch")
    for original, copied in (("workloads.json", "input-workloads.json"), ("manifest.json", "input-manifest.json"), ("sha256.json", "input-sha256.json")):
        require((workloads.parent / original).read_bytes() == (rates.parent / copied).read_bytes(), "rates consumed different frozen workload evidence")
    report = read_json(rates)
    manifest = read_json(rates.parent / "manifest.json")
    settings = manifest["settings"]
    slots = 1 if envelope == "constrained" else 3
    require(report == read_json(rates.parent / "rates-result.json")
            and report["schema_version"] == 1 and report["reference_certified"] is False
            and report["valid"] is True and report["invalid_reasons"] == [] and report["smoke"] is smoke
            and report["deployment"] == deployment and report["envelope"] == envelope
            and report["slots"] == slots and report["queue"] == 2 * slots, "invalid or mismatched rate artifact")
    warmup, duration = (.08, .22) if smoke else (60., 180.)
    require(manifest["stage"] == "rates" and manifest["schema_version"] == 1
            and manifest["reference_certified"] is False
            and settings["deployment"] == deployment and settings["envelope"] == envelope
            and settings["slots"] == slots and settings["queue"] == 2 * slots
            and settings["repetitions"] == c.REPETITIONS and settings["warmup_seconds"] == warmup
            and settings["measurement_seconds"] == duration
            and manifest["source_hashes"]["benchmarks/workload.py"] == data["workload_source_sha256"], "rate manifest mismatch")
    require(set(report["profiles"]) == set(c.PROFILES), "rate profiles incomplete")
    for name, result in report["profiles"].items():
        classes = {"short", "long"} if name == "mixed" else {name}
        runs = []
        by_class: dict[str, list[float]] = {k: [] for k in classes}
        for i in range(1, c.REPETITIONS + 1):
            directory = rates.parent / name / f"run-{i}"
            trial = read_json(directory / "summary.json")
            require(str((directory / "calls.jsonl").relative_to(rates.parent)) in ri,
                    "rate raw call evidence missing")
            require(trial["profile"] == name and trial["valid"] is True and trial["invalid_reasons"] == []
                    and trial["slots"] == slots and trial["queue"] == 2 * slots
                    and trial["measurement_end_ns"] - trial["measurement_start_ns"] == round(duration * 1e9)
                    and set(trial["per_class"]) == classes, "invalid rate repetition")
            validate_rate_calls(directory / "calls.jsonl", name, inputs, order, trial)
            counts = []
            for key in classes:
                item = trial["per_class"][key]
                count = item["correct_completions"]
                require(type(count) is int and count > 0 and item["correct_completions_per_second"] == count / duration,
                        "rate class count mismatch")
                counts.append(count)
                by_class[key].append(item["correct_completions_per_second"])
            rate = trial["correct_completions_per_second"]
            require(trial["correct_completions"] == sum(counts) and rate == sum(counts) / duration and _positive(rate),
                    "rate repetition count mismatch")
            runs.append(rate)
        require(result["valid"] is True and result["run_rates"] == runs
                and result["median_saturated_rate"] == median(runs)
                and result["median_rate_by_class"] == {key: median(values) for key, values in by_class.items()}, "frozen rate median mismatch")
    r = report["profiles"][profile]["median_saturated_rate"]
    provenance = {"profile": profile, "deployment": deployment, "envelope": envelope, "smoke": smoke,
                  "reference_certified": False, "environment_controls_verified": False,
                  "workloads_path": str(workloads.resolve()), "rates_path": str(rates.resolve()),
                  "workloads_sha256": wi["workloads.json"], "rates_sha256": ri["rates.json"],
                  "workload_index_sha256": c.sha(workloads.parent / "sha256.json"),
                  "rate_index_sha256": c.sha(rates.parent / "sha256.json"),
                  "rate_observed_environment": {key: manifest[key] for key in ("python", "platform", "machine", "cpu_logical", "process_affinity", "host_memory_bytes")},
                  "reference_rate": r, "rate_multiplier": multiplier, "offered_rate": r * multiplier,
                  "frozen_workload_seed": data["seed"], "mixed_alternating_order": order,
                  "rate_worker_slots": slots, "rate_worker_queue": 2 * slots}
    snapshots = {f"{stage}/{name}": (base / name).read_bytes()
                 for stage, base, names in (("workload", workloads.parent, ("workloads.json", "manifest.json", "sha256.json")),
                                            ("rates", rates.parent, ("rates.json", "manifest.json", "sha256.json", "input-workloads.json", "input-manifest.json", "input-sha256.json")))
                 for name in names}
    return CalibrationEvidence(inputs, order, profile, r * multiplier, multiplier, slots, 2 * slots, provenance, snapshots)


def require_runtime_match(evidence: CalibrationEvidence) -> None:
    """Reject a mismatch with rate-calibration process facts; not isolation proof."""
    observed = evidence.provenance["rate_observed_environment"]
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None
    require(observed["python"] == sys.version and observed["platform"] == platform.platform()
            and observed["machine"] == platform.machine() and observed["cpu_logical"] == os.cpu_count()
            and observed["process_affinity"] == affinity, "rate runtime environment mismatch")


def load(workloads: Path, rates: Path, *, profile: str, deployment: str,
         envelope: str, multiplier: float, smoke: bool) -> CalibratedInputs:
    """Recheck raw indexed evidence and require the original strict runtime match."""
    evidence = audit_evidence(workloads, rates, profile=profile, deployment=deployment,
                              envelope=envelope, multiplier=multiplier, smoke=smoke)
    require_runtime_match(evidence)
    return CalibratedInputs(evidence.inputs, evidence.order, evidence.profile, evidence.rate,
                            evidence.multiplier, evidence.slots, evidence.queue,
                            evidence.provenance, evidence.snapshots)
