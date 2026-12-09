"""Freeze candidate CPU workloads and saturated direct-spawn-pool rates.

These commands produce calibration evidence, not reference-environment
certification or a P1-G decision.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from dataclasses import asdict, dataclass
import hashlib
import importlib.metadata
import json
import math
import multiprocessing
import os
from pathlib import Path
import platform
import random
from statistics import median
import subprocess
import sys
import time
from typing import Any

from benchmarks.workload import checksum, expected_checksum

TARGET_MS = {"short": 10, "primary": 100, "long": 500, "serialization": 100}
PROFILES = (*TARGET_MS, "mixed")
OPERAND = 12345
MAX_ITERATIONS = 20_000_000
MAX_CALLS_PER_RUN = 250_000
REPETITIONS = 5
SAMPLES = 100
# An engineering qualification of the approximate workload targets, not a
# new design performance gate. No out-of-tolerance workload is frozen.
TARGET_RELATIVE_TOLERANCE = .15
THREAD_ENV = {name: "1" for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS")}


@dataclass(frozen=True)
class Input:
    iterations: int
    operand: int
    payload_size: int
    expected: int


@dataclass(frozen=True)
class Observation:
    pid: int
    started_ns: int
    finished_ns: int
    cpu_ns: int
    checksum: int


def task(iterations: int, operand: int, payload: bytes) -> Observation:
    start = time.monotonic_ns()
    cpu_start = time.process_time_ns()
    result = checksum(iterations, operand, payload)
    cpu_ns = time.process_time_ns() - cpu_start
    return Observation(os.getpid(), start, time.monotonic_ns(), cpu_ns, result)


def spec(name: str, iterations: int) -> Input:
    payload_size = 65536 if name == "serialization" else 0
    return Input(iterations, OPERAND, payload_size,
                 expected_checksum(iterations, OPERAND, payload_size))


def pool(slots: int) -> ProcessPoolExecutor:
    return ProcessPoolExecutor(max_workers=slots, mp_context=multiprocessing.get_context("spawn"))


def submit(executor: ProcessPoolExecutor, item: Input) -> Future[Observation]:
    return executor.submit(task, item.iterations, item.operand, b"\x07" * item.payload_size)


def validate_observation(result: Observation, item: Input, submitted: int, received: int) -> None:
    if result.checksum != item.expected:
        raise ValueError("checksum mismatch")
    if result.pid <= 0 or not submitted <= result.started_ns <= result.finished_ns <= received:
        raise ValueError("contradictory worker timing")
    if not 0 < result.cpu_ns <= result.finished_ns - result.started_ns + 1_000_000:
        raise ValueError("invalid workload CPU sample")


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n", encoding="utf-8")


def write_row(stream: Any, row: dict[str, Any]) -> None:
    stream.write(json.dumps(row, allow_nan=False, sort_keys=True) + "\n")
    stream.flush()


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def hash_evidence(output: Path) -> None:
    write_json(output / "sha256.json", {
        str(p.relative_to(output)): sha(p) for p in sorted(output.rglob("*"))
        if p.is_file() and p != output / "sha256.json"
    })


def metadata(command: str, smoke: bool, **settings: Any) -> dict[str, Any]:
    # psutil is installed by the benchmark requirements; a dev-only
    # environment can still run the smoke contracts without it.
    try:
        import psutil
    except ImportError:
        host_memory = None
    else:
        host_memory = psutil.virtual_memory().total

    def git(*args: str) -> str | None:
        result = subprocess.run(["git", *args], capture_output=True, text=True)
        return result.stdout.strip() if result.returncode == 0 else None

    return {
        "schema_version": 1, "stage": command,
        "purpose": "local smoke, not reference" if smoke else "calibration candidate; environment not certified",
        "reference_certified": False, "started_unix": time.time(),
        "command": [sys.executable, "-m", "benchmarks.calibrate", *sys.argv[1:]],
        "settings": settings, "start_method": "spawn", "python": sys.version,
        "platform": platform.platform(), "machine": platform.machine(),
        "cpu_logical": os.cpu_count(), "host_memory_bytes": host_memory,
        "process_affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
        "git_head": git("rev-parse", "HEAD"), "git_status": git("status", "--porcelain"),
        "dependencies": {d.metadata["Name"]: d.version for d in importlib.metadata.distributions()},
        # Source identifiers are canonical repository paths (not evidence index keys).
        "source_hashes": {p.as_posix(): sha(p) for p in sorted(Path("benchmarks").glob("*.py"))},
        "thread_environment": THREAD_ENV, "environment_controls_verified": False,
    }


def target_ok(cpu_ms: float, target_ms: float) -> bool:
    tolerance = target_ms * TARGET_RELATIVE_TOLERANCE
    return target_ms - tolerance <= cpu_ms <= target_ms + tolerance


def scaled_iterations(iterations: int, measured_ms: float, target_ms: float) -> int:
    if not math.isfinite(measured_ms) or measured_ms <= 0:
        raise ValueError("invalid CPU time")
    return max(1, min(MAX_ITERATIONS, round(iterations * target_ms / measured_ms)))


def measure_batch(executor: ProcessPoolExecutor, item: Input, size: int, name: str,
                  batch: str, stream: Any, pids: set[int]) -> float:
    cpu_ms = []
    for index in range(size):
        submitted = time.monotonic_ns()
        result = submit(executor, item).result(timeout=120)
        received = time.monotonic_ns()
        write_row(stream, {"profile": name, "batch": batch, "index": index, **asdict(item),
                           "submitted_ns": submitted, "received_ns": received, **asdict(result)})
        validate_observation(result, item, submitted, received)
        pids.add(result.pid)
        if len(pids) != 1:
            raise ValueError("iteration calibration did not use one stable worker")
        cpu_ms.append(result.cpu_ns / 1e6)
    return median(cpu_ms)


def pick_iterations(executor: ProcessPoolExecutor, name: str, stream: Any, pids: set[int]) -> int:
    # Small pilot batches only; the final independent 100-call batch is
    # the qualification median, never the pilot or an average of pilots.
    iterations = 100_000
    for attempt in range(6):
        measured = measure_batch(executor, spec(name, iterations), 3, name, f"pilot-{attempt}", stream, pids)
        if target_ok(measured, TARGET_MS[name]):
            return iterations
        updated = scaled_iterations(iterations, measured, TARGET_MS[name])
        if updated == iterations:
            break
        iterations = updated
    return iterations


def workload_stage(output: Path, smoke: bool, seed: int) -> bool:
    output.mkdir(parents=True)
    samples = 5 if smoke else SAMPLES
    write_json(output / "manifest.json", metadata("workload", smoke, samples=samples, seed=seed,
                                                  target_ms=TARGET_MS, target_relative_tolerance=TARGET_RELATIVE_TOLERANCE))
    problems: list[str] = []
    profiles: dict[str, Any] = {}
    pids: set[int] = set()
    try:
        with (output / "cpu-samples.jsonl").open("w", encoding="utf-8") as stream, pool(1) as executor:
            for name, target in TARGET_MS.items():
                # Smoke is a fixed small workload, not a timing assertion.
                iterations = {"short": 10_000, "primary": 30_000, "long": 60_000,
                              "serialization": 30_000}[name] if smoke else pick_iterations(executor, name, stream, pids)
                item = spec(name, iterations)
                measured = measure_batch(executor, item, samples, name, "final", stream, pids)
                profiles[name] = {**asdict(item), "target_cpu_ms": None if smoke else target,
                                  "median_cpu_ms": measured, "samples": samples}
                if not smoke and not target_ok(measured, target):
                    problems.append(f"{name}: final median outside approximate target tolerance")
    except Exception as exc:
        problems.append(f"{type(exc).__name__}: {exc}")
    first = random.Random(seed).choice(("short", "long"))
    order = [first, "long" if first == "short" else "short"]
    report = {"schema_version": 1, "smoke": smoke, "reference_certified": False,
              "valid": not problems, "invalid_reasons": problems,
              "workload_source_sha256": sha(Path("benchmarks/workload.py")),
              "seed": seed, "payload_byte": 7, "profiles": profiles,
              "mixed_alternating_order": order, "worker_pids": sorted(pids)}
    # Invalid raw samples and partial results remain, but the frozen
    # filename only exists after every profile has qualified.
    write_json(output / "workload-result.json", report)
    if not problems:
        write_json(output / "workloads.json", report)
    hash_evidence(output)
    return not problems


def verify_frozen_evidence(path: Path) -> None:
    # Verify the four required stage files against the original evidence
    # hash index. This is reproducibility checking, not authentication.
    if path.name != "workloads.json":
        raise ValueError("expected original workloads.json")
    hashes = json.loads((path.parent / "sha256.json").read_text(encoding="utf-8"))
    for name in ("workloads.json", "workload-result.json", "cpu-samples.jsonl", "manifest.json"):
        if sha(path.parent / name) != hashes[name]:
            raise ValueError(f"frozen evidence hash mismatch: {name}")


def read_frozen(path: Path, smoke: bool) -> tuple[dict[str, Input], list[str], dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if (data["schema_version"] != 1 or data["valid"] is not True or data["invalid_reasons"]
            or data["smoke"] is not smoke or data["reference_certified"] is not False
            or data["workload_source_sha256"] != sha(Path("benchmarks/workload.py"))
            or data["payload_byte"] != 7 or set(data["profiles"]) != set(TARGET_MS)):
        raise ValueError("incompatible or invalid frozen workload")
    inputs = {}
    for name, item in data["profiles"].items():
        n = item["iterations"]
        expected = spec(name, n)
        if (type(n) is not int or not 1 <= n <= MAX_ITERATIONS
                or any(item[k] != v for k, v in asdict(expected).items())
                or item["samples"] != (5 if smoke else SAMPLES)
                or not math.isfinite(item["median_cpu_ms"]) or item["median_cpu_ms"] <= 0
                or (not smoke and (item["target_cpu_ms"] != TARGET_MS[name]
                                   or not target_ok(item["median_cpu_ms"], TARGET_MS[name])))):
            raise ValueError(f"invalid frozen input: {name}")
        inputs[name] = expected
    order = data["mixed_alternating_order"]
    first = random.Random(data["seed"]).choice(("short", "long"))
    if order != [first, "long" if first == "short" else "short"]:
        raise ValueError("invalid frozen mixed sequence")
    return inputs, order, data


def class_for(profile: str, index: int, order: list[str]) -> str:
    return order[index % 2] if profile == "mixed" else profile


def rate_summary(counts: Counter[str], duration_ns: int) -> dict[str, Any]:
    seconds = duration_ns / 1e9
    return {"correct_completions": sum(counts.values()),
            "correct_completions_per_second": sum(counts.values()) / seconds,
            "per_class": {k: {"correct_completions": n, "correct_completions_per_second": n / seconds}
                          for k, n in sorted(counts.items())}}


def rate_trial(output: Path, profile: str, inputs: dict[str, Input], order: list[str],
               slots: int, warmup: float, duration: float) -> dict[str, Any]:
    output.mkdir()
    cap = slots * 3
    warmup_ns, duration_ns = round(warmup * 1e9), round(duration * 1e9)
    warm_start = measure_start = measure_end = None
    next_id = peak = retired = 0
    warm_pids: set[int] = set()
    all_pids: set[int] = set()
    intervals: dict[int, list[tuple[int, int]]] = defaultdict(list)
    counts: Counter[str] = Counter()
    phases: Counter[str] = Counter()
    problems: list[str] = []
    with (output / "calls.jsonl").open("w", encoding="utf-8") as stream:
        try:
            with pool(slots) as executor:
                pending: dict[Future[Observation], tuple[int, str, int]] = {}

                def refill() -> None:
                    nonlocal next_id, peak
                    while len(pending) < cap and (measure_end is None or time.monotonic_ns() < measure_end):
                        if next_id >= MAX_CALLS_PER_RUN:
                            raise ValueError("call count safety ceiling reached")
                        name = class_for(profile, next_id, order)
                        submitted = time.monotonic_ns()
                        if measure_end is not None and submitted >= measure_end:
                            break
                        write_row(stream, {"event": "submit", "id": next_id, "class": name,
                                           "submitted_ns": submitted})
                        future = submit(executor, inputs[name])
                        pending[future] = next_id, name, submitted
                        next_id += 1
                        peak = max(peak, len(pending))

                refill()
                while pending:
                    done, _ = wait(pending, timeout=120, return_when=FIRST_COMPLETED)
                    if not done:
                        raise TimeoutError("no completion for 120 seconds")
                    for future in sorted(done, key=lambda f: pending[f][0]):
                        index, name, submitted = pending.pop(future)
                        result = future.result()
                        received = time.monotonic_ns()
                        retired += 1
                        if warm_start is None:
                            # Startup is excluded, warmup begins at the
                            # first returned result and must exercise S PIDs.
                            warm_start = received
                            measure_start = warm_start + warmup_ns
                            measure_end = measure_start + duration_ns
                        assert measure_start is not None and measure_end is not None
                        phase = ("warmup" if received < measure_start else
                                 "measure" if received < measure_end else "drain")
                        write_row(stream, {"event": "complete", "id": index, "class": name,
                                           "received_ns": received, "phase": phase, **asdict(result)})
                        validate_observation(result, inputs[name], submitted, received)
                        # Completion callbacks for different IDs may be
                        # observed out of order; monotonic same-PID starts
                        # are instead checked from raw observations below.
                        all_pids.add(result.pid)
                        intervals[result.pid].append((result.started_ns, result.finished_ns))
                        if phase == "warmup":
                            warm_pids.add(result.pid)
                        elif phase == "measure":
                            counts[name] += 1
                        phases[phase] += 1
                    refill()
        except Exception as exc:
            problems.append(f"{type(exc).__name__}: {exc}")
    for pid, observed in intervals.items():
        observed.sort()
        if any(a[1] > b[0] for a, b in zip(observed, observed[1:])):
            problems.append(f"overlapping synchronous work on worker {pid}")
    if peak != cap or next_id != retired or len(warm_pids) != slots or len(all_pids) != slots:
        problems.append("incomplete capacity, retirement or worker warmup evidence")
    populated = {"short", "long"} if profile == "mixed" else {profile}
    if set(counts) != populated:
        problems.append("missing measured workload class")
    report = {"profile": profile, "slots": slots, "queue": 2 * slots,
              "peak_outstanding": peak, "submitted": next_id, "retired": retired,
              "warmup_start_ns": warm_start, "measurement_start_ns": measure_start,
              "measurement_end_ns": measure_end, "trial_end_ns": time.monotonic_ns(),
              "warm_worker_pids": sorted(warm_pids),
              "all_worker_pids": sorted(all_pids), "phase_completions": dict(phases),
              "invalid_reasons": problems, "valid": not problems,
              **rate_summary(counts, duration_ns)}
    write_json(output / "summary.json", report)
    return report


def rates_stage(output: Path, frozen: Path, smoke: bool, deployment: str, envelope: str) -> bool:
    output.mkdir(parents=True)
    slots = 1 if envelope == "constrained" else 3
    warmup, duration = (.08, .22) if smoke else (60., 180.)
    write_json(output / "manifest.json", metadata("rates", smoke, deployment=deployment, envelope=envelope,
                                                 slots=slots, queue=2 * slots, warmup_seconds=warmup,
                                                 measurement_seconds=duration, repetitions=REPETITIONS,
                                                 max_calls_per_run=MAX_CALLS_PER_RUN, frozen_input=str(frozen)))
    problems = []
    profiles: dict[str, Any] = {}
    try:
        # Preserve exact consumed bytes alongside the run, never mutate
        # the independently frozen workload directory.
        verify_frozen_evidence(frozen)
        copied = output / "input-workloads.json"
        copied.write_bytes(frozen.read_bytes())
        for name in ("manifest.json", "sha256.json"):
            (output / ("input-" + name)).write_bytes((frozen.parent / name).read_bytes())
        inputs, order, _ = read_frozen(copied, smoke)
        for profile in PROFILES:
            parent = output / profile
            parent.mkdir()
            runs = [rate_trial(parent / f"run-{i + 1}", profile, inputs, order, slots, warmup, duration)
                    for i in range(REPETITIONS)]
            rates = [r["correct_completions_per_second"] for r in runs]
            valid = all(r["valid"] for r in runs)
            if not valid:
                problems.append(f"{profile}: one or more invalid runs")
            classes = ["short", "long"] if profile == "mixed" else [profile]
            profiles[profile] = {"run_rates": rates, "valid": valid,
                                 "median_saturated_rate": median(rates) if valid else None,
                                 "median_rate_by_class": {
                                     name: median([r["per_class"][name]["correct_completions_per_second"] for r in runs])
                                     for name in classes
                                 } if valid else None}
    except Exception as exc:
        problems.append(f"{type(exc).__name__}: {exc}")
    report = {"schema_version": 1, "reference_certified": False, "smoke": smoke,
              "deployment": deployment, "envelope": envelope, "slots": slots, "queue": 2 * slots,
              "valid": not problems, "invalid_reasons": problems, "profiles": profiles}
    write_json(output / "rates-result.json", report)
    if not problems:
        write_json(output / "rates.json", report)
    hash_evidence(output)
    return not problems


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="stage", required=True)
    workload = sub.add_parser("workload", help="freeze isolated-worker CPU profiles (100 median samples)")
    rates = sub.add_parser("rates", help="five warmed direct-pool runs per frozen profile")
    smoke = sub.add_parser("smoke", help="short nonreference test of both stages")
    for command in (workload, rates, smoke):
        command.add_argument("--output", type=Path, required=True, help="new evidence directory")
    for command in (workload, smoke):
        command.add_argument("--seed", type=int, default=3457)
    rates.add_argument("--workloads", type=Path, required=True)
    rates.add_argument("--deployment", required=True, choices=("native", "compose", "hybrid"))
    rates.add_argument("--envelope", required=True, choices=("primary", "constrained", "matched-worker"))
    args = parser.parse_args()
    if args.output.exists():
        parser.error("output directory already exists; evidence is never overwritten")
    if os.name != "posix":
        parser.error("calibration currently requires POSIX")
    if not Path("benchmarks/workload.py").is_file():
        parser.error("run from repository root")
    os.environ.update(THREAD_ENV)
    if args.stage == "workload":
        valid = workload_stage(args.output, False, args.seed)
    elif args.stage == "rates":
        valid = rates_stage(args.output, args.workloads, False, args.deployment, args.envelope)
    else:
        args.output.mkdir(parents=True)
        valid = workload_stage(args.output / "workload", True, args.seed)
        if valid:
            valid = rates_stage(args.output / "rates", args.output / "workload/workloads.json",
                                True, "native", "constrained")
        hash_evidence(args.output)
    if not valid:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
