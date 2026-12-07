"""Matched non-HTTP async microbenchmark; plan-only unless explicitly executed."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import asdict
import math
import os
import platform
from pathlib import Path
import random
import signal
from statistics import median
import subprocess
import sys
import time
from typing import Any

from benchmarks import calibrate as c, inputs
import pycompute_guard
from pycompute_guard import ComputeGuard, GuardConfig, inspect_resources

MODES = ("direct", "protected")
REPETITIONS = 5
COLD_REPETITIONS = 10


def frozen_workload(path: Path, smoke: bool, output: Path) -> tuple[dict, list, dict]:
    inputs.verify_index(path.parent)
    c.verify_frozen_evidence(path)
    snapshot = output / "frozen-workload"
    snapshot.mkdir()
    for name in ("manifest.json", "sha256.json", "workloads.json", "workload-result.json", "cpu-samples.jsonl"):
        (snapshot / name).write_bytes((path.parent / name).read_bytes())
    inputs.verify_index(snapshot)
    frozen = snapshot / "workloads.json"
    specs, order, report = c.read_frozen(frozen, smoke)
    inputs.require(inputs.read_json(frozen) == inputs.read_json(snapshot / "workload-result.json"),
                   "workload result mismatch")
    manifest = inputs.read_json(snapshot / "manifest.json")
    inputs.require(manifest["stage"] == "workload" and manifest["schema_version"] == 1
                   and manifest["settings"]["seed"] == report["seed"]
                   and manifest["settings"]["samples"] == (5 if smoke else c.SAMPLES)
                   and manifest["source_hashes"]["benchmarks/workload.py"] == report["workload_source_sha256"],
                   "workload manifest mismatch")
    inputs.require(manifest["python"] == sys.version and manifest["platform"] == platform.platform()
                   and manifest["machine"] == platform.machine() and manifest["cpu_logical"] == os.cpu_count(),
                   "frozen workload runtime mismatch")
    for name, item in specs.items():
        inputs.require(all(type(report["profiles"][name][key]) is int
                           and report["profiles"][name][key] == value
                           for key, value in asdict(item).items()), "frozen input type mismatch")
    inputs.validate_workload_samples(snapshot / "cpu-samples.jsonl", specs, report)
    return {name: asdict(value) for name, value in specs.items()}, order, report


def balanced_trials(seed: int, repetitions: int, cold_repetitions: int) -> list[dict]:
    rng = random.Random(seed)
    trials = []
    for kind, n in (("warm", repetitions), ("cold", cold_repetitions)):
        orders = [list(MODES if i % 2 == 0 else MODES[::-1]) for i in range(n)]
        rng.shuffle(orders)
        for i, order in enumerate(orders, 1):
            for mode in order:
                trials.append({"trial": f"{kind}-{i:02d}-{mode}", "kind": kind,
                               "repetition": i, "mode": mode})
    return trials


def build_plan(path: Path, output: Path, profile: str, slots: int, smoke: bool,
               seed: int) -> dict:
    specs, order, report = frozen_workload(path, smoke, output)
    repetitions, cold_repetitions = (1, 2) if smoke else (REPETITIONS, COLD_REPETITIONS)
    classes = 2 if profile == "mixed" else 1
    return {
        "schema_version": 1, "reference_certified": False, "smoke": smoke,
        "profile": profile, "slots": slots, "queue": 2 * slots,
        "outstanding_cap": slots, "queue_timeout": None, "response_timeout": None,
        "call_deadline": None, "start_method": "spawn", "closed_loop_fixed_work": True,
        "warmup_calls": (8 if smoke else 48) * slots * classes,
        "measurement_calls": (8 if smoke else 1000) * classes,
        "repetitions": repetitions, "cold_repetitions": cold_repetitions,
        "seed": seed, "workload_seed": report["seed"], "workload_path": str(path.resolve()),
        "workload_sha256": c.sha(output / "frozen-workload/workloads.json"),
        "order": order, "inputs": specs,
        "trials": balanced_trials(seed, repetitions, cold_repetitions),
        "watchdog_seconds": 60 if smoke else 3600,
    }


def distribution(samples: list[int]) -> dict:
    # Nearest-rank percentiles, suppress a tail when fewer than one
    # observation would occupy that tail. This is not a statistical gate.
    ordered = sorted(samples)
    return {"samples": len(ordered), **{
        label: ordered[math.ceil(len(ordered) * q) - 1] if len(ordered) >= minimum else None
        for label, q, minimum in (("p50_ns", .5, 2), ("p95_ns", .95, 20), ("p99_ns", .99, 100))
    }}


def config(plan: dict) -> GuardConfig:
    return GuardConfig(max_workers=plan["slots"], max_queue=plan["queue"],
                       queue_timeout=None, response_timeout=None)


async def trial(plan: dict, row: dict, output: Path) -> dict:
    mode, kind = row["mode"], row["kind"]
    slots, profile, order = plan["slots"], plan["profile"], plan["order"]
    specs = {name: c.Input(**item) for name, item in plan["inputs"].items()}
    guard, executor = None, None
    report: dict[str, Any] = {
        **row, "reference_certified": False, "app_pid": os.getpid(),
        "valid": False, "invalid_reasons": [], "start_ns": None, "ready_ns": None,
        "first_correct_ns": None, "close_confirmed": False,
        "readiness_semantics": ("constructor returned; workers lazy" if mode == "direct"
                                else "guard.start returned ready after initial worker checks"),
        "slots": slots, "guard_configured_queue": plan["queue"] if mode == "protected" else None,
        "outstanding_cap": slots,
        "peak_outstanding": 0, "submitted": 0, "terminal": 0, "correct": 0,
    }
    worker_intervals: dict[int, list[tuple[int, int]]] = {}
    by_class: dict[str, list[int]] = {}
    loop = asyncio.get_running_loop()

    with (output / "calls.jsonl").open("x", encoding="utf-8") as raw:
        async def invoke(phase: str, index: int) -> int:
            name = c.class_for(profile, index, order)
            item = specs[name]
            args = (item.iterations, item.operand, b"\x07" * item.payload_size)
            sent = time.monotonic_ns()
            fields = {"phase": phase, "id": index, "class": name, **asdict(item),
                      "submitted_ns": sent}
            report["submitted"] += 1
            c.write_row(raw, {"event": "submit", **fields})
            received = None
            observed = None
            reason = None
            try:
                if guard is not None:
                    observed = await guard.run(c.task, *args)
                else:
                    observed = await loop.run_in_executor(executor, c.task, *args)
                received = time.monotonic_ns()
                c.validate_observation(observed, item, sent, received)
            except Exception as exc:
                received = received or time.monotonic_ns()
                reason = f"{type(exc).__name__}: {exc}"
            report["terminal"] += 1
            c.write_row(raw, {"event": "complete", **fields, "received_ns": received,
                              "observation": asdict(observed) if isinstance(observed, c.Observation) else None,
                              "invalid_reason": reason})
            if reason:
                raise ValueError(reason)
            report["correct"] += 1
            if report["first_correct_ns"] is None:
                report["first_correct_ns"] = received
            worker_intervals.setdefault(observed.pid, []).append((observed.started_ns, observed.finished_ns))
            if phase == "measure":
                by_class.setdefault(name, []).append(received - sent)
            return observed.pid

        async def batch_phase(phase: str, count: int) -> set[int]:
            pids = set()
            for start in range(0, count, slots):
                size = min(slots, count - start)
                report["peak_outstanding"] = max(report["peak_outstanding"], size)
                # All siblings are awaited, including on one failed invocation.
                results = await asyncio.gather(*(invoke(phase, index) for index in range(start, start + size)),
                                               return_exceptions=True)
                errors = [str(r) for r in results if isinstance(r, BaseException)]
                if errors:
                    raise ValueError("; ".join(errors))
                pids.update(results)
            return pids

        try:
            report["start_ns"] = time.monotonic_ns()
            if mode == "direct":
                executor = c.pool(slots)
            else:
                guard = ComputeGuard(config(plan))
                await guard.start()
                budget = guard.resources.budget if guard.resources else None
                if guard.state != "ready" or budget is None or (budget.max_workers, budget.max_queue) != (slots, plan["queue"]):
                    raise ValueError("guard budget does not match plan")
            report["ready_ns"] = time.monotonic_ns()
            if kind == "cold":
                await batch_phase("cold", 1)
            else:
                warmed = await batch_phase("warmup", plan["warmup_calls"])
                report["warm_worker_pids"] = sorted(warmed)
                if len(warmed) != slots:
                    raise ValueError("not all configured workers exercised during warmup")
                report["measurement_start_ns"] = time.monotonic_ns()
                measured = await batch_phase("measure", plan["measurement_calls"])
                report["measurement_end_ns"] = time.monotonic_ns()
                report["measurement_worker_pids"] = sorted(measured)
                if not measured <= warmed:
                    raise ValueError("worker identity changed after warmup")
            if len(worker_intervals) > slots:
                raise ValueError("observed more worker identities than configured slots")
            for intervals in worker_intervals.values():
                intervals.sort()
                if any(a[1] > b[0] for a, b in zip(intervals, intervals[1:])):
                    raise ValueError("overlapping calls within worker")
            expected = 1 if kind == "cold" else plan["warmup_calls"] + plan["measurement_calls"]
            if not report["submitted"] == report["terminal"] == report["correct"] == expected:
                raise ValueError("call accounting mismatch")
        except Exception as exc:
            report["invalid_reasons"].append(f"{type(exc).__name__}: {exc}")
        finally:
            report["close_start_ns"] = time.monotonic_ns()
            try:
                if guard is not None:
                    await guard.close()
                    if guard.state != "closed":
                        raise ValueError("guard closure unconfirmed")
                if executor is not None:
                    executor.shutdown(wait=True, cancel_futures=False)
                report["close_confirmed"] = True
            except Exception as exc:
                report["invalid_reasons"].append(f"close: {type(exc).__name__}: {exc}")
            report["close_end_ns"] = time.monotonic_ns()

    report["worker_pids"] = sorted(worker_intervals)
    report["valid"] = not report["invalid_reasons"] and report["close_confirmed"]
    for name, stop in (("readiness_elapsed_ns", "ready_ns"), ("first_correct_elapsed_ns", "first_correct_ns")):
        report[name] = report[stop] - report["start_ns"] if report[stop] is not None else None
    if report["valid"] and kind == "warm":
        elapsed = report["measurement_end_ns"] - report["measurement_start_ns"]
        report["measured_correct_per_second"] = plan["measurement_calls"] * 1e9 / elapsed
        report["latency"] = distribution([value for samples in by_class.values() for value in samples])
        report["per_class"] = {
            name: {"correct_per_second": len(samples) * 1e9 / elapsed, "latency": distribution(samples)}
            for name, samples in by_class.items()
        }
    c.write_json(output / "summary.json", report)
    return report


def group_exists(pid: int) -> bool:
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def wait_gone(pid: int) -> bool:
    stop = time.monotonic() + 3
    while time.monotonic() < stop and group_exists(pid):
        time.sleep(.05)
    return not group_exists(pid)


def launch(plan_path: Path, digest: str, row: dict, watchdog: int, directory: Path) -> dict:
    directory.mkdir()
    command = [sys.executable, "-m", "benchmarks.standalone", "_trial",
               str(plan_path.resolve()), digest, row["trial"], str(directory.resolve())]
    timed_out = False
    interrupted = False
    cleanup_attempted = False
    with (directory / "stdout.log").open("xb") as stdout, (directory / "stderr.log").open("xb") as stderr:
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr, start_new_session=True)
        try:
            process.wait(timeout=watchdog)
        except subprocess.TimeoutExpired:
            timed_out = True
        except KeyboardInterrupt:
            interrupted = True
        gone = not timed_out and not interrupted and wait_gone(process.pid)
        if not gone:
            # External test containment only. Killing an app or process group
            # proves neither in-app work retirement nor reusable reservations.
            cleanup_attempted = True
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
            gone = process.poll() is not None and wait_gone(process.pid)
    summary = None
    summary_error = None
    try:
        summary = inputs.read_json(directory / "summary.json")
    except Exception as exc:
        summary_error = f"{type(exc).__name__}: {exc}"
    valid = bool(summary and summary["valid"] and summary["close_confirmed"] and process.returncode == 0
                 and gone and not cleanup_attempted and not timed_out and not interrupted)
    result = {**row, "command": command, "returncode": process.returncode,
              "watchdog_expired": timed_out, "interrupted": interrupted,
              "external_cleanup_attempted": cleanup_attempted, "process_group_gone_observed": gone,
              "valid": valid, "summary": summary, "summary_error": summary_error}
    c.write_json(directory / "supervisor.json", result)
    return result


def aggregate(results: list[dict], plan: dict) -> dict:
    if not all(r["valid"] for r in results) or len(results) != len(plan["trials"]):
        return {"paired_comparison_available": False}

    def summarize(values: list[float]) -> dict:
        return {"samples": values, "median": median(values), "range": [min(values), max(values)]}

    throughput_ratios = []
    latency_ratios = []
    for i in range(1, plan["repetitions"] + 1):
        pair = {r["mode"]: r["summary"] for r in results if r["kind"] == "warm" and r["repetition"] == i}
        direct, protected = pair["direct"], pair["protected"]
        throughput_ratios.append(protected["measured_correct_per_second"] / direct["measured_correct_per_second"])
        if direct["latency"]["p95_ns"] and protected["latency"]["p95_ns"] is not None:
            latency_ratios.append(protected["latency"]["p95_ns"] / direct["latency"]["p95_ns"])
    cold = {}
    warm = {}
    for mode in MODES:
        cold[mode] = {}
        for metric in ("readiness_elapsed_ns", "first_correct_elapsed_ns"):
            values = [r["summary"][metric] for r in results if r["kind"] == "cold" and r["mode"] == mode]
            cold[mode][metric] = summarize(values)
        warm_trials = [r["summary"] for r in results if r["kind"] == "warm" and r["mode"] == mode]
        warm[mode] = {"measured_correct_per_second": summarize([r["measured_correct_per_second"] for r in warm_trials])}
        for metric in ("p50_ns", "p95_ns", "p99_ns"):
            values = [r["latency"][metric] for r in warm_trials]
            warm[mode][metric] = summarize(values) if all(v is not None for v in values) else None
    return {"paired_comparison_available": True,
            "warm_throughput_protected_over_direct": summarize(throughput_ratios),
            "warm_p95_protected_over_direct": summarize(latency_ratios) if len(latency_ratios) == plan["repetitions"] else None,
            "warm_by_mode": warm, "cold_by_mode": cold}


def validate_child_plan(path: Path, plan: dict) -> None:
    # Even the internal trial command accepts only the fixed bounded plan
    # built from the copied calibration artifact, never arbitrary workload inputs.
    smoke, profile, slots = plan["smoke"], plan["profile"], plan["slots"]
    if type(smoke) is not bool or type(slots) is not int or slots not in (1, 3) or profile not in c.PROFILES or (smoke and slots != 1):
        raise ValueError("invalid standalone trial settings")
    frozen = path.parent / "frozen-workload/workloads.json"
    specs, order, _ = c.read_frozen(frozen, smoke)
    classes = 2 if profile == "mixed" else 1
    repetitions, cold_repetitions = (1, 2) if smoke else (REPETITIONS, COLD_REPETITIONS)
    if (plan["workload_sha256"] != c.sha(frozen)
            or plan["inputs"] != {name: asdict(item) for name, item in specs.items()}
            or plan["order"] != order or plan["queue"] != 2 * slots
            or plan["warmup_calls"] != (8 if smoke else 48) * slots * classes
            or plan["measurement_calls"] != (8 if smoke else 1000) * classes
            or plan["trials"] != balanced_trials(plan["seed"], repetitions, cold_repetitions)):
        raise ValueError("contradictory standalone trial plan")


def run(args: argparse.Namespace) -> bool:
    output = args.output
    output.mkdir(parents=True)
    manifest = c.metadata("standalone", args.smoke, profile=args.profile, slots=args.slots,
                          execute=args.execute, seed=args.seed)
    manifest["command"] = [sys.executable, "-m", "benchmarks.standalone", *sys.argv[1:]]
    manifest["purpose"] = "nonreference smoke" if args.smoke else "supplementary non-HTTP fixed-work candidate"
    manifest["source_hashes"].update({str(path): c.sha(path) for path in sorted(Path("src/pycompute_guard").glob("*.py"))})
    manifest["runtime_guard_sources"] = {str(path): c.sha(path)
                                         for path in sorted(Path(pycompute_guard.__file__).resolve().parent.glob("*.py"))}
    c.write_json(output / "manifest.json", manifest)
    manifest_digest = c.sha(output / "manifest.json")
    reasons, results = [], []
    digest = None
    analysis = {"paired_comparison_available": False}
    try:
        plan = build_plan(args.workloads, output, args.profile, args.slots, args.smoke, args.seed)
        path = output / "plan.json"
        c.write_json(path, plan)
        digest = c.sha(path)
        if args.execute:
            # Preflight the requested budget without allocating either pool.
            report = inspect_resources(config(plan))
            if report.budget is None or (report.budget.max_workers, report.budget.max_queue) != (args.slots, 2 * args.slots):
                raise ValueError("requested budget unavailable")
            for row in plan["trials"]:
                if c.sha(path) != digest or c.sha(output / "manifest.json") != manifest_digest:
                    raise ValueError("plan/manifest changed after freezing")
                for name, expected_hash in (manifest["source_hashes"] | manifest["runtime_guard_sources"]).items():
                    if c.sha(Path(name)) != expected_hash:
                        raise ValueError(f"source changed after freezing: {name}")
                result = launch(path, digest, row, plan["watchdog_seconds"], output / row["trial"])
                results.append(result)
                if not result["valid"]:
                    reasons.append(f"{row['trial']}: invalid trial (see supervisor/raw evidence)")
                if not result["process_group_gone_observed"] or result["external_cleanup_attempted"]:
                    reasons.append("stopped after unclean trial")
                    break
            analysis = aggregate(results, plan)
    except Exception as exc:
        reasons.append(f"{type(exc).__name__}: {exc}")
    c.write_json(output / "results.json", {
                 "manifest_sha256": manifest_digest, "plan_sha256": digest, "executed": args.execute,
                 "reference_certified": False, "valid": not reasons, "invalid_reasons": reasons,
                 "trials": results, "analysis": analysis})
    c.hash_evidence(output)
    return not reasons


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "_trial":
        _, _, path, digest, identifier, directory = sys.argv
        path = Path(path)
        if c.sha(path) != digest:
            raise SystemExit("plan hash mismatch")
        plan = inputs.read_json(path)
        validate_child_plan(path, plan)
        selected, = [row for row in plan["trials"] if row["trial"] == identifier]
        result = asyncio.run(trial(plan, selected, Path(directory)))
        raise SystemExit(0 if result["valid"] else 1)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workloads", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--profile", choices=c.PROFILES, required=True)
    parser.add_argument("--slots", required=True, type=int, choices=(1, 3))
    parser.add_argument("--seed", default=3457, type=int)
    parser.add_argument("--smoke", action="store_true", help="local smoke workloads and reduced trial counts")
    parser.add_argument("--execute", action="store_true", help="explicitly run frozen plan (default plan only)")
    args = parser.parse_args()
    if os.name != "posix" or not Path("benchmarks/workload.py").is_file():
        parser.error("run locally from repository root on POSIX")
    if args.smoke and args.slots != 1:
        parser.error("smoke uses one slot")
    if args.output.exists():
        parser.error("output directory already exists; evidence is never overwritten")
    os.environ.update(c.THREAD_ENV)
    raise SystemExit(0 if run(args) else 1)


if __name__ == "__main__":
    main()
