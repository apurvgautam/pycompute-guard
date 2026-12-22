"""Freeze the first native/primary H 0.7R block for offline review."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
from importlib import metadata
import json
import math
import os
from pathlib import Path
import random
import re
import stat
from statistics import median
import subprocess
import sys
from typing import Any

from benchmarks import calibrate, inputs, matrix, run, workload

BLOCK_ID = "primary-H-0.7R-rep-01"
MULTIPLIER = .7
JSON_LIMIT = 2 * 1024 * 1024
CALLS_LIMIT = 128 * 1024 * 1024
LINE_LIMIT = 1024
PLAN_FILES = {"plan.json", "sha256.json"}
WORKLOAD_FILES = {"workloads.json", "workload-result.json", "cpu-samples.jsonl",
                  "manifest.json", "sha256.json"}
RATE_FILES = {"rates.json", "rates-result.json", "manifest.json", "sha256.json",
              "input-workloads.json", "input-manifest.json", "input-sha256.json"} | {
    f"{profile}/run-{number}/{filename}"
    for profile in calibrate.PROFILES for number in range(1, calibrate.REPETITIONS + 1)
    for filename in ("summary.json", "calls.jsonl")
}
SNAPSHOTS = {
    "workload": ("workloads.json", "manifest.json", "sha256.json"),
    "rates": ("rates.json", "manifest.json", "sha256.json",
              "input-workloads.json", "input-manifest.json", "input-sha256.json"),
}
require = inputs.require


def _directory(path: Path) -> Path:
    require(".." not in path.parts, "path traversal is unsupported")
    path = path.absolute()
    for component in (*reversed(path.parents), path):
        require(stat.S_ISDIR(component.lstat().st_mode), f"expected a directory without links: {component}")
    require(path == path.resolve(), f"aliased input or output parent: {path}")
    return path


def _inside(path: Path, directory: Path) -> bool:
    # Inode comparisons also catch differently spelled parent paths on a
    # case-insensitive filesystem.
    return path.is_relative_to(directory) or any(
        parent.samefile(directory) for parent in path.parents
    )


def _file_limit(name: str) -> int:
    if name == "cpu-samples.jsonl":
        return len(calibrate.TARGET_MS) * (calibrate.SAMPLES + 18) * LINE_LIMIT
    return CALLS_LIMIT if name.endswith("/calls.jsonl") else JSON_LIMIT


def _inventory(directory: Path, files: set[str]) -> None:
    def visit(path: Path, names: set[str]) -> None:
        children: dict[str, set[str]] = {}
        for name in names:
            leaf, slash, rest = name.partition("/")
            children.setdefault(leaf, set())
            if slash:
                children[leaf].add(rest)
        with os.scandir(path) as entries:
            for entry in entries:
                require(entry.name in children, f"unexpected evidence entry: {entry.path}")
                expected = children.pop(entry.name)
                info = entry.stat(follow_symlinks=False)
                if expected:
                    require(stat.S_ISDIR(info.st_mode), f"expected an evidence directory: {entry.path}")
                    visit(Path(entry.path), expected)
                else:
                    relative = Path(entry.path).relative_to(directory).as_posix()
                    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                            and 0 < info.st_size <= _file_limit(relative),
                            f"expected a bounded regular evidence file without links: {entry.path}")
        require(not children, f"missing evidence entries in {path}: {sorted(children)}")

    visit(directory, files)


def _finite_number(text: str) -> float:
    value = float(text)
    require(math.isfinite(value), "nonfinite number in evidence")
    return value


def _json(raw: bytes) -> Any:
    return json.loads(raw.decode("utf-8"), object_pairs_hook=inputs._object,
                      parse_float=_finite_number, parse_constant=_finite_number)


def _record(value: Any, **fields: type | tuple[type, ...]) -> None:
    require(type(value) is dict and value.keys() == fields.keys()
            and all(type(value[key]) in (t if isinstance(t, tuple) else (t,))
                    for key, t in fields.items()), "unsupported or mistyped evidence record")


def _index(directory: Path, names: set[str]) -> dict[str, str]:
    index = _json((directory / "sha256.json").read_bytes())
    require(type(index) is dict and index.keys() == names - {"sha256.json"}
            and all(type(digest) is str and re.fullmatch("[0-9a-f]{64}", digest)
                    for digest in index.values()), "unsupported evidence index")
    require(inputs.verify_index(directory) == index, "evidence index changed")
    return index


def _workloads(report: Any) -> None:
    _record(report, schema_version=int, smoke=bool, reference_certified=bool, valid=bool,
            invalid_reasons=list, workload_source_sha256=str, seed=int, payload_byte=int,
            profiles=dict, mixed_alternating_order=list, worker_pids=list)
    require(report["schema_version"] == 1 and len(report["worker_pids"]) == 1
            and type(report["worker_pids"][0]) is int and report["worker_pids"][0] > 0
            and set(report["profiles"]) == set(calibrate.TARGET_MS), "unsupported workload report")
    for item in report["profiles"].values():
        _record(item, iterations=int, operand=int, payload_size=int, expected=int,
                target_cpu_ms=int, median_cpu_ms=float, samples=int)


def _rates(report: Any) -> None:
    _record(report, schema_version=int, reference_certified=bool, smoke=bool, deployment=str,
            envelope=str, slots=int, queue=int, valid=bool, invalid_reasons=list, profiles=dict)
    require(report["schema_version"] == 1 and set(report["profiles"]) == set(calibrate.PROFILES),
            "unsupported rates report")
    for profile, result in report["profiles"].items():
        _record(result, run_rates=list, valid=bool, median_saturated_rate=float, median_rate_by_class=dict)
        classes = {"short", "long"} if profile == "mixed" else {profile}
        require(len(result["run_rates"]) == calibrate.REPETITIONS
                and all(type(rate) is float for rate in result["run_rates"])
                and result["median_rate_by_class"].keys() == classes
                and all(type(rate) is float for rate in result["median_rate_by_class"].values()),
                "unsupported rate profile")


def _trial(summary: Any) -> None:
    _record(summary, profile=str, slots=int, queue=int, peak_outstanding=int, submitted=int,
            retired=int, warmup_start_ns=int, measurement_start_ns=int, measurement_end_ns=int,
            trial_end_ns=int, warm_worker_pids=list, all_worker_pids=list, phase_completions=dict,
            invalid_reasons=list, valid=bool, correct_completions=int,
            correct_completions_per_second=float, per_class=dict)
    require(0 <= summary["warmup_start_ns"] == summary["measurement_start_ns"] - 60_000_000_000
            and summary["measurement_end_ns"] <= summary["trial_end_ns"] < 2**63
            and 0 < summary["submitted"] <= calibrate.MAX_CALLS_PER_RUN
            and all(len(summary[key]) == 3
                    and all(type(pid) is int and pid > 0 for pid in summary[key])
                    for key in ("warm_worker_pids", "all_worker_pids"))
            and set(summary["phase_completions"]) <= {"warmup", "measure", "drain"}
            and all(type(n) is int and n > 0 for n in summary["phase_completions"].values()),
            "invalid rate warmup, lifetime or counts")
    for item in summary["per_class"].values():
        _record(item, correct_completions=int, correct_completions_per_second=float)


def _observations(path: Path, trial: dict[str, Any] | None = None, previous_ns: int = 0) -> None:
    fields = {key: int for key in calibrate.Observation.__dataclass_fields__}
    limit = (2 * trial["submitted"] if trial is not None
             else len(calibrate.TARGET_MS) * (calibrate.SAMPLES + 18))
    workload_rows = []
    with path.open("rb") as stream:
        first_completion = True
        cap = trial["slots"] + trial["queue"] if trial is not None else 0
        pending = 0
        last_completion_id = None
        for index in range(limit + 1):
            raw = stream.readline(LINE_LIMIT + 1)
            if not raw:
                break
            require(index < limit and len(raw) <= LINE_LIMIT and raw.endswith(b"\n"),
                    "oversized or incomplete calibration observations")
            row = _json(raw)
            if trial is None:
                _record(row, **fields, profile=str, batch=str, index=int, iterations=int,
                        operand=int, payload_size=int, expected=int, submitted_ns=int, received_ns=int)
                require(re.fullmatch("final|pilot-[0-5]", row["batch"]) is not None
                        and 0 <= row["index"] < (calibrate.SAMPLES if row["batch"] == "final" else 3)
                        and 1 <= row["iterations"] <= calibrate.MAX_ITERATIONS,
                        "invalid workload observation")
                require(previous_ns <= row["submitted_ns"] <= row["received_ns"],
                        "invalid workload observation timing")
                previous_ns = row["received_ns"]
                workload_rows.append(row)
            elif type(row) is dict and row.get("event") == "submit":
                _record(row, **{"class": str}, event=str, id=int, submitted_ns=int)
                submitted = row["submitted_ns"]
                require(previous_ns <= submitted < trial["measurement_end_ns"], "invalid rate submission time")
                previous_ns = submitted
                pending += 1
                last_completion_id = None
            else:
                _record(row, **fields, **{"class": str}, event=str, id=int, received_ns=int, phase=str)
                received = row["received_ns"]
                require(max(previous_ns, trial["warmup_start_ns"]) <= received <= trial["trial_end_ns"]
                        and (not first_completion or received == trial["warmup_start_ns"]),
                        "invalid rate completion time")
                if first_completion:
                    require(pending == cap, "incomplete initial rate refill")
                    first_completion = False
                # Before cutoff a refill restores the cap, so consecutive
                # completions belong to one sorted wait batch. After cutoff
                # the stream cannot distinguish adjacent batches.
                if received < trial["measurement_end_ns"]:
                    if last_completion_id is None:
                        require(pending == cap, "incomplete rate refill before cutoff")
                    else:
                        require(last_completion_id < row["id"], "unordered rate completion batch")
                pending -= 1
                last_completion_id = row["id"]
                previous_ns = received
    if trial is None:
        workload_order = [(row["profile"], row["batch"], row["index"]) for row in workload_rows]
        pilot_counts = Counter(profile for profile, batch, _ in workload_order if batch != "final")
        expected = []
        for profile in calibrate.TARGET_MS:
            pilot_samples = pilot_counts[profile]
            require(3 <= pilot_samples <= 18 and pilot_samples % 3 == 0,
                    "incomplete workload pilot batches")
            for attempt in range(pilot_samples // 3):
                expected.extend((profile, f"pilot-{attempt}", index) for index in range(3))
            expected.extend((profile, "final", index) for index in range(calibrate.SAMPLES))
        require(workload_order == expected, "invalid workload pilot or final sample order")

        offset = 0
        for profile, target in calibrate.TARGET_MS.items():
            iterations = 100_000
            pilot_samples = pilot_counts[profile]
            for batch in range(0, pilot_samples, 3):
                observations = workload_rows[offset + batch:offset + batch + 3]
                require(all(row["iterations"] == iterations and row["cpu_ns"] > 0
                            for row in observations), "invalid workload pilot iterations or CPU time")
                measured = median(row["cpu_ns"] / 1e6 for row in observations)
                updated = (iterations if calibrate.target_ok(measured, target)
                           else calibrate.scaled_iterations(iterations, measured, target))
                if updated == iterations:
                    require(batch + 3 == pilot_samples, "unexpected workload pilot after selection")
                    break
                iterations = updated
                require(batch + 3 < pilot_samples or pilot_samples == 18,
                        "workload pilots ended before selection")
            offset += pilot_samples
            require(all(row["iterations"] == iterations
                        for row in workload_rows[offset:offset + calibrate.SAMPLES]),
                    "final workload iterations differ from pilot selection")
            offset += calibrate.SAMPLES


def _manifest_schema(manifest: Any, stage: str) -> None:
    _record(manifest, schema_version=int, stage=str, purpose=str, reference_certified=bool,
            started_unix=float, command=list, settings=dict, start_method=str, python=str,
            platform=str, machine=str, cpu_logical=int, host_memory_bytes=(int, type(None)),
            process_affinity=(list, type(None)), git_head=str, git_status=str, dependencies=dict,
            source_hashes=dict, thread_environment=dict, environment_controls_verified=bool)
    require("benchmarks/workload.py" in manifest["source_hashes"], "missing workload source digest")
    settings = manifest["settings"]
    if stage == "workload":
        _record(settings, samples=int, seed=int, target_ms=dict, target_relative_tolerance=float)
    else:
        _record(settings, deployment=str, envelope=str, slots=int, queue=int, warmup_seconds=float,
                measurement_seconds=float, repetitions=int, max_calls_per_run=int, frozen_input=str)


def _stage(directory: Path, files: set[str]) -> tuple[dict[str, Any], bytes]:
    _inventory(directory, files)
    _index(directory, files)
    index_raw = (directory / "sha256.json").read_bytes()
    manifest = _json((directory / "manifest.json").read_bytes())
    _manifest_schema(manifest, "workload" if files == WORKLOAD_FILES else "rates")
    names = ("workloads.json", "workload-result.json") if files == WORKLOAD_FILES else (
        "rates.json", "rates-result.json", "input-workloads.json", "input-manifest.json", "input-sha256.json"
    )
    for name in names:
        value = _json((directory / name).read_bytes())
        if name.startswith("workload") or name == "input-workloads.json":
            _workloads(value)
        elif name.startswith("rates"):
            _rates(value)
    if files == WORKLOAD_FILES:
        _observations(directory / "cpu-samples.jsonl")
    else:
        previous_end = 0
        for profile in calibrate.PROFILES:
            for number in range(1, calibrate.REPETITIONS + 1):
                run_dir = directory / profile / f"run-{number}"
                trial = _json((run_dir / "summary.json").read_bytes())
                _trial(trial)
                _observations(run_dir / "calls.jsonl", trial, previous_end)
                previous_end = trial["trial_end_ns"]
    return manifest, index_raw


def _git(*args: str) -> str:
    return subprocess.check_output(["git", "--no-optional-locks", "-c", "core.fsmonitor=false", *args],
                                   cwd=matrix.ROOT, text=True).strip()


def _clean() -> None:
    require(_git("status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none") == "",
            "clean candidate checkout required")


def _producer(manifest: Any, stage: str, plan: dict[str, Any], frozen: inputs.CalibratedInputs,
              dependencies: dict[str, str]) -> None:
    observed = frozen.provenance["rate_observed_environment"]
    sources = {name: digest for name, digest in plan["candidate_source_hashes"].items()
               if name.startswith("benchmarks/")}
    command = manifest["command"]
    scope = manifest["process_affinity"]
    runtime = ("python", "platform", "machine", "host_memory_bytes")
    if stage == "rates":
        runtime += ("cpu_logical", "process_affinity")
    require(manifest["cpu_logical"] > 0 and
            (scope is None if observed["process_affinity"] is None else
             type(scope) is list and bool(scope)
             and all(type(cpu) is int and cpu >= 0 for cpu in scope)
             and scope == sorted(set(scope))), f"invalid {stage} calibration scope")
    require(manifest["schema_version"] == 1 and manifest["stage"] == stage
            and manifest["purpose"] == "calibration candidate; environment not certified"
            and manifest["started_unix"] > 0
            and manifest["reference_certified"] is manifest["environment_controls_verified"] is False
            and manifest["start_method"] == "spawn" and manifest["thread_environment"] == calibrate.THREAD_ENV
            and manifest["git_head"] == plan["candidate_git_head"] and manifest["git_status"] == ""
            and manifest["source_hashes"] == sources and manifest["dependencies"] == dependencies
            and all(matrix.json_bytes(manifest[key]) == matrix.json_bytes(observed[key]) for key in runtime)
            and command[:4] == [sys.executable, "-m", "benchmarks.calibrate", stage]
            and all(type(arg) is str for arg in command), f"mismatched {stage} calibration producer/runtime")
    settings = manifest["settings"]
    if stage == "workload":
        expected = {"samples": calibrate.SAMPLES, "seed": frozen.provenance["frozen_workload_seed"],
                    "target_ms": calibrate.TARGET_MS,
                    "target_relative_tolerance": calibrate.TARGET_RELATIVE_TOLERANCE}
        require(matrix.json_bytes(settings) == matrix.json_bytes(expected), "unsupported workload settings")
    else:
        require({k: v for k, v in settings.items() if k != "frozen_input"} == {
            "deployment": "native", "envelope": "primary", "slots": 3, "queue": 6,
            "warmup_seconds": 60., "measurement_seconds": 180., "repetitions": calibrate.REPETITIONS,
            "max_calls_per_run": calibrate.MAX_CALLS_PER_RUN}, "unsupported rate settings")


def _trace(row: dict[str, Any], selected: inputs.CalibratedInputs) -> list[dict[str, Any]]:
    rate = selected.rate
    require(.1 <= rate <= 500 and rate == row["offered_compute_per_second"], "unsupported offered rate")
    duration = matrix.duration_for("primary", rate)
    counts = matrix.offered_counts("primary", rate, 60, duration, selected.order)
    require(180 <= duration <= 1800 and duration == row["measurement_seconds"]
            and counts == row["offered_counts"] and counts["measurement_light"] >= 1000
            and counts["measurement_compute_by_class"]["primary"] >= 1000
            and (rate + 10) * (60 + duration) <= 100_000
            and row["warmup_seconds"] == 60 and row["cap"] == 512 and row["drain_seconds"] == 120
            and row["trace_recipe"]["light_per_second"] == 10, "unsupported selected duration, counts or caps")
    trace = run.make_trace(60, duration, rate, row["seed"], None, None, False, frozen=selected)
    expected_counts = {("warmup", "compute"): counts["warmup_compute"],
                       ("warmup", "light"): counts["warmup_light"],
                       ("measure", "compute"): counts["measurement_compute_by_class"]["primary"],
                       ("measure", "light"): counts["measurement_light"]}
    actual = dict.fromkeys(expected_counts, 0)
    primary = selected.inputs["primary"]
    require(type(primary.iterations) is int and 1 <= primary.iterations <= calibrate.MAX_ITERATIONS,
            "invalid primary iterations")
    checksum = workload.expected_checksum(primary.iterations, calibrate.OPERAND, 0)
    rng = random.Random(row["seed"])
    previous = (-1., "")
    for arrival in trace:
        key = (arrival.phase, arrival.kind)
        require(key in actual, "unexpected trace phase or kind")
        number = actual[key]
        actual[key] += 1
        base = 0 if arrival.phase == "warmup" else 60
        phase_end = 60 if arrival.phase == "warmup" else 60 + duration
        sort_key = (arrival.offset, arrival.kind)
        require(arrival.id == f"{arrival.phase}{arrival.kind}-{number}"
                and type(arrival.offset) is float and base <= arrival.offset < phase_end and previous <= sort_key
                and arrival.abandon_after is None, "invalid trace identity, offset or abandonment")
        if arrival.kind == "compute":
            offset = base + (number + rng.random()) / rate
            rng.randrange(65536)  # The runner draws an operand before applying the frozen input.
            require(arrival.offset == offset
                    and all(type(value) is int for value in (arrival.iterations, arrival.operand,
                                                               arrival.payload_size, arrival.expected))
                    and (arrival.workload_class, arrival.iterations, arrival.operand,
                         arrival.payload_size, arrival.expected)
                    == ("primary", primary.iterations, calibrate.OPERAND, 0, checksum),
                    "invalid primary trace arrival")
        else:
            require(arrival.offset == base + (number + .5) / 10. and type(arrival.operand) is int
                    and (arrival.workload_class, arrival.iterations, arrival.operand,
                         arrival.payload_size, arrival.expected) == (None, None, 0, None, None),
                    "invalid light trace arrival")
        previous = sort_key
    require(actual == expected_counts and len(trace) == counts["total"], "trace counts differ from plan")
    return [run.arrival_record(arrival) for arrival in trace]


def materialize(plan_dir: Path, workloads: Path, rates: Path, output: Path) -> dict[str, Any]:
    """Publish an indexed block with four blocked descriptors and no live trial."""
    require(os.name == "posix", "reference block materialization requires POSIX")
    require(Path.cwd().resolve() == matrix.ROOT, "run from the candidate checkout root")
    require(workloads.name == "workloads.json" and rates.name == "rates.json",
            "expected original calibration filenames")
    plan_dir = _directory(plan_dir)
    workload_dir, rate_dir = _directory(workloads.parent), _directory(rates.parent)
    require(output.name not in ("", ".."), "fresh output required")
    output = _directory(output.parent) / output.name
    require(not output.exists() and not output.is_symlink(), "fresh output required")
    trial_root = plan_dir.with_name(plan_dir.name + "-trials")
    protected = [plan_dir, workload_dir, rate_dir]
    if trial_root.exists() or trial_root.is_symlink():
        protected.append(_directory(trial_root))
    require(not any(_inside(output, path) for path in protected)
            and output.as_posix().casefold() != trial_root.as_posix().casefold(),
            "output overlaps input evidence or the trial tree")
    _clean()

    _inventory(plan_dir, PLAN_FILES)
    index = _index(plan_dir, PLAN_FILES)
    raw = (plan_dir / "plan.json").read_bytes()
    index_raw = (plan_dir / "sha256.json").read_bytes()
    plan = _json(raw)
    require(type(plan) is dict and type(plan.get("seed")) is int
            and hashlib.sha256(raw).hexdigest() == index["plan.json"]
            and index_raw == matrix.json_bytes(index), "invalid indexed reference plan")
    require(type(plan.get("schema_version")) is int and plan["schema_version"] == 1
            and plan.get("purpose") == "reference recipe only"
            and plan.get("deployment") == "native" and plan.get("envelope") == "primary"
            and type(plan.get("slots")) is int and plan["slots"] == 3
            and type(plan.get("queue")) is int and plan["queue"] == 6
            and plan.get("preflight_required") is True
            and all(plan.get(key) is False for key in ("calibration_smoke", "reference_certified",
                                                       "acceptance_authorized", "environment_controls_verified")),
            "native primary non-smoke reference plan required")
    stages = ((workload_dir, WORKLOAD_FILES), (rate_dir, RATE_FILES))
    originals = [_stage(directory, files) for directory, files in stages]

    selection = {"profile": "primary", "deployment": "native", "envelope": "primary", "smoke": False}
    frozen = inputs.load(workload_dir / workloads.name, rate_dir / rates.name, multiplier=1., **selection)
    rebuilt = matrix.build_plan(frozen, plan_dir, plan["seed"], smoke_execution=False)
    require(raw == matrix.json_bytes(rebuilt), "plan differs from the reconstructed native primary reference recipe")
    rows = [row for row in rebuilt["blocks"] if row["id"] == BLOCK_ID]
    require(len(rows) == 1, "exact selected block required")
    row = rows[0]
    require(row["status"] == "PLANNED_NOT_AUTHORIZED" and not row["blocked_reasons"]
            and row["profile"] == "primary" and row["lane"] == "H" and row["multiplier"] == MULTIPLIER
            and row["abandonment"] is row["policy_off"] is False
            and len(row["mode_order"]) == 4 and set(row["mode_order"]) == set(run.MODES),
            "selected row is blocked or unsupported")

    selected = inputs.load(workload_dir / workloads.name, rate_dir / rates.name,
                           multiplier=MULTIPLIER, **selection)
    rate = frozen.provenance["reference_rate"] * MULTIPLIER
    require((frozen.slots, frozen.queue) == (3, 6) == (selected.slots, selected.queue)
            and selected.profile == "primary" and selected.multiplier == MULTIPLIER and selected.rate == rate
            and selected.snapshots == frozen.snapshots and selected.inputs == frozen.inputs
            and selected.order == frozen.order
            and selected.provenance == frozen.provenance | {"rate_multiplier": MULTIPLIER, "offered_rate": rate},
            "plan and selected calibration differ")
    dependencies = {dist.metadata["Name"]: dist.version for dist in metadata.distributions()}
    for stage, (manifest, index_bytes) in zip(SNAPSHOTS, originals, strict=True):
        require(selected.snapshots[f"{stage}/sha256.json"] == index_bytes,
                "calibration changed while loading")
        _producer(manifest, stage, rebuilt, frozen, dependencies)

    trace = _trace(row, selected)
    trace_raw = matrix.json_bytes(trace)
    block = {
        "schema_version": 1, "block_id": BLOCK_ID,
        "plan_sha256": index["plan.json"], "plan_index_sha256": hashlib.sha256(index_raw).hexdigest(),
        "candidate_git_head": rebuilt["candidate_git_head"],
        "candidate_source_hashes": rebuilt["candidate_source_hashes"],
        "roadmap_sha256": rebuilt["roadmap_sha256"],
        "calibration": selected.provenance | {
            "workload_manifest_sha256": hashlib.sha256(selected.snapshots["workload/manifest.json"]).hexdigest(),
            "rate_manifest_sha256": hashlib.sha256(selected.snapshots["rates/manifest.json"]).hexdigest(),
        },
        "trace_sha256": hashlib.sha256(trace_raw).hexdigest(), "arrival_count": len(trace),
        "runs": [{"position": i, "mode": mode, "status": "BLOCKED_NOT_RUN"}
                 for i, mode in enumerate(row["mode_order"], 1)],
        "executed": False, "reference_certified": False, "acceptance_authorized": False,
        "environment_controls_verified": False, "generator_isolation_verified": False,
    }

    # The original single-writer evidence and checkout must remain under
    # trusted ownership throughout these checks and the final publication.
    _clean()
    require(_git("rev-parse", "HEAD") == rebuilt["candidate_git_head"]
            and matrix.source_hashes() == rebuilt["candidate_source_hashes"]
            and matrix.digest(matrix.ROOT / "docs/design/06-validation-roadmap.md") == rebuilt["roadmap_sha256"],
            "candidate or roadmap changed during materialization")
    _inventory(plan_dir, PLAN_FILES)
    require((plan_dir / "plan.json").read_bytes() == raw
            and (plan_dir / "sha256.json").read_bytes() == index_raw, "plan changed during materialization")
    for (directory, files), (_, original) in zip(stages, originals, strict=True):
        _inventory(directory, files)
        require((directory / "sha256.json").read_bytes() == original, "calibration index changed")
        _index(directory, files)

    output.mkdir(mode=0o700)
    paths = {"plan.json": raw, "plan-sha256.json": index_raw, "trace.json": trace_raw}
    calibration = output / "calibration-inputs"
    calibration.mkdir(mode=0o700)
    for stage, names in SNAPSHOTS.items():
        (calibration / stage).mkdir(mode=0o700)
        for name in names:
            paths[f"calibration-inputs/{stage}/{name}"] = selected.snapshots[f"{stage}/{name}"]
    for name, data in paths.items():
        with (output / name).open("xb") as stream:
            stream.write(data)
    matrix.write_new(output / "block.json", block)
    matrix.write_new(output / "sha256.json", {
        name: matrix.digest(output / name) for name in sorted([*paths, "block.json"])
    })
    return block


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", required=True, type=Path)
    parser.add_argument("--workloads", required=True, type=Path)
    parser.add_argument("--rates", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        block = materialize(args.plan, args.workloads, args.rates, args.output)
    except (OSError, ValueError, KeyError, TypeError, IndexError, OverflowError,
            AttributeError, RecursionError, subprocess.CalledProcessError) as exc:
        parser.error(f"blocked materialization: {exc}")
    print(json.dumps({"output": str(args.output), "block_id": BLOCK_ID,
                      "index_sha256": matrix.digest(args.output / "sha256.json"),
                      "trace_sha256": block["trace_sha256"]}))


if __name__ == "__main__":
    main()
