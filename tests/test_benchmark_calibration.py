"""Calibration evidence contracts; no performance threshold in CI."""
from collections import Counter
from concurrent.futures import Future
import hashlib
import io
import json
import os
from pathlib import PureWindowsPath
from statistics import median
import subprocess
import sys

import pytest

from benchmarks import calibrate as c
from benchmarks import inputs as ci
from benchmarks.run import make_trace
from benchmarks.workload import checksum


def test_metadata_uses_canonical_source_paths_on_windows(monkeypatch):
    windows_paths = [PureWindowsPath("benchmarks", name) for name in ("workload.py", "calibrate.py")]

    class WindowsBenchmarkDirectory:
        def glob(self, pattern):
            assert pattern == "*.py"
            return windows_paths

    def benchmark_directory(path):
        assert path == "benchmarks"
        return WindowsBenchmarkDirectory()

    digests = {path: hashlib.sha256(path.name.encode()).hexdigest() for path in windows_paths}
    monkeypatch.setattr(c, "Path", benchmark_directory)
    monkeypatch.setattr(c, "sha", digests.__getitem__)
    manifest = c.metadata("workload", False)
    assert manifest["source_hashes"] == {
        "benchmarks/calibrate.py": digests[windows_paths[1]],
        "benchmarks/workload.py": digests[windows_paths[0]],
    }


def test_frozen_input_and_mixed_alternation():
    spec = c.spec("serialization", 123)
    assert spec.payload_size == 65536
    assert checksum(spec.iterations, spec.operand, b"\x07" * spec.payload_size) == spec.expected
    assert c.spec("primary", 123).expected + 7 * 65536 == spec.expected
    assert [c.class_for("mixed", i, ["short", "long"]) for i in range(6)] == ["short", "long"] * 3
    assert c.class_for("primary", 3, ["short", "long"]) == "primary"


def test_scale_and_target_qualification():
    assert c.scaled_iterations(200, 20, 100) == 1000
    assert c.scaled_iterations(1, 1e6, 10) == 1
    assert c.scaled_iterations(c.MAX_ITERATIONS, .1, 500) == c.MAX_ITERATIONS
    assert c.target_ok(100, 100)
    assert c.target_ok(85, 100)
    assert c.target_ok(115, 100)
    assert not c.target_ok(84.999999, 100)
    assert not c.target_ok(115.000001, 100)
    assert not c.target_ok(50, 100)
    with pytest.raises(ValueError):
        c.scaled_iterations(100, 0, 10)


def test_measure_batch_uses_100_cpu_samples_not_wall_time(monkeypatch):
    item = c.spec("primary", 100)
    observed = []
    clock = iter([0, 1_000_000_000] * c.SAMPLES)
    monkeypatch.setattr(c.time, "monotonic_ns", lambda: next(clock))

    def fake_submit(executor, supplied):
        assert supplied == item
        cpu = (len(observed) + 1) * 1_000_000
        observed.append(cpu)
        f = Future()
        f.set_result(c.Observation(3, 10, cpu + 10, cpu, item.expected))
        return f

    monkeypatch.setattr(c, "submit", fake_submit)
    stream = io.StringIO()
    assert c.measure_batch(None, item, c.SAMPLES, "primary", "final", stream, set()) == 50.5
    rows = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert len(rows) == 100
    assert [row["index"] for row in rows] == list(range(100))
    assert [row["cpu_ns"] for row in rows] == observed


@pytest.mark.parametrize("result", [
    c.Observation(3, 100, 200, 100, -1),
    c.Observation(3, 1, 200, 100, c.spec("primary", 1).expected),
    c.Observation(3, 100, 200, 2_000_000, c.spec("primary", 1).expected),
])
def test_invalid_observation_rejected(result):
    with pytest.raises(ValueError):
        c.validate_observation(result, c.spec("primary", 1), 10, 200)


def test_rate_summary_separates_classes():
    summary = c.rate_summary(Counter(short=5, long=3), 2_000_000_000)
    assert summary["correct_completions_per_second"] == 4
    assert summary["per_class"]["short"]["correct_completions_per_second"] == 2.5
    assert summary["per_class"]["long"]["correct_completions_per_second"] == 1.5


@pytest.mark.skipif(os.name != "posix", reason="local calibration CLI is POSIX-only")
def test_smoke_real_spawn_all_profiles_and_frozen_evidence(tmp_path, monkeypatch):
    """Small workloads, five independent fresh pools per profile; not a CPU target test."""
    output = tmp_path / "calibration"
    subprocess.run([sys.executable, "-m", "benchmarks.calibrate", "smoke", "--output", str(output)],
                   check=True, timeout=90)
    frozen = output / "workload/workloads.json"
    inputs, order, data = c.read_frozen(frozen, True)
    assert data["reference_certified"] is False
    assert len(data["worker_pids"]) == 1
    assert len((output / "workload/cpu-samples.jsonl").read_text().splitlines()) == 4 * 5
    with pytest.raises(ValueError):
        c.read_frozen(frozen, False)
    rates = json.loads((output / "rates/rates.json").read_text())
    assert rates["smoke"] is True and rates["reference_certified"] is False
    for profile in c.PROFILES:
        report = rates["profiles"][profile]
        assert len(report["run_rates"]) == c.REPETITIONS
        assert report["median_saturated_rate"] == median(report["run_rates"])
        for i in range(1, c.REPETITIONS + 1):
            trial = output / "rates" / profile / f"run-{i}"
            summary = json.loads((trial / "summary.json").read_text())
            assert summary["valid"] and summary["peak_outstanding"] == 3
            assert len(summary["warm_worker_pids"]) == 1
            submitted, finished = {}, set()
            counted = Counter()
            for line in (trial / "calls.jsonl").read_text().splitlines():
                row = json.loads(line)
                identifier = row["id"]
                if row["event"] == "submit":
                    assert identifier == len(submitted)
                    assert row["class"] == c.class_for(profile, identifier, order)
                    assert len(submitted) - len(finished) < 3
                    submitted[identifier] = row
                else:
                    assert identifier in submitted and identifier not in finished
                    finished.add(identifier)
                    assert row["checksum"] == inputs[row["class"]].expected
                    assert row["class"] == submitted[identifier]["class"]
                    assert submitted[identifier]["submitted_ns"] <= row["started_ns"] <= row["finished_ns"] <= row["received_ns"]
                    if summary["measurement_start_ns"] <= row["received_ns"] < summary["measurement_end_ns"]:
                        assert row["phase"] == "measure"
                        counted[row["class"]] += 1
                    else:
                        assert row["phase"] != "measure"
            assert set(submitted) == finished
            assert sum(counted.values()) == summary["correct_completions"]
    for directory in (output, output / "workload", output / "rates"):
        hashes = json.loads((directory / "sha256.json").read_text())
        assert set(hashes) == {str(p.relative_to(directory)) for p in directory.rglob("*")
                               if p.is_file() and p != directory / "sha256.json"}
        assert all(hashlib.sha256((directory / name).read_bytes()).hexdigest() == digest for name, digest in hashes.items())
    c.verify_frozen_evidence(frozen)
    rates_path = output / "rates/rates.json"
    options = {"deployment": "native", "envelope": "constrained", "smoke": True}
    for profile in c.PROFILES:
        for multiplier in ci.MULTIPLIERS:
            calibrated = ci.load(frozen, rates_path, profile=profile, multiplier=multiplier, **options)
            assert calibrated.rate == rates["profiles"][profile]["median_saturated_rate"] * multiplier
            # Small trace only: no assertion that a given offered rate fits the
            # bounded HTTP safety cap, and no performance threshold.
            trace = make_trace(.2, .3, calibrated.rate, 9, 1, 0, True, frozen=calibrated)
            assert trace == make_trace(.2, .3, calibrated.rate, 9, 1, 0, True, frozen=calibrated)
            compute = [a for a in trace if a.kind == "compute"]
            assert len(compute) == int(calibrated.rate * .2) + int(calibrated.rate * .3)
            for i, arrival in enumerate(compute):
                name = c.class_for(profile, i, order)
                item = inputs[name]
                assert (arrival.workload_class, arrival.iterations, arrival.operand, arrival.payload_size, arrival.expected) == (
                    name, item.iterations, item.operand, item.payload_size, item.expected)
    selection = options | {"profile": "mixed", "multiplier": .25}
    with monkeypatch.context() as runtime:
        runtime.setattr(ci.os, "sched_getaffinity", lambda _: {-999}, raising=False)
        evidence = ci.audit_evidence(frozen, rates_path, **selection)
        assert type(evidence) is ci.CalibrationEvidence
        assert evidence.provenance["reference_certified"] is False
        assert evidence.provenance["environment_controls_verified"] is False
        with pytest.raises(ValueError, match="rate runtime environment mismatch"):
            ci.require_runtime_match(evidence)
        with pytest.raises(ValueError, match="rate runtime environment mismatch"):
            ci.load(frozen, rates_path, **selection)
    restored = ci.load(frozen, rates_path, **selection)
    assert restored.provenance == evidence.provenance
    assert restored.snapshots == evidence.snapshots
    assert restored.rate == evidence.rate

    # Rehash an incorrect raw worker observation: offline checks still reject it.
    calls = output / "rates/primary/run-1/calls.jsonl"
    original_calls = calls.read_bytes()
    raw_calls = [json.loads(line) for line in original_calls.splitlines()]
    completed = next(row for row in raw_calls if row["event"] == "complete")
    completed["checksum"] += 1
    calls.write_text("".join(json.dumps(row) + "\n" for row in raw_calls))
    c.hash_evidence(rates_path.parent)
    with pytest.raises(ValueError, match="checksum mismatch"):
        ci.audit_evidence(frozen, rates_path, **selection)
    calls.write_bytes(original_calls)
    c.hash_evidence(rates_path.parent)

    for override in ({"smoke": False}, {"deployment": "compose"}, {"envelope": "primary"}):
        with pytest.raises(ValueError):
            ci.load(frozen, rates_path, profile="mixed", multiplier=.25, **(options | override))
    mismatched = output / "rates/input-workloads.json"
    original = mismatched.read_bytes()
    mismatched.write_bytes(original + b" ")
    with pytest.raises(ValueError, match="hash mismatch"):
        ci.load(frozen, rates_path, profile="mixed", multiplier=.25, **options)
    c.hash_evidence(rates_path.parent)
    with pytest.raises(ValueError, match="different frozen workload"):
        ci.load(frozen, rates_path, profile="mixed", multiplier=.25, **options)
    mismatched.write_bytes(original)
    # Rehashed yet contradictory summary is still invalid.
    rates["profiles"]["mixed"]["median_saturated_rate"] += 1
    c.write_json(rates_path, rates)
    c.write_json(rates_path.parent / "rates-result.json", rates)
    c.hash_evidence(rates_path.parent)
    with pytest.raises(ValueError, match="median mismatch"):
        ci.audit_evidence(frozen, rates_path, **selection)
    with pytest.raises(ValueError, match="median mismatch"):
        ci.load(frozen, rates_path, **selection)
    frozen.write_text("{}")
    with pytest.raises(ValueError, match="hash mismatch"):
        c.verify_frozen_evidence(frozen)


def test_rate_stage_invalid_frozen_input_retains_failure(tmp_path):
    output = tmp_path / "rates"
    assert not c.rates_stage(output, tmp_path / "missing/workloads.json", True, "native", "constrained")
    report = json.loads((output / "rates-result.json").read_text())
    assert not report["valid"] and report["invalid_reasons"]
    assert not (output / "rates.json").exists()
    assert (output / "sha256.json").is_file()


def test_workload_outside_target_not_frozen(tmp_path, monkeypatch):
    from contextlib import nullcontext

    monkeypatch.setattr(c, "pool", lambda _: nullcontext(None))
    monkeypatch.setattr(c, "pick_iterations", lambda *args: 100)
    monkeypatch.setattr(c, "measure_batch", lambda *args: 1.0)
    output = tmp_path / "workload"
    assert not c.workload_stage(output, False, 42)
    report = json.loads((output / "workload-result.json").read_text())
    assert not report["valid"] and len(report["invalid_reasons"]) == 4
    assert not (output / "workloads.json").exists()
    assert (output / "sha256.json").is_file()
