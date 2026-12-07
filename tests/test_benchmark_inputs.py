"""Frozen HTTP trace and per-class evidence contracts (no performance gates)."""
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from benchmarks import calibrate as c, inputs as ci, run as runner
from benchmarks.server import build_app
from benchmarks.workload import observed_calibrated_work


def frozen(profile: str = "mixed") -> ci.CalibratedInputs:
    return ci.CalibratedInputs({name: c.spec(name, count) for name, count in
                                (("short", 10), ("primary", 20), ("long", 30), ("serialization", 20))},
                               ["short", "long"], profile, 3., .25, 1, 2, {}, {})


def test_alternation_crosses_odd_warmup_boundary_and_class_summary(tmp_path):
    trace = runner.make_trace(1, 1, 3., 42, 1, 0, False, frozen=frozen())
    compute = [a for a in trace if a.kind == "compute"]
    assert [a.workload_class for a in compute] == ["short", "long"] * 3
    for a in compute:
        if a.phase == "measure":
            runner.append_json(tmp_path / "requests.jsonl", {**asdict(a), "planned_monotonic": a.offset,
                "actual_send_monotonic": a.offset, "terminal_monotonic": a.offset + .01,
                "status": 503, "outcome": "overload_rejection"})
    result = runner.summary(tmp_path, trace, {}, 1, mode="protected")
    assert result["classes"]["compute"]["offered"] == 3
    assert result["workload_classes"]["short"]["offered"] == 1
    assert result["workload_classes"]["long"]["offered"] == 2
    for name in ("short", "long"):
        item = result["workload_classes"][name]
        assert item["sent"] == item["offered"] == item["outcomes"]["overload_rejection"]
        assert item["correct_success_samples"] == 0
        assert item["latency_by_outcome"]["overload_rejection"]["from_send_ms"]["n"] == item["sent"]


def test_calibrated_route_worker_input_fields_must_match_trace():
    a = next(a for a in runner.make_trace(0, 1, 3., 42, 1, 0, False, frozen=frozen("serialization")) if a.kind == "compute")
    data = {"event": "started", "id": a.id, "pid": 3, "monotonic_ns": 3, "iterations": a.iterations,
            "operand": a.operand, "payload_size": a.payload_size,
            "payload_sha256": hashlib.sha256(b"\x07" * 65536).hexdigest()}
    assert runner.valid_event(data, Path("worker-3.jsonl"))
    assert not runner.valid_event({**data, "active": 1}, Path("worker-3.jsonl"))
    for changed in ({"iterations": a.iterations + 1}, {"operand": a.operand + 1}, {"payload_size": 0}, {"payload_sha256": "0" * 64}):
        invalid = []
        runner.reconcile_request(a, [], [data | changed], invalid, None, "protected", True)
        assert f"execution_frozen_input_mismatch:{a.id}" in invalid
    invalid = []
    runner.reconcile_request(a, [], [{key: data[key] for key in ("event", "id", "pid", "monotonic_ns")}], invalid, None, "protected", True)
    assert f"execution_frozen_input_mismatch:{a.id}" in invalid


def test_server_rejects_changed_calibrated_trace_before_start(tmp_path):
    trace_path = tmp_path / "trace.json"
    trace = runner.make_trace(0, 1, 3., 42, 1, 0, False, frozen=frozen())
    trace_path.write_text(json.dumps([asdict(a) for a in trace]))
    args = SimpleNamespace(output=str(tmp_path), payload_size=0, iterations=1, calibrated_trace=trace_path,
                           trace_sha256=hashlib.sha256(trace_path.read_bytes()).hexdigest())
    assert build_app(args) is not None
    trace_path.write_bytes(trace_path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="trace hash mismatch"):
        build_app(args)


@pytest.mark.skipif(os.name != "posix", reason="local runner CLI requires POSIX")
def test_cli_legacy_and_incomplete_selection(monkeypatch, tmp_path):
    monkeypatch.setattr("sys.argv", ["run", "--output", str(tmp_path / "new"), "--smoke"])
    args = runner.parse()
    assert (args.slots, args.queue, args.rate, args.iterations) == (1, 2, 20., 100000)
    monkeypatch.setattr("sys.argv", ["run", "--output", str(tmp_path / "new"), "--profile", "mixed"])
    with pytest.raises(SystemExit):
        runner.parse()


def test_serialization_observed_actual_payload_and_checksum(tmp_path):
    item = c.spec("serialization", 20)
    assert observed_calibrated_work("measurecompute-0", item.iterations, item.operand,
                                    b"\x07" * item.payload_size, str(tmp_path)) == item.expected
    path, = tmp_path.glob("worker-*.jsonl")
    started, finished = [json.loads(line) for line in path.read_text().splitlines()]
    assert runner.valid_event(started, path) and runner.valid_event(finished, path)
    assert started["payload_size"] == 65536
    assert started["payload_sha256"] == hashlib.sha256(b"\x07" * 65536).hexdigest()
    assert started["operand"] == item.operand and started["iterations"] == item.iterations
    assert finished["checksum"] == item.expected


@pytest.mark.skipif(os.name != "posix", reason="local runner CLI requires POSIX")
def test_cli_calibrated_rejects_manual_overrides(monkeypatch, tmp_path):
    monkeypatch.setattr(runner, "load_inputs", lambda _: frozen())
    command = ["run", "--output", str(tmp_path / "new"), "--workloads", "workloads.json",
               "--rates", "rates.json", "--profile", "mixed", "--deployment", "native",
               "--envelope", "constrained", "--rate-multiplier", ".25", "--calibration-smoke"]
    monkeypatch.setattr("sys.argv", command)
    args = runner.parse()
    assert (args.slots, args.queue, args.rate) == (1, 2, 3.)
    assert args.iterations is None and args.payload_size is None
    for extra in (["--iterations", "1"], ["--rate", "3"], ["--payload-size", "0"],
                  ["--slots", "2"], ["--queue", "1"], ["--smoke"]):
        monkeypatch.setattr("sys.argv", command + extra)
        with pytest.raises(SystemExit):
            runner.parse()
