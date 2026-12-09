"""Finite adapter smoke and unit contracts; never reference benchmark trials."""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict, replace
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

import httpx
import pytest

from benchmarks import shared_server as server
from benchmarks import shared_trace_collector as collector
from benchmarks.guard_trace import synthetic_id
from benchmarks.workload import expected_checksum


def _rows():
    return [
        {"project": "project-a", "id": "warmupcompute-0", "phase": "warmup", "kind": "compute",
         "offset": .1, "iterations": 1000, "operand": 11, "payload_size": 65536,
         "expected": expected_checksum(1000, 11, 65536), "abandon_after": None},
        {"project": "project-b", "id": "warmupcompute-1", "phase": "warmup", "kind": "compute",
         "offset": .2, "iterations": 200, "operand": 13, "payload_size": 0,
         "expected": expected_checksum(200, 13, 0), "abandon_after": None},
        {"project": "project-a", "id": "measurelight-0", "phase": "measure", "kind": "light",
         "offset": .3, "expected": None, "abandon_after": None},
    ]


def _trace(tmp_path, rows=None):
    path = tmp_path / "trace.json"
    path.write_text(json.dumps(_rows() if rows is None else rows), encoding="utf-8")
    return path, hashlib.sha256(path.read_bytes()).hexdigest()


def _args(tmp_path, mode=1, *, config=None, trace=None, policy_off=False):
    path, sha = trace or _trace(tmp_path)
    output = tmp_path / "project-output"
    output.mkdir()
    return argparse.Namespace(mode=mode, envelope="constrained", project="project-a",
                              slots=1, queue=2 if mode >= 4 else 0, output=output,
                              trace=path, trace_sha256=sha, shared_config=config,
                              policy_off=policy_off)


def test_frozen_input_selection_and_pin(tmp_path):
    path, sha = _trace(tmp_path)
    frozen = server.load_trace(path, sha, "project-a")
    assert frozen.compute == {"warmupcompute-0": (1000, 11, 65536)}
    assert frozen.light == {"measurelight-0"}
    assert server.load_trace(path, sha, "project-c") == server.FrozenProjectTrace({}, set())
    with pytest.raises(ValueError, match="hash"):
        server.load_trace(path, "0" * 64, "project-a")


@pytest.mark.parametrize("mutation", [
    lambda rows: rows.append(rows[0]),
    lambda rows: rows[1].update(expected=0),  # even foreign project validates
    lambda rows: rows[0].update(iterations=True),
    lambda rows: rows[0].update(payload_size=123),
    lambda rows: rows[0].update(operand=-1),
    lambda rows: rows[0].update(phase="measure"),
    lambda rows: rows[0].update(project="other-project"),
    lambda rows: rows[0].update(offset=float("inf")),
    lambda rows: rows[0].update(id="warmupcompute-000"),
    lambda rows: rows[2].update(abandon_after=.1),
])
def test_invalid_frozen_input(tmp_path, mutation):
    rows = _rows()
    mutation(rows)
    path, sha = _trace(tmp_path, rows)
    with pytest.raises(ValueError):
        server.load_trace(path, sha, "project-a")


@pytest.mark.parametrize("mode", [1, 2, 3, 4, 5, 6])
def test_settings_budget_and_shared_config_gate(tmp_path, mode):
    args = _args(tmp_path, mode, config=tmp_path / "shared.json" if mode >= 5 else None)
    server.validate_settings(args)
    original = args.shared_config
    args.shared_config = None if mode >= 5 else tmp_path / "forbidden"
    with pytest.raises(ValueError, match="SharedConfig"):
        server.validate_settings(args)
    args.shared_config = original
    args.slots = 3
    with pytest.raises(ValueError, match="worker count"):
        server.validate_settings(args)
    args.slots = 1
    args.queue += 1
    with pytest.raises(ValueError, match="queue count"):
        server.validate_settings(args)


def _append(trace, index):
    trace._append(float(index), None, "state", None, "ready", 0, 0, 0, "slot-a", 1,
                  None, None, None, None, None, None, None, None, None)


@pytest.mark.asyncio
async def test_shared_collector_overflow_finalized_and_bounded(tmp_path, monkeypatch):
    c = collector.Collector(tmp_path, capacity=2)
    _append(c.trace, 1)
    _append(c.trace, 2)
    _append(c.trace, 3)
    await c.finish()
    meta = json.loads((tmp_path / collector.METADATA).read_text())
    assert meta["written_events"] == 2
    assert meta["dropped"] == 1
    assert meta["collection_finalized"] is True
    assert meta["capacity"] == 2 and meta["max_detached_batches"] == 1
    lines = _read_rows(tmp_path / collector.RAW)
    assert [item["sequence"] for item in lines] == [1, 2]
    assert all("boot_nonce" not in item and "credential" not in item for item in lines)


@pytest.mark.asyncio
async def test_shared_collector_write_failure_not_finalized(tmp_path, monkeypatch):
    def fail(*args):
        raise OSError("synthetic disk error")
    monkeypatch.setattr(collector, "_write_batch", fail)
    c = collector.Collector(tmp_path)
    _append(c.trace, 1)
    with pytest.raises(OSError):
        await c.finish()
    meta = json.loads((tmp_path / collector.METADATA).read_text())
    assert meta["collection_finalized"] is False


def _read_rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def _exercise_http(args):
    command = [sys.executable, "-m", "benchmarks.shared_server", "--mode", str(args.mode),
               "--envelope", args.envelope, "--project", args.project, "--slots", str(args.slots),
               "--queue", str(args.queue), "--output", str(args.output), "--trace", str(args.trace),
               "--trace-sha256", args.trace_sha256]
    if args.policy_off:
        command.append("--policy-off")
    if args.shared_config is not None:
        command.extend(("--shared-config", str(args.shared_config)))
    child = subprocess.Popen(command, cwd=Path(server.__file__).resolve().parents[1],
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    completed = False
    try:
        with httpx.Client(trust_env=False, timeout=5) as http:
            startup_end = time.monotonic() + 20
            while time.monotonic() < startup_end:
                if child.poll() is not None:
                    break
                try:
                    port = int((args.output / "port").read_text())
                    url = f"http://127.0.0.1:{port}"
                    if http.get(url + "/light", timeout=.25).json() == {"status": "ok"}:
                        break
                except (OSError, ValueError, httpx.HTTPError):
                    time.sleep(.05)
            else:
                pytest.fail("finite project HTTP startup elapsed")
            assert child.poll() is None, "project HTTP server stopped before readiness"
            assert http.get(url + "/light", params={"request_id": "measurelight-99"}).status_code == 422
            assert http.get(url + "/light", params={"request_id": "measurelight-0"}).json() == {"status": "ok"}
            assert http.get(url + "/light", params={"request_id": "measurelight-0"}).status_code == 422
            assert http.get(url + "/light").json() == {"status": "ok"}
            endpoint = url + "/compute"
            row = _rows()[0]
            valid = {"request_id": row["id"], "operand": row["operand"]}
            assert http.post(endpoint, json={**valid, "operand": 99}).status_code == 422
            assert http.post(endpoint, json={"request_id": "warmupcompute-1", "operand": 13}).status_code == 422
            assert http.post(endpoint, json={**valid, "function": "anything"}).status_code == 422
            response = http.post(endpoint, json=valid)
            assert response.status_code == 200, response.text
            assert response.json() == {"result": row["expected"]}
            assert http.post(endpoint, json=valid).status_code == 422
            completed = True
    finally:
        if child.poll() is None:
            child.send_signal(signal.SIGINT)
        try:
            captured, _ = child.communicate(timeout=20)
        except subprocess.TimeoutExpired:
            child.kill()
            captured, _ = child.communicate(timeout=5)
            pytest.fail("finite HTTP smoke cleanup elapsed; process killed")
        if completed:
            assert child.returncode in (0, -signal.SIGINT), captured.decode(errors="replace")
        else:
            print(captured.decode(errors="replace"))

    settings = json.loads((args.output / "server-settings.json").read_text())
    assert settings["trace_sha256"] == args.trace_sha256
    assert settings["reference_certified"] is False and settings["os_controls_verified"] is False
    assert settings["slots"] == 1 and settings["queue"] == (2 if args.mode >= 4 else None)
    rows = _read_rows(args.output / "server.jsonl")
    assert rows[0]["event"] == "ready" and rows[-1]["event"] == "closed"
    entered = [r for r in rows if r["event"] == "route_entered"]
    assert len(entered) == 1 and entered[0]["payload_size"] == 65536
    worker_logs = list(args.output.glob("worker-*.jsonl"))
    assert len(worker_logs) == 1
    started, finished = _read_rows(worker_logs[0])
    assert started["event"] == "started" and finished["event"] == "finished"
    assert started["id"] == finished["id"] == "warmupcompute-0"
    assert started["pid"] != entered[0]["pid"]
    assert started["payload_sha256"] == entered[0]["payload_sha256"]
    assert finished["checksum"] == row["expected"]
    if args.mode >= 4:
        raw = "guard-trace.jsonl" if args.mode == 4 else collector.RAW
        metadata = "guard-trace-metadata.json" if args.mode == 4 else collector.METADATA
        meta = json.loads((args.output / metadata).read_text())
        trace = _read_rows(args.output / raw)
        assert meta["collection_finalized"] and meta["dropped"] == 0
        assert meta["written_events"] == len(trace)
        assert synthetic_id(row["id"]) in {entry["request_id"] for entry in trace}
        assert not (args.output / "direct-resource-inspection.json").exists()
    else:
        assert (args.output / "direct-resource-inspection.json").exists()
        assert not (args.output / "guard-trace.jsonl").exists()
        assert not (args.output / collector.RAW).exists()
        assert [r["event"] for r in rows if r["id"] == row["id"]] == [
            "route_entered", "submitted", "backend_returned", "route_returned",
        ]


# The external CLI fixture needs a targeted, graceful interrupt so that
# lifespan shutdown and finalized evidence can be asserted. Windows Popen
# does not support SIGINT; terminate() would bypass that contract.
@pytest.mark.skipif(os.name != "posix", reason="requires POSIX subprocess SIGINT for graceful evidence finalization")
@pytest.mark.parametrize("mode", (1, 2, 3, 4))
def test_finite_local_http_direct_and_standalone(tmp_path, mode):
    _exercise_http(_args(tmp_path, mode, policy_off=mode == 4))


@pytest.mark.skipif(sys.platform != "linux" or not shutil.which("openssl"),
                    reason="actual Linux protected config and TLS service required")
@pytest.mark.parametrize("mode", (5, 6))
def test_finite_real_shared_http(tmp_path, monkeypatch, mode):
    # Reuse the existing Linux synthetic service fixture only for provisioning
    # and teardown. Keep both HTTP and coordinator in actual separate local
    # processes, with production RPC, real SQLite, TLS and spawn workers.
    monkeypatch.syspath_prepend(str(Path(__file__).parent / "integration"))
    from test_coordinator_service import LinuxCoordinatorServiceTests
    from pycompute_guard import SharedConfig
    from pycompute_guard._coordinator_store import bootstrap_store

    fixture_type = LinuxCoordinatorServiceTests
    fixture = fixture_type()
    try:
        fixture_type.setUpClass()
        fixture.setUp()
        fixture.config = replace(fixture.config, global_queue_limit=2, projects=tuple(
            replace(project, queue_limit=1, slots=tuple(
                replace(slot, lanes=1, queue_limit=1) for slot in project.slots
            )) for project in fixture.config.projects))
        fixture.config_file.write_text(json.dumps(asdict(fixture.config)), encoding="ascii")
        bootstrap_store(fixture.config, fixture.policy)
        process, stop, _, receiver, _ = fixture._start()
        shared = SharedConfig(**fixture.urls, domain_id=fixture.config.domain_id,
                              project_id="project-a", slot_id="slot-a", ca_file=str(fixture.ca),
                              credential_file=str(fixture.directory / "slot-a"))
        config = fixture.directory / "shared.json"
        config.write_text(json.dumps(asdict(shared)), encoding="ascii")
        config.chmod(0o600)
        args = _args(tmp_path, mode, config=config, policy_off=True)
        _exercise_http(args)
        trace = _read_rows(args.output / collector.RAW)
        serialized = json.dumps(trace)
        assert "boot_nonce" not in serialized and "credential_file" not in serialized
        assert "secret" not in serialized and str(fixture.directory) not in serialized
        assert {"ACQUIRE", "COMPLETE"} <= {entry["operation"] for entry in trace}
        stop.set()
        process.join(10)
        assert process.exitcode == 0 and receiver.poll(2) and receiver.recv() == "stopped"
    finally:
        try:
            fixture.doCleanups()
        finally:
            fixture_type.doClassCleanups()
