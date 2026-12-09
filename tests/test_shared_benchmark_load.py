"""Finite local/synthetic contracts only. No timing or performance claims."""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import AsyncExitStack
from dataclasses import asdict
import json
import os
from pathlib import Path, PureWindowsPath
import platform
import random
import sys
from urllib.parse import parse_qs, urlsplit

import pytest

from benchmarks import calibrate, inputs, shared_load as load
from benchmarks.workload import checksum


def freeze(path, **overrides):
    settings = dict(warmup=1., duration=3., seed=712, distribution="equal", cap=32,
                    smoke=load.SmokeInputs(10, 2, 65536))
    return load.freeze_trace(path, **(settings | overrides))


@pytest.fixture
def synthetic_calibration(tmp_path):
    """Fabricated, explicitly test-only raw rows exercising the non-smoke format.

    No process pools, timing measurement, traffic, or environment certification.
    All raw indexes, summaries, and cross-stage byte links are reconstructed
    by production evidence validators rather than stubbed out.
    """
    workload, rates = (tmp_path / name for name in ("workload", "rates"))
    workload.mkdir()
    rates.mkdir()
    source = {"benchmarks/workload.py": calibrate.sha(Path("benchmarks/workload.py"))}
    seed = 712
    first = random.Random(seed).choice(("short", "long"))
    order = [first, "long" if first == "short" else "short"]
    specs = {name: calibrate.spec(name, 10) for name in calibrate.TARGET_MS}
    profiles = {}
    with (workload / "cpu-samples.jsonl").open("w", encoding="utf-8") as stream:
        for name, target in calibrate.TARGET_MS.items():
            item = asdict(specs[name])
            profiles[name] = {**item, "target_cpu_ms": target, "median_cpu_ms": float(target),
                              "samples": calibrate.SAMPLES}
            cpu = target * 1_000_000
            for index in range(calibrate.SAMPLES):
                start = index * 1_000_000_000
                calibrate.write_row(stream, {"profile": name, "batch": "final", "index": index, **item,
                                             "submitted_ns": start, "received_ns": start + cpu,
                                             "pid": 11, "started_ns": start, "finished_ns": start + cpu,
                                             "cpu_ns": cpu, "checksum": item["expected"]})
    report = {"schema_version": 1, "smoke": False, "reference_certified": False, "valid": True,
              "invalid_reasons": [], "payload_byte": 7, "workload_source_sha256": source["benchmarks/workload.py"],
              "seed": seed, "mixed_alternating_order": order, "worker_pids": [11], "profiles": profiles}
    for name in ("workloads.json", "workload-result.json"):
        calibrate.write_json(workload / name, report)
    calibrate.write_json(workload / "manifest.json", {"stage": "workload", "schema_version": 1,
                         "settings": {"seed": seed, "samples": calibrate.SAMPLES}, "source_hashes": source})
    calibrate.hash_evidence(workload)
    for name in ("workloads.json", "manifest.json", "sha256.json"):
        (rates / f"input-{name}").write_bytes((workload / name).read_bytes())
    rate_profiles = {}
    for profile in calibrate.PROFILES:
        count = 540 if profile == "primary" else 180
        for repetition in range(1, calibrate.REPETITIONS + 1):
            trial = rates / profile / f"run-{repetition}"
            trial.mkdir(parents=True)
            measure_start = 60 * 10**9
            counts = Counter()
            with (trial / "calls.jsonl").open("w", encoding="utf-8") as stream:
                def submit(index, name, start):
                    calibrate.write_row(stream, {"id": index, "event": "submit", "class": name,
                                                 "submitted_ns": start})

                def complete(index, name, start, phase):
                    cpu = calibrate.TARGET_MS[name] * 10**6
                    calibrate.write_row(stream, {"id": index, "event": "complete", "class": name,
                                                 "phase": phase, "pid": 11, "started_ns": start,
                                                 "finished_ns": start + cpu, "received_ns": start + cpu,
                                                 "cpu_ns": cpu, "checksum": specs[name].expected})

                for index in range(3):
                    submit(index, calibrate.class_for(profile, index, order), 0)
                for index in range(3):
                    complete(index, calibrate.class_for(profile, index, order), index * 10**9, "warmup")
                for index in range(3, count + 3):
                    start = measure_start + (index - 3) * (180 * 10**9 // count)
                    name = calibrate.class_for(profile, index, order)
                    submit(index, name, start)
                    complete(index, name, start, "measure")
                    counts[name] += 1
            summary = {"profile": profile, "valid": True, "invalid_reasons": [],
                       "slots": 1, "queue": 2, "peak_outstanding": 3,
                       "submitted": count + 3, "retired": count + 3,
                       "measurement_start_ns": measure_start, "measurement_end_ns": measure_start + 180 * 10**9,
                       "warm_worker_pids": [11], "all_worker_pids": [11],
                       "phase_completions": {"warmup": 3, "measure": count},
                       **calibrate.rate_summary(counts, 180 * 10**9)}
            calibrate.write_json(trial / "summary.json", summary)
        rate_profiles[profile] = {"valid": True, "run_rates": [count / 180] * calibrate.REPETITIONS,
                                  "median_saturated_rate": count / 180,
                                  "median_rate_by_class": {k: v / 180 for k, v in counts.items()}}
    rate_report = {"schema_version": 1, "reference_certified": False, "smoke": False,
                   "valid": True, "invalid_reasons": [], "deployment": "native", "envelope": "constrained",
                   "slots": 1, "queue": 2, "profiles": rate_profiles}
    for name in ("rates.json", "rates-result.json"):
        calibrate.write_json(rates / name, rate_report)
    calibrate.write_json(rates / "manifest.json", {
        "stage": "rates", "schema_version": 1, "reference_certified": False,
        "settings": {"deployment": "native", "envelope": "constrained", "slots": 1, "queue": 2,
                     "repetitions": calibrate.REPETITIONS, "warmup_seconds": 60., "measurement_seconds": 180.},
        "source_hashes": source, "python": sys.version, "platform": platform.platform(),
        "machine": platform.machine(), "cpu_logical": os.cpu_count(), "host_memory_bytes": None,
        "process_affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
    })
    calibrate.hash_evidence(rates)
    return workload / "workloads.json", rates / "rates.json"


def test_calibration_audit_accepts_native_windows_index_keys(monkeypatch, synthetic_calibration):
    workloads, rates = synthetic_calibration
    relative_to = type(rates).relative_to

    def windows_rate_relative_path(path, *args, **kwargs):
        relative = relative_to(path, *args, **kwargs)
        if args == (rates.parent,):
            return PureWindowsPath(*relative.parts)
        return relative

    # Exercise the native Windows spelling of relative index keys on every
    # platform, without replacing the real index hashing or verification.
    with monkeypatch.context() as windows:
        windows.setattr(type(rates), "relative_to", windows_rate_relative_path)
        calibrate.hash_evidence(rates.parent)
        index = inputs.verify_index(rates.parent)
        assert r"primary\run-1\calls.jsonl" in index
        assert "primary/run-1/calls.jsonl" not in index
        audited = inputs.audit_evidence(workloads, rates, profile="primary", deployment="native",
                                        envelope="constrained", multiplier=2., smoke=False)
        assert audited.rate == 6.


@pytest.mark.asyncio
async def test_non_smoke_offline_audit_does_not_authorize_live_use(tmp_path, monkeypatch, synthetic_calibration):
    workloads, rates = synthetic_calibration
    directory, blocked, output = (tmp_path / name for name in ("trace", "blocked", "driver"))
    options = dict(smoke=None, warmup=60., duration=180., cap=16, multiplier=2.,
                   envelope="constrained", workloads=workloads, rates=rates)
    manifest = freeze(directory, **options)
    with monkeypatch.context() as runtime:
        runtime.setattr(inputs.os, "sched_getaffinity", lambda _: {-999}, raising=False)

        def no_transport(*args, **kwargs):
            pytest.fail("trace audit or rejected replay must not create an HTTP transport")

        runtime.setattr(load.httpx, "AsyncHTTPTransport", no_transport)
        assert load.audit_trace_evidence(directory) == {
            "trace_sha256": manifest["trace_sha256"], "arrival_count": manifest["arrival_count"],
            "smoke": False, "runtime_match_verified": False, "environment_controls_verified": False,
            "reference_certified": False,
        }
        with pytest.raises(ValueError, match="rate runtime environment mismatch"):
            load.load_trace(directory)
        with pytest.raises(ValueError, match="rate runtime environment mismatch"):
            freeze(blocked, **options)
        endpoints = dict(zip(load.PROJECTS, ("http://127.0.0.1:1234", "http://127.0.0.1:2345", "http://127.0.0.1:3456")))
        with pytest.raises(ValueError, match="rate runtime environment mismatch"):
            await load.run_traffic(endpoints, directory, output)
        assert not blocked.exists() and not output.exists()
    arrivals, restored = load.load_trace(directory)
    assert restored == manifest and len(arrivals) == manifest["arrival_count"]

    # Even a reindexed raw observation remains contradictory.
    calls = rates.parent / "primary/run-1/calls.jsonl"
    original = calls.read_bytes()
    rows = [json.loads(line) for line in original.splitlines()]
    next(row for row in rows if row["event"] == "complete")["checksum"] += 1
    calls.write_text("".join(json.dumps(row) + "\n" for row in rows))
    calibrate.hash_evidence(rates.parent)
    with pytest.raises(ValueError, match="checksum mismatch"):
        load.audit_trace_evidence(directory)
    calls.write_bytes(original)
    calibrate.hash_evidence(rates.parent)

    # An indexed but different frozen snapshot is also invalid.
    snapshot = directory / "calibration/rates/manifest.json"
    snapshot.write_bytes(snapshot.read_bytes() + b" ")
    calibrate.hash_evidence(directory)
    with pytest.raises(ValueError, match="calibration freeze mismatch"):
        load.audit_trace_evidence(directory)


def test_frozen_reproducibility_ratios_and_common_light(tmp_path):
    equal, same, skew = (tmp_path / name for name in ("equal", "same", "skew"))
    first = freeze(equal, abandon_after=.05)
    second = freeze(same, abandon_after=.05)
    third = freeze(skew, distribution="skew", abandon_after=.05)
    assert first == second
    assert (equal / "trace.json").read_bytes() == (same / "trace.json").read_bytes()
    assert first["trace_sha256"] != third["trace_sha256"]
    assert first["reference_certified"] is False
    assert first["settings"]["smoke"] is True
    assert set(inputs.verify_index(equal)) == {"trace.json", "manifest.json"}
    arrivals, _ = load.load_trace(equal)
    other, _ = load.load_trace(skew)
    assert len(arrivals) == len({a.id for a in arrivals}) == 80
    assert [a for a in arrivals if a.kind == "light"] == [a for a in other if a.kind == "light"]
    for trace, weights in ((arrivals, (10, 10, 10)), (other, (24, 3, 3))):
        compute = [a for a in trace if a.kind == "compute" and a.phase == "measure"]
        assert Counter(a.project for a in compute) == dict(zip(load.PROJECTS, weights))
        assert sum(a.abandon_after == .05 for a in compute) == 3
        for a in compute:
            assert a.expected == checksum(a.iterations, a.operand, bytes([7]) * a.payload_size)
        assert all(1 <= a.offset < 4 for a in compute)
    with pytest.raises(FileExistsError):
        freeze(equal)


def test_requires_complete_calibration_or_explicit_smoke(tmp_path):
    with pytest.raises(load.BlockedTrace, match="calibration"):
        freeze(tmp_path / "blocked", smoke=None)
    with pytest.raises(ValueError, match="manual smoke"):
        freeze(tmp_path / "mixed", workloads=tmp_path / "workloads.json")
    with pytest.raises(ValueError, match="schedule"):
        freeze(tmp_path / "too-large", smoke=load.SmokeInputs(21, 2))
    assert not list(tmp_path.iterdir())


def test_shift_recipe_no_defaults_and_active_sets(tmp_path):
    with pytest.raises(load.BlockedTrace, match="shift phase"):
        freeze(tmp_path / "missing", distribution="shift")
    weights = [(1, 0, 0), (1, 1, 1), (0, 1, 1)]
    recipe = [{"start_offset": a, "end_offset": b, "weights": dict(zip(load.PROJECTS, w))}
              for a, b, w in zip((0, 1, 3), (1, 3, 4), weights)]
    directory = tmp_path / "good"
    freeze(directory, distribution="shift", shift_phases=recipe)
    arrivals, manifest = load.load_trace(directory)
    assert manifest["shift_recipe"] == "caller-supplied, approval not verified"
    for phase in recipe:
        actual = {a.project for a in arrivals if a.kind == "compute"
                  and phase["start_offset"] <= a.offset < phase["end_offset"]}
        assert actual == {p for p, w in phase["weights"].items() if w}
    with pytest.raises(ValueError, match="contiguous"):
        freeze(tmp_path / "gap", distribution="shift",
               shift_phases=[recipe[0], recipe[1] | {"start_offset": 1.1}, recipe[2]])


def test_trace_hash_and_deterministic_recipe_both_checked(tmp_path):
    directory = tmp_path / "trace"
    freeze(directory)
    trace, _ = load.load_trace(directory)
    path = directory / "trace.json"
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="hash mismatch"):
        load.load_trace(directory)
    # Rehash a changed project assignment: still not the recipe's trace.
    raw = json.loads(path.read_bytes())
    raw[0]["project"] = next(p for p in load.PROJECTS if p != trace[0].project)
    load._write(path, raw)
    manifest = inputs.read_json(directory / "manifest.json")
    manifest["trace_sha256"] = load._sha(path)
    load._write(directory / "manifest.json", manifest)
    calibrate.hash_evidence(directory)
    for reader in (load.load_trace, load.audit_trace_evidence):
        with pytest.raises(ValueError, match="deterministic recipe"):
            reader(directory)


@pytest.mark.parametrize("candidate", [
    "https://127.0.0.1:3456", "http://localhost:3456", "http://127.0.0.2:3456",
    "http://127.0.0.1:3456/path", "http://127.0.0.1:3456?test=yes",
    "http://127.0.0.1:3456@127.0.0.1:3457", "http://127.0.0.1:65536",
    "http://127.0.0.1:1234", "http://127.0.0.1:1234/", "http://127.0.0.1:0",
])
def test_endpoint_validation(candidate):
    endpoints = dict(zip(load.PROJECTS, ("http://127.0.0.1:1234", "http://127.0.0.1:2345", candidate)))
    with pytest.raises(ValueError):
        load.validate_endpoints(endpoints)


async def local_fixtures(stack, trace, *, delay=0., bad_checksum=False, redirect=False):
    """Three tiny owned HTTP/1.1 fixtures; one response/connection, no traffic forwarding."""
    endpoints = {}
    arrivals = {a.id: a for a in trace}
    seen = []
    errors = []
    handlers = set()

    async def reply(project, reader, writer):
        task = asyncio.current_task()
        handlers.add(task)
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2)
            request_line, *headers = head.decode("ascii").split("\r\n")
            method, target, _ = request_line.split()
            fields = dict(line.lower().split(": ", 1) for line in headers if line)
            route = urlsplit(target)
            if method == "POST":
                data = json.loads(await reader.readexactly(int(fields["content-length"])))
                rid = data["request_id"]
                a = arrivals[rid]
                assert route.path == "/compute" and a.kind == "compute" and data["operand"] == a.operand
                result = checksum(a.iterations, a.operand, bytes([7]) * a.payload_size)
                body = {"result": result + int(bad_checksum)}
            else:
                assert method == "GET" and route.path == "/light"
                rid, = parse_qs(route.query)["request_id"]
                a = arrivals[rid]
                assert a.kind == "light"
                body = {"status": "ok"}
            assert a.project == project and rid not in seen
            seen.append(rid)
            await asyncio.sleep(delay)
            raw = json.dumps(body).encode()
            status = b"302 Found" if redirect else b"200 OK"
            # Redirect loops back to the owned origin but must not be followed.
            headers = b"Location: /light\r\n" if redirect else b""
            writer.write(b"HTTP/1.1 " + status + b"\r\n" + headers + b"Content-Type: application/json\r\n"
                         + b"Connection: close\r\nContent-Length: " + str(len(raw)).encode() + b"\r\n\r\n" + raw)
            await writer.drain()
        except Exception as exc:
            errors.append(exc)
        finally:
            writer.close()
            await writer.wait_closed()
            handlers.discard(task)

    for project in load.PROJECTS:
        def connected(reader, writer, project=project):
            return reply(project, reader, writer)
        server = await asyncio.start_server(connected, "127.0.0.1", 0)
        await stack.enter_async_context(server)
        endpoints[project] = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"

    async def cleanup_handlers():
        if handlers:
            await asyncio.gather(*handlers)
    stack.push_async_callback(cleanup_handlers)
    return endpoints, seen, errors


@pytest.mark.asyncio
async def test_sleep_until_rechecks_early_timer_wakeup(monkeypatch):
    from types import SimpleNamespace

    now = 10.
    delays = []

    async def early_first_sleep(delay):
        nonlocal now
        delays.append(delay)
        now += delay - .0005 if len(delays) == 1 else delay

    monkeypatch.setattr(load.asyncio, "sleep", early_first_sleep)
    loop = SimpleNamespace(time=lambda: now)
    due = now + .100
    await load._sleep_until(loop, due)
    assert now >= due
    assert delays == pytest.approx([.100, .001])


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_checksum,redirect", [(False, False), (True, False), (False, True)])
async def test_local_driver_complete_accounting_and_no_redirect(tmp_path, monkeypatch, bad_checksum, redirect):
    directory, output = tmp_path / "trace", tmp_path / "driver"
    # This is an outcome/accounting contract, not a generator timing test.
    # Keep four arrivals of each kind, but give the real socket fixture
    # headroom on coarse or loaded event loops. Seed 1 places the last
    # arrival half a second before the frozen window ends.
    monkeypatch.setattr(load, "LIGHT_RATE", 1.)
    freeze(directory, warmup=0., duration=4., seed=1, cap=16,
           smoke=load.SmokeInputs(1., 2, 65536))
    arrivals, _ = load.load_trace(directory)
    assert max(a.offset for a in arrivals) == 3.5
    async with AsyncExitStack() as stack:
        endpoints, seen, errors = await local_fixtures(stack, arrivals, bad_checksum=bad_checksum, redirect=redirect)
        summary = await load.run_traffic(endpoints, directory, output)
    assert not errors
    rows = [json.loads(line) for line in (output / "requests.jsonl").read_bytes().splitlines()]
    assert len(rows) == len(seen) == len(arrivals) == 8
    assert {r["id"] for r in rows} == set(seen)
    assert all(r["planned_monotonic"] <= r["actual_send_monotonic"] <= r["terminal_monotonic"] for r in rows)
    assert summary["reference_certified"] is False
    assert summary["all_arrivals"]["offered"] == summary["all_arrivals"]["sent"] == len(arrivals)
    counts = summary["measured"]["outcomes"]
    if redirect:
        assert counts["other_error"] == 8
    elif bad_checksum:
        assert counts["incorrect_result"] == counts["correct_success"] == 4
    else:
        assert counts["correct_success"] == 8
        assert all(r["observed_checksum"] == r["expected"] for r in rows if r["kind"] == "compute")
    assert set(inputs.verify_index(output)) == {"manifest.json", "requests.jsonl", "summary.json"}


@pytest.mark.asyncio
async def test_elapsed_schedule_window_accounts_for_every_unsent(tmp_path, monkeypatch):
    directory, output = tmp_path / "trace", tmp_path / "driver"
    duration = .4
    freeze(directory, warmup=0., duration=duration, cap=16)
    arrivals, _ = load.load_trace(directory)
    real_sleep_until = load._sleep_until
    first = True

    async def stall_first_arrival(loop, due):
        nonlocal first
        if first:
            first = False
            # Force the first dispatch to resume after the whole window,
            # without changing the driver's clock or safety policy.
            await real_sleep_until(loop, due + duration)
        else:
            await real_sleep_until(loop, due)

    monkeypatch.setattr(load, "_sleep_until", stall_first_arrival)
    async with AsyncExitStack() as stack:
        endpoints, seen, errors = await local_fixtures(stack, arrivals)
        summary = await load.run_traffic(endpoints, directory, output)
    assert not errors and not seen
    rows = [json.loads(line) for line in (output / "requests.jsonl").read_bytes().splitlines()]
    assert len(rows) == len(arrivals) == 8
    assert {r["id"] for r in rows} == {a.id for a in arrivals}
    assert all(r["actual_send_monotonic"] is None and r["status"] is None
               and r["observed_checksum"] is None
               and r["outcome"] == "unsent_safety_cap" and r["error"] == "schedule_window_elapsed"
               and r["planned_monotonic"] < summary["measurement_end"] <= r["terminal_monotonic"]
               for r in rows)
    counts = summary["all_arrivals"]
    assert counts["offered"] == counts["unsent"] == counts["outcomes"]["unsent_safety_cap"] == 8
    assert counts["sent"] == summary["peak_outstanding_plus_unresolved"] == 0
    assert counts["planned_misses"] == 8
    assert not summary["valid_client_observation"]
    assert "safety_cap_or_schedule_elapsed" in summary["invalid_reasons"]
    assert set(inputs.verify_index(output)) == {"manifest.json", "requests.jsonl", "summary.json"}


@pytest.mark.asyncio
async def test_outstanding_cap_accounts_for_unsent(tmp_path):
    directory, output = tmp_path / "trace", tmp_path / "driver"
    freeze(directory, warmup=0., duration=.5, cap=1)
    arrivals, _ = load.load_trace(directory)
    async with AsyncExitStack() as stack:
        endpoints, seen, errors = await local_fixtures(stack, arrivals, delay=.2)
        summary = await load.run_traffic(endpoints, directory, output)
    assert not errors
    assert summary["peak_outstanding_plus_unresolved"] == 1
    counts = summary["all_arrivals"]
    assert counts["sent"] == len(seen)
    assert counts["offered"] == counts["sent"] + counts["unsent"] == len(arrivals)
    assert counts["unsent"] == counts["outcomes"]["unsent_safety_cap"] > 0
    assert not summary["valid_client_observation"]
