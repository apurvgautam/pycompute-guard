"""Finite local/synthetic contracts only. No timing or performance claims."""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import AsyncExitStack
import json
from urllib.parse import parse_qs, urlsplit

import pytest

from benchmarks import calibrate, inputs, shared_load as load
from benchmarks.workload import checksum


def freeze(path, **overrides):
    settings = dict(warmup=1., duration=3., seed=712, distribution="equal", cap=32,
                    smoke=load.SmokeInputs(10, 2, 65536))
    return load.freeze_trace(path, **(settings | overrides))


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
    with pytest.raises(ValueError, match="deterministic recipe"):
        load.load_trace(directory)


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
async def test_local_driver_complete_accounting_and_no_redirect(tmp_path, bad_checksum, redirect):
    directory, output = tmp_path / "trace", tmp_path / "driver"
    freeze(directory, warmup=0., duration=.4, cap=16)
    arrivals, _ = load.load_trace(directory)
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
