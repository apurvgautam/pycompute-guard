"""Deterministic harness contracts, without performance assertions in CI."""
import asyncio
from collections import deque
from dataclasses import asdict

import httpx
import pytest
from fastapi import HTTPException

from benchmarks.run import make_trace, status_outcome, distribution, summary, append_json
from benchmarks.server import BoundedPool
from benchmarks.workload import checksum, expected_checksum


@pytest.mark.parametrize("n,operand,size", [(0, 0, 0), (1, 0, 0), (50, 31, 0), (99, 65535, 65536)])
def test_closed_form_checksum(n, operand, size):
    assert checksum(n, operand, bytes([7]) * size) == expected_checksum(n, operand, size)


def test_seeded_trace_and_common_arrivals():
    trace = make_trace(1, 2, 20, 42, 50, 0, True)
    assert trace == make_trace(1, 2, 20, 42, 50, 0, True)
    assert trace != make_trace(1, 2, 20, 43, 50, 0, True)
    assert sorted(a.offset for a in trace) == [a.offset for a in trace]
    assert len({a.id for a in trace}) == len(trace) == 90
    for phase, starts, ends, count in [("warmup", 0, 1, 20), ("measure", 1, 3, 40)]:
        compute = [a for a in trace if a.phase == phase and a.kind == "compute"]
        assert len(compute) == count
        assert all(starts <= a.offset < ends for a in compute)
        assert sum(a.abandon_after is not None for a in compute) == count // 10
        assert len([a for a in trace if a.phase == phase and a.kind == "light"]) == count // 2


@pytest.mark.parametrize("status,body,expected,outcome", [
    (200, {"result": 7}, 7, "correct_success"),
    (200, {"result": 8}, 7, "incorrect_result"),
    (503, {"detail": {"code": "overloaded"}}, 7, "overload_rejection"),
    (503, {"detail": {"code": "queue_timeout"}}, 7, "queue_timeout"),
    (503, {"detail": {"code": "response_timeout"}}, 7, "response_timeout"),
    (503, {}, 7, "other_error"),
    (503, {"detail": {"code": "unavailable"}}, 7, "other_error"),
    (500, {}, 7, "other_error"),
])
def test_client_status_categories(status, body, expected, outcome):
    assert status_outcome("compute", httpx.Response(status, json=body), expected) == outcome


def test_distribution_nearest_rank_and_empty():
    assert distribution([]) == {"n": 0, "p50": None, "p95": None, "p99": None}
    assert distribution([4., 1., 3., 2.]) == {"n": 4, "p50": 2., "p95": 4., "p99": 4.}


def test_summary_invalidates_missing_requests(tmp_path):
    trace = make_trace(0, 1, 2, 3, 10, 0, False)
    compute = [a for a in trace if a.kind == "compute"]
    arrival = compute[0]
    append_json(tmp_path / "requests.jsonl", {**asdict(arrival), "planned_monotonic": arrival.offset,
                "actual_send_monotonic": arrival.offset, "terminal_monotonic": arrival.offset + .05,
                "status": 503, "outcome": "overload_rejection"})
    result = summary(tmp_path, trace, {}, 1, mode="protected")
    counts = result["classes"]["compute"]
    assert counts["offered"] == 2
    assert counts["correct_goodput_per_second"] == 0
    assert counts["outcome_fractions_of_offered"]["overload_rejection"] == .5
    assert counts["missing_or_duplicate_records"] == 1
    assert "missing_or_duplicate_client_records" in result["invalid_reasons"]


class ControlledBounded(BoundedPool):
    """Use controlled backend futures; no process creation in unit tests."""
    def __init__(self, tmp_path, *, policy_off=True):
        self.slots, self.queue = 1, 1
        self.policy_off = policy_off
        self.active = set()
        self.waiting = deque()
        self.log = tmp_path / "server.jsonl"
        self.submissions = []

    def submit(self, request_id, iterations, operand, payload):
        future = asyncio.get_running_loop().create_future()
        self.submissions.append((request_id, future))
        return future


@pytest.mark.asyncio
async def test_bounded_fifo_and_abandonment_keeps_real_slot(tmp_path):
    pool = ControlledBounded(tmp_path)
    a = asyncio.create_task(pool.run("first-0", 10, 0, b""))
    await asyncio.sleep(0)
    b = asyncio.create_task(pool.run("second-0", 10, 0, b""))
    await asyncio.sleep(0)
    with pytest.raises(HTTPException) as err:
        await pool.run("third-0", 10, 0, b"")
    assert err.value.detail["code"] == "overloaded"
    a.cancel()
    with pytest.raises(asyncio.CancelledError):
        await a
    assert len(pool.active) == 1 and len(pool.waiting) == 1
    assert len(pool.submissions) == 1
    backend = pool.submissions[0][1]
    assert not backend.cancelled()
    backend.set_result(11)
    await asyncio.sleep(0)
    assert pool.submissions[1][0] == "second-0"
    pool.submissions[1][1].set_result(12)
    assert await b == 12
    assert not pool.active and not pool.waiting


@pytest.mark.asyncio
async def test_bounded_cancel_waiting_never_submits(tmp_path):
    pool = ControlledBounded(tmp_path)
    a = asyncio.create_task(pool.run("first-0", 10, 0, b""))
    await asyncio.sleep(0)
    b = asyncio.create_task(pool.run("second-0", 10, 0, b""))
    await asyncio.sleep(0)
    b.cancel()
    with pytest.raises(asyncio.CancelledError):
        await b
    pool.submissions[0][1].set_result(1)
    assert await a == 1
    assert not pool.active and not pool.waiting
    assert len(pool.submissions) == 1


def test_summary_preserves_partial_raw_record(tmp_path):
    trace = make_trace(0, 1, 1, 1, 10, 0, False)
    (tmp_path / "worker-1.jsonl").write_text('{"event":"started"')
    result = summary(tmp_path, trace, {}, 1, mode="protected")
    assert "malformed_raw_record:worker-1.jsonl:1" in result["invalid_reasons"]
    assert (tmp_path / "worker-1.jsonl").read_text() == '{"event":"started"'


@pytest.mark.asyncio
async def test_comparator_timeouts_preserve_backend_and_drop_waiting(tmp_path):
    pool = ControlledBounded(tmp_path, policy_off=False)
    a = asyncio.create_task(pool.run("first-0", 10, 0, b""))
    await asyncio.sleep(0)
    b = asyncio.create_task(pool.run("second-0", 10, 0, b""))
    await asyncio.sleep(0)
    pool.expire(pool.waiting[0], "queue_timeout")
    with pytest.raises(HTTPException) as err:
        await b
    assert err.value.detail["code"] == "queue_timeout"
    pool.expire(next(iter(pool.active)), "response_timeout")
    with pytest.raises(HTTPException) as err:
        await a
    assert err.value.detail["code"] == "response_timeout"
    assert len(pool.active) == 1 and not pool.waiting
    assert len(pool.submissions) == 1 and not pool.submissions[0][1].cancelled()
    pool.submissions[0][1].set_result(1)
    await asyncio.sleep(0)
    assert not pool.active and not pool.waiting


@pytest.mark.asyncio
async def test_generator_cap_marks_scheduled_arrivals_unsent(monkeypatch, tmp_path):
    from benchmarks import run as runner
    from benchmarks.run import Arrival
    import time

    trace = [Arrival(f"measurecompute-{i}", "measure", "compute", 0., 2, 7, None) for i in range(3)]
    async def fake_request(client, arrival, origin):
        now = asyncio.get_running_loop().time()
        await asyncio.sleep(.02)
        return {**asdict(arrival), "planned_monotonic": origin,
                "actual_send_monotonic": now, "terminal_monotonic": asyncio.get_running_loop().time(),
                "status": 200, "outcome": "correct_success"}

    monkeypatch.setattr(runner, "request_one", fake_request)
    monkeypatch.setattr(runner, "sample_processes", lambda pid: {"monotonic": time.monotonic(), "processes": []})
    timing = await runner.run_traffic("http://127.0.0.1:1", trace, 1, tmp_path, 1, 0, .03)
    rows = runner.read_jsonl(tmp_path / "requests.jsonl", [])
    assert len(rows) == 3
    assert sum(r["outcome"] == "correct_success" for r in rows) == 1
    assert sum(r["outcome"] == "unsent_safety_cap" for r in rows) == 2
    assert all(r["actual_send_monotonic"] is None for r in rows if r["outcome"] == "unsent_safety_cap")
    assert "safety_cap" in timing["invalid_reasons"]


@pytest.mark.parametrize("code", [[], {}, None, 3, True])
def test_malformed_json_503_codes_are_unknown_without_exception(code):
    response = httpx.Response(503, json={"detail": {"code": code}})
    assert status_outcome("compute", response, 7) == "other_error"


def test_plain_uvicorn_503_and_strict_checksum_type():
    assert status_outcome("compute", httpx.Response(503, text="Service Unavailable"), 7) == "server_rejection"
    assert status_outcome("compute", httpx.Response(200, json={"result": True}), 1) == "incorrect_result"


@pytest.fixture
def complete_evidence(tmp_path):
    """Small valid synthetic trace spanning both phases, all observed success stages."""
    trace = make_trace(1, 1, 2, 17, 10, 0, False)
    origin = 10.0
    server_rows = [{"event": "ready", "id": "server", "pid": 1, "monotonic_ns": 9_000_000_000}]
    worker_rows = []
    client_rows = []
    for a in trace:
        planned = origin + a.offset
        send = planned + .001
        terminal = send + .005
        client_rows.append({**asdict(a), "planned_monotonic": planned, "actual_send_monotonic": send,
                            "terminal_monotonic": terminal, "status": 200, "outcome": "correct_success"})
        if a.kind != "compute":
            continue
        for kind, delta in (("route_entered", .001), ("route_returned", .004)):
            row = {"event": kind, "id": a.id, "pid": 1, "monotonic_ns": int((send + delta) * 1e9)}
            if kind == "route_returned":
                row["checksum"] = a.expected
            server_rows.append(row)
        for kind, delta in (("started", .002), ("finished", .003)):
            row = {"event": kind, "id": a.id, "pid": 2, "monotonic_ns": int((send + delta) * 1e9)}
            if kind == "finished":
                row.update(checksum=a.expected, workload_cpu_ns=100_000)
            worker_rows.append(row)
    server_rows += [{"event": "event_loop_lag", "id": "sample", "pid": 1, "monotonic_ns": 10_500_000_000,
                     "lag_seconds": .001}, {"event": "closed", "id": "server", "pid": 1, "monotonic_ns": 13_000_000_000}]
    server_rows.sort(key=lambda row: row["monotonic_ns"])
    def write(path, rows):
        path.unlink(missing_ok=True)
        for row in rows:
            append_json(path, row)
    write(tmp_path / "requests.jsonl", client_rows)
    write(tmp_path / "server.jsonl", server_rows)
    write(tmp_path / "worker-2.jsonl", worker_rows)
    for monotonic, cpu in ((11.1, 1.0), (11.9, 1.01)):
        append_json(tmp_path / "resources.jsonl", {"monotonic": monotonic, "generator_cpu_seconds": cpu,
            "summed_rss_bytes": 42, "summed_live_cpu_seconds": cpu,
            "processes": [{"pid": 1, "created": 1.0, "rss_bytes": 42, "cpu_seconds": cpu, "threads": 1}]})
    timing = {"origin_monotonic": origin, "measurement_start": origin + 1, "measurement_end": origin + 2}
    return tmp_path, trace, timing, client_rows, server_rows, worker_rows, write



def add_guard_trace(complete_evidence):
    from benchmarks.guard_trace import RAW, METADATA, settings, synthetic_id
    from benchmarks.run import write_json

    output, _, _, _, routes, workers, write = complete_evidence
    rows = []
    def emit(kind, t, state="ready", attempt=None, rid=None, reason=None, deadline=None, lane=None, backend=None):
        rows.append(dict(event=kind, time=t, state=state, attempt=attempt, request_id=rid, reason=reason,
                         queue_deadline=None if deadline is None else deadline+1.,
                         response_deadline=None if deadline is None else deadline+3.,
                         lane_taken_at=lane, backend_at=backend))
    emit("state", 8., state="starting")
    emit("state", 9., state="ready")
    for attempt, enter in enumerate((r for r in routes if r["event"] == "route_entered"), 1):
        rid = enter["id"]
        terminal = next(r for r in routes if r["id"] == rid and r["event"] == "route_returned")
        finish = next(r for r in workers if r["id"] == rid and r["event"] == "finished")
        t, done = enter["monotonic_ns"]/1e9 + .0001, finish["monotonic_ns"]/1e9
        args = dict(attempt=attempt, rid=synthetic_id(rid), deadline=t)
        emit("admit_reserved", t, **args)
        emit("dispatch", t+.0001, **args)
        emit("handoff", t+.0002, attempt=attempt, rid=synthetic_id(rid), lane=t+.00015)
        emit("submit_ack", t+.0003, **args, lane=t+.00015, backend=t+.00025, reason="accepted")
        emit("backend_observed", done+.00001, **args, backend=done+.000005, reason="success")
        emit("retire", done+.00002, **args, reason="backend_completion")
        emit("deliver", done+.00003, **args, reason="success")
    emit("state", 12.9, state="closing")
    emit("shutdown_proven", 12.95, state="closing")
    emit("state", 13., state="closed")
    rows.sort(key=lambda row: row["time"])
    active = pending = 0
    for sequence, row in enumerate(rows, 1):
        kind = row["event"]
        active += (kind == "admit_reserved") - (kind == "retire")
        pending += (kind == "admit_reserved") - (kind == "dispatch")
        row.update(sequence=sequence, waiting=0, active=active, pending=pending)
    write(output / RAW, rows)
    write_json(output / METADATA, {**settings(), "collection_finalized": True,
                                   "written_events": len(rows), "batches": 1, "dropped": 0})
    return rows


def test_complete_evidence_validates(complete_evidence):
    add_guard_trace(complete_evidence)
    output, trace, timing, *_ = complete_evidence
    result = summary(output, trace, timing, 1, mode="protected")
    assert result["invalid_reasons"] == []
    assert result["execution_observations"]["actual_worker_finished"] == 2


def test_success_missing_route_and_worker_fails_in_both_phases(complete_evidence):
    output, trace, timing, _, server_rows, _, write = complete_evidence
    write(output / "server.jsonl", [r for r in server_rows if r["id"] == "server"])
    (output / "worker-2.jsonl").unlink()
    result = summary(output, trace, timing, 1, mode="protected")
    assert result["execution_observations"]["actual_worker_finished"] == 0
    for a in trace:
        if a.kind == "compute":
            assert f"successful_compute_missing_execution_evidence:{a.id}" in result["invalid_reasons"]


@pytest.mark.parametrize("phase", ["warmup", "measure"])
@pytest.mark.parametrize("missing", ["route_entered", "route_returned", "started", "finished"])
def test_success_missing_one_stage_fails(complete_evidence, phase, missing):
    output, trace, timing, _, server_rows, worker_rows, write = complete_evidence
    a = next(a for a in trace if a.phase == phase and a.kind == "compute")
    path = output / ("worker-2.jsonl" if missing in ("started", "finished") else "server.jsonl")
    rows = worker_rows if missing in ("started", "finished") else server_rows
    write(path, [r for r in rows if not (r["id"] == a.id and r["event"] == missing)])
    assert f"successful_compute_missing_execution_evidence:{a.id}" in summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]


@pytest.mark.parametrize("source,reason", [("client", "foreign_client_id"), ("server", "foreign_execution_id"),
                                            ("worker", "foreign_execution_id")])
def test_foreign_ids_cannot_be_ignored(complete_evidence, source, reason):
    output, trace, timing, client_rows, server_rows, worker_rows, _ = complete_evidence
    path, rows = {"client": ("requests.jsonl", client_rows), "server": ("server.jsonl", server_rows[1:]),
                  "worker": ("worker-2.jsonl", worker_rows)}[source]
    append_json(output / path, {**rows[0], "id": "foreign-1"})
    assert f"{reason}:foreign-1" in summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]


@pytest.mark.parametrize("filename", ["requests.jsonl", "server.jsonl", "worker-2.jsonl", "resources.jsonl", "drain-resources.jsonl"])
def test_schema_invalid_object_preserves_raw_and_reports_invalid(complete_evidence, filename):
    output, trace, timing, *_ = complete_evidence
    path = output / filename
    append_json(path, {})
    before = path.read_bytes()
    result = summary(output, trace, timing, 1, mode="protected")
    assert any(r.startswith(f"schema_invalid_raw_record:{filename}:") for r in result["invalid_reasons"])
    assert path.read_bytes() == before
    assert (output / "client-accounting.json").is_file()
    assert (output / "reconciliation.json").is_file()


@pytest.mark.parametrize("stage", ["route_returned", "finished"])
def test_mismatched_checksum_is_invalid(complete_evidence, stage):
    output, trace, timing, _, server_rows, worker_rows, write = complete_evidence
    path, rows = ("server.jsonl", server_rows) if stage == "route_returned" else ("worker-2.jsonl", worker_rows)
    mutate = next(r for r in rows if r["event"] == stage)
    mutate["checksum"] += 1
    write(output / path, rows)
    result = summary(output, trace, timing, 1, mode="protected")
    assert f"execution_incorrect_checksum:{mutate['id']}" in result["invalid_reasons"]


def test_duplicate_and_contradictory_events_are_invalid(complete_evidence):
    output, trace, timing, _, server_rows, worker_rows, _ = complete_evidence
    worker = worker_rows[0]
    append_json(output / "worker-2.jsonl", worker)
    route = next(r for r in server_rows if r["id"] == worker["id"] and r["event"] == "route_returned")
    append_json(output / "server.jsonl", {**{k: v for k, v in route.items() if k != "checksum"}, "event": "route_cancelled"})
    result = summary(output, trace, timing, 1, mode="protected")
    assert f"duplicate_execution_event:{worker['id']}" in result["invalid_reasons"]
    assert f"incomplete_or_contradictory_route_events:{worker['id']}" in result["invalid_reasons"]


def test_worker_timeline_contradiction_is_invalid(complete_evidence):
    output, trace, timing, _, _, worker_rows, write = complete_evidence
    start, finish = worker_rows[:2]
    finish["monotonic_ns"] = start["monotonic_ns"] - 1
    write(output / "worker-2.jsonl", worker_rows)
    assert f"contradictory_worker_order_or_pid:{start['id']}" in summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]


def test_client_trace_contradiction_is_invalid(complete_evidence):
    output, trace, timing, client_rows, _, _, write = complete_evidence
    row = next(r for r in client_rows if r["kind"] == "compute")
    row["expected"] += 1
    row["status"] = 503
    write(output / "requests.jsonl", client_rows)
    result = summary(output, trace, timing, 1, mode="protected")
    assert f"client_trace_metadata_mismatch:{row['id']}" in result["invalid_reasons"]
    assert f"contradictory_client_status:{row['id']}" in result["invalid_reasons"]


def test_malformed_json_503_not_expected_plain_rejection():
    assert status_outcome("compute", httpx.Response(503, content=b'{"detail":',
        headers={"content-type": "application/json"}), 7) == "other_error"


def test_execution_id_for_light_is_invalid(complete_evidence):
    output, trace, timing, _, _, worker_rows, _ = complete_evidence
    light = next(a for a in trace if a.kind == "light")
    append_json(output / "worker-2.jsonl", {**worker_rows[0], "id": light.id})
    assert f"foreign_execution_id:{light.id}" in summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]


def test_malformed_nested_schema_records_do_not_abort(complete_evidence):
    output, trace, timing, client_rows, server_rows, worker_rows, _ = complete_evidence
    append_json(output / "requests.jsonl", {**client_rows[0], "id": []})
    append_json(output / "server.jsonl", {**server_rows[0], "event": {}})
    append_json(output / "worker-2.jsonl", {**worker_rows[1], "workload_cpu_ns": []})
    append_json(output / "resources.jsonl", {"monotonic": 10.0, "generator_cpu_seconds": 0,
                "processes": [{}], "summed_rss_bytes": 0, "summed_live_cpu_seconds": 0})
    result = summary(output, trace, timing, 1, mode="protected")
    for filename in ("requests.jsonl", "server.jsonl", "worker-2.jsonl", "resources.jsonl"):
        assert any(r.startswith(f"schema_invalid_raw_record:{filename}:") for r in result["invalid_reasons"])


def add_instrumentation(complete_evidence, mode):
    """Extend the synthetic success trace with mode-specific owner observations."""
    from benchmarks.run import BACKEND_EVENTS, COMPARATOR_EVENTS
    output, _, _, _, rows, worker_rows, write = complete_evidence
    for enter in [r for r in rows if r["event"] == "route_entered"]:
        rid = enter["id"]
        finish = next(r for r in worker_rows if r["id"] == rid and r["event"] == "finished")
        stages = [("submitted", enter["monotonic_ns"] + 300_000),
                  ("backend_returned", finish["monotonic_ns"] + 100_000)]
        if mode == "bounded":
            stages += [("admitted", enter["monotonic_ns"] + 100_000),
                       ("reserved", enter["monotonic_ns"] + 200_000),
                       ("released", finish["monotonic_ns"] + 200_000),
                       ("caller_result", finish["monotonic_ns"] + 300_000)]
        for event, ts in stages:
            rows.append({"event": event, "id": rid, "pid": 1, "monotonic_ns": ts})
    rows.sort(key=lambda e: e["monotonic_ns"])
    active = retained = 0
    for row in rows:
        kind = row["event"]
        if kind in BACKEND_EVENTS:
            retained += 1 if kind == "submitted" else -1
            row["retained"] = retained
            if kind == "backend_returned":
                row["error"] = None
        if kind in COMPARATOR_EVENTS:
            active += 1 if kind == "reserved" else -1 if kind == "released" else 0
            row.update(active=active, waiting=0)
            if kind == "caller_result":
                row["decision_monotonic"] = (row["monotonic_ns"] - 1_000) / 1e9
            if kind == "reserved":
                admission = next(e for e in rows if e["id"] == row["id"] and e["event"] == "admitted")
                row["decision_monotonic"] = admission["admission_monotonic"]
            if kind == "admitted":
                anchor = (row["monotonic_ns"] - 1_000) / 1e9
                row.update(immediate=True, admission_monotonic=anchor, queue_deadline=anchor + 1., response_deadline=anchor + 3.)
    write(output / "server.jsonl", rows)
    return rows


@pytest.mark.parametrize("mode", ["unmanaged", "uvicorn", "bounded"])
def test_mode_requires_instrumentation_when_work_observed(complete_evidence, mode):
    from benchmarks.run import BACKEND_EVENTS, COMPARATOR_EVENTS
    output, trace, timing, _, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, mode)
    assert summary(output, trace, timing, 1, mode=mode)["invalid_reasons"] == []
    remove = BACKEND_EVENTS | (COMPARATOR_EVENTS if mode == "bounded" else set())
    write(output / "server.jsonl", [r for r in rows if r["event"] not in remove])
    result = summary(output, trace, timing, 1, mode=mode)
    assert any(x.startswith("missing_required_direct_backend_events:") for x in result["invalid_reasons"])
    if mode == "bounded":
        assert any(x.startswith("missing_or_contradictory_comparator_admission_events:") for x in result["invalid_reasons"])


@pytest.mark.parametrize("stream,reason", [("backend", "missing_required_direct_backend_events"),
                                           ("comparator", "missing_required_comparator_reservation_events")])
def test_bounded_missing_single_instrumentation_stream_is_invalid(complete_evidence, stream, reason):
    from benchmarks.run import BACKEND_EVENTS, COMPARATOR_EVENTS
    output, trace, timing, _, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    remove = BACKEND_EVENTS if stream == "backend" else COMPARATOR_EVENTS
    write(output / "server.jsonl", [r for r in rows if r["event"] not in remove])
    result = summary(output, trace, timing, 1, mode="bounded")
    assert any(x.startswith(reason + ":") for x in result["invalid_reasons"])


def test_protected_instrumentation_not_inferred_from_comparator_records(complete_evidence):
    output, trace, timing, *_ = complete_evidence
    add_instrumentation(complete_evidence, "bounded")
    result = summary(output, trace, timing, 1, mode="protected")
    assert any(x.startswith("unexpected_protected_private_events:") for x in result["invalid_reasons"])
    assert result["execution_observations"]["observed_peak_active_comparator"] is None
    assert result["execution_observations"]["observed_peak_retained_direct"] is None


@pytest.mark.parametrize("key,val", [("active", {}), ("waiting", []), ("retained", "poison"), ("active", 500), ("retained", 900)])
def test_shadow_metric_fields_never_consumed(complete_evidence, key, val):
    output, trace, timing, _, _, workers, _ = complete_evidence
    add_instrumentation(complete_evidence, "bounded")
    append_json(output / "worker-2.jsonl", {**workers[0], key: val})
    result = summary(output, trace, timing, 1, mode="bounded")
    assert any(x.startswith("schema_invalid_raw_record:worker-2.jsonl:") for x in result["invalid_reasons"])
    assert result["execution_observations"]["observed_peak_active_comparator"] == 1
    assert result["execution_observations"]["observed_peak_waiting_comparator"] == 0
    assert result["execution_observations"]["observed_peak_retained_direct"] == 1


def test_all_route_events_must_have_lifecycle_pid(complete_evidence):
    output, trace, timing, _, rows, _, write = complete_evidence
    rid = next(a.id for a in trace if a.kind == "compute")
    for r in rows:
        if r["id"] == rid:
            r["pid"] = 999
    write(output / "server.jsonl", rows)
    reasons = summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]
    assert f"event_server_pid_mismatch:route_entered:{rid}" in reasons
    assert f"event_server_pid_mismatch:route_returned:{rid}" in reasons


def test_lifecycle_pid_matches_launch_and_both_markers(complete_evidence):
    output, trace, timing, _, rows, _, write = complete_evidence
    timing["server_pid"] = 999
    result = summary(output, trace, timing, 1, mode="protected")
    assert "server_lifecycle_pid_mismatch_launch" in result["invalid_reasons"]
    rows[-1]["pid"] = 999
    write(output / "server.jsonl", rows)
    assert "contradictory_server_lifecycle_events" in summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]


def test_worker_events_must_be_inside_server_lifetime(complete_evidence):
    output, trace, timing, _, rows, workers, write = complete_evidence
    workers[0]["monotonic_ns"] = rows[0]["monotonic_ns"] - 1
    write(output / "worker-2.jsonl", workers)
    reasons = summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]
    assert f"event_outside_server_lifecycle:started:{workers[0]['id']}" in reasons


def test_comparator_queue_duration_and_order(complete_evidence):
    output, trace, timing, _, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    rid = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    admit = next(r for r in rows if r["id"] == rid and r["event"] == "admitted")
    reserve = next(r for r in rows if r["id"] == rid and r["event"] == "reserved")
    admit.pop("immediate")
    admit["waiting"] = 1
    reserve["decision_monotonic"] = (reserve["monotonic_ns"] - 1_000) / 1e9
    write(output / "server.jsonl", rows)
    result = summary(output, trace, timing, 1, mode="bounded")
    # The previous synthetic trace incorrectly treated queuing into an idle
    # slot as valid. Its interval remains observable, but the trial must fail.
    assert f"comparator_queued_with_idle_capacity:{rid}" in result["invalid_reasons"]
    metric = result["execution_observations"]["bounded_comparator_admission_to_reservation_ms"]
    assert metric == pytest.approx({"n": 2, "p50": 0.0, "p95": .1, "p99": .1})
    admit["monotonic_ns"] = reserve["monotonic_ns"] + 1
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    result = summary(output, trace, timing, 1, mode="bounded")
    assert f"contradictory_comparator_admission_reservation_order:{rid}" in result["invalid_reasons"]
    metric = result["execution_observations"]["bounded_comparator_admission_to_reservation_ms"]
    assert metric == {"n": 1, "p50": 0.0, "p95": 0.0, "p99": 0.0}


def test_comparator_early_release_and_occupancy_contradictions(complete_evidence):
    output, trace, timing, _, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    release = next(r for r in rows if r["event"] == "released")
    reserve = next(r for r in rows if r["id"] == release["id"] and r["event"] == "reserved")
    release["monotonic_ns"] = reserve["monotonic_ns"] - 1
    release["active"] = 999
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    reasons = summary(output, trace, timing, 1, mode="bounded")["invalid_reasons"]
    assert f"contradictory_comparator_reservation_retirement_order:{release['id']}" in reasons
    assert f"inconsistent_comparator_occupancy:{release['id']}" in reasons


def test_schema_fuzz_all_consumed_fields_yields_serializable_invalid_report(complete_evidence):
    """Mutate every scalar consumed by metrics and every event-specific field."""
    import json
    from benchmarks.run import BACKEND_EVENTS, COMPARATOR_EVENTS, write_json
    output, trace, timing, clients, _, workers, _ = complete_evidence
    events = add_instrumentation(complete_evidence, "bounded")
    templates = {e["event"]: e for e in events}
    template = next(e for e in events if e["event"] == "route_entered")
    templates["route_cancelled"] = {**template, "event": "route_cancelled"}
    templates["route_error"] = {**template, "event": "route_error", "status": 503, "code": "overloaded"}
    templates["event_loop_lag"] = {**template, "event": "event_loop_lag", "id": "sample", "lag_seconds": .01}
    for kind in COMPARATOR_EVENTS - templates.keys():
        templates[kind] = {**template, "event": kind, "active": 0, "waiting": 0}
        if kind in ("queue_timeout", "response_timeout"):
            templates[kind].update(source="timer", decision_monotonic=template["monotonic_ns"] / 1e9)
    assert BACKEND_EVENTS | COMPARATOR_EVENTS <= templates.keys()
    resource = {"monotonic": 11.1, "generator_cpu_seconds": 0.0, "summed_rss_bytes": 42,
                "summed_live_cpu_seconds": 1.0, "processes": [{"pid": 1, "created": 1.0,
                "rss_bytes": 42, "cpu_seconds": 1.0, "threads": 1}]}
    proc = resource["processes"][0]
    groups = {"requests.jsonl": [clients[0]], "server.jsonl": list(templates.values()),
              "worker-2.jsonl": workers[:2], "resources.jsonl": [resource],
              "drain-resources.jsonl": [resource]}
    fuzz_count = 0
    for filename, records in groups.items():
        for row in records:
            for key in row:
                # An arbitrary object is invalid for all scalar fields, and
                # also for the list-valued process tree field.
                append_json(output / filename, {**row, key: {"fuzz": [None, True]}})
                fuzz_count += 1
            append_json(output / filename, {**row, "unexpected_shadow": []})
            fuzz_count += 1
    for key in proc:
        append_json(output / "resources.jsonl", {**resource, "processes": [{**proc, key: {}}]})
        fuzz_count += 1
    with (output / "resources.jsonl").open("ab") as stream:
        stream.write(b'{"monotonic":10,"monotonic":11}\n\xff\n[]\n')
    result = summary(output, trace, timing, 1, mode="bounded")
    reasons = result["invalid_reasons"]
    assert sum(r.startswith("schema_invalid_raw_record:") for r in reasons) == fuzz_count
    assert sum(r.startswith("malformed_raw_record:") for r in reasons) == 3
    write_json(output / "summary.json", result)
    assert json.loads((output / "summary.json").read_text())["invalid_reasons"] == reasons


def test_missing_resource_and_loop_lag_samples_are_invalid(complete_evidence):
    output, trace, timing, _, rows, _, write = complete_evidence
    (output / "resources.jsonl").unlink()
    write(output / "server.jsonl", [r for r in rows if r["event"] != "event_loop_lag"])
    reasons = summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]
    assert "missing_measurement_resource_samples" in reasons
    assert "missing_event_loop_lag_samples" in reasons


def test_extremely_close_raw_resource_sample_times_do_not_overflow(complete_evidence):
    import json
    from benchmarks.run import write_json
    output, trace, timing, *_ = complete_evidence
    path = output / "resources.jsonl"
    sample = json.loads(path.read_text().splitlines()[0])
    append_json(path, {**sample, "monotonic": 11.9 + 1e-13, "generator_cpu_seconds": 10**29})
    result = summary(output, trace, timing, 1, mode="protected")
    assert "contradictory_resource_sample_order_or_cpu" in result["invalid_reasons"]
    write_json(output / "summary.json", result)


def convert_to_response_timeout(rows, clients, target):
    rows[:] = [r for r in rows if not (r["id"] == target and r["event"] == "caller_result")]
    route = next(r for r in rows if r["id"] == target and r["event"] == "route_returned")
    route.pop("checksum")
    route.update(event="route_error", code="response_timeout", status=503)
    caller = next(c for c in clients if c["id"] == target)
    caller.update(outcome="response_timeout", status=503)
    return route, caller


@pytest.mark.parametrize("mode", ["unmanaged", "uvicorn"])
def test_direct_mode_never_emits_route_policy_timeout(complete_evidence, mode):
    output, trace, timing, clients, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, mode)
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    convert_to_response_timeout(rows, clients, target)
    write(output / "server.jsonl", rows)
    write(output / "requests.jsonl", clients)
    reasons = summary(output, trace, timing, 1, mode=mode)["invalid_reasons"]
    assert f"direct_mode_has_no_route_policy_errors:{target}" in reasons
    assert f"guard_policy_outcome_not_available_for_mode_or_route:{target}" in reasons


@pytest.mark.parametrize("mode,kind", [("protected", "compute"), ("bounded", "light"), ("unmanaged", "light")])
def test_plain_server_rejection_only_available_in_uvicorn_mode(complete_evidence, mode, kind):
    output, trace, timing, clients, _, _, write = complete_evidence
    target = next(a.id for a in trace if a.kind == kind and a.phase == "measure")
    client = next(c for c in clients if c["id"] == target)
    client.update(outcome="server_rejection", status=503)
    write(output / "requests.jsonl", clients)
    reasons = summary(output, trace, timing, 1, mode=mode)["invalid_reasons"]
    assert f"server_rejection_not_available_in_mode:{target}" in reasons


def test_protected_rejection_route_events_cannot_precede_send(complete_evidence):
    output, trace, timing, clients, rows, workers, write = complete_evidence
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    caller = next(c for c in clients if c["id"] == target)
    caller.update(outcome="overload_rejection", status=503)
    enter = next(r for r in rows if r["id"] == target and r["event"] == "route_entered")
    terminal = next(r for r in rows if r["id"] == target and r["event"] == "route_returned")
    enter["monotonic_ns"] = int((caller["actual_send_monotonic"] - .002) * 1e9)
    terminal.pop("checksum")
    terminal.update(event="route_error", status=503, code="overloaded",
                    monotonic_ns=int((caller["actual_send_monotonic"] - .001) * 1e9))
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", [r for r in workers if r["id"] != target])
    write(output / "requests.jsonl", clients)
    reasons = summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]
    assert f"route_entered_before_client_send:{target}" in reasons


def test_http_client_rejection_terminal_cannot_precede_route_error(complete_evidence):
    output, trace, timing, clients, rows, workers, write = complete_evidence
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    caller = next(c for c in clients if c["id"] == target)
    caller.update(outcome="overload_rejection", status=503)
    terminal = next(r for r in rows if r["id"] == target and r["event"] == "route_returned")
    terminal.pop("checksum")
    terminal.update(event="route_error", status=503, code="overloaded",
                    monotonic_ns=int((caller["terminal_monotonic"] + .001) * 1e9))
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", [r for r in workers if r["id"] != target])
    write(output / "requests.jsonl", clients)
    reasons = summary(output, trace, timing, 1, mode="protected")["invalid_reasons"]
    assert f"route_terminal_after_http_client_outcome:{target}" in reasons


def test_impossible_workload_cpu_is_invalid_and_excluded_from_cpu_metric(complete_evidence):
    output, trace, timing, _, _, workers, write = complete_evidence
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    finish = next(r for r in workers if r["id"] == target and r["event"] == "finished")
    finish["workload_cpu_ns"] = 10**12
    write(output / "worker-2.jsonl", workers)
    result = summary(output, trace, timing, 1, mode="protected")
    assert f"workload_cpu_exceeds_single_worker_wall_interval:{target}" in result["invalid_reasons"]
    assert result["execution_observations"]["worker_workload_cpu_seconds"] == .0001


def test_decreasing_same_identity_cumulative_cpu_invalidates_delta(complete_evidence):
    import json
    output, trace, timing, _, _, _, write = complete_evidence
    resource_path = output / "resources.jsonl"
    rows = [json.loads(line) for line in resource_path.read_text().splitlines()]
    rows[-1]["processes"][0]["cpu_seconds"] = .5
    rows[-1]["summed_live_cpu_seconds"] = .5
    write(resource_path, rows)
    result = summary(output, trace, timing, 1, mode="protected")
    assert "process_cumulative_cpu_decreased:1" in result["invalid_reasons"]
    assert result["resource_observations"]["sampled_live_tree_cpu_seconds_delta"] is None


def test_bounded_timeout_requires_elapsed_deadline_and_expiry_event(complete_evidence):
    output, trace, timing, clients, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    route, caller = convert_to_response_timeout(rows, clients, target)
    write(output / "server.jsonl", rows)
    write(output / "requests.jsonl", clients)
    reasons = summary(output, trace, timing, 1, mode="bounded")["invalid_reasons"]
    assert f"comparator_route_timeout_missing_expiry_event:{target}" in reasons
    release = next(r for r in rows if r["id"] == target and r["event"] == "released")
    rows.append({**release, "event": "response_timeout", "source": "completion",
                 "monotonic_ns": release["monotonic_ns"] + 1,
                 "decision_monotonic": release["monotonic_ns"] / 1e9})
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    reasons = summary(output, trace, timing, 1, mode="bounded")["invalid_reasons"]
    assert f"comparator_timeout_without_valid_deadline_expiry:{target}" in reasons


@pytest.mark.parametrize("source", ["timer", "completion"])
def test_realistic_bounded_response_timeout_with_retained_work_is_valid(complete_evidence, source):
    output, trace, timing, clients, _, workers, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    target = [a.id for a in trace if a.kind == "compute"][-1]
    route, caller = convert_to_response_timeout(rows, clients, target)
    admission = next(r for r in rows if r["id"] == target and r["event"] == "admitted")
    deadline_ns = round(admission["response_deadline"] * 1e9)
    finish = next(r for r in workers if r["id"] == target and r["event"] == "finished")
    finish["monotonic_ns"] = deadline_ns + 10_000_000
    backend_return = next(r for r in rows if r["id"] == target and r["event"] == "backend_returned")
    backend_return["monotonic_ns"] = finish["monotonic_ns"] + 100_000
    release = next(r for r in rows if r["id"] == target and r["event"] == "released")
    release["monotonic_ns"] = backend_return["monotonic_ns"] + 100_000
    expiry_ns = release["monotonic_ns"] + 100_000 if source == "completion" else deadline_ns + 100_000
    expiry = {**release, "event": "response_timeout", "source": source, "active": int(source == "timer"),
              "monotonic_ns": expiry_ns, "decision_monotonic": expiry_ns / 1e9}
    rows.append(expiry)
    route["monotonic_ns"] = expiry_ns + 100_000
    caller["terminal_monotonic"] = (expiry_ns + 200_000) / 1e9
    next(r for r in rows if r["event"] == "closed")["monotonic_ns"] = release["monotonic_ns"] + 10_000_000
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", workers)
    write(output / "requests.jsonl", clients)
    result = summary(output, trace, timing, 1, mode="bounded")
    assert result["invalid_reasons"] == []
    assert result["execution_observations"]["abandoned_client_observed_overlapping_worker"] == int(source == "timer")


def test_policy_off_bounded_deadlines_must_be_absent(complete_evidence):
    output, trace, timing, clients, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    for row in rows:
        if row["event"] == "admitted":
            row["queue_deadline"] = row["response_deadline"] = None
    write(output / "server.jsonl", rows)
    assert summary(output, trace, timing, 1, mode="bounded", policy_off=True)["invalid_reasons"] == []
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    convert_to_response_timeout(rows, clients, target)
    write(output / "server.jsonl", rows)
    write(output / "requests.jsonl", clients)
    reasons = summary(output, trace, timing, 1, mode="bounded", policy_off=True)["invalid_reasons"]
    assert f"deadline_outcome_with_policy_off:{target}" in reasons
    assert f"route_deadline_error_with_policy_off:{target}" in reasons


def test_bounded_cancelled_route_needs_caller_abandonment_before_retirement(complete_evidence):
    output, trace, timing, clients, _, workers, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    for row in rows:
        if row["event"] == "admitted":
            row["queue_deadline"] = row["response_deadline"] = None
    target = [a.id for a in trace if a.kind == "compute"][-1]
    caller = next(c for c in clients if c["id"] == target)
    caller.update(status=None, outcome="client_timeout", terminal_monotonic=caller["actual_send_monotonic"] + 5.)
    terminal = next(r for r in rows if r["id"] == target and r["event"] == "route_returned")
    cancel_ns = round((caller["terminal_monotonic"] + .01) * 1e9)
    terminal.pop("checksum")
    terminal.update(event="route_cancelled", monotonic_ns=cancel_ns + 100_000)
    finish = next(r for r in workers if r["id"] == target and r["event"] == "finished")
    finish["monotonic_ns"] = cancel_ns + 200_000_000
    backend_return = next(r for r in rows if r["id"] == target and r["event"] == "backend_returned")
    backend_return["monotonic_ns"] = finish["monotonic_ns"] + 100_000
    release = next(r for r in rows if r["id"] == target and r["event"] == "released")
    release["monotonic_ns"] = backend_return["monotonic_ns"] + 100_000
    rows[:] = [r for r in rows if not (r["id"] == target and r["event"] == "caller_result")]
    abandon = {**release, "event": "caller_abandoned", "active": 1, "monotonic_ns": cancel_ns}
    rows.append(abandon)
    next(r for r in rows if r["event"] == "closed")["monotonic_ns"] = release["monotonic_ns"] + 10_000_000
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", workers)
    write(output / "requests.jsonl", clients)
    assert summary(output, trace, timing, 1, mode="bounded", policy_off=True)["invalid_reasons"] == []
    write(output / "server.jsonl", [r for r in rows if r is not abandon])
    reasons = summary(output, trace, timing, 1, mode="bounded", policy_off=True)["invalid_reasons"]
    assert f"comparator_route_cancelled_missing_caller_abandonment:{target}" in reasons


@pytest.mark.parametrize("delta,policy_off,valid", [(-.000001, False, True), (0., False, False),
                                                   (.000001, False, False), (.1, True, True)])
def test_bounded_completion_decision_exact_response_deadline_boundary(complete_evidence, delta, policy_off, valid):
    output, trace, timing, clients, _, workers, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    target = [a.id for a in trace if a.kind == "compute"][-1]
    admit = next(r for r in rows if r["id"] == target and r["event"] == "admitted")
    deadline = admit["response_deadline"]
    decision = deadline + delta
    if policy_off:
        for row in rows:
            if row["event"] == "admitted":
                row["queue_deadline"] = row["response_deadline"] = None
    result_event = next(r for r in rows if r["id"] == target and r["event"] == "caller_result")
    decision_ns = round(decision * 1e9)
    result_event.update(decision_monotonic=decision, monotonic_ns=decision_ns + 100_000)
    release = next(r for r in rows if r["id"] == target and r["event"] == "released")
    release["monotonic_ns"] = decision_ns - 100_000
    backend_return = next(r for r in rows if r["id"] == target and r["event"] == "backend_returned")
    backend_return["monotonic_ns"] = release["monotonic_ns"] - 100_000
    finish = next(r for r in workers if r["id"] == target and r["event"] == "finished")
    finish["monotonic_ns"] = backend_return["monotonic_ns"] - 100_000
    terminal = next(r for r in rows if r["id"] == target and r["event"] == "route_returned")
    terminal["monotonic_ns"] = result_event["monotonic_ns"] + 100_000
    caller = next(c for c in clients if c["id"] == target)
    caller["terminal_monotonic"] = (terminal["monotonic_ns"] + 100_000) / 1e9
    next(r for r in rows if r["event"] == "closed")["monotonic_ns"] = terminal["monotonic_ns"] + 10_000_000
    rows.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", workers)
    write(output / "requests.jsonl", clients)
    result = summary(output, trace, timing, 1, mode="bounded", policy_off=policy_off)
    if valid:
        assert result["invalid_reasons"] == []
    else:
        assert f"comparator_result_at_or_after_response_deadline:{target}" in result["invalid_reasons"]


def test_bounded_success_requires_result_decision_even_if_worker_finished(complete_evidence):
    output, trace, timing, _, _, _, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    target = next(a.id for a in trace if a.kind == "compute" and a.phase == "measure")
    write(output / "server.jsonl", [r for r in rows if not (r["id"] == target and r["event"] == "caller_result")])
    reasons = summary(output, trace, timing, 1, mode="bounded")["invalid_reasons"]
    assert f"comparator_success_missing_caller_result_decision:{target}" in reasons


@pytest.mark.parametrize("distinct_pid", [False, True])
def test_synchronous_worker_intervals_must_not_overlap_on_same_pid(complete_evidence, distinct_pid):
    output, trace, timing, clients, rows, workers, write = complete_evidence
    starts = [r for r in workers if r["event"] == "started"]
    first, second = starts[0], starts[1]
    first_finish = next(r for r in workers if r["id"] == first["id"] and r["event"] == "finished")
    # Extend one worker's observed lifetime past the second's start.
    first_finish["monotonic_ns"] = second["monotonic_ns"] + 100_000
    route = next(r for r in rows if r["id"] == first["id"] and r["event"] == "route_returned")
    route["monotonic_ns"] = first_finish["monotonic_ns"] + 100_000
    next(c for c in clients if c["id"] == first["id"])["terminal_monotonic"] = (route["monotonic_ns"] + 100_000) / 1e9
    if distinct_pid:
        moved = [dict(r, pid=3) for r in workers if r["id"] == second["id"]]
        workers = [r for r in workers if r["id"] != second["id"]]
        write(output / "worker-3.jsonl", moved)
    rows.sort(key=lambda r: r["monotonic_ns"])
    workers.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", workers)
    write(output / "requests.jsonl", clients)
    add_guard_trace(complete_evidence)
    result = summary(output, trace, timing, 1, mode="protected", slots=2)
    if distinct_pid:
        assert result["invalid_reasons"] == []
        over_budget = summary(output, trace, timing, 1, mode="protected", slots=1)
        assert "observed_global_worker_overlap_exceeds_slots" in over_budget["invalid_reasons"]
        assert over_budget["execution_observations"]["observed_peak_concurrent_worker_invocations_all_phases"] == 2
    else:
        assert f"overlapping_synchronous_worker_invocations:worker-2.jsonl:{second['id']}" in result["invalid_reasons"]


@pytest.mark.parametrize("delta,policy_off,valid", [(-.000001, False, True), (0., False, False),
                                                   (.102, False, False), (.102, True, True)])
def test_queued_reservation_decision_exact_queue_deadline_boundary(complete_evidence, delta, policy_off, valid):
    output, trace, timing, clients, _, workers, write = complete_evidence
    rows = add_instrumentation(complete_evidence, "bounded")
    previous, target = [a.id for a in trace if a.kind == "compute"][-2:]
    def event(rid, kind):
        return next(r for r in rows + workers if r["id"] == rid and r["event"] == kind)
    admit = event(target, "admitted")
    decision = admit["queue_deadline"] + delta
    ns = round(decision * 1e9)
    admit.pop("immediate")
    admit.update(active=1, waiting=1)
    # Keep the previous slot busy until just before the queued reservation.
    for kind, offset in (("finished", -500_000), ("backend_returned", -400_000),
                         ("released", -300_000), ("caller_result", -200_000), ("route_returned", 400_000)):
        e = event(previous, kind)
        e["monotonic_ns"] = ns + offset
        if kind in ("released", "caller_result"):
            e["waiting"] = 1
        if kind == "caller_result":
            e["decision_monotonic"] = (e["monotonic_ns"] - 1_000) / 1e9
    for kind, offset in (("reserved", 100_000), ("submitted", 200_000), ("started", 500_000),
                         ("finished", 1_500_000), ("backend_returned", 1_600_000), ("released", 1_700_000),
                         ("caller_result", 1_800_000), ("route_returned", 1_900_000)):
        e = event(target, kind)
        e["monotonic_ns"] = ns + offset
        if kind == "reserved":
            e["decision_monotonic"] = decision
        if kind == "caller_result":
            e["decision_monotonic"] = (e["monotonic_ns"] - 1_000) / 1e9
    for rid in (previous, target):
        next(c for c in clients if c["id"] == rid)["terminal_monotonic"] = (event(rid, "route_returned")["monotonic_ns"] + 100_000) / 1e9
    if policy_off:
        for row in rows:
            if row["event"] == "admitted":
                row["queue_deadline"] = row["response_deadline"] = None
    next(r for r in rows if r["event"] == "closed")["monotonic_ns"] = ns + 10_000_000
    rows.sort(key=lambda r: r["monotonic_ns"])
    workers.sort(key=lambda r: r["monotonic_ns"])
    write(output / "server.jsonl", rows)
    write(output / "worker-2.jsonl", workers)
    write(output / "requests.jsonl", clients)
    result = summary(output, trace, timing, 1, mode="bounded", policy_off=policy_off)
    if valid:
        assert result["invalid_reasons"] == []
    else:
        assert f"comparator_queued_reservation_at_or_after_queue_deadline:{target}" in result["invalid_reasons"]


@pytest.mark.parametrize("mutation", ["missing_client", "duplicate_client", "wrong_worker_checksum"])
def test_protected_trace_metrics_require_valid_independent_execution_records(complete_evidence, mutation):
    output, trace, timing, clients, _, workers, write = complete_evidence
    add_guard_trace(complete_evidence)
    target = next(a for a in trace if a.kind == "compute")
    if mutation == "missing_client":
        write(output / "requests.jsonl", [r for r in clients if r["id"] != target.id])
    elif mutation == "duplicate_client":
        append_json(output / "requests.jsonl", next(r for r in clients if r["id"] == target.id))
    else:
        next(r for r in workers if r["id"] == target.id and r["event"] == "finished")["checksum"] += 1
        write(output / "worker-2.jsonl", workers)
    result = summary(output, trace, timing, 1, mode="protected")
    guard_trace = result["guard_trace"]
    assert not guard_trace["valid"]
    assert guard_trace["measurement_attempt_counts"] is None
    assert guard_trace["measurement_latency_distributions"] is None
