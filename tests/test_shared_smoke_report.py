"""Synthetic local evidence reducer tests; no traffic or runtime mutations."""
from __future__ import annotations

from dataclasses import asdict
import hashlib
import json

import pytest

from benchmarks import guard_trace, calibrate, shared_coordinator, shared_load, shared_matrix, shared_smoke_report as report
from pycompute_guard._coordinator_trace import LaneTraceChange, LaneTraceState, TraceOutcome, TransactionTrace
from pycompute_guard._shared_trace import _SharedClientEvent


def write(path, value):
    path.write_bytes(shared_matrix.json_bytes(value))


def raw(path, rows):
    path.write_text("".join(json.dumps(r, allow_nan=False) + "\n" for r in rows))


def read(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def fixture(tmp_path, disconnect=False):
    trace_dir, mode_dir = tmp_path / "trace", tmp_path / "mode-1"
    manifest = shared_load.freeze_trace(trace_dir, warmup=0., duration=1., seed=1, distribution="equal",
                                       cap=64, smoke=shared_load.SmokeInputs(10., 20),
                                       abandon_after=.01 if disconnect else None)
    arrivals, _ = shared_load.load_trace(trace_dir)
    mode_dir.mkdir()
    load = mode_dir / "load"
    load.mkdir()
    procs = {}
    digest, settings = manifest["trace_sha256"], manifest["settings"]
    all_rows = []
    endpoints = {}
    for i, project in enumerate(shared_matrix.PROJECTS):
        path = mode_dir / project
        path.mkdir()
        pid, worker, port = 100+i, 200+i, 8000+i
        procs[project] = {"pid": pid, "launch_monotonic": 90., "ready_monotonic": 95.,
                          "stop_requested_monotonic": 103., "exit_observed_monotonic": 104.,
                          "requested_sigterm_shutdown": True, "returncode": 0, "final_group_state": "gone",
                          "process_group_gone_observed": True, "forced_group_cleanup": False, "port": port}
        endpoints[project] = f"http://127.0.0.1:{port}"
        (path / "port").write_text(str(port))
        selected = [a for a in arrivals if a.project == project]
        compute = [a for a in selected if a.kind == "compute"]
        write(path / "server-settings.json", {"schema_version": 1, "mode": 1, "project": project,
            "trace_sha256": digest, "slots": 1, "server_workers": 1, "queue": None, "guard": False,
            "shared": False, "reference_certified": False, "project_compute_count": len(compute),
            "project_light_count": len(selected)-len(compute), "policy_off": False,
            "queue_timeout": None, "response_timeout": None})
        write(path / "direct-resource-inspection.json", {"budget": {"max_workers": 1, "max_queue": 0}})
        events = [{"event": "ready", "id": "server", "pid": pid, "monotonic_ns": 95*10**9}]
        workers = []
        for a in selected:
            sent = 100. + a.offset + .0001
            late = disconnect and a.abandon_after is not None
            terminal = sent + (.0101 if late else .004)
            all_rows.append({**asdict(a), "planned_monotonic": 100.+a.offset,
                             "actual_send_monotonic": sent, "terminal_monotonic": terminal,
                             "outcome": "disconnect" if late else "correct_success",
                             "status": None if late else 200, "observed_checksum": None if late else a.expected})
            if a.kind == "light":
                continue
            stamp = int(sent*1e9)
            fields = {"iterations": a.iterations, "operand": a.operand, "payload_size": a.payload_size,
                      "payload_sha256": hashlib.sha256(b"\x07"*a.payload_size).hexdigest()}

            def event(kind, delta, proc, **extra):
                return {"event": kind, "id": a.id, "pid": proc, "monotonic_ns": stamp+delta, **extra}

            events.extend((event("route_entered", 100, pid, **fields), event("submitted", 200, pid, retained=1)))
            workers.extend((event("started", 300, worker, **fields),
                            event("finished", 20_000_000 if late else 1000, worker, checksum=a.expected, workload_cpu_ns=500)))
            events.extend((event("backend_returned", 20_000_100 if late else 1200, pid, retained=0, error=None),
                           event("route_returned", 20_000_200 if late else 1400, pid, checksum=a.expected)))
        events.append({"event": "closed", "id": "server", "pid": pid, "monotonic_ns": 103*10**9})
        raw(path / "server.jsonl", events)
        raw(path / f"worker-{worker}.jsonl", workers)
    write(mode_dir / "lifecycle.json", {"schema_version": 1, "mode": 1, "trace_sha256": digest,
                                       "issues": [], "same_host_monotonic": True, "processes": procs})
    write(load / "manifest.json", {"schema_version": 1, "reference_certified": False, "trace_sha256": digest,
        "settings": settings, "connection_capacity_per_origin": settings["cap"],
        "common_outstanding_cap": settings["cap"], "endpoints": endpoints})
    raw(load / "requests.jsonl", all_rows)
    refresh_client(load)
    return mode_dir, trace_dir


def refresh_client(load):
    rows = read(load / "requests.jsonl")
    write(load / "summary.json", {"reference_certified": False, "valid_client_observation": True,
        "invalid_reasons": [], "origin_monotonic": 100., "measurement_start": 100., "measurement_end": 101.,
        "all_arrivals": shared_load._summarize(rows), "measured": shared_load._summarize(rows),
        "generator_cpu_seconds": .1, "generator_observed_wall_seconds": 1.3,
        "generator_isolation_verified": False, "peak_outstanding_plus_unresolved": 4,
        "safety_credit_unresolved_at_client_end": sum(r["kind"] == "compute" and r["outcome"] in report.UNSUCCESSFUL_TRANSPORT
                                                       for r in rows)})
    calibrate.hash_evidence(load)


def test_independent_counts_and_late_completion(tmp_path):
    mode_dir, trace_dir = fixture(tmp_path, disconnect=True)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"], result["invalid_reasons"]
    assert result["reference_certified"] is False
    primary = [v["primary"] for v in result["per_project_class"]["measure"].values()]
    assert sum(p["offered"] for p in primary) == 10
    assert sum(p["outcomes"].get("disconnect", 0) for p in primary) == 1
    assert sum(p["worker_finished"] for p in primary) == 10
    assert sum(p["finished_without_client_success"] for p in primary) == 1
    assert sum(p["finished_after_client_terminal"] for p in primary) == 1
    assert sum(p["successful_actual_send_ms"]["n"] for p in primary) == 9
    assert result["global_execution"]["observed_worker_intervals"] == 10


@pytest.mark.parametrize("mutation", ["client_duplicate", "client_wrong_project", "checksum", "missing_finish",
                                       "cross_project_worker", "worker_input", "unconfirmed_drain", "trace_hash",
                                       "extra_route", "fake_rejection"])
def test_reject_corrupt_evidence(tmp_path, mutation):
    mode_dir, trace_dir = fixture(tmp_path)
    project = mode_dir / "project-a"
    client = mode_dir / "load" / "requests.jsonl"
    workers = next(project.glob("worker-*.jsonl"))
    if mutation.startswith("client") or mutation == "fake_rejection":
        rows = read(client)
        if mutation == "client_duplicate":
            rows.append(rows[0])
        elif mutation == "client_wrong_project":
            rows[0]["project"] = "other-project"
        else:
            row = next(r for r in rows if r["kind"] == "compute")
            row.update(outcome="queue_timeout", status=503, observed_checksum=None)
        raw(client, rows)
        refresh_client(client.parent)
    elif mutation == "unconfirmed_drain":
        life = json.loads((mode_dir / "lifecycle.json").read_text())
        life["processes"]["project-a"]["process_group_gone_observed"] = False
        write(mode_dir / "lifecycle.json", life)
    elif mutation == "trace_hash":
        (trace_dir / "trace.json").write_text("[]")
    elif mutation == "extra_route":
        rows = read(project / "server.jsonl")
        rows.insert(2, rows[1])
        raw(project / "server.jsonl", rows)
    else:
        rows = read(workers)
        if mutation == "checksum":
            rows[1]["checksum"] += 1
        elif mutation == "missing_finish":
            rows.pop()
        elif mutation == "cross_project_worker":
            rows[0]["id"] = "measurecompute-999"
        else:
            rows[0]["payload_sha256"] = "0"*64
        raw(workers, rows)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"] is False
    assert result["invalid_reasons"]


@pytest.mark.parametrize("field,mutation", [
    ("actual_send_monotonic", "early"),
    ("actual_send_monotonic", "after_terminal"),
    ("actual_send_monotonic", "negative"),
    ("actual_send_monotonic", "boolean"),
    ("planned_monotonic", "early"),
    ("terminal_monotonic", "early"),
])
def test_reject_client_clock_order(tmp_path, field, mutation):
    mode_dir, trace_dir = fixture(tmp_path)
    path = mode_dir / "load" / "requests.jsonl"
    rows = read(path)
    row = next(r for r in rows if r["kind"] == "light")
    row[field] = {
        "early": row["planned_monotonic"] - .00005,
        "after_terminal": row["terminal_monotonic"] + .00005,
        "negative": -1.,
        "boolean": True,
    }[mutation]
    raw(path, rows)
    refresh_client(path.parent)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"] is False
    assert result["invalid_reasons"] == ["client:client_clock_order"]


def test_independent_clocks_do_not_imply_cross_process_overlap(tmp_path):
    mode_dir, trace_dir = fixture(tmp_path)
    life = json.loads((mode_dir / "lifecycle.json").read_text())
    life["same_host_monotonic"] = False
    write(mode_dir / "lifecycle.json", life)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"], result["invalid_reasons"]
    assert result["global_execution"]["peak_actual_workers"] is None
    assert result["global_execution"]["observed_worker_intervals"] == 10


def test_atomic_global_grant_bound_and_coordinator_decode(tmp_path):
    slots = {"project-a": "a", "project-b": "b", "project-c": "c"}
    initial = LaneTraceState(0, 0, "INITIAL", False, None)
    granted = LaneTraceState(1, 1, "GRANTED", False, None)
    settled = LaneTraceState(1, 1, "SETTLED", False, None)

    def delta(project, before, after):
        return LaneTraceChange(slots[project], project, 1, before, after)

    def txn(seq, *changes):
        return TransactionTrace(seq, "TICK", None, None, None, None, None, None,
                                seq*10, seq*10+1, TraceOutcome.COMMITTED, changes)
    events = [txn(1, delta("project-a", initial, granted)),
              txn(2, delta("project-a", granted, settled), delta("project-b", initial, granted)),
              txn(3, delta("project-b", granted, settled), delta("project-c", initial, granted)),
              txn(4, delta("project-c", granted, settled))]
    write(tmp_path / shared_coordinator.METADATA, {"schema_version": 1, "status": "complete", "issues": [],
          "reference_claim": False, "service_joined": True, "service_succeeded": True,
          "ready_observed": True, "stop_requested": True, "dropped": 0, "collection_finalized": True, "written_events": 4})
    raw(tmp_path / shared_coordinator.RAW, [shared_coordinator._event_row(e) for e in events])
    batch = report._coordinator_batch(tmp_path)
    assert report._coordinator_bound(batch, slots)["peak_committed_grants"] == 1
    events[1] = txn(2, delta("project-b", initial, granted))
    raw(tmp_path / shared_coordinator.RAW, [shared_coordinator._event_row(e) for e in events])
    with pytest.raises(ValueError, match="global_G1_commit_bound"):
        report._coordinator_bound(report._coordinator_batch(tmp_path), slots)


def test_abandonment_before_route_never_invents_worker(tmp_path):
    mode_dir, trace_dir = fixture(tmp_path, disconnect=True)
    rows = read(mode_dir / "load" / "requests.jsonl")
    abandoned = next(r for r in rows if r["outcome"] == "disconnect")
    directory = mode_dir / abandoned["project"]
    for raw_path in [directory / "server.jsonl", *directory.glob("worker-*.jsonl")]:
        raw(raw_path, [r for r in read(raw_path) if r["id"] != abandoned["id"]])
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"], result["invalid_reasons"]
    observed = result["projects"][abandoned["project"]]["compute"][abandoned["id"]]
    assert observed["route_entered"] is False
    assert observed["worker_started"] is False
    assert observed["worker_finished"] is False
    assert observed["worker_duration_ms"] is None
    assert result["global_execution"]["observed_worker_intervals"] == 9


@pytest.mark.parametrize("mutation,reason", [
    ("generic_rejection", "unavailable_client_rejection"),
    ("light_queue_timeout", "unavailable_client_rejection"),
    ("error_object", "unexpected_client_error"),
    ("client_window_after_stop", "client_outside_lifecycle"),
    ("server_close_after_exit", "server_close_outside_lifecycle"),
    ("worker_cpu", "implausible_workload_cpu"),
    ("generator_cpu", "invalid_generator_cpu"),
    ("generator_peak", "invalid_generator_credits"),
    ("generator_underreported_peak", "invalid_generator_credits"),
    ("generator_unresolved_credit", "invalid_generator_credits"),
    ("life_schema_bool", "incomplete_lifecycle"),
    ("life_mode_bool", "incomplete_lifecycle"),
    ("client_schema_bool", "client_manifest_mismatch"),
    ("server_schema_bool", "server_settings_mismatch"),
    ("server_mode_bool", "server_settings_mismatch"),
    ("frozen_schema_bool", "invalid_schema_version"),
])
def test_inconsistent_claims_fail(tmp_path, mutation, reason):
    mode_dir, trace_dir = fixture(tmp_path)
    project = mode_dir / "project-a"
    load = mode_dir / "load"
    if mutation in ("generic_rejection", "light_queue_timeout", "error_object"):
        path = load / "requests.jsonl"
        rows = read(path)
        row = next(r for r in rows if r["kind"] == ("light" if mutation == "light_queue_timeout" else "compute"))
        if mutation == "error_object":
            row["error"] = {"bad": "unexpected"}
        else:
            row.update(outcome="server_rejection" if mutation == "generic_rejection" else "queue_timeout",
                       status=503, observed_checksum=None)
        raw(path, rows)
        refresh_client(load)
    elif mutation == "server_close_after_exit":
        path = project / "server.jsonl"
        rows = read(path)
        rows[-1]["monotonic_ns"] = 999*10**9
        raw(path, rows)
    elif mutation == "worker_cpu":
        path = next(project.glob("worker-*.jsonl"))
        rows = read(path)
        rows[1]["workload_cpu_ns"] = 10**25
        raw(path, rows)
    else:
        directory = load if mutation.startswith(("generator_", "client_schema_")) else (
            project if mutation.startswith("server_") else trace_dir if mutation.startswith("frozen_") else mode_dir)
        path = directory / ("summary.json" if mutation.startswith("generator_") else
            "manifest.json" if mutation.startswith(("client_schema_", "frozen_")) else
            "server-settings.json" if mutation.startswith("server_") else "lifecycle.json")
        value = json.loads(path.read_text())
        if mutation == "client_window_after_stop":
            for process in value["processes"].values():
                process.update(launch_monotonic=1000., ready_monotonic=1001.,
                               stop_requested_monotonic=1002., exit_observed_monotonic=1003.)
        elif mutation == "generator_cpu":
            value.update(generator_cpu_seconds=1000., generator_observed_wall_seconds=1.)
        elif mutation == "generator_peak":
            value["peak_outstanding_plus_unresolved"] = 10000
        elif mutation == "generator_underreported_peak":
            value["peak_outstanding_plus_unresolved"] = 0
        elif mutation == "generator_unresolved_credit":
            value["safety_credit_unresolved_at_client_end"] = 1
        else:
            value["schema_version" if "_schema_" in mutation else "mode"] = True
        write(path, value)
        if directory in (trace_dir, load):
            calibrate.hash_evidence(directory)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert not result["valid"]
    assert any(reason in issue for issue in result["invalid_reasons"]), result["invalid_reasons"]


def test_independent_clocks_still_require_parent_client_order(tmp_path):
    mode_dir, trace_dir = fixture(tmp_path)
    lifecycle = mode_dir / "lifecycle.json"
    life = json.loads(lifecycle.read_text())
    life["same_host_monotonic"] = False
    life["processes"]["project-a"].update(launch_monotonic=1000., ready_monotonic=1001.,
                                          stop_requested_monotonic=1002., exit_observed_monotonic=1003.)
    write(lifecycle, life)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert not result["valid"]
    assert result["invalid_reasons"] == ["client:client_outside_lifecycle"]


def test_independent_clock_offsets_not_compared(tmp_path):
    mode_dir, trace_dir = fixture(tmp_path)
    lifecycle = mode_dir / "lifecycle.json"
    life = json.loads(lifecycle.read_text())
    life["same_host_monotonic"] = False
    write(lifecycle, life)
    for i, project in enumerate(shared_matrix.PROJECTS):
        for j, path in enumerate((mode_dir / project / "server.jsonl", *list((mode_dir / project).glob("worker-*.jsonl")))):
            rows = read(path)
            for row in rows:
                row["monotonic_ns"] += (1+i+j)*1000*10**9
            raw(path, rows)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"], result["invalid_reasons"]
    assert result["global_execution"]["peak_actual_workers"] is None


def mode4_fixture(tmp_path):
    mode_dir, trace_dir = fixture(tmp_path)
    life_path = mode_dir / "lifecycle.json"
    life = json.loads(life_path.read_text())
    life["mode"] = 4
    write(life_path, life)
    for project in shared_matrix.PROJECTS:
        path = mode_dir / project
        setting_path = path / "server-settings.json"
        settings = json.loads(setting_path.read_text())
        settings.update(mode=4, guard=True, queue=2, queue_timeout=1., response_timeout=3.)
        write(setting_path, settings)
        write(path / "guard-resources.json", {"budget": {"max_workers": 1, "max_queue": 2}})
        events = [r for r in read(path / "server.jsonl") if r["event"] not in ("submitted", "backend_returned")]
        raw(path / "server.jsonl", events)
        workers = {r["id"]: r for r in read(next(path.glob("worker-*.jsonl"))) if r["event"] == "finished"}
        rows = []

        def add(event, t, active=0, pending=0, *, attempt=None, rid=None, anchor=None, reason=None,
                state="ready", lane=None, backend=None):
            rows.append(dict(sequence=len(rows)+1, time=t, event=event, reason=reason, state=state,
                             attempt=attempt, request_id=guard_trace.synthetic_id(rid) if rid else None,
                             waiting=0, active=active, pending=pending,
                             queue_deadline=anchor+1 if anchor is not None else None,
                             response_deadline=anchor+3 if anchor is not None else None,
                             lane_taken_at=lane, backend_at=backend))

        add("state", 94., state="starting")
        add("state", 94.5)
        for attempt, route in enumerate((e for e in events if e["event"] == "route_entered"), 1):
            rid = route["id"]
            start = route["monotonic_ns"]/1e9
            finish = workers[rid]["monotonic_ns"]/1e9
            anchor = start + 20e-9
            args = dict(attempt=attempt, rid=rid, anchor=anchor)
            add("admit_reserved", anchor, 1, 1, **args)
            add("dispatch", start+40e-9, 1, **args)
            add("handoff", start+60e-9, 1, attempt=attempt, rid=rid, lane=start+50e-9)
            add("submit_ack", start+80e-9, 1, reason="accepted", lane=start+50e-9, backend=start+70e-9, **args)
            add("backend_observed", finish+40e-9, 1, reason="success", backend=finish+20e-9, **args)
            add("retire", finish+60e-9, reason="backend_completion", **args)
            add("deliver", finish+80e-9, reason="success", **args)
        add("state", 103., state="closing")
        add("shutdown_proven", 103., state="closing")
        add("state", 103., state="closed")
        raw(path / guard_trace.RAW, rows)
        write(path / guard_trace.METADATA, {**guard_trace.settings(), "collection_finalized": True,
            "written_events": len(rows), "batches": 1, "dropped": 0})
    return mode_dir, trace_dir


@pytest.mark.parametrize("accounting_exists", [False, True])
def test_mode4_read_only_replay(tmp_path, accounting_exists):
    mode_dir, trace_dir = mode4_fixture(tmp_path)
    if accounting_exists:
        for p in shared_matrix.PROJECTS:
            # Any attempted write or reread of this derived output is an error.
            (mode_dir / p / guard_trace.ACCOUNTING).mkdir()
    before = {p: p.read_bytes() for p in mode_dir.rglob("*") if p.is_file()}
    result = report.validate_mode(mode_dir, trace_dir, 4)
    assert result["valid"], result["invalid_reasons"]
    assert sum(row["admitted"] for project in result["projects"].values() for row in project["compute"].values()) == 10
    assert {p: p.read_bytes() for p in mode_dir.rglob("*") if p.is_file()} == before


def test_mode4_malformed_evidence_is_invalid_without_derived_artifacts(tmp_path):
    mode_dir, trace_dir = mode4_fixture(tmp_path)
    project = mode_dir / "project-a"
    (project / guard_trace.RAW).write_text('{"event":{}}\n')
    result = report.validate_mode(mode_dir, trace_dir, 4)
    assert result["valid"] is False
    assert result["invalid_reasons"]
    assert not list(mode_dir.rglob(guard_trace.ACCOUNTING))


@pytest.mark.parametrize("mutation,reason", [
    ("none", None),
    ("missing_all_route_and_worker", "client_checksum_without_route_return"),
    ("missing_worker", "route_checksum_mismatch"),
    ("computed_after_client_terminal", "client_before_route_terminal"),
])
def test_disconnected_client_with_checksum_requires_completed_response(tmp_path, mutation, reason):
    mode_dir, trace_dir = fixture(tmp_path, disconnect=True)
    load = mode_dir / "load"
    rows = read(load / "requests.jsonl")
    abandoned = next(r for r in rows if r["outcome"] == "disconnect")
    directory = mode_dir / abandoned["project"]
    rid = abandoned["id"]
    server_path = directory / "server.jsonl"
    worker_path = next(directory.glob("worker-*.jsonl"))
    server_rows = read(server_path)
    returned = next(r for r in server_rows if r["id"] == rid and r["event"] == "route_returned")

    # A fully read 200 response can subsequently become a disconnect if the
    # deadline expires. Preserve the checksum exactly as the generator does.
    abandoned["observed_checksum"] = abandoned["expected"]
    if mutation != "computed_after_client_terminal":
        abandoned["terminal_monotonic"] = returned["monotonic_ns"]/1e9 + .001
    raw(load / "requests.jsonl", rows)
    refresh_client(load)
    if mutation == "missing_all_route_and_worker":
        raw(server_path, [r for r in server_rows if r["id"] != rid])
    if mutation in ("missing_all_route_and_worker", "missing_worker"):
        raw(worker_path, [r for r in read(worker_path) if r["id"] != rid])
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"] is (reason is None), result["invalid_reasons"]
    if reason:
        assert result["invalid_reasons"] == [f"{abandoned['project']}:{reason}"]
    else:
        observed = result["projects"][abandoned["project"]]["compute"][rid]
        assert observed["worker_finished"] and observed["route_returned"]
        assert observed["finished_without_client_success"]
        assert not observed["finished_after_client_terminal"]


@pytest.mark.parametrize("same_clock", [True, False])
@pytest.mark.parametrize("equal_stamps", [True, False])
def test_direct_route_return_must_follow_backend_callback(tmp_path, same_clock, equal_stamps):
    mode_dir, trace_dir = fixture(tmp_path)
    lifecycle = mode_dir / "lifecycle.json"
    life = json.loads(lifecycle.read_text())
    life["same_host_monotonic"] = same_clock
    write(lifecycle, life)
    path = mode_dir / "project-a" / "server.jsonl"
    rows = read(path)
    retired_index = next(i for i, r in enumerate(rows) if r["event"] == "backend_returned")
    retired, returned = rows[retired_index:retired_index+2]
    assert returned["event"] == "route_returned" and retired["id"] == returned["id"]
    returned["monotonic_ns"], retired["monotonic_ns"] = (
        retired["monotonic_ns"], retired["monotonic_ns"] if equal_stamps else returned["monotonic_ns"])
    rows[retired_index:retired_index+2] = [returned, retired]
    raw(path, rows)
    result = report.validate_mode(mode_dir, trace_dir, 1)
    assert result["valid"] is False
    assert result["invalid_reasons"] == ["project-a:direct_route_before_backend_return"]



@pytest.mark.parametrize("terminal_kind,owner_events,terminal_at,expected", [
    ("route_returned", [("admit", 101., "ordinary"), ("deliver", 102., "success"),
                        ("caller_resumed", 103., "success"), ("claim_release", 105., "ledger_ack")], 104., None),
    ("route_returned", [("admit", 99., "ordinary"), ("deliver", 102., "success"),
                        ("caller_resumed", 103., "success")], 104., "shared_attempt_before_route_entry"),
    ("route_returned", [("admit", 101., "ordinary"), ("deliver", 102., "success"),
                        ("caller_resumed", 103., "success")], 101.9, "shared_route_terminal_before_decision"),
    ("route_returned", [("admit", 101., "ordinary"), ("deliver", 102., "success"),
                        ("caller_resumed", 103., "success")], 102.9, "shared_route_terminal_before_caller_resumed"),
    ("route_error", [("reject", 102., "overloaded")], 101.9, "shared_route_terminal_before_decision"),
    ("route_error", [("reject", 102., "overloaded")], 102.1, None),
    ("route_error", [("admit", 101., "ordinary"), ("deliver", 102., "overloaded"),
                     ("caller_resumed", 103., "overloaded"), ("claim_release", 105., "ledger_ack")], 104., None),
    ("route_cancelled", [("admit", 101., "ordinary"), ("abandon", 101.9, "cancelled"),
                         ("deliver", 102., "cancelled"), ("caller_resumed", 103., "cancelled"),
                         ("backend_observed", 105., "success"), ("local_proof", 106., "RETIRED"),
                         ("claim_release", 107., "ledger_ack")], 104., None),
    ("route_cancelled", [("admit", 101., "ordinary"), ("deliver", 102., "success"),
                         ("abandon", 102.5, "already_delivered"), ("caller_resumed", 103., "cancelled")],
     102.9, "shared_route_terminal_before_caller_resumed"),
    ("route_cancelled", [("admit", 101., "ordinary"), ("deliver", 102., "success"),
                         ("caller_resumed", 103., "success")], 104., None),
    ("route_cancelled", [("reject", 102., "overloaded")], 104., None),
    ("route_returned", [("admit", 101., "ordinary"), ("deliver", 102., "success"),
                        ("abandon", 102.5, "already_delivered"), ("caller_resumed", 103., "cancelled")],
     104., "shared_route_without_success"),
])
def test_shared_owner_and_route_same_process_boundaries(terminal_kind, owner_events, terminal_at, expected):
    # Owner and route are the same clock even when a cross-process clock
    # correlation is unavailable. Late owner cleanup remains valid.
    rows = {kind: _SharedClientEvent(
        i, stamp, 1, 0, kind, reason, "ready", 0, 0, 0, "slot-a", 1,
        None, None, None, None, None, None, None, None, None, None, None)
        for i, (kind, stamp, reason) in enumerate(owner_events, 1)}
    route = {"route_entered": {"monotonic_ns": 100*10**9},
             terminal_kind: {"monotonic_ns": round(terminal_at*1e9), "code": "overloaded"}}
    if expected is None:
        report._correlate_shared_route(route, rows)
    else:
        with pytest.raises(ValueError, match="^" + expected + "$"):
            report._correlate_shared_route(route, rows)
