"""Offline evidence reduction for bounded, owned local three-project smoke.

Raw observations, not performance acceptance, OS envelope verification or
reference certification. No service lifecycle, ledger writes or traffic here.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import asdict
import hashlib
import json
from pathlib import Path
from typing import Any, Callable

from benchmarks import guard_trace, inputs, shared_coordinator, shared_load, shared_matrix, shared_trace_collector
from benchmarks.run import (BACKEND_EVENTS, CLOCK_TOLERANCE, OUTCOMES, ROUTE_EVENTS,
                            distribution, nonnegative_number, plausible_workload_cpu, valid_event)
from benchmarks.shared_trace_report import ClientTraceBatch, CoordinatorTraceBatch, summarize_shared_traces
from pycompute_guard._coordinator_trace import (
    GrantTrace, LaneTraceChange, LaneTraceState, TraceOutcome, TransactionTrace, WeightedTransactionTrace,
)
from pycompute_guard._shared_trace import _SharedClientEvent

PROJECTS = shared_matrix.PROJECTS
UNSUCCESSFUL_TRANSPORT = {"disconnect", "client_timeout"}
REJECTIONS = {"overload_rejection": "overloaded", "queue_timeout": "queue_timeout",
              "response_timeout": "response_timeout"}


class _EvidenceError(ValueError):
    """A fixed invariant category, safe to publish."""


def _require(cond: bool, reason: str) -> None:
    if not cond:
        raise _EvidenceError(reason)


def _rows(path: Path) -> list[dict[str, Any]]:
    rows = []
    with path.open("rb") as stream:
        for line in stream:
            row = json.loads(line, object_pairs_hook=inputs._object)
            _require(line.endswith(b"\n") and type(row) is dict, "malformed_stream")
            rows.append(row)
    return rows


def _eq(a: Any, b: Any) -> bool:
    # JSON equality must not equate booleans to numerical fields.
    if type(a) is not type(b):
        return False
    if type(a) is dict:
        return a.keys() == b.keys() and all(_eq(a[k], b[k]) for k in a)
    if type(a) is list:
        return len(a) == len(b) and all(_eq(x, y) for x, y in zip(a, b, strict=True))
    return a == b


def _peak(intervals: list[tuple[int, int]]) -> int | None:
    if not intervals:
        return None
    points = [(start, 1) for start, finish in intervals if start < finish]
    points += [(finish, -1) for start, finish in intervals if start < finish]
    current = peak = 0
    # Adjacent half-open intervals do not overlap.
    for _, delta in sorted(points):
        current += delta
        peak = max(peak, current)
    return peak or 1


def _lifecycle(directory: Path, digest: str, mode: int) -> tuple[dict[str, Any], bool]:
    life = inputs.read_json(directory / "lifecycle.json")
    _require(_eq(life["schema_version"], 1) and _eq(life["mode"], mode)
             and life["trace_sha256"] == digest and life["issues"] == [], "incomplete_lifecycle")
    processes = life["processes"]
    expected = {*PROJECTS, *(("coordinator",) if mode == 5 else ())}
    _require(set(processes) == expected, "process_set")
    pids = set()
    ports = set()
    for project, proc in processes.items():
        pid = proc["pid"]
        _require(type(pid) is int and pid > 0 and pid not in pids, "process_pid")
        pids.add(pid)
        marks = [proc[k] for k in ("launch_monotonic", "ready_monotonic", "stop_requested_monotonic",
                                   "exit_observed_monotonic")]
        _require(all(nonnegative_number(x) for x in marks) and marks == sorted(marks)
                 and proc["requested_sigterm_shutdown"] is True and
                 type(proc["returncode"]) is int and proc["returncode"] in ((0, -15) if project in PROJECTS else (0,)) and
                 proc["final_group_state"] == "gone" and proc["process_group_gone_observed"] is True
                 and proc["forced_group_cleanup"] is False, "unconfirmed_process_drain")
        if project in PROJECTS:
            port = proc["port"]
            _require(type(port) is int and 1 <= port <= 65535 and port not in ports, "process_port")
            ports.add(port)
            _require((directory / project / "port").read_text().strip() == str(port), "process_port_mismatch")
    _require(type(life["same_host_monotonic"]) is bool, "invalid_clock_disclosure")
    if mode == 5:
        coordinator = processes["coordinator"]
        _require(all(coordinator["ready_monotonic"] <= processes[p]["launch_monotonic"]
                     and processes[p]["exit_observed_monotonic"] <= coordinator["stop_requested_monotonic"]
                     for p in PROJECTS), "coordinator_lifecycle_order")
    return processes, life["same_host_monotonic"]


def _client(directory: Path, arrivals: list[shared_load.ProjectArrival],
            manifest: dict[str, Any], processes: dict[str, Any], mode: int) -> dict[str, dict[str, Any]]:
    inputs.verify_index(directory)
    load = inputs.read_json(directory / "manifest.json")
    summary = inputs.read_json(directory / "summary.json")
    settings = manifest["settings"]
    _require(_eq(load["schema_version"], 1) and load["reference_certified"] is False
             and load["trace_sha256"] == manifest["trace_sha256"] and _eq(load["settings"], settings)
             and _eq(load["connection_capacity_per_origin"], settings["cap"])
             and _eq(load["common_outstanding_cap"], settings["cap"]),
             "client_manifest_mismatch")
    _require(shared_load.validate_endpoints(load["endpoints"]) ==
             {p: f"http://127.0.0.1:{processes[p]['port']}" for p in PROJECTS}, "client_routing_mismatch")
    origin = summary["origin_monotonic"]
    _require(nonnegative_number(origin) and summary["measurement_start"] == origin + settings["warmup"]
             and summary["measurement_end"] == origin + settings["warmup"] + settings["duration"],
             "client_window_mismatch")
    expected = {a.id: asdict(a) for a in arrivals}
    observed = {}
    for row in _rows(directory / "requests.jsonl"):
        rid = row["id"]
        _require(rid in expected and rid not in observed, "missing_duplicate_or_foreign_client_id")
        _require(set(row) in (set(expected[rid]) | {"planned_monotonic", "actual_send_monotonic",
                                                    "terminal_monotonic", "status", "observed_checksum", "outcome"},
                              set(expected[rid]) | {"planned_monotonic", "actual_send_monotonic", "terminal_monotonic",
                                                    "status", "observed_checksum", "outcome", "error"})
                 and all(_eq(row[k], v) for k, v in expected[rid].items()), "client_frozen_input_mismatch")
        planned, sent, terminal = (row[k] for k in ("planned_monotonic", "actual_send_monotonic", "terminal_monotonic"))
        _require(all(nonnegative_number(t) for t in (planned, terminal)) and
                 abs(planned - (origin + row["offset"])) < 1e-6 and terminal >= planned and
                 (sent is None or nonnegative_number(sent) and planned <= sent <= terminal),
                 "client_clock_order")
        outcome, status, checksum = (row[k] for k in ("outcome", "status", "observed_checksum"))
        _require(outcome in OUTCOMES and outcome not in {"incorrect_result", "other_error", "unsent_safety_cap"}
                 and sent is not None and sent < summary["measurement_end"], "invalid_client_outcome")
        # The owned fixtures never configure Uvicorn concurrency throttling.
        # The light path bypasses the guard; direct compute has no guard policy.
        _require(outcome != "server_rejection" and
                 (outcome not in REJECTIONS or mode >= 4 and row["kind"] == "compute"),
                 "unavailable_client_rejection")
        # The generator records error only for unsent or other_error, neither
        # of which can yield valid evidence.
        _require("error" not in row, "unexpected_client_error")
        deadline = row["abandon_after"] if row["abandon_after"] is not None else shared_load.DEADLINE
        if outcome == "correct_success":
            _require(type(status) is int and status == 200 and terminal - sent < deadline
                     and _eq(checksum, row["expected"]), "invalid_correct_success")
        elif outcome in UNSUCCESSFUL_TRANSPORT:
            _require((outcome == "disconnect") == (row["abandon_after"] is not None) and status is None
                     and terminal >= sent + deadline - 1e-6 and
                     (checksum is None or _eq(checksum, row["expected"])), "invalid_client_timeout")
        else:
            _require(type(status) is int and status == 503 and checksum is None, "invalid_rejection")
        observed[rid] = row
    _require(set(observed) == set(expected), "missing_client_records")
    rows = list(observed.values())
    measured = [r for r in rows if r["phase"] == "measure"]
    _require(summary["reference_certified"] is False and summary["valid_client_observation"] is True
             and summary["invalid_reasons"] == [], "invalid_client_observation")
    # Recompute the raw denominator, not the claimed outcome counts.
    for key, actual in (("all_arrivals", rows), ("measured", measured)):
        _require(_eq(summary[key], shared_load._summarize(actual)), "client_summary_mismatch")
    # Parent lifecycle and the default asyncio generator execute in the
    # same process. This comparison is valid even when worker/server clocks
    # cannot be correlated across process boundaries.
    cpu, elapsed = summary["generator_cpu_seconds"], summary["generator_observed_wall_seconds"]
    end = origin - .25 + elapsed
    _require(nonnegative_number(cpu) and nonnegative_number(elapsed) and elapsed > 0
             and cpu / elapsed < .9 and summary["generator_isolation_verified"] is False,
             "invalid_generator_cpu")
    _require(end + CLOCK_TOLERANCE >= max(summary["measurement_end"], *(r["terminal_monotonic"] for r in rows))
             and all(p["ready_monotonic"] <= origin - .25 + CLOCK_TOLERANCE
                     and end <= p["stop_requested_monotonic"] + CLOCK_TOLERANCE
                     for p in processes.values()), "client_outside_lifecycle")
    unresolved = {r["id"] for r in rows if r["kind"] == "compute" and r["outcome"] in UNSUCCESSFUL_TRANSPORT}
    # Pending + unresolved credits cannot be recovered exactly: tasks may be
    # scheduled before actual_send and reaped after terminal. Their observed
    # operation intervals and retained safety credits do give a lower bound.
    lower_bound = _peak([(r["actual_send_monotonic"], end if r["id"] in unresolved else r["terminal_monotonic"])
                         for r in rows]) or 0
    peak = summary["peak_outstanding_plus_unresolved"]
    _require(_eq(summary["safety_credit_unresolved_at_client_end"], len(unresolved))
             and type(peak) is int and max(lower_bound, len(unresolved)) <= peak <= min(len(rows), settings["cap"]),
             "invalid_generator_credits")
    for kind in ("compute", "light"):
        miss_fraction = shared_load._summarize([r for r in measured if r["kind"] == kind])["planned_miss_fraction"]
        _require(miss_fraction is None or miss_fraction <= .01, "generator_misses")
    return observed


def _project(directory: Path, project: str, mode: int, arrivals: list[shared_load.ProjectArrival],
             digest: str, proc: dict[str, Any], clients: dict[str, dict[str, Any]], same_clock: bool
             ) -> tuple[dict[str, Any], dict[str, list[dict[str, Any]]], list[tuple[int, int]]]:
    expected = {a.id: a for a in arrivals if a.kind == "compute"}
    settings = inputs.read_json(directory / "server-settings.json")
    _require(_eq(settings["schema_version"], 1) and _eq(settings["mode"], mode) and settings["project"] == project
             and settings["trace_sha256"] == digest and _eq(settings["slots"], 1) and _eq(settings["server_workers"], 1)
             and _eq(settings["queue"], None if mode == 1 else 2) and settings["guard"] is (mode >= 4)
             and settings["shared"] is (mode == 5) and settings["reference_certified"] is False
             and _eq(settings["project_compute_count"], len(expected))
             and _eq(settings["project_light_count"], len(arrivals) - len(expected))
             and settings["policy_off"] is False and _eq(settings["queue_timeout"], None if mode == 1 else 1.)
             and _eq(settings["response_timeout"], None if mode == 1 else 3.), "server_settings_mismatch")
    budget = inputs.read_json(directory / ("guard-resources.json" if mode >= 4 else "direct-resource-inspection.json"))["budget"]
    _require(_eq(budget["max_workers"], 1) and _eq(budget["max_queue"], 0 if mode == 1 else 2), "local_budget_mismatch")
    routes: dict[str, list[dict[str, Any]]] = defaultdict(list)
    intervals = []
    lifecycle = []
    retained: set[str] = set()
    retained_peak = 0
    pids = set()
    server_rows = _rows(directory / "server.jsonl")
    prior = 0
    for row in server_rows:
        kind, rid, stamp = row["event"], row["id"], row["monotonic_ns"]
        _require(valid_event(row, directory / "server.jsonl") and row["pid"] == proc["pid"]
                 and prior <= stamp, "server_event_schema_or_clock")
        prior = stamp
        if kind in {"ready", "closed", "event_loop_lag"}:
            _require(rid in {"sample"} if kind == "event_loop_lag" else rid == "server", "server_marker")
            if kind != "event_loop_lag":
                lifecycle.append(kind)
                if same_clock:
                    seconds = stamp / 1e9
                    if kind == "ready":
                        _require(proc["launch_monotonic"] - CLOCK_TOLERANCE <= seconds
                                 <= proc["ready_monotonic"] + CLOCK_TOLERANCE, "server_ready_outside_lifecycle")
                    else:
                        _require(proc["stop_requested_monotonic"] - CLOCK_TOLERANCE <= seconds
                                 <= proc["exit_observed_monotonic"] + CLOCK_TOLERANCE, "server_close_outside_lifecycle")
            continue
        _require(lifecycle == ["ready"] and rid in expected and kind in ROUTE_EVENTS | (
            BACKEND_EVENTS if mode == 1 else set()), "foreign_or_unexpected_route")
        if kind == "submitted":
            _require(rid not in retained, "duplicate_submission")
            retained.add(rid)
        elif kind == "backend_returned":
            _require(rid in retained and row["error"] is None, "unresolved_backend")
            retained.remove(rid)
        if kind in BACKEND_EVENTS:
            _require(row["retained"] == len(retained), "backend_occupancy_mismatch")
        retained_peak = max(len(retained), retained_peak)
        routes[rid].append(row)
    _require(lifecycle == ["ready", "closed"] and not retained and
             server_rows[0]["event"] == "ready" and server_rows[-1]["event"] == "closed", "server_not_drained")
    for path in sorted(directory.glob("worker-*.jsonl")):
        pending = None
        prior = 0
        for row in _rows(path):
            kind, rid, stamp = row["event"], row["id"], row["monotonic_ns"]
            _require(valid_event(row, path) and row["pid"] != proc["pid"] and rid in expected
                     and prior <= stamp, "worker_event_schema_or_clock")
            prior = stamp
            if same_clock:
                _require(server_rows[0]["monotonic_ns"] <= stamp <= server_rows[-1]["monotonic_ns"],
                         "worker_outside_server_lifetime")
            pids.add(row["pid"])
            if kind == "started":
                _require(pending is None, "worker_reentrant")
                pending = row
            else:
                _require(pending is not None and pending["id"] == rid, "unmatched_worker_finish")
                _require(plausible_workload_cpu(pending, row), "implausible_workload_cpu")
                intervals.append((pending["monotonic_ns"], stamp))
                pending = None
            routes[rid].append(row)
        _require(pending is None, "worker_unresolved")
    _require(len(pids) <= 1 and (_peak(intervals) or 0) <= 1, "local_execution_bound")
    observations = {}
    for rid, a in expected.items():
        events = routes.get(rid, [])
        by = {e["event"]: e for e in events}
        _require(len(events) == len(by), "duplicate_route_or_work")
        enter, finished, started = (by.get(k) for k in ("route_entered", "finished", "started"))
        terminal = [by[k] for k in ("route_returned", "route_error", "route_cancelled") if k in by]
        _require(len(terminal) == int(enter is not None) and bool(started) == bool(finished)
                 and (enter is not None or not events), "incomplete_route_or_work")
        if enter:
            _require(enter["monotonic_ns"] <= terminal[0]["monotonic_ns"], "route_order")
        for item in (enter, started):
            if item:
                _require(all(_eq(item[k], getattr(a, k)) for k in ("iterations", "operand", "payload_size"))
                         and item["payload_sha256"] == hashlib.sha256(b"\x07" * a.payload_size).hexdigest(),
                         "route_or_worker_input_mismatch")
        row = clients[rid]
        outcome = row["outcome"]
        _require(enter is not None or outcome in UNSUCCESSFUL_TRANSPORT,
                 "response_without_route")
        if finished:
            _require(_eq(finished["checksum"], a.expected), "worker_checksum_mismatch")
            if same_clock:
                _require(enter["monotonic_ns"] <= started["monotonic_ns"]
                         <= finished["monotonic_ns"], "worker_before_route")
        if "route_returned" in by:
            _require(finished is not None and _eq(by["route_returned"]["checksum"], a.expected), "route_checksum_mismatch")
            if same_clock:
                _require(finished["monotonic_ns"] <= by["route_returned"]["monotonic_ns"], "route_before_worker_finish")
        if outcome == "correct_success":
            _require("route_returned" in by, "client_success_without_route_return")
        # A checksum is recorded only after the HTTP 200 body has been fully
        # read, even if the generator subsequently converts the outcome to a
        # deadline/disconnect. Such an observation still needs a route return
        # and, through the route-return check above, the matching worker proof.
        if row["observed_checksum"] is not None:
            _require("route_returned" in by, "client_checksum_without_route_return")
        if outcome in REJECTIONS:
            _require("route_error" in by and by["route_error"]["status"] == 503
                     and by["route_error"]["code"] == REJECTIONS[outcome], "client_rejection_without_route")
        if "route_error" in by:
            error = by["route_error"]
            _require(mode >= 4 and error["status"] == 503 and error["code"] in REJECTIONS.values(),
                     "unexpected_route_error")
            if error["code"] in ("overloaded", "queue_timeout"):
                _require(started is None, "worker_after_preexecution_rejection")
            if error["code"] in ("queue_timeout", "response_timeout"):
                minimum = 1. if error["code"] == "queue_timeout" else 3.
                _require((error["monotonic_ns"] - enter["monotonic_ns"]) / 1e9 + CLOCK_TOLERANCE >= minimum,
                         "premature_route_timeout")
        if "route_cancelled" in by:
            _require(outcome in UNSUCCESSFUL_TRANSPORT, "unexpected_route_cancellation")
        if mode == 1 and enter:
            _require({"submitted", "backend_returned", "started", "finished"} <= by.keys()
                     and enter["monotonic_ns"] <= by["submitted"]["monotonic_ns"]
                     <= by["backend_returned"]["monotonic_ns"], "direct_submission_unresolved")
            # DirectPool registers its backend retirement callback before
            # awaiting the shielded future. A normal return cannot precede
            # that callback in the same server stream, even with equal stamps.
            if "route_returned" in by:
                _require(events.index(by["backend_returned"]) < events.index(by["route_returned"]),
                         "direct_route_before_backend_return")
            # ProcessPool submission may execute before the parent's submitted log.
            if same_clock:
                _require(finished["monotonic_ns"] <= by["backend_returned"]["monotonic_ns"], "direct_retire_before_work")
        if same_clock and enter:
            _require(row["actual_send_monotonic"] <= enter["monotonic_ns"]/1e9 + 1e-6, "route_before_send")
            if outcome == "correct_success" or outcome in REJECTIONS or row["observed_checksum"] is not None:
                _require(terminal[0]["monotonic_ns"]/1e9 <= row["terminal_monotonic"] + 1e-6, "client_before_route_terminal")
        observations[rid] = {"route_entered": bool(enter), "worker_started": bool(started),
                             "worker_finished": bool(finished), "route_returned": "route_returned" in by,
                             "finished_without_client_success": bool(finished) and outcome != "correct_success",
                             "workload_cpu_ns": finished["workload_cpu_ns"] if finished else None,
                             "worker_duration_ms": (finished["monotonic_ns"] - started["monotonic_ns"])/1e6 if finished else None,
                             "finished_after_client_terminal": (
                                 finished["monotonic_ns"]/1e9 > row["terminal_monotonic"] if finished and same_clock else None)}
    return {"worker_pids": sorted(pids), "peak_actual_workers": _peak(intervals),
            "peak_retained_direct_submissions": retained_peak if mode == 1 else None,
            "compute": observations}, routes, intervals


def _shared_batch(directory: Path, expected: list[int]) -> ClientTraceBatch:
    meta = inputs.read_json(directory / shared_trace_collector.METADATA)
    _require(all(_eq(meta[k], v) for k, v in shared_trace_collector.settings().items()), "shared_trace_metadata")
    rows = _rows(directory / shared_trace_collector.RAW)
    events = [_SharedClientEvent(**r) for r in rows]
    return ClientTraceBatch(events, meta["dropped"], meta["collection_finalized"], meta["written_events"], expected)


def _coordinator_batch(directory: Path) -> CoordinatorTraceBatch:
    meta = inputs.read_json(directory / shared_coordinator.METADATA)
    schema = meta["schema_version"]
    _require(type(schema) is int and schema in (1, 2) and meta["status"] == "complete" and meta["issues"] == []
             and meta["reference_claim"] is False and all(meta[k] is True for k in (
                 "service_joined", "service_succeeded", "ready_observed", "stop_requested")), "coordinator_metadata")
    events = []
    for row in _rows(directory / shared_coordinator.RAW):
        changes = tuple(LaneTraceChange(**{**delta, "before": LaneTraceState(**delta["before"]),
                                          "after": LaneTraceState(**delta["after"])}) for delta in row["changes"])
        fields = {**row, "outcome": TraceOutcome(row["outcome"]), "changes": changes}
        if schema == 2:
            rows = fields.pop("weighted_grants")
            _require(type(rows) is list, "invalid_weighted_grants")
            grants = []
            for grant in rows:
                _require(type(grant) is dict and type(grant.get("eligible_projects")) is list
                         and all(type(project) is str for project in grant["eligible_projects"]),
                         "invalid_weighted_grant_format")
                grants.append(GrantTrace(**{**grant, "eligible_projects": tuple(grant["eligible_projects"])}))
            events.append(WeightedTransactionTrace(**fields, grants=tuple(grants)))
        else:
            events.append(TransactionTrace(**fields))
    return CoordinatorTraceBatch(events, meta["dropped"], meta["collection_finalized"], meta["written_events"])


def _coordinator_bound(batch: CoordinatorTraceBatch, slots: dict[str, str]) -> dict[str, Any]:
    latest = {}
    peak = 0
    grants = 0
    for e in batch.events:
        _require(e.outcome == TraceOutcome.COMMITTED, "coordinator_transaction_failure")
        for delta in e.changes:
            _require(delta.project_id in slots and delta.slot_id == slots[delta.project_id]
                     and delta.lane == 1, "coordinator_project_lane_mismatch")
            key = delta.slot_id, delta.lane
            if key not in latest:
                _require(delta.before.state == "INITIAL" and delta.before.seq == 0
                         and not delta.before.uncertain, "not_fresh_coordinator_epoch")
            else:
                _require(latest[key] == delta.before, "coordinator_delta_discontinuity")
            _require(not delta.after.uncertain, "uncertain_permit")
            latest[key] = delta.after
            if delta.after.state == "GRANTED" and (delta.before.state != "GRANTED" or
                    delta.before.seq != delta.after.seq or delta.before.generation != delta.after.generation):
                grants += 1
        # Changes are an atomic committed transaction, not sequential grants.
        count = sum(row.state == "GRANTED" for row in latest.values())
        peak = max(peak, count)
        _require(count <= 1, "global_G1_commit_bound")
    _require(set(latest) == {(slot, 1) for slot in slots.values()} and
             all(r.state not in {"GRANTED", "QUEUED"} for r in latest.values()), "coordinator_unresolved_lanes")
    return {"peak_committed_grants": peak, "committed_grant_transitions": grants,
            "observed_lane_count": len(latest), "final_granted_or_queued": 0,
            "clock": "coordinator commit sequence, atomic net lane deltas"}


def _correlate_shared_route(worker: dict[str, dict[str, Any]], h: dict[str, _SharedClientEvent]) -> None:
    decision = h.get("deliver") or h.get("reject")
    _require(decision is not None, "shared_route_without_decision")
    terminal = next(worker[k] for k in ("route_returned", "route_error", "route_cancelled") if k in worker)
    enter_at = worker["route_entered"]["monotonic_ns"] / 1e9
    terminal_at = terminal["monotonic_ns"] / 1e9
    # The owned server uses asyncio's loop.time() and logs route observations
    # with time.monotonic_ns() in the very same process. Only worker/other
    # process correlations need the disclosed same-host clock relationship.
    # The attempt's owner events must follow the route entry, and the
    # adapter joins its waiter before recording any route terminal.
    _require(min(e.time for e in h.values()) + CLOCK_TOLERANCE >= enter_at,
             "shared_attempt_before_route_entry")
    _require(decision.time <= terminal_at + CLOCK_TOLERANCE,
             "shared_route_terminal_before_decision")
    resumed = h.get("caller_resumed")
    abandon = h.get("abandon")
    if "admit" in h:
        _require(resumed is not None and resumed.time <= terminal_at + CLOCK_TOLERANCE,
                 "shared_route_terminal_before_caller_resumed")
    if abandon is not None:
        _require(abandon.time <= terminal_at + CLOCK_TOLERANCE,
                 "shared_route_terminal_before_abandonment")
    # Receipt, proof, terminal ACK, physical RPC join and claim release may
    # finish after the caller's wait (particularly timeout/cancellation).
    # Do not demand that the entire attempt ends before the route terminal.
    if "route_returned" in worker:
        _require(decision.reason == "success" and resumed is not None and resumed.reason == "success"
                 and abandon is None, "shared_route_without_success")
    elif "route_error" in worker:
        _require(decision.reason == terminal["code"] and abandon is None and
                 (resumed is None or resumed.reason == terminal["code"]), "shared_route_error_mismatch")
    else:
        # The adapter cancels and joins the waiter on disconnect. If the
        # waiter already completed (success, error, or immediate rejection),
        # the disconnect may still win without a guard abandonment event.
        _require(resumed is not None or "reject" in h, "shared_cancellation_mismatch")


def _shared(directory: Path, routes: dict[str, dict[str, list[dict[str, Any]]]],
            observations: dict[str, Any], same_clock: bool) -> dict[str, Any]:
    batches = []
    slots = {}
    occupancy = {}
    for project in PROJECTS:
        expected = [guard_trace.synthetic_id(rid) for rid, events in routes[project].items()
                    if any(e["event"] == "route_entered" for e in events)]
        batch = _shared_batch(directory / project, expected)
        batches.append(batch)
        slot_ids = {e.slot_id for e in batch.events}
        _require(len(slot_ids) == 1 and None not in slot_ids, "shared_slot_identity")
        slots[project] = next(iter(slot_ids))
        _require(all(type(e.waiting) is int and 0 <= e.waiting <= 2 and
                     type(e.active) is int and 0 <= e.active <= 1 and type(e.pending) is int
                     and 0 <= e.pending <= e.active and e.state != "failed" and
                     e.event not in {"uncertain", "shutdown_unproven"} for e in batch.events), "shared_local_bound_or_uncertainty")
        active = set()
        waiting = set()
        claimed_peak = 0
        for e in batch.events:
            if e.event == "admit" and e.reason == "ordinary":
                waiting.add(e.attempt)
            elif e.event == "queue_removed":
                _require(e.attempt in waiting, "shared_queue_removal")
                waiting.remove(e.attempt)
            elif e.event == "claim":
                _require(e.attempt not in active, "duplicate_local_claim")
                active.add(e.attempt)
            elif e.event == "claim_release":
                _require(e.attempt in active, "shared_release_without_claim")
                active.remove(e.attempt)
            claimed_peak = max(claimed_peak, len(active))
            _require(len(active) <= 1 and len(waiting) <= 2, "shared_local_ownership_bound")
        _require(not waiting and not active, "shared_unresolved_ownership")
        occupancy[project] = {"peak_active_snapshot": max(e.active for e in batch.events),
                              "peak_waiting_snapshot": max(e.waiting for e in batch.events),
                              "peak_replayed_claims": claimed_peak}
    _require(len(set(slots.values())) == len(PROJECTS), "shared_duplicate_project_slot")
    coordinator = _coordinator_batch(directory / "coordinator")
    trace = summarize_shared_traces(batches, coordinator)
    if not trace["valid"]:
        return {"trace_report": trace, "global": None, "local": occupancy}
    bound = _coordinator_bound(coordinator, slots)
    for project, batch in zip(PROJECTS, batches, strict=True):
        histories = defaultdict(list)
        for e in batch.events:
            if e.request_id is not None:
                histories[e.request_id].append(e)
        for rid, events in routes[project].items():
            worker = {e["event"]: e for e in events}
            h = {e.event: e for e in histories[guard_trace.synthetic_id(rid)]}
            if "route_entered" not in worker:
                _require(not h, "shared_attempt_without_route")
                continue
            _correlate_shared_route(worker, h)
            if "started" in worker:
                _require("grant_applied" in h and "submit_ack" in h and h["submit_ack"].reason == "accepted"
                         and "backend_observed" in h and "local_proof" in h
                         and h["local_proof"].reason == "RETIRED", "shared_worker_without_grant_or_retirement")
                if same_clock:
                    _require(h["grant_applied"].time <= worker["started"]["monotonic_ns"]/1e9 + 1e-6
                             and worker["finished"]["monotonic_ns"]/1e9 <= h["local_proof"].time + 1e-6,
                             "shared_worker_outside_local_grant_interval")
            if h.get("backend_observed") and h["backend_observed"].reason == "success":
                _require("finished" in worker, "shared_backend_without_worker")
            if h.get("submit_ack") and h["submit_ack"].reason == "accepted":
                _require("finished" in worker, "shared_submission_without_worker")
            observations[project]["compute"][rid]["admitted"] = "admit" in h
            observations[project]["compute"][rid]["grant_applied"] = "grant_applied" in h
    return {"trace_report": trace, "global": bound, "local": occupancy}


def _counts(arrivals: list[shared_load.ProjectArrival], clients: dict[str, dict[str, Any]],
            observations: dict[str, Any]) -> dict[str, Any]:
    counts = {}
    for phase in ("warmup", "measure"):
        counts[phase] = {}
        classes = sorted({a.workload_class or a.kind for a in arrivals})
        for project in PROJECTS:
            counts[phase][project] = {}
            for klass in classes:
                selected = [a for a in arrivals if a.project == project and a.phase == phase
                            and (a.workload_class or a.kind) == klass]
                rows = [clients[a.id] for a in selected]
                witnesses = [observations[project]["compute"][a.id] for a in selected if a.kind == "compute"]
                successful = [r for r in rows if r["outcome"] == "correct_success"]
                item = {"offered": len(rows), "sent": sum(r["actual_send_monotonic"] is not None for r in rows),
                        "outcomes": dict(Counter(r["outcome"] for r in rows)),
                        "successful_planned_send_ms": distribution([(r["terminal_monotonic"] - r["planned_monotonic"])*1000
                                                                   for r in successful]),
                        "successful_actual_send_ms": distribution([(r["terminal_monotonic"] - r["actual_send_monotonic"])*1000
                                                                  for r in successful])}
                for key in ("route_entered", "worker_started", "worker_finished", "finished_without_client_success",
                            "finished_after_client_terminal", "admitted", "grant_applied"):
                    item[key] = (sum(w[key] for w in witnesses) if witnesses and all(w.get(key) is not None for w in witnesses)
                                 else None)
                counts[phase][project][klass] = item
    return counts


def validate_mode(mode_dir: Path, trace_directory: Path, mode: int) -> dict[str, Any]:
    """Reduce a completed local mode from raw witnesses, never infer work from HTTP.

    Invalid or missing sections cannot establish a passing accounting. Clock
    correlation across process boundaries is limited to an explicitly disclosed
    same-host monotonic run; otherwise cross-process peaks remain unavailable.
    """
    report: dict[str, Any] = {"mode": mode, "valid": False, "invalid_reasons": [],
                              "reference_certified": False, "performance_gate_evaluated": False,
                              "per_project_class": None, "projects": {}, "global_execution": None,
                              "shared_trace": None}
    issues = report["invalid_reasons"]

    def section(name: str, action: Callable[[], Any]) -> Any:
        try:
            return action()
        except (OSError, ValueError, TypeError, KeyError, AttributeError, IndexError, ArithmeticError, RecursionError) as exc:
            # Never publish arbitrary raw field values, config paths, or exception text.
            # Our fixed invariant codes are the only permitted ValueError details.
            reason = str(exc) if isinstance(exc, _EvidenceError) else ""
            if not reason or not reason.replace("_", "").isalnum() or len(reason) > 80:
                reason = type(exc).__name__
            issues.append(f"{name}:{reason}")
            return None

    if type(mode) is not int or mode not in (1, 4, 5):
        issues.append("unsupported_smoke_mode")
        return report
    loaded = section("frozen_trace", lambda: shared_load.load_trace(trace_directory))
    if loaded is None:
        return report
    arrivals, manifest = loaded
    if not _eq(manifest["schema_version"], 1):
        issues.append("frozen_trace:invalid_schema_version")
        return report
    if manifest["settings"]["smoke"] is not True:
        issues.append("local_smoke_trace_required")
        return report
    life = section("lifecycle", lambda: _lifecycle(mode_dir, manifest["trace_sha256"], mode))
    if life is None:
        return report
    processes, same_clock = life
    clients = section("client", lambda: _client(mode_dir / "load", arrivals, manifest, processes, mode))
    if clients is None:
        return report
    routes = {}
    intervals = []
    for project in PROJECTS:
        selected = [a for a in arrivals if a.project == project]
        reduced = section(project, lambda: _project(mode_dir / project, project, mode, selected,
                                                  manifest["trace_sha256"], processes[project], clients, same_clock))
        if reduced is None:
            continue
        evidence, project_routes, execution = reduced
        routes[project] = project_routes
        intervals.extend(execution)
        report["projects"][project] = evidence
        if mode == 4:
            def replay_guard() -> dict[str, Any]:
                records: list[dict[str, Any]] = []
                replay = guard_trace.replay(mode_dir / project, selected, project_routes,
                    {rid: [r] for rid, r in clients.items()}, 1, 2, False, issues,
                    accounting_records=records)
                if replay["valid"]:
                    for record in records:
                        h = record["trace_events"]
                        rid = record["id"]
                        evidence["compute"][rid]["admitted"] = "admit_queued" in h or "admit_reserved" in h
                        witnesses = {e["event"]: e for e in project_routes.get(rid, [])}
                        if "started" in witnesses and same_clock:
                            _require("dispatch" in h and "retire" in h and
                                     witnesses["started"]["monotonic_ns"]/1e9 + CLOCK_TOLERANCE >= h["dispatch"]["time"]
                                     and witnesses["finished"]["monotonic_ns"]/1e9 <= h["retire"]["time"] + CLOCK_TOLERANCE,
                                     "worker_outside_guard_ownership")
                return replay
            evidence["guard_trace"] = section(project + ":guard_trace", replay_guard)
    if set(routes) == set(PROJECTS):
        observed_pids = [pid for p in PROJECTS for pid in report["projects"][p]["worker_pids"]]
        if len(set(observed_pids)) != len(observed_pids) or set(observed_pids) & {p["pid"] for p in processes.values()}:
            issues.append("cross_project_worker_pid")
        peak = _peak(intervals) if same_clock else None
        report["global_execution"] = {"peak_actual_workers": peak, "observed_worker_intervals": len(intervals),
                                      "clock": "same-host monotonic_ns" if same_clock else "independent clocks; overlap unknown",
                                      "expected_max": 1 if mode == 5 else 3}
        if peak is not None and peak > report["global_execution"]["expected_max"]:
            issues.append("global_actual_worker_bound")
        if mode == 5:
            report["shared_trace"] = section("shared_trace", lambda: _shared(
                mode_dir, routes, report["projects"], same_clock))
        if report["shared_trace"] and not report["shared_trace"]["trace_report"]["valid"]:
            issues.extend("shared_trace:" + reason for reason in report["shared_trace"]["trace_report"]["invalid_reasons"])
        report["per_project_class"] = _counts(arrivals, clients, report["projects"])
    report["valid"] = not issues
    return report
