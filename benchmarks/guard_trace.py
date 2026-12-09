"""Private owner-loop collection and independent replay for protected HTTP trials."""
from __future__ import annotations

import asyncio
import json
import math
import re
from collections import Counter, defaultdict
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pycompute_guard._trace import _GuardTrace, _TraceEvent, _TRACE_SCHEMA_VERSION

CAPACITY = 4096
DRAIN_INTERVAL = .1
RAW = "guard-trace.jsonl"
METADATA = "guard-trace-metadata.json"
ACCOUNTING = "guard-trace-accounting.json"


def synthetic_id(request_id: str) -> int:
    """Injective, reversible phase/index encoding of the runner's compute IDs."""
    match = re.fullmatch(r"(warmup|measure)compute-(0|[1-9][0-9]{0,18})", request_id)
    if match is None or int(match[2]) >= 2**62:
        raise ValueError("not a canonical synthetic compute ID")
    return int(match[2]) + (2**62 if match[1] == "measure" else 0)


def settings() -> dict[str, Any]:
    return {"schema_version": _TRACE_SCHEMA_VERSION, "capacity": CAPACITY,
            "drain_interval_seconds": DRAIN_INTERVAL, "enabled_mode": "protected",
            "max_detached_batches": 1, "clock": "server asyncio owner loop.time() seconds",
            "request_id_encoding": "warmup index; measurement index + 2**62"}


def _write_batch(path: Path, batch: list[_TraceEvent]) -> None:
    with path.open("a", encoding="utf-8") as stream:
        for event in batch:
            stream.write(json.dumps(asdict(event), allow_nan=False) + "\n")


class Collector:
    """One owner buffer + at most one detached batch being written off-loop.

    No scheduled write can accumulate behind a previous one. Slow writes can
    cause trace overflow, which invalidates evidence instead of growing memory.
    """
    def __init__(self, output: Path, capacity: int = CAPACITY) -> None:
        self.trace = _GuardTrace(capacity)
        self.capacity = capacity
        self.output = output
        self.stopping = asyncio.Event()
        self.written = 0
        self.batches = 0
        self.task = asyncio.create_task(self._collect())

    async def _drain(self) -> None:
        batch = self.trace.drain()
        if batch:
            await asyncio.to_thread(_write_batch, self.output / RAW, batch)
            self.written += len(batch)
            self.batches += 1

    async def _collect(self) -> None:
        while not self.stopping.is_set():
            try:
                await asyncio.wait_for(self.stopping.wait(), DRAIN_INTERVAL)
            except TimeoutError:
                await self._drain()
        await self._drain()

    async def finish(self) -> None:
        self.stopping.set()
        await self.task
        metadata = {**settings(), "capacity": self.capacity, "collection_finalized": True,
                    "written_events": self.written, "batches": self.batches,
                    "dropped": self.trace.dropped}
        await asyncio.to_thread((self.output / METADATA).write_text,
                                json.dumps(metadata, indent=2) + "\n", encoding="utf-8")


REASONS = {
    "state": (None,), "admit_reserved": (None,), "admit_queued": (None,), "reserve": (None,),
    "reject": ("overloaded", "unavailable", "queue_timeout", "response_timeout"),
    "queue_removed": ("expiry", "abandon", "admission_stopped"),
    "dispatch": (None,), "handoff": (None,),
    "dispatch_failed": ("withdrawn", "uncertain"),
    "submit_ack": ("accepted", "withdrawn", "response_timeout", "serialization_failed",
                   "submission_failed", "launcher_mismatch", "unavailable"),
    "backend_observed": ("success", "serialization_failed", "worker_error", "unavailable", "other_error"),
    "deliver": ("success", "queue_timeout", "response_timeout", "serialization_failed",
                "submission_failed", "worker_error", "unavailable", "other_error", "cancelled"),
    "abandon": ("cancelled", "already_delivered"),
    "uncertain": (None,), "shutdown_proven": (None,), "shutdown_unproven": (None,),
    "retire": ("pending_withdrawal", "command_withdrawal", "submit_rejected",
               "backend_completion", "generation_retirement"),
}
GENERATION = {"state", "shutdown_proven", "shutdown_unproven"}


def _integer(value: Any) -> bool:
    return type(value) is int and 0 <= value < 2**63


def _clock(value: Any) -> bool:
    return type(value) in (int, float) and 0 <= value < 1e30


def _valid(row: Any) -> bool:
    if not isinstance(row, dict) or row.keys() != _TraceEvent.__dataclass_fields__.keys():
        return False
    kind = row["event"]
    if not isinstance(kind, str) or kind not in REASONS or row["reason"] not in REASONS[kind]:
        return False
    if row["state"] not in ("starting", "ready", "closing", "failed", "closed"):
        return False
    if not (_clock(row["time"]) and all(_integer(row[key]) for key in
            ("sequence", "waiting", "active", "pending")) and row["sequence"] > 0):
        return False
    if kind in GENERATION:
        if row["attempt"] is not None or row["request_id"] is not None:
            return False
    elif not (_integer(row["attempt"]) and row["attempt"] > 0 and
              (row["request_id"] is None or _integer(row["request_id"]))):
        return False
    for key in ("queue_deadline", "response_deadline", "lane_taken_at", "backend_at"):
        if row[key] is not None and not _clock(row[key]):
            return False
    if kind in GENERATION | {"handoff"} and any(row[key] is not None for key in ("queue_deadline", "response_deadline")):
        return False
    taken = kind == "handoff" or kind == "submit_ack" and row["reason"] != "withdrawn"
    backend = kind == "backend_observed" or kind == "submit_ack" and row["reason"] != "withdrawn"
    return (taken == (row["lane_taken_at"] is not None) and backend == (row["backend_at"] is not None))


def _distribution(values: list[float]) -> dict[str, Any]:
    values = sorted(values)
    return {"n": len(values), **{f"p{p}": values[math.ceil(len(values)*p/100)-1] if values else None
                                  for p in (50, 95, 99)}}


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _rows(path: Path, issues: list[str]) -> list[dict[str, Any]]:
    rows = []
    try:
        with path.open("rb") as stream:
            for lineno, line in enumerate(stream, 1):
                try:
                    row = json.loads(line, object_pairs_hook=_unique_object)
                    if not line.endswith(b"\n") or not _valid(row):
                        raise ValueError("invalid trace event")
                    rows.append(row)
                except (ValueError, RecursionError, UnicodeError):
                    issues.append(f"bad_raw_record:{lineno}")
    except OSError:
        issues.append("missing_raw_stream")
    return rows


def _expected_expiry(queue_deadline: float | None, response_deadline: float | None,
                     now: float, *, queued: bool) -> str | None:
    # Select the earlier applicable absolute deadline, with queue winning ties.
    if (queued and queue_deadline is not None and queue_deadline <= now and
            (response_deadline is None or queue_deadline <= response_deadline)):
        return "queue_timeout"
    if response_deadline is not None and response_deadline <= now:
        return "response_timeout"
    return None


def replay(output: Path, arrivals: list[Any], routes: dict[str, list[dict[str, Any]]],
           clients: dict[str, list[dict[str, Any]]], slots: int, queue: int,
           policy_off: bool, invalid: list[str], *,
           correlation_issues: list[str] | None = None,
           accounting_records: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Replay identities and mutations, never reconstruct missing events from HTTP.

    By default write the legacy accounting artifact. When a caller supplies
    an accounting sink, return records through that sink without modifying
    the input evidence directory.
    """
    # Reuse the HTTP runner's independent file/schema, worker/route and
    # per-compute client integrity checks. Resource or light-route metric
    # failures do not themselves disprove the trace's execution correlation.
    issues = [f"correlation:{issue}" for issue in correlation_issues or []]
    rows = _rows(output / RAW, issues)
    try:
        meta = json.loads((output / METADATA).read_text(), object_pairs_hook=_unique_object)
        if not (isinstance(meta, dict) and all(type(meta.get(k)) is type(v) and meta.get(k) == v for k, v in settings().items()) and
                meta.get("collection_finalized") is True and
                all(_integer(meta.get(k)) for k in ("written_events", "dropped", "batches"))):
            raise ValueError("invalid metadata")
    except (OSError, ValueError, UnicodeError, RecursionError):
        meta = None
        issues.append("missing_or_invalid_collection_metadata")
    if meta is not None:
        if meta["written_events"] != len(rows):
            issues.append("written_event_count_mismatch")
        if meta["dropped"]:
            issues.append("dropped_events")

    expected = {synthetic_id(a.id): a for a in arrivals if a.kind == "compute"}
    histories: dict[int, dict[str, dict[str, Any]]] = defaultdict(dict)
    attempt_by_id: dict[int, int] = {}
    waiting: dict[int, None] = {}
    active: set[int] = set()
    pending: set[int] = set()
    retained: set[int] = set()
    uncertain: set[int] = set()
    abandoned: set[int] = set()
    proven_retirements: set[int] = set()
    observed_failed = False
    peaks = Counter()
    state = "new"
    shutdown_proven = False
    shutdown_unproven = False
    sequence = 0
    previous_time = -1.
    missing_sequences = 0
    for row in rows:
        n, t, a, rid, kind, reason = (row[k] for k in
                                      ("sequence", "time", "attempt", "request_id", "event", "reason"))
        def flag(msg: str) -> None:
            issues.append(f"{msg}:sequence={n}")

        if n != sequence + 1:
            flag("sequence_gap_or_reorder")
            missing_sequences += max(0, n-sequence-1)
        if t < previous_time:
            flag("nonmonotonic_owner_observation")
        sequence, previous_time = n, t
        if kind == "state":
            allowed = {"new": ("starting",), "starting": ("ready", "failed", "closing", "closed"),
                       "ready": ("closing", "failed"), "closing": ("closed", "failed"),
                       "failed": ("closed",), "closed": ()}
            if row["state"] not in allowed[state]:
                flag("invalid_state_transition")
            state = row["state"]
            if state == "failed":
                observed_failed = True
        elif row["state"] != state:
            flag("unobserved_state_transition")
        if kind in ("shutdown_proven", "shutdown_unproven"):
            if state not in ("closing", "failed") or shutdown_proven or shutdown_unproven:
                flag("invalid_shutdown_observation")
            if kind == "shutdown_proven":
                shutdown_proven = True
            else:
                shutdown_unproven = True
                flag("shutdown_unproven")
        if a is not None:
            history = histories[a]
            if rid not in expected:
                flag("missing_or_foreign_request_id")
            else:
                existing = attempt_by_id.setdefault(rid, a)
                if existing != a:
                    flag("duplicate_request_attempt")
            if history and next(iter(history.values()))["request_id"] != rid:
                flag("attempt_request_id_changed")
            if kind in history:
                flag("duplicate_attempt_event")
            first = history.get("admit_reserved") or history.get("admit_queued")
            if kind in ("admit_reserved", "admit_queued", "reject"):
                if history:
                    flag("duplicate_admission_decision")
                if kind != "reject":
                    if state != "ready":
                        flag("admission_outside_ready")
                    for key, duration in (("queue_deadline", 1.), ("response_deadline", 3.)):
                        deadline = row[key]
                        if (policy_off and deadline is not None or not policy_off and
                                (deadline is None or abs(deadline - (t + duration)) > 1e-6)):
                            flag("deadline_policy_mismatch")
                if kind == "admit_reserved":
                    if waiting or len(active) >= slots:
                        flag("immediate_reservation_not_eligible")
                    active.add(a)
                    pending.add(a)
                elif kind == "admit_queued":
                    if len(active) < slots and not waiting:
                        flag("queued_with_idle_slot")
                    waiting[a] = None
                elif reason == "overloaded" and ((len(active) < slots and not waiting) or len(waiting) < queue):
                    flag("overload_with_available_capacity")
            elif first is None:
                flag("event_without_admission")
            else:
                if kind != "handoff" and any(row[k] != first[k] for k in ("queue_deadline", "response_deadline")):
                    flag("attempt_deadline_changed")
                if kind == "reserve":
                    if (a not in waiting or next(iter(waiting), None) != a or len(active) >= slots or
                            state != "ready" or any(row[k] is not None and t >= row[k]
                                for k in ("queue_deadline", "response_deadline"))):
                        flag("ineligible_or_nonfifo_reservation")
                    waiting.pop(a, None)
                    active.add(a)
                    pending.add(a)
                elif kind == "queue_removed":
                    if a not in waiting:
                        flag("remove_without_waiting")
                    if reason == "abandon" and a not in abandoned:
                        flag("queue_removal_without_abandonment")
                    if reason == "admission_stopped" and state not in ("failed", "closing"):
                        flag("queue_removal_without_admission_stop")
                    if reason == "expiry" and _expected_expiry(row["queue_deadline"],
                            row["response_deadline"], t, queued=True) is None:
                        flag("queue_removal_before_deadline")
                    waiting.pop(a, None)
                elif kind == "dispatch":
                    if a not in pending or state != "ready":
                        flag("dispatch_without_pending_reservation")
                    pending.discard(a)
                elif kind in ("handoff", "dispatch_failed", "submit_ack"):
                    dispatch = history.get("dispatch")
                    if dispatch is None:
                        flag("lane_observation_without_dispatch")
                    if row["lane_taken_at"] is not None and (dispatch is None or not
                            dispatch["time"] <= row["lane_taken_at"] <= t):
                        flag("invalid_lane_take_clock")
                    if kind == "handoff" and a not in active:
                        flag("handoff_after_confirmed_retirement")
                    if kind == "submit_ack" and reason != "withdrawn":
                        handoff = history.get("handoff")
                        if (handoff is None or handoff["lane_taken_at"] != row["lane_taken_at"] or
                                not row["lane_taken_at"] <= row["backend_at"] <= t or a not in active):
                            flag("invalid_submission_acknowledgement")
                        if reason == "accepted":
                            retained.add(a)
                elif kind == "backend_observed":
                    ack = history.get("submit_ack")
                    if (ack is None or ack["reason"] != "accepted" or
                            not ack["backend_at"] <= row["backend_at"] <= t):
                        flag("backend_observation_without_valid_acceptance")
                elif kind == "uncertain":
                    if a not in active or state != "failed":
                        flag("invalid_uncertain_reservation")
                    uncertain.add(a)
                elif kind == "abandon":
                    if (reason == "already_delivered") != ("deliver" in history):
                        flag("abandonment_delivery_order")
                    abandoned.add(a)
                elif kind == "deliver":
                    cancelled = history.get("abandon", {}).get("reason") == "cancelled"
                    if cancelled and reason != "cancelled":
                        flag("noncancelled_delivery_after_caller_abandonment")
                    if reason == "success":
                        if (history.get("backend_observed", {}).get("reason") != "success" or
                                history.get("retire", {}).get("reason") != "backend_completion" or
                                (row["response_deadline"] is not None and t >= row["response_deadline"])):
                            flag("success_without_healthy_timely_completion")
                    if reason in ("queue_timeout", "response_timeout"):
                        abandoned.add(a)
                        queued = "admit_queued" in history and "reserve" not in history
                        expected_expiry = _expected_expiry(row["queue_deadline"], row["response_deadline"],
                                                           t, queued=queued)
                        if expected_expiry != reason:
                            flag("timeout_without_valid_deadline_or_precedence")
                    if reason == "cancelled" and not cancelled:
                        flag("cancelled_delivery_without_abandonment")
                elif kind == "retire":
                    ack = history.get("submit_ack", {}).get("reason")
                    backend = history.get("backend_observed", {}).get("reason")
                    proof = {
                        "pending_withdrawal": a in pending,
                        "command_withdrawal": "dispatch" in history and "handoff" not in history and ack in (None, "withdrawn"),
                        "submit_rejected": ack in ("serialization_failed", "submission_failed", "response_timeout"),
                        "backend_completion": backend is not None and backend != "unavailable" and a not in uncertain and state != "failed",
                        "generation_retirement": shutdown_proven,
                    }[reason]
                    if a not in active or not proof:
                        flag("retire_without_reservation_or_proof")
                    else:
                        proven_retirements.add(a)
                    active.discard(a)
                    pending.discard(a)
                    retained.discard(a)
                    uncertain.discard(a)
            history[kind] = row

        actual = (len(waiting), len(active), len(pending))
        if actual != (row["waiting"], row["active"], row["pending"]):
            flag("occupancy_mismatch")
        if (len(waiting) > queue or len(active) > slots or not pending <= active or
                active.intersection(waiting) or not retained <= active or not uncertain <= active):
            flag("ownership_bound_violation")
        for key, value in zip(("waiting", "active", "pending", "retained_backend_accepted",
                              "uncertain", "active_after_caller_abandonment_or_timeout"),
                              (*actual, len(retained), len(uncertain), len(active & abandoned))):
            peaks[key] = max(peaks[key], value)

    trailing_missing = None
    if meta is not None:
        trailing_missing = meta["written_events"] + meta["dropped"] - sequence
        if sequence != meta["written_events"] + missing_sequences or trailing_missing < 0:
            issues.append("inconsistent_sequence_total")
    if observed_failed:
        issues.append("guard_entered_failed_state")
    if state != "closed" or not shutdown_proven or waiting or active or pending:
        issues.append("unconfirmed_or_unreconciled_guard_close")

    metrics: dict[str, list[float]] = defaultdict(list)
    counts: Counter[str] = Counter({
        kind + (":" + reason if reason else ""): 0
        for kind, reasons in REASONS.items() if kind not in GENERATION
        for reason in reasons
    })
    counts.update({"admitted": 0, "reserved": 0, "no_attempt_observed": 0})
    callback_by_reason: dict[str, list[float]] = defaultdict(list)
    accounting = []
    for rid, arrival in expected.items():
        attempt = attempt_by_id.get(rid)
        h = histories.get(attempt, {})
        observed = Counter(e["event"] for e in routes.get(arrival.id, []))
        route_error = next((e for e in routes.get(arrival.id, []) if e["event"] == "route_error"), None)
        def flag_request(msg: str) -> None:
            issues.append(f"{msg}:{arrival.id}")
        if bool(observed["route_entered"]) != bool(h):
            flag_request("missing_or_extra_attempt_correlation")
        if h and (observed["route_entered"] != 1 or sum(observed[k] for k in
                ("route_returned", "route_error", "route_cancelled")) != 1):
            flag_request("incomplete_route_correlation")
        admit = h.get("admit_reserved") or h.get("admit_queued")
        reserve = h.get("admit_reserved") or h.get("reserve")
        reject, delivery, retirement = (h.get(k) for k in ("reject", "deliver", "retire"))
        if admit:
            if delivery is None or (reserve and retirement is None) or (not reserve and "queue_removed" not in h):
                flag_request("incomplete_admitted_attempt")
        if h and not (admit or reject):
            flag_request("missing_admission_decision")
        if reject and len(h) != 1:
            flag_request("rejected_attempt_has_other_events")
        terminal = reject or delivery
        enter = next((e for e in routes.get(arrival.id, []) if e["event"] == "route_entered"), None)
        route_terminal = next((e for e in routes.get(arrival.id, []) if e["event"] in
                               ("route_returned", "route_error", "route_cancelled")), None)
        # The runner selects CPython's asyncio loop, whose owner clock and
        # this process's route monotonic_ns clock share time.monotonic.
        # Do not use that correspondence for independent worker clocks.
        if enter and h and min(e["time"] for e in h.values()) + 1e-6 < enter["monotonic_ns"]/1e9:
            flag_request("guard_attempt_before_route_entry")
        if route_terminal and terminal and terminal["time"] > route_terminal["monotonic_ns"]/1e9 + 1e-6:
            flag_request("route_terminal_before_guard_decision")
        client_records = clients.get(arrival.id, [])
        if len(client_records) != 1:
            flag_request("missing_or_duplicate_compute_client_record")
        if observed["started"] != observed["finished"] or observed["started"] > 1:
            flag_request("incomplete_or_duplicate_worker_witness")
        for client in client_records:
            required_reason = {"correct_success": "success", "incorrect_result": "success",
                               "overload_rejection": "overloaded", "queue_timeout": "queue_timeout",
                               "response_timeout": "response_timeout"}.get(client["outcome"])
            if required_reason and (not terminal or terminal["reason"] != required_reason):
                flag_request("client_outcome_without_matching_guard_decision")
        if observed["route_returned"] and (not delivery or delivery["reason"] != "success"):
            flag_request("route_success_without_guard_success")
        if route_error and (not terminal or terminal["reason"] != route_error["code"]):
            flag_request("route_error_without_matching_guard_decision")
        if observed["route_cancelled"] and admit and not (h.get("abandon") or delivery):
            flag_request("route_cancelled_without_guard_terminal")
        if "abandon" in h and not observed["route_cancelled"]:
            flag_request("abandon_without_route_cancellation")
        if observed["started"] or observed["finished"]:
            if (not reserve or h.get("submit_ack", {}).get("reason") != "accepted" or
                    retirement and retirement["reason"] not in ("backend_completion", "generation_retirement")):
                flag_request("worker_without_accepted_ownership")
        if h.get("backend_observed", {}).get("reason") == "success" and not (
                observed["started"] == observed["finished"] == 1):
            flag_request("successful_backend_without_worker_witness")
        if retirement and retirement["reason"] == "backend_completion" and not h.get("backend_observed"):
            flag_request("backend_retirement_without_observation")
        if reserve and "dispatch" in h and "submit_ack" not in h and h.get("dispatch_failed") is None:
            flag_request("dispatched_without_acknowledgement")

        # Real observations only. Phase is that of the scheduled arrival,
        # not event time; retirements may occur in drain.
        measurements = {}
        def interval(name: str, start: float, end: float) -> None:
            if end < start:
                flag_request(f"negative_interval:{name}")
            else:
                measurements[name] = (end - start) * 1000
        if admit and reserve:
            interval("admission_to_reservation_ms", admit["time"], reserve["time"])
            if "admit_queued" in h:
                interval("queued_admission_to_reservation_ms", admit["time"], reserve["time"])
        if "admit_queued" in h and "queue_removed" in h:
            interval("nonpromoted_queue_wait_ms", admit["time"], h["queue_removed"]["time"])
        dispatch, handoff, ack, backend = (h.get(k) for k in ("dispatch", "handoff", "submit_ack", "backend_observed"))
        if dispatch and ack:
            interval("dispatch_to_owner_ack_ms", dispatch["time"], ack["time"])
        if dispatch and handoff:
            interval("dispatch_to_lane_take_ms", dispatch["time"], handoff["lane_taken_at"])
        if ack and ack["lane_taken_at"] is not None:
            interval("lane_take_to_submit_observation_ms", ack["lane_taken_at"], ack["backend_at"])
            interval("submit_observation_to_owner_ack_ms", ack["backend_at"], ack["time"])
        if backend and delivery and backend["sequence"] < delivery["sequence"]:
            name = "callback_entry_to_delivery_ms:" + delivery["reason"]
            interval(name, backend["backend_at"], delivery["time"])
            if delivery["reason"] == "success":
                interval("callback_entry_to_success_delivery_ms", backend["backend_at"], delivery["time"])
            if arrival.phase == "measure" and name in measurements:
                callback_by_reason[delivery["reason"]].append(measurements[name])
        terminal_abandonments = [h.get("abandon")]
        if delivery and delivery["reason"] in ("response_timeout", "queue_timeout"):
            terminal_abandonments.append(delivery)
        abandonment = min((e for e in terminal_abandonments if e is not None),
                          key=lambda e: e["sequence"], default=None)
        if abandonment and reserve and retirement and abandonment["sequence"] < retirement["sequence"]:
            interval("active_reservation_after_abandonment_or_timeout_ms", abandonment["time"], retirement["time"])
        if arrival.phase == "measure":
            for key, value in measurements.items():
                metrics[key].append(value)
            for e in h.values():
                counts[e["event"] + (":" + e["reason"] if e["reason"] else "")] += 1
            counts["admitted"] += admit is not None
            counts["reserved"] += reserve is not None
            counts["no_attempt_observed"] += not h
        accounting.append({"id": arrival.id, "phase": arrival.phase, "request_id": rid, "attempt": attempt,
                           "client_outcomes": [e["outcome"] for e in clients.get(arrival.id, [])],
                           "route_worker_events": observed,
                           "trace_events": {k: {"sequence": v["sequence"], "time": v["time"], "reason": v["reason"]}
                                            for k, v in h.items()},
                           "observed_intervals_ms": measurements,
                           "observed_retirement_reason": retirement["reason"] if retirement else None,
                           "retirement_has_replayed_local_proof": attempt in proven_retirements,
                           "confirmed_retirement_reason": None,
                           "uncertainty_observed": "uncertain" in h})
    if not issues:
        for record in accounting:
            if record["retirement_has_replayed_local_proof"]:
                record["confirmed_retirement_reason"] = record["observed_retirement_reason"]
    if accounting_records is None:
        (output / ACCOUNTING).write_text(json.dumps(accounting, indent=2, allow_nan=False) + "\n")
    else:
        accounting_records.extend(accounting)
    invalid.extend("guard_trace:" + issue for issue in issues)
    return {"valid": not issues, "invalid_reasons": issues, "metadata": meta,
            "observed_event_count": len(rows),
            "cumulative_dropped_events": meta["dropped"] if meta is not None else None, "observed_sequence_gaps": missing_sequences,
            "last_observed_sequence": sequence, "trailing_missing_sequences_from_metadata": trailing_missing,
            "observed_final_state": state, "failed_state_observed": observed_failed,
            "unresolved_replayed_attempts": sorted(active | set(waiting)),
            "observed_uncertain_unresolved_attempts": sorted(uncertain),
            "shutdown_unproven_observed": shutdown_unproven,
            "shutdown_proven_observed": shutdown_proven,
            "peak_replayed_ownership_all_phases": dict(peaks) if not issues else None,
            "measurement_attempt_counts": dict(counts) if not issues else None,
            "measurement_latency_distributions": {k: _distribution(metrics[k]) for k in (
                "admission_to_reservation_ms", "queued_admission_to_reservation_ms", "nonpromoted_queue_wait_ms",
                "dispatch_to_owner_ack_ms", "dispatch_to_lane_take_ms", "lane_take_to_submit_observation_ms",
                "submit_observation_to_owner_ack_ms", "callback_entry_to_success_delivery_ms",
                "active_reservation_after_abandonment_or_timeout_ms")} if not issues else None,
            "measurement_callback_entry_to_delivery_ms_by_reason": {
                reason: _distribution(callback_by_reason[reason]) for reason in REASONS["deliver"]}
                if not issues else None,
            "abandoned_work_cpu_seconds": None,
            "note": "Guard owner observations are not worker invocation, true future availability, HTTP delivery or physical process retirement. No cross-process interval derived from guard clocks."}
