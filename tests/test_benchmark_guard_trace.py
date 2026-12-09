"""Deterministic benchmark collector and independent ownership replay contracts."""
import json

import pytest

from benchmarks.guard_trace import Collector, METADATA, RAW, ACCOUNTING, replay, settings, synthetic_id
from benchmarks.run import Arrival, append_json, write_json


def test_synthetic_request_ids_are_exact_and_distinct():
    assert synthetic_id("measurecompute-0") != synthetic_id("warmupcompute-0")
    assert synthetic_id("warmupcompute-19") == 19
    assert synthetic_id("measurecompute-19") == 2**62 + 19
    for invalid in ("measurecompute-00", "measurelight-1", "other-1", "warmupcompute-4611686018427387904"):
        with pytest.raises(ValueError):
            synthetic_id(invalid)


@pytest.mark.asyncio
async def test_collector_overflow_keeps_raw_sequence_and_exact_drop_count(tmp_path):
    collector = Collector(tmp_path, capacity=2)
    for i in range(5):
        collector.trace._append(float(i), None, "state", None, "starting", 0, 0, 0,
                                None, None, None, None)
    await collector.finish()
    metadata = json.loads((tmp_path / METADATA).read_text())
    rows = [json.loads(line) for line in (tmp_path / RAW).read_text().splitlines()]
    assert metadata["collection_finalized"] is True
    assert metadata["dropped"] == 3
    assert metadata["written_events"] == 2
    assert [row["sequence"] for row in rows] == [1, 2]


@pytest.fixture
def evidence(tmp_path):
    arrivals = [Arrival(f"measurecompute-{i}", "measure", "compute", i, 0, 123, None) for i in range(3)]
    routes, clients = {}, {}
    for i, start, end, outcome in [(0, .9, 1.31, "disconnect"), (1, 1.09, 1.65, "correct_success"),
                                   (2, 1.19, 1.21, "overload_rejection")]:
        rid = arrivals[i].id
        route_kind = {"disconnect": "route_cancelled", "correct_success": "route_returned",
                      "overload_rejection": "route_error"}[outcome]
        routes[rid] = [dict(event="route_entered", monotonic_ns=int(start*1e9)),
                       dict(event=route_kind, monotonic_ns=int(end*1e9), code="overloaded")]
        if i != 2:
            routes[rid] += [dict(event="started", monotonic_ns=0), dict(event="finished", monotonic_ns=0)]
        clients[rid] = [dict(outcome=outcome)]
    rows = []
    admission = {1: 1., 2: 1.1}
    def add(kind, t, occupancy, attempt=None, reason=None, *, state="ready", lane=None, backend=None):
        anchor = admission.get(attempt) if kind != "handoff" else None
        rows.append(dict(sequence=len(rows)+1, time=t, event=kind, reason=reason, state=state,
                         attempt=attempt, request_id=synthetic_id(arrivals[attempt-1].id) if attempt else None,
                         waiting=occupancy[0], active=occupancy[1], pending=occupancy[2],
                         queue_deadline=anchor+1 if anchor is not None else None,
                         response_deadline=anchor+3 if anchor is not None else None,
                         lane_taken_at=lane, backend_at=backend))
    def write():
        (tmp_path / RAW).unlink(missing_ok=True)
        for row in rows:
            append_json(tmp_path / RAW, row)
        write_json(tmp_path / METADATA, {**settings(), "collection_finalized": True,
                   "written_events": len(rows), "batches": 1, "dropped": 0})

    add("state", 0., (0,0,0), state="starting")
    add("state", .1, (0,0,0))
    add("admit_reserved", 1., (0,1,1), 1)
    add("dispatch", 1.01, (0,1,0), 1)
    add("handoff", 1.02, (0,1,0), 1, lane=1.015)
    add("submit_ack", 1.03, (0,1,0), 1, "accepted", lane=1.015, backend=1.025)
    add("admit_queued", 1.1, (1,1,0), 2)
    add("reject", 1.2, (1,1,0), 3, "overloaded")
    add("abandon", 1.3, (1,1,0), 1, "cancelled")
    add("deliver", 1.301, (1,1,0), 1, "cancelled")
    add("backend_observed", 1.4, (1,1,0), 1, "success", backend=1.39)
    add("retire", 1.41, (1,0,0), 1, "backend_completion")
    add("reserve", 1.42, (0,1,1), 2)
    add("dispatch", 1.43, (0,1,0), 2)
    add("handoff", 1.44, (0,1,0), 2, lane=1.435)
    add("submit_ack", 1.45, (0,1,0), 2, "accepted", lane=1.435, backend=1.445)
    add("backend_observed", 1.5, (0,1,0), 2, "success", backend=1.49)
    add("retire", 1.51, (0,0,0), 2, "backend_completion")
    add("deliver", 1.52, (0,0,0), 2, "success")
    add("state", 2., (0,0,0), state="closing")
    add("shutdown_proven", 2.1, (0,0,0), state="closing")
    add("state", 2.2, (0,0,0), state="closed")
    write()
    return tmp_path, arrivals, routes, clients, rows, write


def analyze(evidence):
    output, arrivals, routes, clients, *_ = evidence
    invalid = []
    report = replay(output, arrivals, routes, clients, 1, 1, False, invalid)
    assert report["valid"] == (not invalid)
    return report


def test_replay_distinguishes_queue_retention_backend_and_delivery(evidence):
    result = analyze(evidence)
    assert result["invalid_reasons"] == []
    assert result["peak_replayed_ownership_all_phases"] == {
        "waiting": 1, "active": 1, "pending": 1, "retained_backend_accepted": 1,
        "uncertain": 0, "active_after_caller_abandonment_or_timeout": 1}
    counts = result["measurement_attempt_counts"]
    assert counts["admitted"] == counts["reserved"] == counts["retire:backend_completion"] == 2
    assert counts["reject:overloaded"] == counts["abandon:cancelled"] == 1
    intervals = result["measurement_latency_distributions"]
    assert intervals["admission_to_reservation_ms"] == pytest.approx(dict(n=2,p50=0,p95=320,p99=320))
    assert intervals["queued_admission_to_reservation_ms"] == pytest.approx(dict(n=1,p50=320,p95=320,p99=320))
    assert intervals["active_reservation_after_abandonment_or_timeout_ms"] == pytest.approx(dict(n=1,p50=110,p95=110,p99=110))
    assert intervals["callback_entry_to_success_delivery_ms"]["n"] == 1
    assert result["abandoned_work_cpu_seconds"] is None
    accounting = json.loads((evidence[0] / ACCOUNTING).read_text())
    assert accounting[0]["confirmed_retirement_reason"] == "backend_completion"


@pytest.mark.parametrize("mutation,reason", [
    ("drop", "sequence_gap_or_reorder"), ("occupancy", "occupancy_mismatch"),
    ("missing_id", "missing_or_foreign_request_id"), ("early_retire", "retire_without_reservation_or_proof"),
    ("missing_handoff", "invalid_submission_acknowledgement"), ("deadline", "ineligible_or_nonfifo_reservation"),
    ("missing_worker", "successful_backend_without_worker_witness"),
    ("missing_route", "missing_or_extra_attempt_correlation")])
def test_invalid_evidence_withholds_authoritative_metrics(evidence, mutation, reason):
    output, _, routes, _, rows, write = evidence
    if mutation == "drop":
        rows.pop(10)
    elif mutation == "occupancy":
        next(r for r in rows if r["event"] == "abandon")["active"] = 0
    elif mutation == "missing_id":
        next(r for r in rows if r["event"] == "abandon")["request_id"] = None
    elif mutation == "early_retire":
        row = next(r for r in rows if r["event"] == "retire")
        row["reason"] = "generation_retirement"
    elif mutation == "missing_handoff":
        rows.remove(next(r for r in rows if r["event"] == "handoff"))
    elif mutation == "deadline":
        next(r for r in rows if r["event"] == "reserve")["time"] = 2.1
    elif mutation == "missing_worker":
        routes["measurecompute-0"] = [r for r in routes["measurecompute-0"] if r["event"] != "finished"]
    elif mutation == "missing_route":
        routes["measurecompute-0"] = []
    write()
    raw = (output / RAW).read_bytes()
    result = analyze(evidence)
    assert any(issue.startswith(reason) for issue in result["invalid_reasons"])
    assert result["peak_replayed_ownership_all_phases"] is None
    assert result["measurement_latency_distributions"] is None
    assert (output / RAW).read_bytes() == raw


def test_unproven_shutdown_never_infers_retirement(evidence):
    _, _, routes, clients, rows, write = evidence
    # Keep only the accepted abandoned attempt, retain its active slot on
    # generation failure, and preserve raw uncertain/unproven shutdown.
    rows[:] = [r for r in rows[:10] if r["attempt"] not in (2, 3)]
    for r in rows:
        r["waiting"] = 0
    last = rows[-1]
    gen = {**last, "attempt": None, "request_id": None,
           "queue_deadline": None, "response_deadline": None, "reason": None, "state": "failed"}
    rows.extend([{**gen, "event": "state", "time": 1.4},
                 {**last, "event": "uncertain", "reason": None, "state": "failed", "time": 1.41},
                 {**gen, "event": "shutdown_unproven", "time": 1.42}])
    for i, r in enumerate(rows, 1):
        r["sequence"] = i
    for rid in ("measurecompute-1", "measurecompute-2"):
        routes[rid] = []
        clients[rid] = [dict(outcome="disconnect")]
    write()
    result = analyze(evidence)
    assert result["observed_uncertain_unresolved_attempts"] == [1]
    assert result["unresolved_replayed_attempts"] == [1]
    assert result["shutdown_unproven_observed"] is True
    assert result["shutdown_proven_observed"] is False
    assert "unconfirmed_or_unreconciled_guard_close" in result["invalid_reasons"]


def test_missing_final_metadata_and_reported_trailing_drop(evidence):
    output = evidence[0]
    path = output / METADATA
    metadata = json.loads(path.read_text())
    write_json(path, {**metadata, "dropped": 5})
    result = analyze(evidence)
    assert result["trailing_missing_sequences_from_metadata"] == 5
    assert "dropped_events" in result["invalid_reasons"]
    path.unlink()
    result = analyze(evidence)
    assert "missing_or_invalid_collection_metadata" in result["invalid_reasons"]
    assert result["trailing_missing_sequences_from_metadata"] is None


@pytest.mark.asyncio
async def test_slow_writer_never_accumulates_detached_batches(tmp_path, monkeypatch):
    import asyncio
    from threading import Event
    from benchmarks import guard_trace

    monkeypatch.setattr(guard_trace, "DRAIN_INTERVAL", .001)
    started = asyncio.Event()
    release = Event()
    loop = asyncio.get_running_loop()
    writes = []
    original = guard_trace._write_batch

    def slow_writer(path, batch):
        writes.append(len(batch))
        loop.call_soon_threadsafe(started.set)
        release.wait(timeout=2)
        original(path, batch)

    monkeypatch.setattr(guard_trace, "_write_batch", slow_writer)
    collector = Collector(tmp_path, capacity=2)

    def emit():
        collector.trace._append(1., None, "state", None, "starting", 0, 0, 0,
                                None, None, None, None)

    try:
        emit()
        await asyncio.wait_for(started.wait(), 1)
        for _ in range(5):
            emit()
        await asyncio.sleep(.01)
        assert writes == [1]
        assert collector.trace.dropped == 3
    finally:
        release.set()
        await collector.finish()
    assert writes == [1, 2]
    metadata = json.loads((tmp_path / METADATA).read_text())
    assert metadata["written_events"] == 3
    assert metadata["dropped"] == 3


def test_abandoned_waiter_is_censored_and_never_released_as_active(evidence):
    _, _, routes, clients, rows, write = evidence
    queued = next(r for r in rows if r["event"] == "admit_queued")
    abort = [{**queued, "event": "abandon", "reason": "cancelled", "time": 1.25},
             {**queued, "event": "deliver", "reason": "cancelled", "time": 1.26},
             {**queued, "event": "queue_removed", "reason": "abandon", "time": 1.27, "waiting": 0}]
    observed = rows[:8] + abort + rows[8:12] + rows[-3:]
    rows[:] = observed
    for i, r in enumerate(rows, 1):
        r["sequence"] = i
        if r["time"] > 1.27:
            r["waiting"] = 0
    routes["measurecompute-1"] = [
        {"event": "route_entered", "monotonic_ns": 1_090_000_000},
        {"event": "route_cancelled", "monotonic_ns": 1_280_000_000}]
    clients["measurecompute-1"] = [{"outcome": "disconnect"}]
    write()
    result = analyze(evidence)
    assert result["invalid_reasons"] == []
    counts = result["measurement_attempt_counts"]
    assert counts["admitted"] == 2
    assert counts["reserved"] == counts["retire:backend_completion"] == 1
    durations = result["measurement_latency_distributions"]
    assert durations["queued_admission_to_reservation_ms"]["n"] == 0
    assert durations["nonpromoted_queue_wait_ms"] == pytest.approx(dict(n=1,p50=170,p95=170,p99=170))


@pytest.mark.parametrize("missing", [True, False])
def test_guard_replay_requires_exact_one_compute_client_record(evidence, missing):
    _, _, _, clients, *_ = evidence
    records = clients["measurecompute-0"]
    if missing:
        records.clear()
    else:
        records.append(dict(records[0]))
    result = analyze(evidence)
    assert "missing_or_duplicate_compute_client_record:measurecompute-0" in result["invalid_reasons"]
    assert result["measurement_attempt_counts"] is None
    assert result["measurement_latency_distributions"] is None


@pytest.mark.parametrize("abandon_after_retirement", [False, True])
def test_retention_starts_at_timeout_even_with_later_abandonment(evidence, abandon_after_retirement):
    _, _, routes, _, rows, write = evidence
    # Remove queued/rejected work. The accepted record times out at 4 s,
    # remains owned until 4.3, and the adapter cancellation may race later.
    rows[:] = [r for r in rows if r["attempt"] not in (2, 3)]
    timeout = next(r for r in rows if r["event"] == "deliver")
    abandon = next(r for r in rows if r["event"] == "abandon")
    timeout.update(time=4., reason="response_timeout")
    abandon.update(time=4.35 if abandon_after_retirement else 4.2, reason="already_delivered",
                   active=0 if abandon_after_retirement else 1)
    next(r for r in rows if r["event"] == "backend_observed").update(time=4.25, backend_at=4.24)
    next(r for r in rows if r["event"] == "retire")["time"] = 4.3
    rows[-3]["time"], rows[-2]["time"], rows[-1]["time"] = 4.4, 4.5, 4.6
    rows.sort(key=lambda r: r["time"])
    for i, r in enumerate(rows, 1):
        r.update(sequence=i, waiting=0)
    routes["measurecompute-0"][1]["monotonic_ns"] = 4_380_000_000
    # Other arrivals have a client record, but no route or owner attempt.
    for rid in ("measurecompute-1", "measurecompute-2"):
        routes[rid] = []
    clients = evidence[3]
    for rid in ("measurecompute-1", "measurecompute-2"):
        clients[rid] = [{"outcome": "disconnect"}]
    write()
    result = analyze(evidence)
    assert result["invalid_reasons"] == []
    duration = result["measurement_latency_distributions"]["active_reservation_after_abandonment_or_timeout_ms"]
    assert duration == pytest.approx(dict(n=1,p50=300,p95=300,p99=300))


def test_success_after_cancelled_abandonment_is_not_a_valid_delivery(evidence):
    _, _, _, _, rows, write = evidence
    deliver = next(r for r in rows if r["event"] == "deliver")
    rows.remove(deliver)
    # Move delivery to a superficially healthy backend retirement, so
    # all other success proof conditions hold except caller abandonment.
    deliver.update(reason="success", time=1.415, active=0, waiting=1)
    rows.append(deliver)
    rows.sort(key=lambda r: r["time"])
    for i, r in enumerate(rows, 1):
        r["sequence"] = i
    write()
    result = analyze(evidence)
    assert any(r.startswith("noncancelled_delivery_after_caller_abandonment:")
               for r in result["invalid_reasons"])
    assert result["measurement_latency_distributions"] is None


@pytest.mark.parametrize("reported_reason", ["queue_timeout", "response_timeout"])
def test_late_waiting_expiry_obeys_earliest_deadline(evidence, reported_reason):
    _, _, routes, clients, rows, write = evidence
    queued = next(r for r in rows if r["event"] == "admit_queued")
    # Caller 1 abandoned but still owns the slot. Caller 2 remains queued
    # until a late timer observation at which both deadlines have elapsed.
    expiry = [{**queued, "event": "queue_removed", "reason": "expiry", "time": 4.2, "waiting": 0},
              {**queued, "event": "deliver", "reason": reported_reason, "time": 4.21, "waiting": 0}]
    complete, retire = rows[10:12]
    complete.update(time=4.25, backend_at=4.24, waiting=0)
    retire.update(time=4.3, waiting=0)
    rows[-3]["time"], rows[-2]["time"], rows[-1]["time"] = 4.4, 4.5, 4.6
    rows[:] = rows[:10] + expiry + [complete, retire] + rows[-3:]
    for i, r in enumerate(rows, 1):
        r["sequence"] = i
    routes["measurecompute-1"] = [
        {"event": "route_entered", "monotonic_ns": 1_090_000_000},
        {"event": "route_error", "code": reported_reason, "monotonic_ns": 4_220_000_000}]
    clients["measurecompute-1"] = [{"outcome": reported_reason}]
    write()
    result = analyze(evidence)
    if reported_reason == "queue_timeout":
        assert result["invalid_reasons"] == []
        assert result["measurement_attempt_counts"]["deliver:queue_timeout"] == 1
    else:
        assert any(r.startswith("timeout_without_valid_deadline_or_precedence:")
                   for r in result["invalid_reasons"])
        assert result["measurement_latency_distributions"] is None


@pytest.mark.parametrize("q,r,now,queued,expected", [
    (1., 2., 3., True, "queue_timeout"), (2., 1., 3., True, "response_timeout"),
    (1., 1., 1., True, "queue_timeout"), (1., 1., 1., False, "response_timeout"),
    (1., 2., .99, True, None), (None, 2., 2., True, "response_timeout"),
    (2., None, 2., True, "queue_timeout"), (2., None, 2., False, None)])
def test_expected_expiry_precedence_including_ties(q, r, now, queued, expected):
    from benchmarks.guard_trace import _expected_expiry
    assert _expected_expiry(q, r, now, queued=queued) == expected


def test_success_then_already_delivered_abandonment_remains_valid(evidence):
    _, _, routes, _, rows, write = evidence
    abandon, deliver = rows[8:10]
    deliver.update(time=1.411, reason="success", active=0)
    abandon.update(time=1.412, reason="already_delivered", active=0)
    rows.sort(key=lambda r: r["time"])
    for i, row in enumerate(rows, 1):
        row["sequence"] = i
    routes["measurecompute-0"][1]["monotonic_ns"] = 1_413_000_000
    write()
    result = analyze(evidence)
    assert result["invalid_reasons"] == []
    assert result["measurement_attempt_counts"]["abandon:already_delivered"] == 1
    assert result["measurement_latency_distributions"]["active_reservation_after_abandonment_or_timeout_ms"]["n"] == 0


def test_optional_accounting_sink_is_read_only_and_matches_legacy_artifact(evidence):
    output, arrivals, routes, clients, *_ = evidence
    result = analyze(evidence)
    path = output / ACCOUNTING
    expected = json.loads(path.read_text())
    path.unlink()
    path.mkdir()
    records = []
    invalid = []
    actual = replay(output, arrivals, routes, clients, 1, 1, False, invalid, accounting_records=records)
    assert not invalid and actual == result
    assert json.loads(json.dumps(records)) == expected
    assert path.is_dir()
