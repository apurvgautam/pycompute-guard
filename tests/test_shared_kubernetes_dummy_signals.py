"""Exercise the dummy handoff with in-memory records and inert signal envelopes."""
from dataclasses import replace
import json
import os
import socket
import subprocess

import pytest

from examples.shared_kubernetes import workload
from scripts import shared_kubernetes_dummy_signals as signals


@pytest.fixture
def pins():
    return signals.Expected(
        run="dummy-review", recipient_uid="01234567-89ab-cdef-0123-456789abcdef",
        generation=3, a_task="dummy-a-task", a_worker="dummy-a-worker", b_attempt="dummy-b-attempt",
        queue_timeout_ms=30000, challenge_step=5, challenge_marker="dummy-challenge",
        release_step=8, release_marker="dummy-release",
    )


@pytest.fixture
def trace():
    b = dict(run="dummy-review", role="B", b_attempt="dummy-b-attempt")
    a = dict(b, role="A", recipient_uid="01234567-89ab-cdef-0123-456789abcdef", generation=3,
             a_task="dummy-a-task", a_worker="dummy-a-worker", b_state="queued")
    challenge = dict(a, purpose="challenge", step=5, marker="dummy-challenge", a_state="held")
    release = dict(a, purpose="release", step=8, marker="dummy-release", a_state="held")
    return {"schema": "pcg-kubernetes-dummy-signals-v1", "events": [
        dict(b, event="b_admitted", at_ms=100, a_state="held", b_state="admitted"),
        dict(b, event="b_queued_observed", at_ms=130, a_state="held", b_state="queued"),
        dict(a, event="caller_cancelled", at_ms=170, a_state="held"),
        dict(challenge, event="signal_issued", at_ms=250),
        dict(challenge, event="signal_observed", at_ms=400),
        dict(challenge, event="signal_acknowledged", at_ms=520),
        dict(release, event="signal_issued", at_ms=800),
        dict(release, event="signal_observed", at_ms=1700),
        dict(release, event="signal_acknowledged", at_ms=2200, a_state="released"),
        dict(a, event="a_completed", at_ms=2600, a_state="completed"),
        dict(b, event="b_promoted_observed", at_ms=3100, a_state="completed", b_state="promoted"),
    ]}


def _unresolved(reason):
    return {"scope": "synthetic-only", "result": "unresolved", "reason": reason, "authority": 0}


def _consistent(elapsed_ms):
    return {"scope": "synthetic-only", "result": "consistent", "elapsed_ms": elapsed_ms, "authority": 0}


def test_signal_delays_fit_on_either_monotonic_timeline(trace, pins):
    assert signals.check(trace, pins) == _consistent(3000)
    for row, at_ms in zip(trace["events"], (8000, 8005, 8060, 8130, 8150, 8550, 8570, 8600, 8840, 9150, 9400)):
        row["at_ms"] = at_ms
    assert signals.check(trace, pins) == _consistent(1400)


@pytest.mark.parametrize(("elapsed", "result"), [
    (29999, _consistent(29999)), (30000, _unresolved("deadline")), (30001, _unresolved("deadline")),
])
def test_queue_deadline_begins_at_admission(trace, pins, elapsed, result):
    admitted, observed = trace["events"][:2]
    promoted = trace["events"][-1]
    promoted["at_ms"] = admitted["at_ms"] + elapsed
    assert promoted["at_ms"] - observed["at_ms"] < pins.queue_timeout_ms
    assert signals.check(trace, pins) == result


def test_smaller_preregistered_timeout(trace, pins):
    assert signals.check(trace, replace(pins, queue_timeout_ms=3001)) == _consistent(3000)
    assert signals.check(trace, replace(pins, queue_timeout_ms=3000)) == _unresolved("deadline")


@pytest.mark.parametrize("timeout", [0, 30001, True, False, 30000.0, "30000", None])
def test_invalid_timeout_pins(trace, pins, timeout):
    assert signals.check(trace, replace(pins, queue_timeout_ms=timeout)) == _unresolved("pins")


@pytest.mark.parametrize("changes", [
    {"release_step": 4}, {"release_step": 5}, {"release_marker": "dummy-challenge"},
    {"challenge_step": True}, {"generation": True}, {"a_worker": "dummy-b-attempt"},
    {"challenge_marker": "unreadable"},
])
def test_invalid_identity_and_signal_pins(trace, pins, changes):
    assert signals.check(trace, replace(pins, **changes)) == _unresolved("pins")


@pytest.mark.parametrize("value", [170, 169, 250.0, "250", True, None])
def test_duplicate_regressing_and_invalid_timestamps(trace, pins, value):
    trace["events"][3]["at_ms"] = value
    assert signals.check(trace, pins) == _unresolved("clock")


@pytest.mark.parametrize(("anchor_index", "at_ms", "result"), [
    pytest.param(0, -1, _unresolved("clock"), id="start-below-minimum"),
    pytest.param(0, 0, _consistent(3000), id="start-at-minimum"),
    pytest.param(-1, 2**31 - 1, _consistent(3000), id="end-at-maximum"),
    pytest.param(-1, 2**31, _unresolved("clock"), id="end-above-maximum"),
    pytest.param(0, 2**8192, _unresolved("clock"), id="huge-shift"),
])
def test_relative_clock_bounds_on_shifted_timeline(trace, pins, anchor_index, at_ms, result):
    events = trace["events"]
    shift = at_ms - events[anchor_index]["at_ms"]
    for event in events:
        event["at_ms"] += shift
    assert signals.check(trace, pins) == result


def test_missing_timestamp(trace, pins):
    del trace["events"][3]["at_ms"]
    assert signals.check(trace, pins) == _unresolved("fields")


@pytest.mark.parametrize(("index", "changes"), [
    (0, {"b_attempt": "other-dummy-b"}),
    (1, {"b_attempt": "other-dummy-b"}),
    (2, {"a_state": "released"}),
    (3, {"recipient_uid": "11234567-89ab-cdef-0123-456789abcdef"}),
    (4, {"generation": 4}),
    (5, {"step": 6}),
    (5, {"a_worker": "other-dummy-worker"}),
    (6, {"purpose": "challenge"}),
    (6, {"b_state": "working"}),
    (7, {"marker": "other-dummy-marker"}),
    (8, {"role": "B"}),
    (9, {"a_task": "other-dummy-task"}),
    (9, {"a_worker": "other-dummy-worker"}),
    (10, {"run": "other-dummy-run"}),
    (10, {"b_attempt": "other-dummy-b"}),
])
def test_each_phase_has_exact_bindings(trace, pins, index, changes):
    trace["events"][index].update(changes)
    assert signals.check(trace, pins) == _unresolved("contradiction")


@pytest.mark.parametrize(("start", "stale_step", "stale_marker"), [
    (3, 4, "stale-challenge"), (6, 7, "stale-release"),
])
def test_internally_consistent_stale_triplet(trace, pins, start, stale_step, stale_marker):
    for row in trace["events"][start:start + 3]:
        row.update(step=stale_step, marker=stale_marker)
    assert signals.check(trace, pins) == _unresolved("contradiction")


@pytest.mark.parametrize(("destination", "source"), [
    ((6, 7, 8), (3, 4, 5)),                 # Duplicate the complete challenge triplet.
    ((4, 7), (7, 4)),                       # Cross the two signal observations.
    ((3, 4, 5, 6, 7, 8), (6, 7, 8, 3, 4, 5)),  # Release before the challenge.
    ((4, 5), (5, 4)),                       # Acknowledge before observing.
    ((5, 6), (6, 5)),                       # Issue release before challenge acknowledgement.
    ((9, 10), (10, 9)),                     # Promote B before A completes.
])
def test_inconsistent_sequence_with_increasing_times(trace, pins, destination, source):
    rows = trace["events"][:]
    for target, original in zip(destination, source):
        trace["events"][target] = dict(rows[original], at_ms=rows[target]["at_ms"])
    assert signals.check(trace, pins)["result"] == "unresolved"


@pytest.mark.parametrize("index", [1, 5, 8, 9])
def test_missing_required_events(trace, pins, index):
    del trace["events"][index]
    assert signals.check(trace, pins) == _unresolved("events")


def test_early_b_work_and_extra_events(trace, pins):
    row = dict(trace["events"][1], event="b_work_started", b_state="working", at_ms=140)
    trace["events"].insert(2, row)
    assert signals.check(trace, pins) == _unresolved("events")
    del trace["events"][3]
    assert signals.check(trace, pins)["result"] == "unresolved"


@pytest.mark.parametrize(("key", "value", "reason"), [
    ("generation", True, "type"), ("marker", ["dummy-challenge"], "type"),
    ("at_ms", "unreadable", "unreadable"), ("extra", "rejected-dummy-input", "fields"),
])
def test_bad_event_fields(trace, pins, key, value, reason):
    trace["events"][3][key] = value
    assert signals.check(trace, pins) == _unresolved(reason)


def test_missing_binding_field(trace, pins):
    del trace["events"][5]["a_worker"]
    assert signals.check(trace, pins) == _unresolved("fields")


def test_closed_schema_and_unreadable_inputs(trace, pins):
    assert signals.check(None, pins) == _unresolved("fields")
    assert signals.check(dict(trace, extra=True), pins) == _unresolved("fields")
    assert signals.check(dict(trace, schema="pcg-kubernetes-dummy-signals-v2"), pins) == _unresolved("schema")
    assert signals.check(dict(trace, events=tuple(trace["events"])), pins) == _unresolved("events")
    assert signals.check("unreadable", pins) == _unresolved("unreadable")
    assert signals.check(dict(trace, events="unreadable"), pins) == _unresolved("unreadable")
    trace["events"][3] = "unreadable"
    assert signals.check(trace, pins) == _unresolved("unreadable")


def test_rejection_returns_only_fixed_fields(trace, pins):
    rejected_marker = "rejected-dummy-marker"
    trace["events"][3]["marker"] = rejected_marker
    result = signals.check(trace, pins)
    assert result == _unresolved("contradiction")
    assert rejected_marker not in json.dumps(result)


@pytest.mark.parametrize(("start", "purpose", "kind"), [(3, "challenge", "challenge"), (6, "release", "barrier")])
def test_workload_signal_envelopes_use_the_same_pins(trace, pins, start, purpose, kind):
    step = getattr(pins, f"{purpose}_step")
    pinned_marker = getattr(pins, f"{purpose}_marker")
    binding = dict(run=pins.run, recipient_uid=pins.recipient_uid, generation=pins.generation,
                   step=step, kind=kind)

    def envelope(marker):
        payload = dict(binding, value=marker)
        return (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("ascii")

    raw = envelope(pinned_marker)
    assert workload.parse_signal(raw, **binding) == pinned_marker
    for mismatch in ({"run": "other-dummy-run"}, {"recipient_uid": "11234567-89ab-cdef-0123-456789abcdef"},
                     {"generation": 4}, {"step": step + 1}, {"kind": "evidence"}):
        with pytest.raises(ValueError, match="binding mismatch"):
            workload.parse_signal(raw, **dict(binding, **mismatch))

    unpinned_marker = workload.parse_signal(envelope("other-dummy-marker"), **binding)
    assert unpinned_marker == "other-dummy-marker"
    for row in trace["events"][start:start + 3]:
        row["marker"] = unpinned_marker
    assert signals.check(trace, pins) == _unresolved("contradiction")


def test_validator_has_no_process_or_network_effects(trace, pins, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("validator reached a process or network entry point")

    with monkeypatch.context() as local:
        local.setattr(os, "environ", {})
        local.setattr(os, "system", unexpected)
        local.setattr(os, "posix_spawn", unexpected, raising=False)
        local.setattr(subprocess, "Popen", unexpected)
        local.setattr(socket, "socket", unexpected)
        local.setattr(socket, "getaddrinfo", unexpected)
        assert signals.check(trace, pins) == _consistent(3000)
        assert signals.check("unreadable", pins) == _unresolved("unreadable")
