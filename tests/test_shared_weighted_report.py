from dataclasses import replace
import json
from pathlib import Path

import pytest

from benchmarks import shared_coordinator, shared_smoke_report
from benchmarks.shared_weighted_report import summarize_weighted
from pycompute_guard._coordinator_schema import MAX_SEQUENCE
from pycompute_guard._coordinator_trace import (
    GrantTrace, LaneTraceChange, LaneTraceState, TraceOutcome, WeightedTransactionTrace,
)

WEIGHTS = {"a": 1, "b": 2, "c": 4}
WHEEL = ("c", "b", "c", "a", "c", "b", "c")


def event(i: int, *, project: str | None = None,
          eligible: tuple[str, ...] = ("a", "b", "c")) -> WeightedTransactionTrace:
    index = i % len(WHEEL)
    project = WHEEL[index] if project is None else project
    slot = "slot-" + project
    queued = LaneTraceState(1, i + 1, "QUEUED", False, 1)
    granted = LaneTraceState(1, i + 1, "GRANTED", False, None)
    changes = (LaneTraceChange(slot, project, 1, queued, granted),)
    grants = (GrantTrace(project, slot, 1, 1, i + 1, 10, 11, index, eligible),)
    return WeightedTransactionTrace(i + 1, "TICK", None, None, None, None, None, None,
                                    9, 12, TraceOutcome.COMMITTED, changes, grants)


def with_waiting_projects(events: list[WeightedTransactionTrace]) -> list[WeightedTransactionTrace]:
    # Established waiting records for the other projects. Grant rows
    # separately describe the promoted FIFO head at each decision.
    waiting = tuple(LaneTraceChange(
        f"backing-{p}", p, 2,
        LaneTraceState(1, 0, "INITIAL", False, None),
        LaneTraceState(1, 1, "QUEUED", False, 1),
    ) for p in WEIGHTS)
    prelude = replace(event(0), sequence=0, changes=waiting, grants=())
    return [prelude, *events]


def test_exact_weighted_window() -> None:
    summary = summarize_weighted(with_waiting_projects([event(i) for i in range(126)]), WEIGHTS)
    assert summary["qualifying_windows"] == 1
    assert summary["lowest_normalized_jain"] == 1.0
    assert summary["jain_gate_met"]
    assert summary["opportunity_floor_violations"] == []


def test_missing_eligibility_splits_window() -> None:
    events = [event(i) if i != 63 else event(i, eligible=(WHEEL[i % len(WHEEL)],)) for i in range(126)]
    summary = summarize_weighted(with_waiting_projects(events), WEIGHTS)
    assert summary["excluded_opportunities"] == {"ineligible_project": 1}
    assert summary["qualifying_windows"] == 0
    assert summary["jain_gate_met"] is None


def test_skips_while_eligible_are_visible() -> None:
    summary = summarize_weighted(with_waiting_projects([event(i) for i in range(20)]), WEIGHTS)
    assert summary["opportunity_floor_violations"] == []
    assert summary["peak_skipped_eligible_opportunities"] == {"a": 6, "b": 3, "c": 1}


@pytest.mark.parametrize("field", ["token", "wrong_owner", "deadline", "missing", "project", "bool_identity"])
def test_rejects_broken_grant_evidence(field: str) -> None:
    row = event(0)
    grant = row.grants[0]
    broken = {
        "token": (replace(grant, token_index=7),),
        "wrong_owner": (replace(grant, token_index=1),),
        "bool_identity": (replace(grant, generation=True),),
        "deadline": (replace(grant, queued_deadline_ns=10),),
        "missing": (),
        "project": (replace(grant, project_id="b"),),
    }
    with pytest.raises(ValueError):
        summarize_weighted([replace(row, grants=broken[field])], WEIGHTS)


def test_rejects_consistently_out_of_range_sequence() -> None:
    row = event(0)
    change = row.changes[0]
    impossible_seq = MAX_SEQUENCE + 1
    change = replace(change, before=replace(change.before, seq=impossible_seq),
                     after=replace(change.after, seq=impossible_seq))
    row = replace(row, changes=(change,), grants=(replace(row.grants[0], seq=impossible_seq),))
    with pytest.raises(ValueError, match="Invalid weighted grant identity"):
        summarize_weighted(with_waiting_projects([row]), WEIGHTS)


def test_rejects_eligible_project_without_a_queued_lane() -> None:
    with pytest.raises(ValueError, match="eligibility evidence"):
        summarize_weighted([event(0)], WEIGHTS)


def test_rejects_skipped_weighted_turn() -> None:
    first, second = event(0), event(2)
    with pytest.raises(ValueError, match="cycle order"):
        summarize_weighted(with_waiting_projects([first, second]), WEIGHTS)


def test_rejects_restart_inside_an_owner_epoch() -> None:
    first, second = event(0), event(2)
    inserted = replace(event(1), operation="STARTUP", changes=(), grants=())
    with pytest.raises(ValueError, match="Unexpected restart"):
        summarize_weighted(with_waiting_projects([first, inserted, second]), WEIGHTS)


def test_weighted_trace_round_trip(tmp_path: Path) -> None:
    meta = {
        "schema_version": 2, "status": "complete", "issues": [], "reference_claim": False,
        "service_joined": True, "service_succeeded": True, "ready_observed": True,
        "stop_requested": True, "dropped": 0, "collection_finalized": True, "written_events": 1,
    }
    row = event(0)
    (tmp_path / shared_coordinator.METADATA).write_text(json.dumps(meta))
    raw = shared_coordinator._event_row(row)
    (tmp_path / shared_coordinator.RAW).write_text(json.dumps(raw) + "\n")
    assert shared_smoke_report._coordinator_batch(tmp_path).events == [row]

    raw["weighted_grants"][0]["eligible_projects"] = "abc"
    (tmp_path / shared_coordinator.RAW).write_text(json.dumps(raw) + "\n")
    with pytest.raises(ValueError, match="invalid_weighted_grant_format"):
        shared_smoke_report._coordinator_batch(tmp_path)
