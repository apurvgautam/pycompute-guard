from dataclasses import replace
import json
from pathlib import Path

import pytest

from benchmarks import shared_coordinator, shared_smoke_report
from benchmarks.shared_weighted_report import summarize_weighted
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


def test_exact_weighted_window() -> None:
    summary = summarize_weighted([event(i) for i in range(126)], WEIGHTS)
    assert summary["qualifying_windows"] == 1
    assert summary["lowest_normalized_jain"] == 1.0
    assert summary["jain_gate_met"]
    assert summary["opportunity_floor_violations"] == []


def test_missing_eligibility_splits_window() -> None:
    events = [event(i) if i != 63 else event(i, eligible=(WHEEL[i % len(WHEEL)],)) for i in range(126)]
    summary = summarize_weighted(events, WEIGHTS)
    assert summary["excluded_opportunities"] == {"ineligible_project": 1}
    assert summary["qualifying_windows"] == 0
    assert summary["jain_gate_met"] is None


def test_skips_while_eligible_are_visible() -> None:
    summary = summarize_weighted([event(i, project="c") for i in range(20)], WEIGHTS)
    assert summary["opportunity_floor_violations"] == ["a", "b"]
    assert summary["peak_skipped_eligible_opportunities"] == {"a": 20, "b": 20, "c": 0}


@pytest.mark.parametrize("field", ["token", "deadline", "missing", "project"])
def test_rejects_broken_grant_evidence(field: str) -> None:
    row = event(0)
    grant = row.grants[0]
    broken = {
        "token": (replace(grant, token_index=7),),
        "deadline": (replace(grant, queued_deadline_ns=10),),
        "missing": (),
        "project": (replace(grant, project_id="b"),),
    }
    with pytest.raises(ValueError):
        summarize_weighted([replace(row, grants=broken[field])], WEIGHTS)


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
