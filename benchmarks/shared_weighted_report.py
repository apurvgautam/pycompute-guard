"""Grant-opportunity checks for the bounded weighted reference subset."""
from __future__ import annotations

from collections import Counter, deque
from collections.abc import Mapping, Sequence
from fractions import Fraction
from typing import Any

from pycompute_guard._coordinator_trace import (
    GrantTrace, TraceOutcome, TransactionTrace, WeightedTransactionTrace,
)

_WINDOW = 126
_GAP = 20


def _ordered_grants(events: Sequence[TransactionTrace], weights: Mapping[str, int]) -> list[GrantTrace]:
    grants: list[GrantTrace] = []
    for event in events:
        if not isinstance(event, WeightedTransactionTrace):
            raise ValueError("Missing weighted transaction trace")
        if event.outcome != TraceOutcome.COMMITTED:
            if event.grants:
                raise ValueError("Uncommitted weighted grant")
            continue
        by_identity = {
            (change.slot_id, change.after.generation, change.lane, change.after.seq): change
            for change in event.changes
            if change.after.state == "GRANTED" and
            (change.before.state != "GRANTED" or change.before.seq != change.after.seq)
        }
        last_decision = event.owner_entry_ns
        for grant in event.grants:
            identity = grant.slot_id, grant.generation, grant.lane, grant.seq
            delta = by_identity.pop(identity, None)
            eligible = set(grant.eligible_projects)
            if (delta is None or delta.project_id != grant.project_id or grant.project_id not in weights
                    or len(eligible) != len(grant.eligible_projects) or not eligible <= weights.keys()
                    or type(grant.token_index) is not int or not 0 <= grant.token_index < sum(weights.values())
                    or last_decision is None or event.commit_confirmed_ns is None
                    or type(grant.decision_ns) is not int
                    or not last_decision <= grant.decision_ns <= event.commit_confirmed_ns):
                raise ValueError("Weighted grant trace does not match a committed transition")
            if delta.before.state == "QUEUED":
                if (grant.project_id not in eligible or type(grant.queued_deadline_ns) is not int
                        or grant.queued_deadline_ns <= grant.decision_ns):
                    raise ValueError("Weighted promotion lacks deadline or eligibility evidence")
            elif eligible or grant.queued_deadline_ns is not None:
                raise ValueError("Direct grant bypassed eligible queued demand")
            grants.append(grant)
            last_decision = grant.decision_ns
        if by_identity:
            raise ValueError("Missing ordered grant for a committed transition")
    return grants


def summarize_weighted(events: Sequence[TransactionTrace], weights: Mapping[str, int]) -> dict[str, Any]:
    """Measure one previously validated, finalized owner epoch.

    The calling reduction must join the transaction results to independent
    client claim and worker records. These measurements use pre-grant
    projects from the owner trace, not counts inferred from offered load.
    """
    if not weights or any(type(w) is not int or w < 1 for w in weights.values()) or sum(weights.values()) > 20:
        raise ValueError("Invalid weighted project map")
    ordered = _ordered_grants(events, weights)
    window: deque[str] = deque()
    counts: Counter[str] = Counter()
    streak = dict.fromkeys(weights, 0)
    max_skips = dict.fromkeys(weights, 0)
    excluded = Counter()
    windows = 0
    lowest: Fraction | None = None
    projects = set(weights)
    for grant in ordered:
        selected, eligible = grant.project_id, set(grant.eligible_projects)
        for project in weights:
            streak[project] = streak[project] + 1 if project in eligible and selected != project else 0
            max_skips[project] = max(max_skips[project], streak[project])
        if eligible != projects:
            excluded["direct_grant" if not eligible else "ineligible_project"] += 1
            window.clear()
            counts.clear()
            continue
        window.append(selected)
        counts[selected] += 1
        if len(window) > _WINDOW:
            counts[window.popleft()] -= 1
        if len(window) == _WINDOW:
            normalized = [Fraction(counts[p], w) for p, w in weights.items()]
            jain = sum(normalized) ** 2 / (len(weights) * sum(n * n for n in normalized))
            lowest = jain if lowest is None else min(lowest, jain)
            windows += 1
    return {
        "observed_grants": len(ordered),
        "excluded_opportunities": dict(excluded),
        "qualifying_windows": windows,
        "required_contiguous_opportunities": _WINDOW,
        "lowest_normalized_jain": float(lowest) if lowest is not None else None,
        "jain_gate_met": lowest >= Fraction(95, 100) if lowest is not None else None,
        "peak_skipped_eligible_opportunities": max_skips,
        "opportunity_floor_violations": [p for p in weights if max_skips[p] >= _GAP],
    }
