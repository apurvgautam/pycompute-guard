"""Grant-opportunity checks for the bounded weighted reference subset."""
from __future__ import annotations

from collections import Counter, deque
from collections.abc import Mapping, Sequence
from fractions import Fraction
from typing import Any

from pycompute_guard._coordinator_schema import MAX_SEQUENCE
from pycompute_guard._coordinator_trace import (
    GrantTrace, TraceOutcome, TransactionTrace, WeightedTransactionTrace,
)

_WINDOW = 126
_GAP = 20


def _ordered_grants(events: Sequence[TransactionTrace], weights: Mapping[str, int]) -> list[GrantTrace]:
    cycle = tuple(project for _, project in sorted(
        (Fraction(2 * index + 1, 2 * weight), project)
        for project, weight in weights.items() for index in range(weight)
    ))
    next_token: int | None = None
    queued: dict[tuple[str, int], str] = {}
    grants: list[GrantTrace] = []
    for index, event in enumerate(events):
        if event.operation == "STARTUP" and index != 0:
            raise ValueError("Unexpected restart in a single-owner trace")
        if not isinstance(event, WeightedTransactionTrace):
            raise ValueError("Missing weighted transaction trace")
        if event.outcome != TraceOutcome.COMMITTED:
            if event.grants:
                raise ValueError("Uncommitted weighted grant")
            continue
        # Expiry, settlement-command cancellation and fencing run before
        # promotions. Track remaining queued rows across committed events
        # and remove each promoted head in its witnessed grant order.
        for change in event.changes:
            if change.before.state != "QUEUED":
                continue
            key = change.slot_id, change.lane
            if change.after.state in ("QUEUED", "GRANTED"):
                queued[key] = change.project_id
            else:
                queued.pop(key, None)
        by_identity = {
            (change.slot_id, change.after.generation, change.lane, change.after.seq): change
            for change in event.changes
            if change.after.state == "GRANTED" and
            (change.before.state != "GRANTED" or change.before.seq != change.after.seq)
        }
        last_decision = event.owner_entry_ns
        for grant in event.grants:
            if (type(grant.project_id) is not str or type(grant.slot_id) is not str
                    or any(type(number) is not int or not 1 <= number <= MAX_SEQUENCE
                           for number in (grant.generation, grant.lane, grant.seq))
                    or grant.lane > 64
                    or type(grant.eligible_projects) is not tuple
                    or any(type(project) is not str for project in grant.eligible_projects)):
                raise ValueError("Invalid weighted grant identity or eligible set")
            identity = grant.slot_id, grant.generation, grant.lane, grant.seq
            delta = by_identity.pop(identity, None)
            eligible = set(grant.eligible_projects)
            if (delta is None or delta.project_id != grant.project_id
                    or len(eligible) != len(grant.eligible_projects) or not eligible <= weights.keys()
                    or type(grant.token_index) is not int or not 0 <= grant.token_index < len(cycle)
                    or cycle[grant.token_index] != grant.project_id
                    or last_decision is None or event.commit_confirmed_ns is None
                    or type(grant.decision_ns) is not int
                    or not -2**63 <= grant.decision_ns < 2**63
                    or not last_decision <= grant.decision_ns <= event.commit_confirmed_ns):
                raise ValueError("Weighted grant trace does not match a committed transition")
            if delta.before.state == "QUEUED":
                if (grant.project_id not in eligible or type(grant.queued_deadline_ns) is not int
                        or not grant.decision_ns < grant.queued_deadline_ns < 2**63
                        or eligible - set(queued.values())):
                    raise ValueError("Weighted promotion lacks deadline or eligibility evidence")
                queued.pop((grant.slot_id, grant.lane), None)
            elif eligible or grant.queued_deadline_ns is not None:
                raise ValueError("Direct grant bypassed eligible queued demand")
            if next_token is not None:
                demand = eligible or {grant.project_id}
                expected = next(
                    (next_token + offset) % len(cycle) for offset in range(len(cycle))
                    if cycle[(next_token + offset) % len(cycle)] in demand
                )
                if grant.token_index != expected:
                    raise ValueError("Weighted grant token breaks committed cycle order")
            next_token = (grant.token_index + 1) % len(cycle)
            grants.append(grant)
            last_decision = grant.decision_ns
        if by_identity:
            raise ValueError("Missing ordered grant for a committed transition")
        for change in event.changes:
            if change.after.state == "QUEUED":
                queued[change.slot_id, change.lane] = change.project_id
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
