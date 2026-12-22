"""Pure replay of synthetic witnesses for primary-H-0.7R-rep-01 only.

The caller supplies a trusted projection of a separately validated block and
four independent sets of trial pins for one attempt. Never construct either
from the witness stream.
Process digests stand for complete identities (including start ticks, namespaces
and root). Event digests stand for independently checked phase-specific evidence,
including launch controls, both readiness observations, three-worker coverage,
accounting, retirement, exits and final cleanup. They must bind the trial and
all prerequisite observations. This module only compares those opaque pins.
It cannot inspect evidence, authenticate it, prove ownership or detect replay
across calls. No result authorizes any action or certifies a benchmark.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

_NS = 1_000_000_000
_MODES = ("unmanaged", "bounded", "uvicorn", "protected")
_ROLES = ("supervisor", "application", "generator")
# Fixed serialization for this fixture, including exits. Each position has
# fresh role identities. Time boundaries represent synthetic logical events.
_PHASES = {
    "prepare": "supervisor",
    "app_launch": "application",
    "generator_launch": "generator",
    "ready": "application",
    "verified": "generator",
    "release": "supervisor",
    "warmup": "generator",
    "workers": "supervisor",
    "measure": "generator",
    "stop": "generator",
    "drain": "supervisor",
    "close": "application",
    "app_exit": "supervisor",
    "generator_exit": "supervisor",
    "cleanup": "supervisor",
    "seal": "supervisor",
}
_PREREQUISITE_ABORTS = (
    "runtime_mismatch", "affinity_overlap", "hidden_ancestors", "readiness_failed",
    "placement_drift",
)
_ABORTS = (
    *_PREREQUISITE_ABORTS, "worker_coverage", "cap", "cutoff", "transport", "terminal_gap",
    "trace_loss", "generator_gap", "owned_work", "leftover_children", "forced_cleanup",
    "unexpected_exit", "timeout", "unknown",
)


@dataclass(frozen=True)
class Replay:
    """Descriptive state only. RECORDED means the shutdown pins matched.

    sealed_positions counts the leading positions with an uninterrupted
    ordered seal. Any failure leaves all later positions unexamined.
    """

    status: str
    sealed_positions: int
    last_phase: str | None
    reasons: tuple[str, ...]
    cleanup: str
    next_phase: str | None


class _Rejected(ValueError):
    pass


def _require(test: bool, reason: str) -> None:
    if not test:
        raise _Rejected(reason)


def _shape(row: Any, keys: tuple[str, ...]) -> None:
    _require(type(row) is dict and len(row) == len(keys)
             and all(type(k) is str and len(k) <= 32 and k in keys for k in row),
             "record fields")


def _integer(value: Any, low: int = 0, high: int = 2**63 - 1) -> None:
    _require(type(value) is int and low <= value <= high, "integer range")


def _hex(value: Any, size: int = 64) -> None:
    _require(type(value) is str and len(value) == size
             and re.fullmatch("[0-9a-f]+", value) is not None, "hex pin")


def _match(row: dict[str, Any], **pins: Any) -> None:
    for key, pin in pins.items():
        _require(type(row[key]) is type(pin) and row[key] == pin, key)


def _check_pins(block: dict[str, Any], expected: list[dict[str, Any]]) -> None:
    _shape(block, ("schema_version", "block_id", "block_sha256", "trace_sha256", "modes", "duration_s"))
    _match(block, schema_version=1, block_id="primary-H-0.7R-rep-01")
    _hex(block["block_sha256"])
    _hex(block["trace_sha256"])
    _integer(block["duration_s"], 180, 1800)
    modes = block["modes"]
    _require(type(modes) is list and len(modes) == 4
             and all(type(m) is str and m in _MODES for m in modes)
             and len(set(modes)) == 4, "mode order")
    _require(type(expected) is list and len(expected) == 4, "four positions")
    seen: set[str | int] = set()
    previous = -1
    for index, trial in enumerate(expected):
        _shape(trial, ("schema_version", "attempt_id", "trial_id", "trial_sha256", "boot_id",
                       "port", "prepare_ns", "origin_ns", "teardown_ns", "seal_ns", "roles", "proofs"))
        _match(trial, schema_version=1)
        if index == 0:
            _hex(trial["attempt_id"], 32)
            seen.add(trial["attempt_id"])
        else:
            _match(trial, attempt_id=expected[0]["attempt_id"])
        _hex(trial["boot_id"], 32)
        _match(trial, boot_id=expected[0]["boot_id"])
        _integer(trial["port"], 1, 65535)
        for field in ("prepare_ns", "origin_ns", "teardown_ns", "seal_ns"):
            _integer(trial[field])
        end = trial["origin_ns"] + (60 + block["duration_s"]) * _NS
        _require(previous < trial["prepare_ns"] < trial["origin_ns"]
                 and end + 120 * _NS < trial["teardown_ns"] < trial["seal_ns"], "deadlines")
        previous = trial["seal_ns"]
        _shape(trial["roles"], _ROLES)
        _shape(trial["proofs"], (*_PHASES, "abort"))
        fresh = [trial["trial_id"], trial["trial_sha256"]]
        _hex(trial["trial_id"], 32)
        _hex(trial["trial_sha256"])
        for role in trial["roles"].values():
            _shape(role, ("pid", "process_sha256", "inventory_sha256"))
            _integer(role["pid"], 1, 2**31 - 1)
            _hex(role["process_sha256"])
            _hex(role["inventory_sha256"])
            fresh.extend((role["pid"], role["process_sha256"]))
        for proof in trial["proofs"].values():
            _hex(proof)
            fresh.append(proof)
        for value in fresh:
            _require(value not in seen, "reused identity or proof")
            seen.add(value)


def _window(phase: str, trial: dict[str, Any], end: int, stop: int) -> tuple[int, int]:
    start, origin = trial["prepare_ns"], trial["origin_ns"]
    measure = origin + 60 * _NS
    if phase == "prepare":
        return start, start
    if phase == "warmup":
        return origin, origin
    if phase == "workers":
        return origin, measure - 1
    if phase == "measure":
        return measure, measure
    if phase == "stop":
        return stop, stop
    if phase == "drain":
        return stop, stop + 120 * _NS
    if phase in ("close", "app_exit", "generator_exit", "cleanup"):
        return start, trial["teardown_ns"] - (end - stop)
    if phase == "seal":
        return end, trial["seal_ns"]
    return start, origin - 1


def _remaining(done: list[str]) -> list[str]:
    phases = []
    if "generator_launch" in done:
        phases.extend(("stop", "drain"))
    if "app_launch" in done:
        phases.extend(("close", "app_exit"))
    if "generator_launch" in done:
        phases.append("generator_exit")
    phases.append("cleanup")
    return [p for p in phases if p not in done]


def validate_attempt(block: dict[str, Any], records: list[dict[str, Any]],
                     expected: list[dict[str, Any]], now_ns: int) -> Replay:
    """Replay a finite prefix against independent pins and an injected clock.

    See tests/test_benchmark_reference_witness.py for complete v1 examples.
    next_phase names missing evidence only. An explicit supervisor abort can
    be followed solely by remaining shutdown evidence for observed launches.
    Unbound or contradictory records stop replay with cleanup unknown.
    """
    sealed = cursor = 0
    last = None
    reasons: list[str] = []
    status = "BLOCKED"
    try:
        _integer(now_ns)
        _check_pins(block, expected)
        _require(type(records) is list and len(records) <= 4 * len(_PHASES), "record limit")
        for position, trial in enumerate(expected, 1):
            done: list[str] = []
            pending = list(_PHASES)
            sequences = dict.fromkeys(_ROLES, 0)
            previous = trial["prepare_ns"]
            end = stop = trial["origin_ns"] + (60 + block["duration_s"]) * _NS
            common = dict(schema_version=1, block_sha256=block["block_sha256"],
                          trace_sha256=block["trace_sha256"], position=position,
                          mode=block["modes"][position - 1],
                          **{k: trial[k] for k in ("attempt_id", "trial_id", "trial_sha256",
                                                   "boot_id", "port")})
            while pending:
                phase = pending[0]
                low, high = _window(phase, trial, end, stop)
                if cursor == len(records):
                    expired = now_ns > high
                    missing = ("expired " if expired else "missing ") + phase
                    if reasons and expired:
                        status = "INVALID"
                    return Replay(status if reasons or expired else "INCOMPLETE", sealed,
                                  last, (*reasons, missing), "UNKNOWN",
                                  None if expired else phase)
                row = records[cursor]
                _shape(row, (*common, "role", "sequence", "event", "at_ns", "pid",
                             "process_sha256", "inventory_sha256", "proof_sha256", "reason"))
                _match(row, **common)
                at = row["at_ns"]
                _integer(at)
                _require(previous <= at, "nonmonotonic timestamp")
                _require(at <= now_ns, "future timestamp")
                _require(at <= high, "expired " + phase)
                _require(type(row["event"]) is str, "event")
                abort = row["event"] == "abort"
                event = "abort" if abort else phase
                role = "supervisor" if abort else _PHASES[phase]
                sequences[role] += 1
                _match(row, event=event, role=role, sequence=sequences[role],
                       **trial["roles"][role], proof_sha256=trial["proofs"][event])
                if abort:
                    _require(not reasons and type(row["reason"]) is str
                             and row["reason"] in _ABORTS, "abort")
                    reasons.append(row["reason"])
                    if row["reason"] not in _PREREQUISITE_ABORTS:
                        status = "INVALID"
                    _require("cleanup" not in done, "abort after cleanup")
                    pending = _remaining(done)
                    stop = min(end, at)
                else:
                    _match(row, reason=None)
                    _require(at >= low, "early " + phase)
                    done.append(pending.pop(0))
                    if phase == "release":
                        status = "INVALID"
                previous, last = at, event
                cursor += 1
            if reasons:
                _require(cursor == len(records), "continuation after abort")
                return Replay(status, sealed, last, tuple(reasons), "RECORDED", None)
            sealed += 1
            status = "BLOCKED"
        return Replay("RECORDED_PENDING_REVIEW", sealed, last, (), "RECORDED", None)
    except _Rejected as exc:
        return Replay("INVALID" if reasons else status, sealed, last,
                      (*reasons, str(exc)), "UNKNOWN", None)
