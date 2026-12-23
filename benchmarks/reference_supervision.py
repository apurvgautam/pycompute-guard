"""Bind a strictly materialized P1 block to independent synthetic replay pins."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from hashlib import sha256
import json
import math
import re
from typing import Any

from benchmarks import reference_witness as witness

_BLOCK_ID = "primary-H-0.7R-rep-01"
_NS = 1_000_000_000
_MIN_INT = -(2**63)
_MAX_INT = 2**63 - 1
_PIN_LIMIT = 64 * 1024
_METADATA_LIMIT = 2 * 1024 * 1024
_TRACE_LIMIT = 32 * 1024 * 1024
_CAL = "calibration-inputs/"
_WORK = _CAL + "workload/"
_RATE = _CAL + "rates/"
_COPIES = ("workloads.json", "manifest.json", "sha256.json")
_FILES = {"block.json", "plan.json", "plan-sha256.json", "trace.json",
          *(_WORK + name for name in _COPIES),
          *(_RATE + name for name in ("rates.json", "manifest.json", "sha256.json")),
          *(_RATE + "input-" + name for name in _COPIES)}
_ROLES = {"supervisor", "application", "generator"}
_BUDGETS = {"setup_budget_ns", "teardown_budget_ns", "verification_budget_ns",
            "storage_budget_bytes", "file_budget_bytes"}
_REQUEST_DIGESTS = {"block_sha256", "index_sha256", "wheel_sha256", "environment_sha256",
                    "calibration_sha256", "scope_sha256", "observation_sha256",
                    "ownership_sha256", "cleanup_sha256"}
_REQUEST_FIELDS = _REQUEST_DIGESTS | _BUDGETS | {"schema_version", "candidate_git_head", "attempt_id",
                                                 "boot_id", "role_inventory_sha256"}
_PLANNED = "PLANNED_NOT_AUTHORIZED"
_BLOCKED = "BLOCKED_RUNNER_LIMIT"


@dataclass(frozen=True)
class Pins:
    """The caller retains these reviewed values separately from the evidence."""

    request_sha256: str
    expected_trials_sha256: str
    candidate_git_head: str
    attempt_id: str
    boot_id: str


class _Rejected(ValueError):
    pass


def _require(condition: bool, reason: str) -> None:
    if not condition:
        raise _Rejected(reason)


def _hex(value: Any, length: int = 64) -> bool:
    return type(value) is str and len(value) == length and re.fullmatch(r"[0-9a-f]+", value) is not None


def _integer(value: Any, low: int = 0, high: int = _MAX_INT) -> bool:
    return type(value) is int and low <= value <= high


def _canonical(value: Any) -> bytes:
    # Same v1 encoding as the materializer, with no filesystem dependency.
    return (json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8")


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    _require(len(result) == len(pairs), "duplicate JSON key")
    return result


def _json_int(text: str) -> int:
    _require(len(text) <= 20, "JSON integer range")
    value = int(text)
    _require(_MIN_INT <= value <= _MAX_INT, "JSON integer range")
    return value


def _json_float(text: str) -> float:
    value = float(text)
    _require(math.isfinite(value), "nonfinite JSON number")
    return value


def _json(raw: bytes, *, canonical: bool = False) -> dict[str, Any]:
    # Bound nesting before building JSON containers. Escaped quotes and
    # structural bytes within strings have no effect on nesting.
    quoted = escaped = False
    depth = 0
    for byte in raw:
        if quoted:
            if escaped:
                escaped = False
            elif byte == 92:
                escaped = True
            elif byte == 34:
                quoted = False
        elif byte == 34:
            quoted = True
        elif byte in (91, 123):
            depth += 1
            _require(depth <= 32, "JSON nesting limit")
        elif byte in (93, 125):
            depth -= 1
            _require(depth >= 0, "invalid JSON")
    try:
        result = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs, parse_int=_json_int,
                            parse_float=_json_float, parse_constant=_json_float)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _Rejected("invalid JSON") from exc
    if type(result) is not dict:
        raise _Rejected("JSON object required")
    _require(not canonical or _canonical(result) == raw, "noncanonical JSON")
    return result


def _sha(raw: bytes) -> str:
    return sha256(raw).hexdigest()


def _match(row: dict[str, Any], reason: str, **expected: Any) -> None:
    _require(all(type(row.get(key)) is type(value) and row.get(key) == value
                 for key, value in expected.items()), reason)


def _object(row: dict[str, Any], key: str) -> dict[str, Any]:
    value = row.get(key)
    if type(value) is not dict:
        raise _Rejected(f"invalid {key} object")
    return value


def _rows(value: Any, count: int, reason: str) -> list[dict[str, Any]]:
    if type(value) is not list or len(value) != count or any(type(row) is not dict for row in value):
        raise _Rejected(reason)
    return value


def _digests(index: dict[str, Any], reason: str) -> None:
    _require(bool(index) and all(_hex(value) for value in index.values()), reason)


def _request(request_raw: bytes, trials_raw: bytes, pins: Pins) -> dict[str, Any]:
    _require(type(request_raw) is bytes and 0 < len(request_raw) <= _PIN_LIMIT
             and type(trials_raw) is bytes and 0 < len(trials_raw) <= _PIN_LIMIT, "pin document size")
    _require(type(pins) is Pins and _hex(pins.request_sha256) and _hex(pins.expected_trials_sha256)
             and _hex(pins.candidate_git_head, 40) and _hex(pins.attempt_id, 32)
             and _hex(pins.boot_id, 32), "independent pins")
    _require(_sha(request_raw) == pins.request_sha256, "request pin mismatch")
    _require(_sha(trials_raw) == pins.expected_trials_sha256, "expected trials pin mismatch")
    request = _json(request_raw, canonical=True)
    _require(request.keys() == _REQUEST_FIELDS, "request fields")
    _match(request, "request identity", schema_version=1, candidate_git_head=pins.candidate_git_head,
           attempt_id=pins.attempt_id, boot_id=pins.boot_id)
    inventories = _object(request, "role_inventory_sha256")
    _require(inventories.keys() == _ROLES and all(_hex(request[name]) for name in _REQUEST_DIGESTS),
             "request digests")
    _digests(inventories, "role inventory digests")
    _require(all(_integer(request[name], 1) for name in _BUDGETS)
             and request["file_budget_bytes"] <= request["storage_budget_bytes"], "request budgets")
    return request


def _sealed(files: dict[str, bytes], request: dict[str, Any]) -> dict[str, str]:
    _require(all(type(name) is str for name in files)
             and files.keys() == _FILES | {"sha256.json"}, "sealed file inventory")
    _require(all(type(raw) is bytes and 0 < len(raw) <= (_TRACE_LIMIT if name == "trace.json" else _METADATA_LIMIT)
                 for name, raw in files.items()), "sealed file size")
    _require(_sha(files["sha256.json"]) == request["index_sha256"], "sealed index pin mismatch")
    index = _json(files["sha256.json"], canonical=True)
    _require(index.keys() == _FILES, "sealed index inventory")
    _digests(index, "sealed index digests")
    _require(index["block.json"] == request["block_sha256"], "sealed block pin mismatch")
    _require(all(_sha(files[name]) == index[name] for name in sorted(_FILES)), "sealed file digest mismatch")
    _require(_json(files["plan-sha256.json"], canonical=True) == {"plan.json": index["plan.json"]}, "embedded plan index")
    return index


def _snapshot(files: dict[str, bytes], index: dict[str, str], sources: dict[str, Any],
              candidate: str, prefix: str, stage: str, report: str,
              copies: tuple[str, ...] = ()) -> tuple[dict[str, Any], dict[str, Any]]:
    stage_index = _json(files[prefix + "sha256.json"])
    _digests(stage_index, "calibration index digests")
    names = (report, "manifest.json", *copies)
    _require(all(stage_index.get(name) == index[prefix + name] for name in names), "calibration snapshot digest")
    manifest = _json(files[prefix + "manifest.json"])
    _match(manifest, "calibration manifest", schema_version=1, stage=stage,
           git_head=candidate, git_status="", reference_certified=False, environment_controls_verified=False,
           source_hashes={name: value for name, value in sources.items() if name.startswith("benchmarks/")})
    artifact = _json(files[prefix + report])
    _match(artifact, "calibration report", schema_version=1, smoke=False, valid=True,
           invalid_reasons=[], reference_certified=False)
    return artifact, manifest


def _calibration(files: dict[str, bytes], index: dict[str, str], plan: dict[str, Any],
                 block: dict[str, Any], sources: dict[str, Any]) -> float:
    native = dict(deployment="native", envelope="primary")
    flags = dict(reference_certified=False, environment_controls_verified=False)
    candidate = plan["candidate_git_head"]
    workload, _ = _snapshot(files, index, sources, candidate, _WORK, "workload", "workloads.json")
    rate_report, rate_manifest = _snapshot(files, index, sources, candidate, _RATE, "rates", "rates.json",
                                           tuple("input-" + name for name in _COPIES))
    _require(all(files[_WORK + name] == files[_RATE + "input-" + name] for name in _COPIES), "calibration workload copies")
    _match(rate_report, "native rate report", **native, slots=3, queue=6)
    _match(_object(rate_manifest, "settings"), "native rate manifest", **native, slots=3, queue=6,
           warmup_seconds=60., measurement_seconds=180.)
    provenance = _object(plan, "calibration")
    selected = _object(block, "calibration")
    rate_profile = _object(_object(rate_report, "profiles"), "primary")
    rate = rate_profile.get("median_saturated_rate")
    if type(rate) is not float or not .1 <= .7 * rate <= 500:
        raise _Rejected("calibrated rate")
    _match(rate_profile, "primary rate report", valid=True)
    _match(_object(plan, "profile_reference_rates"), "plan primary rate", primary=rate)
    _match(provenance, "plan calibration provenance", profile="primary", **native, **flags, smoke=False,
           rate_worker_slots=3, rate_worker_queue=6, reference_rate=rate, rate_multiplier=1., offered_rate=rate,
           workloads_sha256=index[_WORK + "workloads.json"], rates_sha256=index[_RATE + "rates.json"],
           workload_index_sha256=index[_WORK + "sha256.json"], rate_index_sha256=index[_RATE + "sha256.json"])
    workload_seed = workload.get("seed")
    order = workload.get("mixed_alternating_order")
    _require(_integer(workload_seed, _MIN_INT) and type(order) is list
             and order in (["short", "long"], ["long", "short"])
             and workload.get("workload_source_sha256") == sources.get("benchmarks/workload.py"),
             "frozen workload provenance")
    _match(provenance, "frozen calibration provenance", frozen_workload_seed=workload_seed,
           mixed_alternating_order=order)
    observed = _object(provenance, "rate_observed_environment")
    observed_keys = {"python", "platform", "machine", "host_memory_bytes", "cpu_logical", "process_affinity"}
    _require(observed.keys() == observed_keys and all(key in rate_manifest for key in observed_keys)
             and _canonical(observed) == _canonical({key: rate_manifest[key] for key in observed_keys}),
             "rate environment provenance")
    offered = rate * .7
    _require(_canonical(selected) == _canonical(provenance | dict(
        rate_multiplier=.7, offered_rate=offered, workload_manifest_sha256=index[_WORK + "manifest.json"],
        rate_manifest_sha256=index[_RATE + "manifest.json"],
    )), "selected calibration provenance")
    return offered


def _projection(files: dict[str, bytes], request: dict[str, Any]) -> dict[str, Any]:
    _require(type(files) is dict and len(files) == len(_FILES) + 1, "sealed file inventory")
    # Use the same immutable byte values for both hashing and metadata parsing.
    files = files.copy()
    index = _sealed(files, request)
    plan = _json(files["plan.json"], canonical=True)
    block = _json(files["block.json"], canonical=True)
    _match(plan, "native reference plan", schema_version=1, purpose="reference recipe only",
           deployment="native", envelope="primary", slots=3, queue=6, preflight_required=True,
           calibration_smoke=False, reference_certified=False, acceptance_authorized=False,
           environment_controls_verified=False, candidate_git_head=request["candidate_git_head"])
    sources = _object(plan, "candidate_source_hashes")
    _digests(sources, "candidate source digests")
    roadmap = plan.get("roadmap_sha256")
    _require("benchmarks/workload.py" in sources and _hex(roadmap), "candidate source or roadmap identity")
    block_fields = dict(schema_version=1, block_id=_BLOCK_ID, plan_sha256=index["plan.json"],
                        plan_index_sha256=index["plan-sha256.json"], candidate_git_head=request["candidate_git_head"],
                        candidate_source_hashes=sources, roadmap_sha256=roadmap, trace_sha256=index["trace.json"],
                        executed=False, reference_certified=False, acceptance_authorized=False,
                        environment_controls_verified=False, generator_isolation_verified=False)
    _require(block.keys() == block_fields.keys() | {"arrival_count", "calibration", "runs"}, "block fields")
    _match(block, "sealed block metadata", **block_fields)
    blocks = _rows(plan.get("blocks"), 210, "plan rows")
    rows = [row for row in blocks if row.get("id") == _BLOCK_ID]
    _require(len(rows) == 1, "unique selected row required")
    row = rows[0]
    _require(all(r.get("status") in (_PLANNED, _BLOCKED) for r in blocks), "plan row status")
    _require(_canonical(_object(plan, "block_counts")) == _canonical(dict(Counter(r["status"] for r in blocks))),
             "plan block counts")
    _match(row, "selected plan row", status=_PLANNED, blocked_reasons=[], profile="primary", lane="H",
           multiplier=.7, repetition=1, abandonment=False, policy_off=False,
           warmup_seconds=60, drain_seconds=120, cap=512)
    _match(_object(row, "trace_recipe"), "selected trace recipe", light_per_second=10, injected_abort_count=0)
    recipe = row["trace_recipe"]
    _require("injected_abort_ms" in recipe and recipe["injected_abort_ms"] is None, "selected trace abandonment")
    offered = _calibration(files, index, plan, block, sources)
    _match(row, "selected offered rate", offered_compute_per_second=offered,
           reference_rate=plan["calibration"]["reference_rate"])
    duration = row.get("measurement_seconds")
    if (type(duration) is not int or not 180 <= duration <= 1800 or (offered + 10) * (duration + 60) > 100_000
            or int(offered * duration) < 1000 or (duration > 180 and int(offered * (duration - 1)) >= 1000)):
        raise _Rejected("selected measurement duration")
    counts = dict(measurement_compute_by_class={"primary": int(offered * duration)},
                  measurement_light=10 * duration, warmup_compute=int(offered * 60), warmup_light=600,
                  total=int(offered * duration) + int(offered * 60) + 10 * (duration + 60))
    _require(_canonical(_object(row, "offered_counts")) == _canonical(counts), "selected offered counts")
    _match(block, "sealed arrival count", arrival_count=counts["total"])
    modes = row.get("mode_order")
    if (type(modes) is not list or len(modes) != 4 or any(type(mode) is not str for mode in modes)
            or set(modes) != {"unmanaged", "bounded", "uvicorn", "protected"}):
        raise _Rejected("selected mode order")
    runs = [dict(position=position, mode=mode, status="BLOCKED_NOT_RUN") for position, mode in enumerate(modes, 1)]
    _require(_canonical(block["runs"]) == _canonical(runs), "blocked run descriptors")
    return dict(schema_version=1, block_id=_BLOCK_ID, block_sha256=index["block.json"],
                trace_sha256=index["trace.json"], modes=modes, duration_s=duration)


def _trials(raw: bytes, request_sha256: str, request: dict[str, Any],
            block: dict[str, Any]) -> list[dict[str, Any]]:
    bundle = _json(raw, canonical=True)
    _require(bundle.keys() == {"schema_version", "trials"}, "trial bundle fields")
    _match(bundle, "trial bundle version", schema_version=1)
    trials = _rows(bundle["trials"], 4, "four trial profiles")
    measurement = (60 + block["duration_s"]) * _NS
    drain_budget = 120 * _NS
    setup, teardown, verification = (request[name] for name in (
        "setup_budget_ns", "teardown_budget_ns", "verification_budget_ns"))
    span_limit = 4 * (setup + measurement + drain_budget + teardown + verification)
    _require(_integer(span_limit, 1), "position span overflow")
    fields = ("prepare_ns", "origin_ns", "teardown_ns", "seal_ns")
    previous_seal = -1
    for trial in trials:
        _require(all(_integer(trial.get(name)) for name in fields), "trial deadline range")
        prepare, origin, teardown_at, seal = (trial[name] for name in fields)
        drain = origin + measurement + drain_budget
        _require(_integer(drain), "derived trial deadline overflow")
        _require(previous_seal < prepare, "adjacent trial deadlines")
        _require(0 < origin - prepare <= setup, "setup budget")
        _require(0 < teardown_at - drain <= teardown, "teardown budget")
        _require(0 < seal - teardown_at <= verification, "verification budget")
        previous_seal = seal
    _require(trials[-1]["seal_ns"] - trials[0]["prepare_ns"] <= span_limit, "attempt span budget")
    # Reuse replay's fixed trial, role and proof schema before binding.
    try:
        witness._check_pins(block, trials)
    except witness._Rejected as exc:
        raise _Rejected(f"trial pins: {exc}") from exc
    for position, (trial, mode) in enumerate(zip(trials, block["modes"], strict=True), 1):
        _match(trial, "trial identity", attempt_id=request["attempt_id"], boot_id=request["boot_id"])
        _require(all(trial["roles"][role]["inventory_sha256"] == digest
                     for role, digest in request["role_inventory_sha256"].items()), "trial role inventory mismatch")
        end = trial["origin_ns"] + measurement
        drain = end + drain_budget
        header = dict(schema_version=1, request_sha256=request_sha256, position=position, mode=mode,
                      **{key: block[key] for key in ("block_id", "block_sha256", "trace_sha256")},
                      **{key: trial[key] for key in ("attempt_id", "trial_id", "boot_id", "prepare_ns", "origin_ns",
                                                     "teardown_ns", "seal_ns")}, end_ns=end, drain_ns=drain)
        _require(trial["trial_sha256"] == _sha(_canonical(header)), "trial header digest mismatch")
    return trials


def replay_sealed_attempt(files: dict[str, bytes], request_raw: bytes, expected_trials_raw: bytes,
                          pins: Pins, records: list[dict[str, Any]], now_ns: int) -> witness.Replay:
    """Replay after binding a trusted materialization to reviewed, independently retained pins.

    Prerequisite digests and storage budgets describe the reviewed request.
    This adapter checks in-memory identity and timing. Authentication, trace
    semantics, cross-call reuse, observation and cleanup require other evidence.
    """
    try:
        request = _request(request_raw, expected_trials_raw, pins)
        block = _projection(files, request)
        trials = _trials(expected_trials_raw, pins.request_sha256, request, block)
        _require(_integer(now_ns), "monotonic clock range")
    except _Rejected as exc:
        return witness.Replay("BLOCKED", 0, None, (str(exc),), "UNKNOWN", None)
    return witness.validate_attempt(block, records, trials, now_ns)
