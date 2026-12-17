"""Freeze project-routed arrivals and replay them on owned local fixtures.

This is a client-only evidence primitive, not a service launcher, containment
tool, resource sampler or reference certification. A hash index detects
accidental evidence changes; it is not authentication.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import AsyncExitStack
from dataclasses import asdict, dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import time
from typing import Any
from urllib.parse import urlsplit

import httpx

from benchmarks import calibrate, inputs, shared_coordinator, shared_matrix
from benchmarks.run import Arrival, OUTCOMES, _sleep_until, append_json, distribution, status_outcome
from benchmarks.workload import expected_checksum

PROJECTS = shared_matrix.PROJECTS
MAX_ARRIVALS = 100_000
MAX_DURATION = 1800.
MAX_RATE = 500.
MAX_CAP = 512
LIGHT_RATE = 10.
DEADLINE = 5.
MAX_RESPONSE_BYTES = 4096
MISS_SECONDS = .01


class BlockedTrace(ValueError):
    """A prerequisite is unavailable; no trace was frozen."""


@dataclass(frozen=True)
class SmokeInputs:
    rate: float
    iterations: int
    payload_size: int = 0


@dataclass(frozen=True)
class ProjectArrival(Arrival):
    project: str = ""


def _number(value: Any, lo: float, hi: float) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value) and lo <= value <= hi
    except OverflowError:
        return False


def _integer(value: Any, lo: int, hi: int) -> bool:
    return type(value) is int and lo <= value <= hi


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _write(path: Path, value: Any) -> None:
    path.write_bytes(shared_matrix.json_bytes(value))


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _phase_recipe(distribution_name: str, total: float,
                  shift_phases: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    if distribution_name not in shared_matrix.DISTRIBUTIONS:
        raise ValueError("unknown project distribution")
    if distribution_name != "shift":
        _require(shift_phases is None, "shift phases are only for shift distribution")
        weights = dict(zip(PROJECTS, shared_matrix.DISTRIBUTIONS[distribution_name]["relative_demand"]))
        return [{"start_offset": 0., "end_offset": total, "weights": weights}]
    if shift_phases is None:
        raise BlockedTrace("BLOCKED: explicit approved shift phase times, project identities and splits required")
    _require(type(shift_phases) is list and len(shift_phases) == 3, "three shift phases required")
    result = []
    start = 0.
    for raw, active in zip(shift_phases, (1, 3, 2)):
        _require(type(raw) is dict and set(raw) == {"start_offset", "end_offset", "weights"},
                 "invalid shift phase fields")
        begin, end, weights = raw["start_offset"], raw["end_offset"], raw["weights"]
        _require(_number(begin, 0, total) and begin == start
                 and _number(end, 0, total) and end > start, "shift phases must be contiguous and positive")
        _require(type(weights) is dict and set(weights) == set(PROJECTS)
                 and all(_integer(w, 0, 100) for w in weights.values())
                 and sum(w > 0 for w in weights.values()) == active,
                 "shift phases require 1, 3, then 2 active projects and explicit integer weights")
        result.append({"start_offset": float(begin), "end_offset": float(end),
                       "weights": {p: weights[p] for p in PROJECTS}})
        start = end
    _require(start == total, "shift phases must cover the complete schedule including warmup")
    return result


class _Router:
    """Seeded shuffles of exact weighted blocks; incomplete tail is disclosed."""
    def __init__(self, weights: dict[str, int], seed: str) -> None:
        self.rng = random.Random(seed)
        self.block = [p for p in PROJECTS for _ in range(weights[p])]
        self.pending: list[str] = []

    def next(self) -> str:
        if not self.pending:
            self.pending = list(self.block)
            self.rng.shuffle(self.pending)
        return self.pending.pop()


def _validate_settings(settings: dict[str, Any]) -> None:
    warmup, duration, rate, seed, cap = (settings[k] for k in ("warmup", "duration", "rate", "seed", "cap"))
    smoke = settings["smoke"]
    _require(type(smoke) is bool, "explicit smoke flag required")
    _require(_number(warmup, 0, 5 if smoke else 60) and (smoke or warmup == 60)
             and _number(duration, .1 if smoke else 180, 10 if smoke else MAX_DURATION)
             and _number(rate, .1, 20 if smoke else MAX_RATE)
             and _integer(seed, 0, 2**63 - 1)
             and _integer(cap, 1, 64 if smoke else MAX_CAP), "unsafe or invalid schedule settings")
    _require((rate + LIGHT_RATE) * (warmup + duration) <= MAX_ARRIVALS, "trace arrival safety ceiling")
    _require(settings["profile"] in calibrate.PROFILES, "invalid profile")
    _require(int(rate * duration) >= (2 if settings["profile"] == "mixed" else 1),
             "no measured compute calls for populated class")
    abandon = settings["abandon_after"]
    _require(abandon is None or _number(abandon, .001, DEADLINE - .001),
             "explicit abandonment offset must precede hard deadline")
    classes = {"short", "long"} if settings["profile"] == "mixed" else {settings["profile"]}
    specs = settings["workloads"]
    _require(type(specs) is dict and set(specs) == classes, "invalid workload classes")
    for name, item in specs.items():
        _require(type(item) is dict and set(item) == set(calibrate.Input.__dataclass_fields__),
                 "invalid workload input fields")
        n, a, size, expected = (item[key] for key in ("iterations", "operand", "payload_size", "expected"))
        _require(_integer(n, 1, 100_000 if smoke else calibrate.MAX_ITERATIONS)
                 and _integer(a, 0, 65535) and type(size) is int and size in (0, 65536)
                 and type(expected) is int and expected == expected_checksum(n, a, size),
                 "invalid workload input or checksum")
        if not smoke:
            _require(item == asdict(calibrate.spec(name, n)), "calibrated workload mismatch")
    order = settings["mixed_order"]
    _require(type(order) is list and len(order) == 2 and set(order) == {"short", "long"},
             "invalid mixed order")
    _require(_phase_recipe(settings["distribution"], warmup + duration,
                           settings["phases"] if settings["distribution"] == "shift" else None)
             == settings["phases"], "invalid frozen phase recipe")


def make_trace(settings: dict[str, Any]) -> list[ProjectArrival]:
    """Pure deterministic trace generation from validated frozen settings."""
    _validate_settings(settings)
    seed = settings["seed"]
    rng = random.Random(f"p2-shared-arrival-v1:{seed}")
    abandon_rng = random.Random(f"p2-shared-abandon-v1:{seed}")
    phases = settings["phases"]
    trace = []
    compute_index, route_phase = 0, 0
    for phase, base, length in (("warmup", 0., settings["warmup"]),
                                ("measure", settings["warmup"], settings["duration"])):
        routers = [_Router(p["weights"], f"p2-shared-route-v1:{seed}:{phase}:{i}")
                   for i, p in enumerate(phases)]
        light_router = _Router(dict.fromkeys(PROJECTS, 1), f"p2-shared-light-v1:{seed}:{phase}")
        rate = settings["rate"]
        count = int(rate * length)
        selected = (set(abandon_rng.sample(range(count), count // 10))
                    if settings["abandon_after"] is not None else set())
        for kind, per_second in (("compute", rate), ("light", LIGHT_RATE)):
            for i in range(int(per_second * length)):
                offset = base + (i + (rng.random() if kind == "compute" else .5)) / per_second
                rid = f"{phase}{kind}-{i}"
                if kind == "light":
                    trace.append(ProjectArrival(rid, phase, kind, offset, 0, None, None,
                                                project=light_router.next()))
                    continue
                while offset >= phases[route_phase]["end_offset"] and route_phase < len(phases) - 1:
                    route_phase += 1
                name = calibrate.class_for(settings["profile"], compute_index, settings["mixed_order"])
                item = settings["workloads"][name]
                trace.append(ProjectArrival(rid, phase, kind, offset, item["operand"], item["expected"],
                                            settings["abandon_after"] if i in selected else None, name,
                                            item["iterations"], item["payload_size"], routers[route_phase].next()))
                compute_index += 1
    trace.sort(key=lambda item: (item.offset, item.id))
    return trace


def _count(trace: list[ProjectArrival]) -> dict[str, Any]:
    result = {}
    for phase in ("warmup", "measure"):
        result[phase] = {
            project: dict(Counter(a.workload_class or a.kind for a in trace
                                  if a.project == project and a.phase == phase))
            for project in PROJECTS
        }
    return result


def freeze_trace(output: Path, *, warmup: float, duration: float, seed: int, distribution: str,
                 cap: int, workloads: Path | None = None, rates: Path | None = None,
                 profile: str = "primary", deployment: str = "native", envelope: str = "primary",
                 multiplier: float = .7, smoke: SmokeInputs | None = None,
                 shift_phases: list[dict[str, Any]] | None = None,
                 abandon_after: float | None = None) -> dict[str, Any]:
    """Freeze once before comparing modes. Never create or overwrite an existing directory."""
    _require(_number(warmup, 0, 60) and _number(duration, .1, MAX_DURATION),
             "unsafe or invalid timing")
    phases = _phase_recipe(distribution, warmup + duration, shift_phases)
    snapshots: dict[str, bytes] = {}
    if smoke is not None:
        _require(isinstance(smoke, SmokeInputs) and workloads is None and rates is None
                 and profile == "primary", "manual smoke cannot mix with calibration or non-primary profiles")
        _require(_integer(smoke.iterations, 1, 100_000) and type(smoke.payload_size) is int
                 and smoke.payload_size in (0, 65536),
                 "unsafe local smoke workload")
        rate = smoke.rate
        specs = {"primary": asdict(calibrate.Input(smoke.iterations, calibrate.OPERAND, smoke.payload_size,
                                                   expected_checksum(smoke.iterations, calibrate.OPERAND, smoke.payload_size)))}
        provenance = {"purpose": "bounded local synthetic smoke, not reference"}
        order = ["short", "long"]
    else:
        if workloads is None or rates is None:
            raise BlockedTrace("BLOCKED: explicit original non-smoke calibration inputs required")
        frozen = inputs.load(workloads, rates, profile=profile, deployment=deployment,
                             envelope=envelope, multiplier=multiplier, smoke=False)
        rate, order = frozen.rate, frozen.order
        specs = {name: asdict(frozen.inputs[name]) for name in (order if profile == "mixed" else [profile])}
        provenance = frozen.provenance
        snapshots = frozen.snapshots
    settings = {"smoke": smoke is not None, "warmup": warmup, "duration": duration, "rate": rate,
                "seed": seed, "cap": cap, "distribution": distribution, "phases": phases,
                "profile": profile, "workloads": specs, "mixed_order": order,
                "abandon_after": abandon_after}
    trace = make_trace(settings)
    if smoke is None:
        offered = Counter(a.workload_class or a.kind for a in trace if a.phase == "measure")
        if any(offered[k] < 1000 for k in (*specs, "light")):
            raise BlockedTrace("BLOCKED: extend measurement uniformly before freezing to meet offered minima")
    output.mkdir(parents=True)
    _write(output / "trace.json", [asdict(a) for a in trace])
    manifest = {"schema_version": 1, "reference_certified": False, "settings": settings,
                "calibration": provenance, "trace_sha256": _sha(output / "trace.json"),
                "offered": _count(trace), "arrival_count": len(trace),
                "shift_recipe": "caller-supplied, approval not verified" if distribution == "shift" else None,
                "light_requests_per_second": LIGHT_RATE, "client_deadline_seconds": DEADLINE,
                "client_retries": False}
    for name, data in snapshots.items():
        target = output / "calibration" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    _write(output / "manifest.json", manifest)
    calibrate.hash_evidence(output)
    return manifest


def _reconstruct_trace_evidence(directory: Path) -> tuple[
        list[ProjectArrival], dict[str, Any], inputs.CalibrationEvidence | None]:
    """Read and reconstruct indexed evidence, without checking live process facts."""
    inputs.verify_index(directory)
    manifest = inputs.read_json(directory / "manifest.json")
    _require(manifest["schema_version"] == 1 and manifest["reference_certified"] is False
             and manifest["trace_sha256"] == _sha(directory / "trace.json"), "trace manifest mismatch")
    settings = manifest["settings"]
    trace = make_trace(settings)
    _require((directory / "trace.json").read_bytes() == shared_matrix.json_bytes([asdict(a) for a in trace])
             and manifest["offered"] == _count(trace) and manifest["arrival_count"] == len(trace),
             "frozen trace differs from deterministic recipe")
    _require(manifest["light_requests_per_second"] == LIGHT_RATE
             and manifest["client_deadline_seconds"] == DEADLINE
             and manifest["client_retries"] is False, "client policy mismatch")
    provenance = manifest["calibration"]
    frozen = None
    if not settings["smoke"]:
        # Original complete raw calibration evidence remains mandatory;
        # snapshots or an isolated rate summary alone are insufficient.
        frozen = inputs.audit_evidence(Path(provenance["workloads_path"]), Path(provenance["rates_path"]),
                                       profile=settings["profile"], deployment=provenance["deployment"],
                                       envelope=provenance["envelope"], multiplier=provenance["rate_multiplier"], smoke=False)
        _require(provenance == frozen.provenance and settings["rate"] == frozen.rate
                 and settings["mixed_order"] == frozen.order
                 and all(item == asdict(frozen.inputs[key]) for key, item in settings["workloads"].items())
                 and all((directory / "calibration" / name).read_bytes() == data
                         for name, data in frozen.snapshots.items()), "calibration freeze mismatch")
        offered = Counter(a.workload_class or a.kind for a in trace if a.phase == "measure")
        _require(all(offered[k] >= 1000 for k in (*settings["workloads"], "light")),
                 "offered minima not met")
    else:
        _require(provenance == {"purpose": "bounded local synthetic smoke, not reference"},
                 "smoke provenance mismatch")
    return trace, manifest, frozen


def audit_trace_evidence(directory: Path) -> dict[str, Any]:
    """Offline-only check of the indexed trace and its original calibration.

    Return an evidence summary, not an executable schedule or permission to
    send requests. Recorded environment facts remain unverified against the
    current process. No isolation or reference certification is asserted.
    """
    _, manifest, _ = _reconstruct_trace_evidence(directory)
    return {"trace_sha256": manifest["trace_sha256"], "arrival_count": manifest["arrival_count"],
            "smoke": manifest["settings"]["smoke"], "runtime_match_verified": False,
            "environment_controls_verified": False, "reference_certified": False}


def load_trace(directory: Path) -> tuple[list[ProjectArrival], dict[str, Any]]:
    """Reconstruct the schedule and require live context before contacting fixtures."""
    trace, manifest, frozen = _reconstruct_trace_evidence(directory)
    if frozen is not None:
        inputs.require_runtime_match(frozen)
    return trace, manifest


def validate_endpoints(endpoints: dict[str, str]) -> dict[str, str]:
    """Only explicit, distinct IPv4 loopback ports of owned HTTP fixtures."""
    _require(type(endpoints) is dict and set(endpoints) == set(PROJECTS), "all three project endpoints required")
    result = {}
    for p in PROJECTS:
        url = endpoints[p]
        _require(type(url) is str and re.fullmatch(r"http://127\.0\.0\.1:[1-9][0-9]{0,4}/?", url) is not None,
                 "endpoint must be an explicit HTTP IPv4 loopback origin")
        parsed = urlsplit(url)
        _require(parsed.port is not None and 1 <= parsed.port <= 65535, "invalid loopback port")
        result[p] = f"http://127.0.0.1:{parsed.port}"
    _require(len(set(result.values())) == len(PROJECTS), "project endpoints must be distinct")
    return result


async def _request(client: httpx.AsyncClient, endpoint: str, a: ProjectArrival, origin: float, end: float) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    started = loop.time()
    row = {**asdict(a), "planned_monotonic": origin + a.offset, "actual_send_monotonic": started,
           "status": None, "observed_checksum": None}
    if started >= end:
        return {**row, "actual_send_monotonic": None, "terminal_monotonic": started,
                "outcome": "unsent_safety_cap", "error": "schedule_window_elapsed"}
    try:
        # Client-send observation is the start of the request operation, not
        # a wire timestamp. A bounded response is fully read within deadline.
        timeout = DEADLINE if a.abandon_after is None else a.abandon_after
        async with asyncio.timeout_at(started + timeout):
            if a.kind == "light":
                request = httpx.Request("GET", endpoint + "/light", params={"request_id": a.id})
            else:
                request = httpx.Request("POST", endpoint + "/compute", json={"request_id": a.id, "operand": a.operand})
            request.headers["accept-encoding"] = "identity"
            response = await client.send(request, stream=True, follow_redirects=False)
            try:
                row["status"] = response.status_code
                body = bytearray()
                if response.headers.get("content-encoding", "identity") != "identity" or "set-cookie" in response.headers:
                    raise ValueError("unexpected response encoding or cookie")
                async for chunk in response.aiter_raw(chunk_size=MAX_RESPONSE_BYTES):
                    if len(body) + len(chunk) > MAX_RESPONSE_BYTES:
                        raise ValueError("response too large")
                    body.extend(chunk)
                observed = httpx.Response(response.status_code, content=bytes(body))
                if response.status_code == 200:
                    try:
                        decoded = json.loads(body, object_pairs_hook=inputs._object)
                    except (ValueError, RecursionError):
                        row["outcome"] = "incorrect_result"
                    else:
                        if a.kind == "compute" and type(decoded) is dict and type(decoded.get("result")) is int:
                            row["observed_checksum"] = decoded["result"]
                        row["outcome"] = status_outcome(a.kind, observed, a.expected)
                else:
                    row["outcome"] = status_outcome(a.kind, observed, a.expected)
            finally:
                await response.aclose()
    except TimeoutError:
        row["status"] = None
        row["outcome"] = "disconnect" if a.abandon_after is not None else "client_timeout"
    except (httpx.HTTPError, ValueError) as exc:
        row["outcome"] = "other_error"
        row["error"] = type(exc).__name__
    row["terminal_monotonic"] = loop.time()
    if row["terminal_monotonic"] >= started + timeout and row["outcome"] == "correct_success":
        # A delayed event loop may prevent the timeout callback from running
        # before a response is parsed. Never count a late success.
        row["status"] = None
        row["outcome"] = "disconnect" if a.abandon_after is not None else "client_timeout"
    return row


def _summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    outcomes = Counter(r["outcome"] for r in rows)
    sent = [r for r in rows if r["actual_send_monotonic"] is not None]
    miss = sum(r["actual_send_monotonic"] is None or
               r["actual_send_monotonic"] - r["planned_monotonic"] > MISS_SECONDS for r in rows)
    metrics = {}
    for outcome in sorted(OUTCOMES):
        matched = [r for r in sent if r["outcome"] == outcome]
        metrics[outcome] = {
            "planned_send_ms": distribution([(r["terminal_monotonic"] - r["planned_monotonic"]) * 1000 for r in matched]),
            "actual_send_ms": distribution([(r["terminal_monotonic"] - r["actual_send_monotonic"]) * 1000 for r in matched]),
        }
    return {"offered": len(rows), "sent": len(sent), "unsent": len(rows) - len(sent),
            "outcomes": {outcome: outcomes[outcome] for outcome in sorted(OUTCOMES)},
            "planned_misses": miss, "planned_miss_fraction": miss / len(rows) if rows else None,
            "latency_by_outcome": metrics}


async def run_traffic(endpoints: dict[str, str], trace_directory: Path, output: Path, *,
                      origin_ns: int | None = None) -> dict[str, Any]:
    """Replay a pre-frozen trace. Callers must own and already run the fixtures.

    No service startup, discovery, readiness probes, retries, drain or remote
    lifetime inference. Unsent records preserve the offered denominator.
    """
    endpoints = validate_endpoints(endpoints)
    trace, manifest = load_trace(trace_directory)
    return await _run_frozen_traffic(endpoints, trace, manifest, output, origin_ns=origin_ns)


async def _run_frozen_traffic(endpoints: dict[str, str], trace: list[ProjectArrival],
                              manifest: dict[str, Any], output: Path, *,
                              weighted_runtime: dict[str, Any] | None = None,
                              output_fd: int | None = None,
                              origin_ns: int | None = None) -> dict[str, Any]:
    """Send traffic after the caller independently validates the runtime and endpoints."""
    if origin_ns is not None and (type(origin_ns) is not int or origin_ns <= time.monotonic_ns()):
        raise ValueError("The trial origin must be a future same-host monotonic timestamp")
    settings = manifest["settings"]
    cap = settings["cap"]
    if output_fd is None:
        output.mkdir(parents=True)

    def write_evidence(filename: str, value: Any) -> None:
        if output_fd is None:
            _write(output / filename, value)
        else:
            with shared_coordinator._open_evidence_file(output_fd, filename) as stream:
                stream.write(shared_matrix.json_bytes(value).decode("utf-8"))

    purpose = "local fixture client observation, not reference"
    if weighted_runtime is not None:
        purpose = "weighted mode 5 client observation"
    elif origin_ns is not None:
        purpose = "P4-G paired telemetry client observation"
    write_evidence("manifest.json", {"schema_version": 1, "purpose": purpose,
                                     "reference_certified": False, "trace_sha256": manifest["trace_sha256"],
                                     "settings": settings, "endpoints": endpoints,
                                     "connection_capacity_per_origin": cap, "common_outstanding_cap": cap,
                                     "actual_send_clock": "start of client request operation, not socket write",
                                     "server_lifetime": "unobserved; separate fixture drain/reconciliation required",
                                     **({"weighted_runtime": weighted_runtime} if weighted_runtime is not None else {})})
    rows: list[dict[str, Any]] = []
    pending: set[asyncio.Task] = set()
    uncertain = peak = 0
    loop = asyncio.get_running_loop()

    def record(row: dict[str, Any]) -> None:
        rows.append(row)
        if requests is None:
            append_json(output / "requests.jsonl", row)
        else:
            calibrate.write_row(requests, row)

    def completed(tasks: set[asyncio.Task]) -> None:
        nonlocal uncertain
        for task in tasks:
            pending.remove(task)
            row = task.result()
            record(row)
            # Retain safety credit when transport did not return a complete,
            # recognized response. A response is not worker retirement evidence.
            if row["kind"] == "compute" and row["outcome"] in {"other_error", "client_timeout", "disconnect", "incorrect_result"}:
                uncertain += 1

    async with AsyncExitStack() as stack:
        requests = (stack.enter_context(shared_coordinator._open_evidence_file(output_fd, "requests.jsonl"))
                    if output_fd is not None else None)
        clients = {}
        for project in PROJECTS:
            transport = httpx.AsyncHTTPTransport(retries=0, trust_env=False,
                                                limits=httpx.Limits(max_connections=cap, max_keepalive_connections=cap,
                                                                    keepalive_expiry=5))
            clients[project] = await stack.enter_async_context(
                httpx.AsyncClient(transport=transport, timeout=None, follow_redirects=False, trust_env=False))
        origin = loop.time() + .25 if origin_ns is None else origin_ns / 1_000_000_000
        cpu_start = time.process_time()
        end = origin + settings["warmup"] + settings["duration"]
        try:
            for a in trace:
                due = origin + a.offset
                await _sleep_until(loop, due)
                completed({task for task in pending if task.done()})
                if len(pending) + uncertain >= cap or loop.time() >= end:
                    row = {**asdict(a), "planned_monotonic": due, "actual_send_monotonic": None,
                           "terminal_monotonic": loop.time(), "status": None, "observed_checksum": None,
                           "outcome": "unsent_safety_cap",
                           "error": "schedule_window_elapsed" if loop.time() >= end else "outstanding_cap"}
                    record(row)
                    continue
                pending.add(asyncio.create_task(_request(clients[a.project], endpoints[a.project], a, origin, end)))
                peak = max(peak, len(pending) + uncertain)
            await _sleep_until(loop, end)
            if pending:
                done, _ = await asyncio.wait(pending)
                completed(done)
        finally:
            # Cancellation or exceptional internal failure does not leave
            # background client tasks running. Partial raw evidence remains.
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        elapsed = loop.time() - (origin - .25 if origin_ns is None else origin)
        cpu_seconds = time.process_time() - cpu_start
    invalid = []
    if any(r["outcome"] == "unsent_safety_cap" for r in rows):
        invalid.append("safety_cap_or_schedule_elapsed")
    if any(r["outcome"] in {"incorrect_result", "other_error"} for r in rows):
        invalid.append("incorrect_or_unexpected_response")
    if len(rows) != len(trace) or {r["id"] for r in rows} != {a.id for a in trace}:
        invalid.append("missing_or_duplicate_client_records")
    measured = [r for r in rows if r["phase"] == "measure"]
    for kind in ("light", "compute"):
        selected = [r for r in measured if r["kind"] == kind]
        fraction = _summarize(selected)["planned_miss_fraction"]
        if fraction is not None and fraction > .01:
            invalid.append(f"{kind}_generator_misses_gt_1pct_at_10ms")
    # A process CPU ratio is only a conservative saturation indicator; it
    # does not establish isolated generator headroom.
    if cpu_seconds / elapsed >= .9:
        invalid.append("suspected_generator_cpu_saturation")
    summary = {"reference_certified": False, "valid_client_observation": not invalid,
               "invalid_reasons": invalid, "origin_monotonic": origin,
               "measurement_start": origin + settings["warmup"], "measurement_end": end,
               "peak_outstanding_plus_unresolved": peak, "safety_credit_unresolved_at_client_end": uncertain,
               "generator_cpu_seconds": cpu_seconds, "generator_observed_wall_seconds": elapsed,
               "generator_isolation_verified": False,
               "generator_cpu_indicator": "process CPU seconds / observed wall seconds; >=0.9 flags suspected saturation",
               "all_arrivals": _summarize(rows),
               "measured": _summarize(measured),
               "per_project": {p: _summarize([r for r in measured if r["project"] == p]) for p in PROJECTS},
               "per_project_class": {p: {k: _summarize([r for r in measured if r["project"] == p
                                                           and (r["workload_class"] or r["kind"]) == k])
                                         for k in (*settings["workloads"], "light")} for p in PROJECTS}}
    write_evidence("summary.json", summary)
    if output_fd is None:
        calibrate.hash_evidence(output)
    else:
        index = {}
        for filename in ("manifest.json", "requests.jsonl", "summary.json"):
            fd = os.open(filename, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=output_fd)
            with os.fdopen(fd, "rb") as stream:
                index[filename] = hashlib.file_digest(stream, "sha256").hexdigest()
        write_evidence("sha256.json", index)
    return summary
