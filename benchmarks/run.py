"""Run a bounded local-only, single-app comparison; never asserts P1-G."""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib.metadata
import json
import math
import os
import platform
import random
import signal
import subprocess
import sys
import time
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import httpx

from benchmarks import guard_trace
from benchmarks import inputs as calibrated
from benchmarks.calibrate import class_for
from benchmarks.workload import expected_checksum

MODES = ("unmanaged", "bounded", "uvicorn", "protected")


@dataclass(frozen=True)
class Arrival:
    id: str
    phase: str
    kind: str
    offset: float
    operand: int
    expected: int | None
    abandon_after: float | None
    workload_class: str | None = None
    iterations: int | None = None
    payload_size: int | None = None


def arrival_record(arrival: Arrival) -> dict[str, Any]:
    value = asdict(arrival)
    if arrival.workload_class is None:
        for key in ("workload_class", "iterations", "payload_size"):
            del value[key]
    return value


def make_trace(warmup: float, duration: float, rate: float, seed: int, iterations: int | None,
               payload_size: int | None, abandonment: bool, *,
               frozen: calibrated.CalibratedInputs | None = None) -> list[Arrival]:
    """Stratified seeded arrivals; every mode sees identical immutable offsets."""
    rng = random.Random(seed)
    trace: list[Arrival] = []
    compute_index = 0
    for phase, base, length in (("warmup", 0., warmup), ("measure", warmup, duration)):
        compute_ids = int(rate * length)
        abandons = set(rng.sample(range(compute_ids), compute_ids // 10)) if abandonment else set()
        for kind, per_second in (("compute", rate), ("light", 10.)):
            for i in range(int(per_second * length)):
                offset = base + ((i + rng.random()) if kind == "compute" else (i + .5)) / per_second
                operand = rng.randrange(65536) if kind == "compute" else 0
                workload_class, n, size = None, None, None
                expected = None
                if kind == "compute":
                    if frozen is not None:
                        workload_class = class_for(frozen.profile, compute_index, frozen.order)
                        item = frozen.inputs[workload_class]
                        operand, n, size, expected = item.operand, item.iterations, item.payload_size, item.expected
                    else:
                        assert iterations is not None and payload_size is not None
                        expected = expected_checksum(iterations, operand, payload_size)
                    compute_index += 1
                trace.append(Arrival(f"{phase}{kind}-{i}", phase, kind, offset, operand, expected,
                                     0.05 if kind == "compute" and i in abandons else None,
                                     workload_class, n, size))
    return sorted(trace, key=lambda a: a.offset)


def percentile(values: list[float], p: float) -> float | None:
    # Nearest rank; sample sizes are included, even when too small for gates.
    return sorted(values)[math.ceil(len(values) * p) - 1] if values else None


def distribution(values: list[float]) -> dict[str, Any]:
    return {"n": len(values), **{f"p{p}": percentile(values, p / 100) for p in (50, 95, 99)}}


def write_json(path: Path, data: Any) -> None:
    # Exact UTF-8/LF bytes are part of the matrix's preregistered trace hash.
    # Avoid platform-dependent text-mode newline translation (Windows CRLF).
    path.write_bytes((json.dumps(data, indent=2, sort_keys=True, allow_nan=False) + "\n").encode("utf-8"))


def append_json(path: Path, data: Any) -> None:
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(data, sort_keys=True, allow_nan=False) + "\n")


def nonnegative_number(value: Any) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value) and 0 <= value <= 10**30
    except OverflowError:
        return False


def nonnegative_int(value: Any) -> bool:
    return type(value) is int and 0 <= value <= 10**30


OUTCOMES = frozenset({"correct_success", "incorrect_result", "server_rejection", "overload_rejection",
                      "queue_timeout", "response_timeout", "client_timeout", "disconnect",
                      "other_error", "unsent_safety_cap"})
COMPARATOR_EVENTS = frozenset({"admitted", "reserved", "released", "immediate_rejected",
                               "caller_abandoned", "caller_result", "queue_timeout", "response_timeout", "submit_failed"})
ROUTE_EVENTS = frozenset({"route_entered", "route_returned", "route_cancelled", "route_error"})
BACKEND_EVENTS = frozenset({"submitted", "backend_returned"})
WORKER_EVENTS = frozenset({"started", "finished"})
SERVER_EVENTS = ROUTE_EVENTS | COMPARATOR_EVENTS | BACKEND_EVENTS | {"ready", "closed", "event_loop_lag"}


def valid_client_row(row: dict[str, Any]) -> bool:
    calibrated_fields = {"workload_class", "iterations", "payload_size"}
    required = (set(Arrival.__dataclass_fields__) - calibrated_fields) | {"planned_monotonic", "actual_send_monotonic",
                                                    "terminal_monotonic", "status", "outcome"}
    if calibrated_fields & row.keys():
        required |= calibrated_fields
    if not required <= row.keys() or not row.keys() <= required | {"error"}:
        return False
    if "error" in row and not isinstance(row["error"], str):
        return False
    if not (isinstance(row["id"], str) and row["phase"] in ("warmup", "measure")
            and row["kind"] in ("light", "compute") and nonnegative_number(row["offset"])
            and nonnegative_int(row["operand"]) and (row["expected"] is None or nonnegative_int(row["expected"]))
            and (row["abandon_after"] is None or nonnegative_number(row["abandon_after"]))
            and ((row.get("workload_class") is None and row.get("iterations") is None and row.get("payload_size") is None)
                 or (row["kind"] == "compute" and isinstance(row["workload_class"], str)
                     and row["workload_class"] in ("short", "primary", "long", "serialization")
                     and type(row["iterations"]) is int and 1 <= row["iterations"] <= 20_000_000
                     and type(row["payload_size"]) is int and row["payload_size"] in (0, 65536)))
            and nonnegative_number(row["planned_monotonic"]) and nonnegative_number(row["terminal_monotonic"])
            and (row["actual_send_monotonic"] is None or nonnegative_number(row["actual_send_monotonic"]))
            and (row["status"] is None or type(row["status"]) is int and 100 <= row["status"] <= 599)
            and isinstance(row["outcome"], str) and row["outcome"] in OUTCOMES):
        return False
    return True


def valid_event(row: dict[str, Any], path: Path) -> bool:
    if not (isinstance(row.get("id"), str) and isinstance(row.get("event"), str)
            and nonnegative_int(row.get("monotonic_ns")) and nonnegative_int(row.get("pid"))
            and row["pid"] > 0):
        return False
    kind = row["event"]
    if path.name.startswith("worker-"):
        if kind not in WORKER_EVENTS or path.name != f"worker-{row['pid']}.jsonl":
            return False
    elif kind not in SERVER_EVENTS:
        return False
    # Closed schemas per event: fields relevant to a different event must
    # never shadow its metrics (e.g. a worker carrying comparator occupancy).
    required = {"event", "id", "pid", "monotonic_ns"}
    optional: set[str] = set()
    if kind in ("finished", "route_returned"):
        required.add("checksum")
    if kind == "finished":
        required.add("workload_cpu_ns")
    if kind in ("route_entered", "started") and any(k in row for k in ("iterations", "operand", "payload_size", "payload_sha256")):
        required.update(("iterations", "operand", "payload_size", "payload_sha256"))
        if not (type(row.get("iterations")) is int and 1 <= row["iterations"] <= 20_000_000
                and type(row.get("operand")) is int and 0 <= row["operand"] <= 65535
                and type(row.get("payload_size")) is int and row["payload_size"] in (0, 65536)
                and isinstance(row.get("payload_sha256"), str) and len(row["payload_sha256"]) == 64):
            return False
    if kind == "route_error":
        required.update(("status", "code"))
    if kind in COMPARATOR_EVENTS:
        required.update(("active", "waiting"))
    if kind == "admitted":
        optional.add("immediate")
        required.update(("admission_monotonic", "queue_deadline", "response_deadline"))
    if kind in ("queue_timeout", "response_timeout"):
        required.update(("source", "decision_monotonic"))
    if kind in ("reserved", "caller_result"):
        required.add("decision_monotonic")
    if kind in BACKEND_EVENTS:
        required.add("retained")
    if kind == "backend_returned":
        required.add("error")
    if kind == "event_loop_lag":
        required.add("lag_seconds")
    if not required <= row.keys() or not row.keys() <= required | optional:
        return False
    if kind in ("finished", "route_returned") and not nonnegative_int(row.get("checksum")):
        return False
    if kind == "finished" and not nonnegative_int(row.get("workload_cpu_ns")):
        return False
    if kind == "route_error" and not (type(row.get("status")) is int and 400 <= row["status"] <= 599
                                      and isinstance(row.get("code"), str)):
        return False
    if kind in COMPARATOR_EVENTS and not all(nonnegative_int(row.get(k)) for k in ("active", "waiting")):
        return False
    if "immediate" in row and row["immediate"] is not True:
        return False
    if kind == "admitted" and not (nonnegative_number(row["admission_monotonic"]) and all(
            row[k] is None or nonnegative_number(row[k]) for k in ("queue_deadline", "response_deadline"))):
        return False
    if kind in ("queue_timeout", "response_timeout") and not (row["source"] in ("timer", "promotion", "completion")
            and nonnegative_number(row["decision_monotonic"])):
        return False
    if kind in ("reserved", "caller_result") and not nonnegative_number(row["decision_monotonic"]):
        return False
    if kind in BACKEND_EVENTS and not nonnegative_int(row.get("retained")):
        return False
    if kind == "backend_returned" and ("error" not in row or row["error"] is not None and not isinstance(row["error"], str)):
        return False
    if kind == "event_loop_lag" and not nonnegative_number(row.get("lag_seconds")):
        return False
    return True


def valid_resource(row: dict[str, Any]) -> bool:
    if set(row) != {"monotonic", "generator_cpu_seconds", "summed_live_cpu_seconds", "summed_rss_bytes", "processes"}:
        return False
    if not (all(nonnegative_number(row.get(k)) for k in ("monotonic", "generator_cpu_seconds", "summed_live_cpu_seconds"))
            and nonnegative_int(row.get("summed_rss_bytes")) and isinstance(row.get("processes"), list)):
        return False
    for proc in row["processes"]:
        if not (isinstance(proc, dict) and set(proc) == {"pid", "rss_bytes", "threads", "created", "cpu_seconds"}
                and all(nonnegative_int(proc.get(k)) for k in ("pid", "rss_bytes", "threads"))
                and proc["pid"] > 0 and all(nonnegative_number(proc.get(k)) for k in ("created", "cpu_seconds"))):
            return False
    if len({p["pid"] for p in row["processes"]}) != len(row["processes"]):
        return False
    return (row["summed_rss_bytes"] == sum(p["rss_bytes"] for p in row["processes"])
            and math.isclose(row["summed_live_cpu_seconds"], sum(p["cpu_seconds"] for p in row["processes"]), rel_tol=1e-12))


def unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def read_jsonl(path: Path, invalid: list[str]) -> list[dict[str, Any]]:
    rows = []
    if path.exists():
        # Preserve partial or schema-invalid raw evidence intact. Exclude it
        # from derived metrics and mark the trial invalid with its location.
        for lineno, line in enumerate(path.read_bytes().splitlines(), 1):
            try:
                row = json.loads(line, object_pairs_hook=unique_json_object)
                if not isinstance(row, dict):
                    raise ValueError("expected object")
            except (ValueError, RecursionError):
                invalid.append(f"malformed_raw_record:{path.name}:{lineno}")
                continue
            if path.name == "requests.jsonl":
                valid = valid_client_row(row)
            elif path.name == "server.jsonl" or path.name.startswith("worker-"):
                valid = valid_event(row, path)
            else:
                valid = valid_resource(row)
            if not valid:
                invalid.append(f"schema_invalid_raw_record:{path.name}:{lineno}")
                continue
            rows.append(row)
    return rows


def status_outcome(kind: str, response: httpx.Response, expected: int | None) -> str:
    if response.status_code == 200:
        try:
            body = response.json()
        except (ValueError, RecursionError):
            return "incorrect_result"
        if kind == "light":
            return "correct_success" if body == {"status": "ok"} else "incorrect_result"
        return "correct_success" if isinstance(body, dict) and type(body.get("result")) is int and body == {"result": expected} else "incorrect_result"
    if response.status_code == 503:
        try:
            body = response.json()
        except (ValueError, RecursionError):
            # Genuine Uvicorn 503 is plain text. Broken JSON (even a truncated
            # response) must not silently become an expected overload outcome.
            return "server_rejection" if response.text == "Service Unavailable" else "other_error"
        try:
            code = body["detail"]["code"]
        except (KeyError, TypeError):
            return "other_error"
        if not isinstance(code, str):
            return "other_error"
        return {"overloaded": "overload_rejection", "queue_timeout": "queue_timeout",
                "response_timeout": "response_timeout"}.get(code, "other_error")
    return "other_error"


async def request_one(client: httpx.AsyncClient, arrival: Arrival, origin: float, *,
                      cutoff: float | None = None) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    started = loop.time()
    row = {**arrival_record(arrival), "planned_monotonic": origin + arrival.offset,
           "actual_send_monotonic": started, "status": None}
    if cutoff is not None and started >= cutoff:
        return {**row, "actual_send_monotonic": None, "terminal_monotonic": started,
                "outcome": "unsent_safety_cap", "error": "schedule_window_elapsed"}
    try:
        # A hard end-to-end client deadline, independent of HTTP client's
        # per-operation deadlines. Injected abandonment has a distinct label.
        timeout = 5.0 if arrival.abandon_after is None else arrival.abandon_after
        async with asyncio.timeout_at(started + timeout):
            if arrival.kind == "light":
                response = await client.get("/light")
            else:
                response = await client.post("/compute", json={"request_id": arrival.id, "operand": arrival.operand})
            row["status"] = response.status_code
            row["outcome"] = status_outcome(arrival.kind, response, arrival.expected)
    except TimeoutError:
        row["outcome"] = "disconnect" if arrival.abandon_after is not None else "client_timeout"
    except httpx.HTTPError as exc:
        row["outcome"] = "other_error"
        row["error"] = type(exc).__name__
    row["terminal_monotonic"] = loop.time()
    if (cutoff is not None and row["outcome"] == "correct_success"
            and row["terminal_monotonic"] >= started + timeout):
        row["status"] = None
        row["outcome"] = "disconnect" if arrival.abandon_after is not None else "client_timeout"
    return row


def sample_processes(pid: int) -> dict[str, Any]:
    import psutil

    processes = []
    try:
        root = psutil.Process(pid)
        for process in [root, *root.children(recursive=True)]:
            try:
                with process.oneshot():
                    cpu = process.cpu_times()
                    processes.append({"pid": process.pid, "created": process.create_time(),
                                      "rss_bytes": process.memory_info().rss,
                                      "cpu_seconds": cpu.user + cpu.system,
                                      "threads": process.num_threads()})
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass
    return {"monotonic": time.monotonic(), "generator_cpu_seconds": time.process_time(),
            "processes": processes, "summed_rss_bytes": sum(p["rss_bytes"] for p in processes),
            "summed_live_cpu_seconds": sum(p["cpu_seconds"] for p in processes)}


async def ready(process: subprocess.Popen, output: Path) -> str:
    deadline = time.monotonic() + 20
    port = output / "port"
    async with httpx.AsyncClient(timeout=.25, trust_env=False) as client:
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError(f"server exited during startup ({process.returncode})")
            if port.exists():
                value = port.read_text()
                if value.isdigit():
                    url = f"http://127.0.0.1:{value}"
                    try:
                        if (await client.get(url + "/light")).status_code == 200:
                            return url
                    except httpx.HTTPError:
                        pass
            await asyncio.sleep(.05)
    raise RuntimeError("server readiness deadline exceeded")


async def _sleep_until(loop: asyncio.AbstractEventLoop, due: float) -> None:
    """Yield once, then recheck the deadline if the event loop woke early."""
    await asyncio.sleep(max(0, due - loop.time()))
    while (remaining := due - loop.time()) > 0:
        await asyncio.sleep(max(.001, remaining))


async def run_traffic(url: str, trace: list[Arrival], cap: int, output: Path,
                      pid: int | None, warmup: float, duration: float, *,
                      origin_ns: int | None = None) -> dict[str, Any]:
    loop = asyncio.get_running_loop()
    if origin_ns is not None and (type(origin_ns) is not int or origin_ns <= time.monotonic_ns()):
        raise ValueError("The trial origin must be a future same-host monotonic timestamp")
    origin = loop.time() + .25 if origin_ns is None else origin_ns / 1_000_000_000
    end = origin + warmup + duration
    resource_file = output / "resources.jsonl"
    client_file = output / "requests.jsonl"
    stop = asyncio.Event()

    async def sample(app_pid: int) -> None:
        due = origin
        while not stop.is_set():
            await asyncio.sleep(max(0, due - loop.time()))
            if stop.is_set():
                break
            # OS probing in a worker thread so it does not block arrivals.
            append_json(resource_file, await asyncio.to_thread(sample_processes, app_pid))
            due += 1

    sampler = asyncio.create_task(sample(pid)) if pid is not None else None
    pending: set[asyncio.Task] = set()
    uncertain = 0
    invalid = []

    def complete(tasks: set[asyncio.Task]) -> None:
        nonlocal uncertain
        for task in tasks:
            pending.remove(task)
            row = task.result()
            append_json(client_file, row)
            if row.get("error") == "schedule_window_elapsed":
                if "schedule_window_elapsed" not in invalid:
                    invalid.append("schedule_window_elapsed")
            # Unknown server lifetime retains credit only for work actually sent.
            if row["kind"] == "compute" and row["actual_send_monotonic"] is not None and row["status"] is None:
                uncertain += 1

    try:
        limits = httpx.Limits(max_connections=cap, max_keepalive_connections=cap, keepalive_expiry=5)
        async with httpx.AsyncClient(base_url=url, timeout=None, limits=limits, trust_env=False) as client:
            try:
                for arrival in trace:
                    due = origin + arrival.offset
                    if origin_ns is None:
                        await asyncio.sleep(max(0, due - loop.time()))
                    else:
                        await _sleep_until(loop, due)
                    complete({task for task in pending if task.done()})
                    now = loop.time()
                    elapsed = origin_ns is not None and now >= end
                    if elapsed or len(pending) + uncertain >= cap:
                        reason = "schedule_window_elapsed" if elapsed else "safety_cap"
                        append_json(client_file, {**arrival_record(arrival), "planned_monotonic": due,
                                                  "actual_send_monotonic": None, "terminal_monotonic": now,
                                                  "status": None, "outcome": "unsent_safety_cap",
                                                  **({"error": reason} if elapsed else {})})
                        if reason not in invalid:
                            invalid.append(reason)
                        continue
                    request = (request_one(client, arrival, origin) if origin_ns is None else
                               request_one(client, arrival, origin, cutoff=end))
                    pending.add(asyncio.create_task(request))
                if origin_ns is None:
                    await asyncio.sleep(max(0, end - loop.time()))
                else:
                    await _sleep_until(loop, end)
                if pending:
                    done, _ = await asyncio.wait(pending)
                    complete(done)
            finally:
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
    finally:
        stop.set()
        if sampler is not None:
            await sampler
    return {"origin_monotonic": origin, "measurement_start": origin + warmup,
            "measurement_end": end, "invalid_reasons": invalid,
            "safety_credit_unresolved_at_client_end": uncertain}


# All timing comparisons below are same-host monotonic observations. Allow a
# microsecond for float conversion/callback clock resolution; CPU timestamps
# may be quantized by the OS, so allow one millisecond over a single worker's
# observed wall interval (the synchronous workload is single-threaded).
CLOCK_TOLERANCE = 1e-6
WORKLOAD_CPU_TOLERANCE_NS = 1_000_000


def plausible_workload_cpu(start: dict[str, Any], finish: dict[str, Any]) -> bool:
    wall_ns = finish["monotonic_ns"] - start["monotonic_ns"]
    return (start["pid"] == finish["pid"] and wall_ns >= 0
            and finish["workload_cpu_ns"] <= wall_ns + WORKLOAD_CPU_TOLERANCE_NS)


def reconcile_request(arrival: Arrival, clients: list[dict[str, Any]], events: list[dict[str, Any]],
                      invalid: list[str], origin: float | None, mode: str, policy_off: bool) -> None:
    """Validate caller/work/route observations without assuming guard internals.

    Failed requests may never reach the route; timed-out/abandoned requests
    may finish after the caller or receive no client response. A correct
    compute success, however, requires corroboration at every observed stage.
    """
    rid = arrival.id
    def flag(reason: str) -> None:
        invalid.append(f"{reason}:{rid}")

    for row in clients:
        if any(row.get(key) != value for key, value in asdict(arrival).items()):
            flag("client_trace_metadata_mismatch")
        if origin is not None and abs(row["planned_monotonic"] - (origin + arrival.offset)) > 1e-6:
            flag("client_planned_time_mismatch")
        actual, planned, terminal = row["actual_send_monotonic"], row["planned_monotonic"], row["terminal_monotonic"]
        outcome, status = row["outcome"], row["status"]
        if (terminal < planned or actual is not None and not planned <= actual <= terminal
                or (actual is None) != (outcome == "unsent_safety_cap")):
            flag("contradictory_client_timing_or_send")
        expected_status = {"correct_success": 200, "incorrect_result": 200,
                           "overload_rejection": 503, "queue_timeout": 503,
                           "response_timeout": 503, "server_rejection": 503,
                           "client_timeout": None, "disconnect": None, "unsent_safety_cap": None}
        if outcome in expected_status and status != expected_status[outcome]:
            flag("contradictory_client_status")
        if outcome == "disconnect" and arrival.abandon_after is None:
            flag("unplanned_disconnect")
        if outcome == "client_timeout" and arrival.abandon_after is not None:
            flag("intentional_abandonment_mislabeled_client_timeout")
        if actual is not None:
            deadline = actual + (5.0 if arrival.abandon_after is None else arrival.abandon_after)
            if outcome in ("client_timeout", "disconnect") and terminal + CLOCK_TOLERANCE < deadline:
                flag("client_timeout_before_its_deadline")
            if status is not None and terminal > deadline + .001:
                flag("http_client_outcome_after_deadline")
        if outcome in ("incorrect_result", "other_error"):
            flag("client_uncorrect_or_unknown_outcome")
        if outcome == "server_rejection" and mode != "uvicorn":
            flag("server_rejection_not_available_in_mode")
        if outcome in ("overload_rejection", "queue_timeout", "response_timeout") and (arrival.kind != "compute" or mode not in ("protected", "bounded")):
            flag("guard_policy_outcome_not_available_for_mode_or_route")
        if policy_off and outcome in ("queue_timeout", "response_timeout"):
            flag("deadline_outcome_with_policy_off")
        if outcome == "unsent_safety_cap" and events:
            flag("unsent_request_has_execution_events")
    if arrival.kind == "light":
        # Light route is intentionally uninstrumented and never calls a pool.
        return

    by_event: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        by_event[event["event"]].append(event)
    counts = Counter(e["event"] for e in events)
    if any(n > 1 for n in counts.values()):
        flag("duplicate_execution_event")
    route_terminals = counts["route_returned"] + counts["route_cancelled"] + counts["route_error"]
    if events and (counts["route_entered"] != 1 or route_terminals != 1):
        flag("incomplete_or_contradictory_route_events")
    if counts["started"] != counts["finished"] or counts["started"] > 1:
        flag("incomplete_or_duplicate_work")
    if arrival.workload_class is not None:
        assert arrival.payload_size is not None
        expected_input = {"iterations": arrival.iterations, "operand": arrival.operand,
                          "payload_size": arrival.payload_size,
                          "payload_sha256": hashlib.sha256(b"\x07" * arrival.payload_size).hexdigest()}
        for e in by_event["route_entered"] + by_event["started"]:
            if any(e.get(key) != value for key, value in expected_input.items()):
                flag("execution_frozen_input_mismatch")
    elif any({"iterations", "operand", "payload_size", "payload_sha256"} & e.keys()
             for e in by_event["route_entered"] + by_event["started"]):
        flag("unexpected_calibrated_input_observation")
    for e in by_event["finished"] + by_event["route_returned"]:
        if e["checksum"] != arrival.expected:
            flag("execution_incorrect_checksum")
    def single(kind: str) -> dict[str, Any] | None:
        return by_event[kind][0] if counts[kind] == 1 else None
    enter, start, finish, returned = (single(k) for k in ("route_entered", "started", "finished", "route_returned"))
    route_error, cancelled = single("route_error"), single("route_cancelled")
    if enter:
        if any(e["monotonic_ns"] < enter["monotonic_ns"] for e in events if e["event"] != "route_entered"):
            flag("execution_event_before_route_entered")
        for terminal in (returned, route_error, cancelled):
            if terminal and (enter["pid"] != terminal["pid"] or enter["monotonic_ns"] > terminal["monotonic_ns"]):
                flag("contradictory_route_order_or_pid")
        if start and start["monotonic_ns"] < enter["monotonic_ns"]:
            flag("worker_started_before_route")
    if start and finish and (start["pid"] != finish["pid"] or start["monotonic_ns"] > finish["monotonic_ns"]):
        flag("contradictory_worker_order_or_pid")
    if start and finish and not plausible_workload_cpu(start, finish):
        flag("workload_cpu_exceeds_single_worker_wall_interval")
    if returned and (not start or not finish or finish["monotonic_ns"] > returned["monotonic_ns"]):
        flag("route_return_without_confirmed_worker_finish")
    if returned and any(counts[k] for k in ("immediate_rejected", "queue_timeout", "response_timeout", "submit_failed", "caller_abandoned")):
        flag("returned_after_comparator_failure")
    if route_error and route_error["code"] in ("overloaded", "queue_timeout") and (start or finish):
        flag("rejected_work_executed")
    if route_error and (route_error["status"] != 503 or route_error["code"] not in
                        ("overloaded", "queue_timeout", "response_timeout")):
        flag("unexpected_route_error")
    if route_error and mode in ("unmanaged", "uvicorn"):
        flag("direct_mode_has_no_route_policy_errors")
    if route_error and route_error["code"] in ("queue_timeout", "response_timeout"):
        if policy_off:
            flag("route_deadline_error_with_policy_off")
        if mode == "protected" and enter:
            # Route entry is an observable lower bound on the guard's later
            # admission clock; no exact internal deadline is inferred.
            minimum = 1. if route_error["code"] == "queue_timeout" else 3.
            if (route_error["monotonic_ns"] - enter["monotonic_ns"]) / 1e9 + CLOCK_TOLERANCE < minimum:
                flag("protected_deadline_error_before_minimum_route_interval")
    if returned and any(e["error"] is not None for e in by_event["backend_returned"]):
        flag("route_returned_after_backend_failure")
    # All direct/bounded submissions must have corresponding returned backend
    # observations after clean drain; no such event is inferred for guard mode.
    if counts["submitted"] != counts["backend_returned"]:
        flag("unreconciled_direct_backend_events")
    if counts["reserved"] and (not counts["admitted"] or counts["released"] + counts["submit_failed"] != 1):
        flag("unreconciled_comparator_reservation")
    # Mode-specific evidence is mandatory when the corresponding work stage
    # was observed. Never let a deleted instrumentation stream masquerade as
    # "not applicable" (or infer unavailable protected internals).
    if mode == "protected" and any(counts[k] for k in COMPARATOR_EVENTS | BACKEND_EVENTS):
        flag("unexpected_protected_private_events")
    if mode in ("unmanaged", "uvicorn") and any(counts[k] for k in COMPARATOR_EVENTS):
        flag("unexpected_direct_comparator_events")
    if mode in ("unmanaged", "uvicorn") and events and (counts["submitted"] != 1 or counts["backend_returned"] != 1):
        flag("missing_required_direct_backend_events")
    if mode == "bounded" and events:
        rejected = route_error is not None and route_error["code"] == "overloaded"
        if rejected:
            if counts["immediate_rejected"] != 1 or any(counts[k] for k in
                    (COMPARATOR_EVENTS - {"immediate_rejected"}) | BACKEND_EVENTS | WORKER_EVENTS):
                flag("missing_or_contradictory_comparator_rejection_events")
        else:
            if counts["admitted"] != 1 or counts["immediate_rejected"]:
                flag("missing_or_contradictory_comparator_admission_events")
            if returned or start or finish or counts["submitted"] or counts["released"]:
                if counts["reserved"] != 1 or counts["released"] != 1:
                    flag("missing_required_comparator_reservation_events")
                if counts["submitted"] != 1 or counts["backend_returned"] != 1:
                    flag("missing_required_direct_backend_events")
            if not counts["reserved"] and not any(counts[k] for k in ("queue_timeout", "response_timeout", "caller_abandoned")):
                flag("missing_comparator_unreserved_terminal_event")
            if not counts["reserved"] and any(counts[k] for k in BACKEND_EVENTS | WORKER_EVENTS | {"released", "submit_failed"}):
                flag("unreserved_comparator_work_executed")
        admitted_event, reserved_event, released_event, submit_failed = (single(k) for k in
                ("admitted", "reserved", "released", "submit_failed"))
        if admitted_event:
            anchor = admitted_event["admission_monotonic"]
            if anchor > admitted_event["monotonic_ns"] / 1e9 + CLOCK_TOLERANCE or (
                    enter and anchor + CLOCK_TOLERANCE < enter["monotonic_ns"] / 1e9):
                flag("contradictory_comparator_admission_clock")
            for key, length in (("queue_deadline", 1.), ("response_deadline", 3.)):
                deadline = admitted_event[key]
                if (policy_off and deadline is not None or not policy_off and
                        (deadline is None or not math.isclose(deadline, anchor + length, rel_tol=0., abs_tol=CLOCK_TOLERANCE))):
                    flag("comparator_deadline_does_not_match_policy")
        for kind, deadline_key in (("queue_timeout", "queue_deadline"), ("response_timeout", "response_deadline")):
            expiration = single(kind)
            if expiration:
                if (not admitted_event or policy_off or admitted_event[deadline_key] is None or
                        expiration["decision_monotonic"] + CLOCK_TOLERANCE < admitted_event[deadline_key] or
                        expiration["decision_monotonic"] > expiration["monotonic_ns"] / 1e9 + CLOCK_TOLERANCE):
                    flag("comparator_timeout_without_valid_deadline_expiry")
                if route_error and (route_error["code"] != kind or route_error["monotonic_ns"] < expiration["monotonic_ns"]):
                    flag("comparator_timeout_not_matched_by_route_error")
                if kind == "queue_timeout" and expiration["source"] == "completion":
                    flag("queue_timeout_cannot_originate_at_completion")
                if expiration["source"] == "promotion" and reserved_event:
                    flag("promotion_timeout_cannot_follow_reservation")
            if route_error and route_error["code"] == kind and not expiration:
                flag("comparator_route_timeout_missing_expiry_event")
        abandon_event, result_event = single("caller_abandoned"), single("caller_result")
        if cancelled and not abandon_event:
            flag("comparator_route_cancelled_missing_caller_abandonment")
        if abandon_event and (not cancelled or abandon_event["monotonic_ns"] > cancelled["monotonic_ns"]):
            flag("comparator_caller_abandonment_without_matching_route_cancellation")
        if returned and not result_event:
            flag("comparator_success_missing_caller_result_decision")
        if result_event:
            decision = result_event["decision_monotonic"]
            if (not admitted_event or not released_event or decision + CLOCK_TOLERANCE < released_event["monotonic_ns"] / 1e9
                    or decision > result_event["monotonic_ns"] / 1e9 + CLOCK_TOLERANCE):
                flag("comparator_result_decision_without_valid_release")
            # The comparator uses now >= deadline to expire; equality is
            # not success. This is the exact sampled decision clock, not a
            # wall-clock estimate from eventual HTTP response delivery.
            if admitted_event and admitted_event["response_deadline"] is not None and decision >= admitted_event["response_deadline"]:
                flag("comparator_result_at_or_after_response_deadline")
            if counts["queue_timeout"] or counts["response_timeout"] or counts["submit_failed"] or counts["immediate_rejected"]:
                flag("comparator_result_conflicts_with_failure_decision")
            if returned and result_event["monotonic_ns"] > returned["monotonic_ns"]:
                flag("comparator_route_returned_before_result_decision")
            if cancelled and (not abandon_event or result_event["monotonic_ns"] > abandon_event["monotonic_ns"]):
                flag("comparator_result_after_caller_abandonment")
            if not (returned or cancelled):
                flag("comparator_result_without_compatible_route_terminal")
        # A successful backend retiring before the caller becomes terminal
        # must have made a response decision. Retirement *after* a timeout
        # or abandonment does not imply a new result for that caller.
        if released_event and cancelled and abandon_event and not result_event:
            if (released_event["monotonic_ns"] < abandon_event["monotonic_ns"]
                    and not counts["queue_timeout"] and not counts["response_timeout"]):
                flag("comparator_release_before_abandonment_missing_result_decision")
        if admitted_event and enter and admitted_event["monotonic_ns"] < enter["monotonic_ns"]:
            flag("comparator_admitted_before_route")
        if reserved_event and (not admitted_event or reserved_event["monotonic_ns"] < admitted_event["monotonic_ns"]):
            flag("contradictory_comparator_admission_reservation_order")
        if admitted_event and reserved_event:
            decision = reserved_event["decision_monotonic"]
            anchor = admitted_event["admission_monotonic"]
            if decision < anchor or decision > reserved_event["monotonic_ns"] / 1e9 + CLOCK_TOLERANCE:
                flag("contradictory_comparator_reservation_decision_clock")
            if admitted_event.get("immediate"):
                if decision != anchor:
                    flag("immediate_comparator_reservation_not_at_admission_decision")
            else:
                deadline = admitted_event["queue_deadline"]
                if deadline is not None and decision >= deadline:
                    flag("comparator_queued_reservation_at_or_after_queue_deadline")
                if decision + CLOCK_TOLERANCE < admitted_event["monotonic_ns"] / 1e9:
                    flag("comparator_queued_reservation_decision_before_admission_observation")
        for retire in (released_event, submit_failed):
            if retire and (not reserved_event or retire["monotonic_ns"] < reserved_event["monotonic_ns"]):
                flag("contradictory_comparator_reservation_retirement_order")
        if admitted_event and admitted_event.get("immediate") and reserved_event is None:
            flag("immediate_comparator_admission_not_reserved")
        if start and reserved_event and start["monotonic_ns"] < reserved_event["monotonic_ns"]:
            flag("worker_started_before_comparator_reservation")
        if finish and released_event and finish["monotonic_ns"] > released_event["monotonic_ns"]:
            flag("comparator_released_before_worker_finish")
        if returned and released_event and released_event["monotonic_ns"] > returned["monotonic_ns"]:
            flag("comparator_returned_before_release")
        if route_error and route_error["code"] == "queue_timeout" and (counts["queue_timeout"] != 1 or counts["reserved"]):
            flag("contradictory_comparator_queue_timeout")
        submitted_event, backend_returned_event = single("submitted"), single("backend_returned")
        if submitted_event and reserved_event and submitted_event["monotonic_ns"] < reserved_event["monotonic_ns"]:
            flag("comparator_submitted_before_reservation")
        if backend_returned_event and released_event and backend_returned_event["monotonic_ns"] > released_event["monotonic_ns"]:
            flag("comparator_released_before_backend_return")
    submitted_event, backend_returned_event = single("submitted"), single("backend_returned")
    if submitted_event and backend_returned_event and submitted_event["monotonic_ns"] > backend_returned_event["monotonic_ns"]:
        flag("contradictory_direct_backend_order")
    if backend_returned_event:
        if backend_returned_event["error"] is not None:
            flag("unexpected_direct_backend_error")
        elif not start or not finish:
            flag("successful_backend_missing_worker_evidence")
    if backend_returned_event and finish and backend_returned_event["monotonic_ns"] < finish["monotonic_ns"]:
        flag("backend_returned_before_worker_finish")
    if backend_returned_event and returned and backend_returned_event["monotonic_ns"] > returned["monotonic_ns"]:
        flag("route_returned_before_backend_return")
    if len(clients) != 1:
        return
    caller = clients[0]
    if enter and (caller["actual_send_monotonic"] is None or
                  enter["monotonic_ns"] / 1e9 + CLOCK_TOLERANCE < caller["actual_send_monotonic"]):
        flag("route_entered_before_client_send")
    if caller["status"] is not None:
        for terminal in (returned, route_error, cancelled):
            if terminal and terminal["monotonic_ns"] / 1e9 > caller["terminal_monotonic"] + CLOCK_TOLERANCE:
                flag("route_terminal_after_http_client_outcome")
    if caller["outcome"] == "correct_success":
        if not all((enter, start, finish, returned)) or route_terminals != 1:
            flag("successful_compute_missing_execution_evidence")
        elif (caller["actual_send_monotonic"] is None
              or enter["monotonic_ns"] < caller["actual_send_monotonic"] * 1e9
              or returned["monotonic_ns"] > caller["terminal_monotonic"] * 1e9):
            flag("successful_compute_contradictory_timeline")
    elif caller["outcome"] in ("overload_rejection", "queue_timeout", "response_timeout"):
        code = "overloaded" if caller["outcome"] == "overload_rejection" else caller["outcome"]
        if not route_error or route_error["status"] != 503 or route_error["code"] != code or route_terminals != 1:
            flag("client_rejection_without_matching_route_error")
    elif caller["outcome"] == "server_rejection" and events:
        flag("server_rejection_has_route_or_worker_events")


def validate_ordered_instrumentation(server_events: list[dict[str, Any]], mode: str, slots: int, queue: int, invalid: list[str]) -> None:
    """Rebuild the tiny comparator/direct observation ledgers in log order.

    The single event-loop writer records occupancy after each mutation; this
    is checked against distinct IDs, never trusted as a free-floating counter.
    """
    active: set[str] = set()
    waiting: list[str] = []
    admitted: set[str] = set()
    immediate: set[str] = set()
    retained: set[str] = set()
    released_ids: set[str] = set()
    for index, event in enumerate(server_events):
        kind, rid = event["event"], event["id"]
        if kind in BACKEND_EVENTS and mode in ("unmanaged", "uvicorn", "bounded"):
            if kind == "submitted":
                if rid in retained:
                    invalid.append(f"duplicate_direct_submission:{rid}")
                retained.add(rid)
            else:
                if rid not in retained:
                    invalid.append(f"backend_return_without_submission:{rid}")
                retained.discard(rid)
            if event["retained"] != len(retained):
                invalid.append(f"inconsistent_direct_retained_count:{rid}")
        if kind not in COMPARATOR_EVENTS or mode != "bounded":
            continue
        if kind == "admitted":
            if rid in admitted:
                invalid.append(f"duplicate_comparator_admission:{rid}")
            admitted.add(rid)
            if event.get("immediate"):
                # These two events are emitted synchronously on the single
                # owner loop, so an intervening server event is contradictory.
                successor = server_events[index + 1] if index + 1 < len(server_events) else {}
                if successor.get("event") != "reserved" or successor.get("id") != rid:
                    invalid.append(f"nonadjacent_immediate_comparator_reservation:{rid}")
                if waiting:
                    invalid.append(f"comparator_immediate_admission_with_waiters:{rid}")
                if len(active) >= slots:
                    invalid.append(f"comparator_immediate_admission_without_idle_slot:{rid}")
                immediate.add(rid)
            else:
                if len(active) < slots:
                    invalid.append(f"comparator_queued_with_idle_capacity:{rid}")
                if len(waiting) >= queue:
                    invalid.append(f"comparator_queued_without_waiting_capacity:{rid}")
                waiting.append(rid)
        elif kind == "reserved":
            if rid in immediate:
                immediate.remove(rid)
            elif rid in waiting:
                if waiting[0] != rid:
                    invalid.append(f"comparator_reservation_not_fifo:{rid}")
                waiting.remove(rid)
            else:
                invalid.append(f"comparator_reserved_without_waiting_or_immediate_admission:{rid}")
            if rid in active:
                invalid.append(f"duplicate_comparator_reservation:{rid}")
            active.add(rid)
        elif kind in ("released", "submit_failed"):
            if rid not in active:
                invalid.append(f"comparator_retired_without_reservation:{rid}")
            active.discard(rid)
            if kind == "released":
                released_ids.add(rid)
        elif kind == "caller_result":
            predecessor = server_events[index - 1] if index else {}
            if (rid not in released_ids or predecessor.get("event") != "released" or predecessor.get("id") != rid
                    or rid in waiting or rid in active):
                invalid.append(f"comparator_result_without_preceding_release:{rid}")
        elif kind in ("queue_timeout", "response_timeout", "caller_abandoned"):
            source = event.get("source")
            if source == "completion":
                predecessor = server_events[index - 1] if index else {}
                if (kind != "response_timeout" or rid not in released_ids or predecessor.get("event") != "released"
                        or predecessor.get("id") != rid or rid in waiting or rid in active):
                    invalid.append(f"comparator_completion_timeout_without_preceding_release:{rid}")
            elif rid in waiting:
                if source == "promotion" and waiting[0] != rid:
                    invalid.append(f"comparator_promotion_timeout_not_fifo:{rid}")
                waiting.remove(rid)
            elif source == "promotion" or kind == "queue_timeout" or kind == "response_timeout" and rid not in active or rid not in admitted:
                invalid.append(f"comparator_terminal_without_eligible_admission:{rid}")
        elif kind == "immediate_rejected":
            if rid in admitted:
                invalid.append(f"comparator_rejected_admitted_request:{rid}")
            if len(active) < slots or len(waiting) < queue:
                invalid.append(f"comparator_rejected_with_available_capacity:{rid}")
        if len(active) > slots or len(waiting) > queue:
            invalid.append(f"comparator_exceeded_configured_capacity:{rid}")
        if event["active"] != len(active) or event["waiting"] != len(waiting):
            invalid.append(f"inconsistent_comparator_occupancy:{rid}")
    if active or waiting or immediate or retained:
        invalid.append("unreconciled_instrumentation_at_server_close")


def queue_duration_ms(entry: list[dict[str, Any]]) -> float | None:
    admitted = [e for e in entry if e["event"] == "admitted"]
    reserved = [e for e in entry if e["event"] == "reserved"]
    if len(admitted) != 1 or len(reserved) != 1:
        return None
    if reserved[0]["monotonic_ns"] < admitted[0]["monotonic_ns"]:
        return None  # explicitly invalidated by request reconciliation
    delta = reserved[0]["decision_monotonic"] - admitted[0]["admission_monotonic"]
    if delta < 0:
        return None
    if admitted[0].get("immediate"):
        return 0.0 if delta == 0 else None
    return delta * 1000


def summary(output: Path, trace: list[Arrival], timing: dict[str, Any], duration: float, *, mode: str, slots: int = 1, queue: int = 2, policy_off: bool = False) -> dict[str, Any]:
    invalid = list(timing.get("invalid_reasons", []))
    execution_validation_start = len(invalid)
    rows = read_jsonl(output / "requests.jsonl", invalid)
    trace_by_id = {a.id: a for a in trace}
    by_id: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["id"] not in trace_by_id:
            invalid.append(f"foreign_client_id:{row['id']}")
            continue
        by_id[row["id"]].append(row)
    if mode not in MODES:
        invalid.append("unknown_benchmark_mode")
    server_events = read_jsonl(output / "server.jsonl", invalid)
    events = list(server_events)
    def order_check(rows: list[dict[str, Any]], name: str) -> None:
        if any(a["monotonic_ns"] > b["monotonic_ns"] for a, b in zip(rows, rows[1:])):
            invalid.append(f"nonmonotonic_event_file:{name}")
    order_check(server_events, "server.jsonl")
    worker_interval_edges: list[tuple[int, int]] = []
    for path in sorted(output.glob("worker-*.jsonl")):
        worker_events = read_jsonl(path, invalid)
        order_check(worker_events, path.name)
        active_worker_ids: dict[str, int] = {}
        for event in worker_events:
            rid = event["id"]
            if event["event"] == "started":
                if active_worker_ids:
                    invalid.append(f"overlapping_synchronous_worker_invocations:{path.name}:{rid}")
                active_worker_ids[rid] = event["monotonic_ns"]
            else:
                start_ns = active_worker_ids.pop(rid, None)
                if start_ns is None:
                    invalid.append(f"worker_finish_without_matching_start_in_stream:{path.name}:{rid}")
                elif start_ns < event["monotonic_ns"]:
                    worker_interval_edges.extend(((start_ns, 1), (event["monotonic_ns"], -1)))
        if active_worker_ids:
            invalid.append(f"worker_stream_has_incomplete_invocations:{path.name}")
        events += worker_events
    # Half-open synchronous invocation intervals: at equal timestamps a
    # finish precedes a start. Distinct processes may overlap within S only.
    concurrent_workers = peak_concurrent_workers = 0
    for _, change in sorted(worker_interval_edges):
        concurrent_workers += change
        peak_concurrent_workers = max(peak_concurrent_workers, concurrent_workers)
    if peak_concurrent_workers > slots:
        invalid.append("observed_global_worker_overlap_exceeds_slots")
    ledger: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for e in events:
        rid, kind = e["id"], e["event"]
        if kind in ("ready", "closed", "event_loop_lag"):
            if rid != ("sample" if kind == "event_loop_lag" else "server"):
                invalid.append(f"foreign_control_event_id:{rid}")
            continue
        if rid not in trace_by_id or trace_by_id[rid].kind != "compute":
            invalid.append(f"foreign_execution_id:{rid}")
            continue
        ledger[rid].append(e)
    controls = [e for e in events if e["event"] in ("ready", "closed") and e["id"] == "server"]
    if Counter(e["event"] for e in controls) != Counter({"ready": 1, "closed": 1}):
        invalid.append("missing_or_duplicate_server_lifecycle_events")
    elif controls[0]["event"] != "ready" or controls[0]["monotonic_ns"] > controls[1]["monotonic_ns"] or controls[0]["pid"] != controls[1]["pid"]:
        invalid.append("contradictory_server_lifecycle_events")
    else:
        ready_event, closed_event = controls
        server_pid = ready_event["pid"]
        if timing.get("server_pid", server_pid) != server_pid:
            invalid.append("server_lifecycle_pid_mismatch_launch")
        for event in events:
            kind, rid = event["event"], event["id"]
            if not ready_event["monotonic_ns"] <= event["monotonic_ns"] <= closed_event["monotonic_ns"]:
                invalid.append(f"event_outside_server_lifecycle:{kind}:{rid}")
            if kind in SERVER_EVENTS and event["pid"] != server_pid:
                invalid.append(f"event_server_pid_mismatch:{kind}:{rid}")
            if kind in WORKER_EVENTS and event["pid"] == server_pid:
                invalid.append(f"worker_pid_matches_server:{kind}:{rid}")
    if server_events and (server_events[0]["event"] != "ready" or server_events[-1]["event"] != "closed"):
        invalid.append("server_event_file_not_bracketed_by_lifecycle")
    validate_ordered_instrumentation(server_events, mode, slots, queue, invalid)
    guard_correlation_issues = invalid[execution_validation_start:]
    if set(by_id) != set(trace_by_id) or any(len(rs) != 1 for rs in by_id.values()):
        invalid.append("missing_or_duplicate_client_records")
    execution_accounting = []
    for arrival in trace:
        before = len(invalid)
        reconcile_request(arrival, by_id[arrival.id], ledger[arrival.id], invalid, timing.get("origin_monotonic"), mode, policy_off)
        if arrival.kind == "compute":
            guard_correlation_issues.extend(invalid[before:])
            outcomes = [r["outcome"] for r in by_id[arrival.id]]
            execution_accounting.append({"id": arrival.id, "phase": arrival.phase,
                                         "client_outcomes": outcomes,
                                         "observed_events": Counter(e["event"] for e in ledger[arrival.id]),
                                         "validation_issues": invalid[before:],
                                         "exact_client_record": len(outcomes) == 1})
    write_json(output / "execution-accounting.json", execution_accounting)
    write_json(output / "client-accounting.json", [{"id": a.id, "records": len(by_id[a.id]),
                  "outcome": by_id[a.id][0]["outcome"] if len(by_id[a.id]) == 1 else "unknown"} for a in trace])
    report: dict[str, Any] = {"mode": mode, "policy": {"slots": slots, "queue": queue, "policy_off": policy_off},
                              "trial_timing": timing, "invalid_reasons": invalid, "classes": {}}
    report["guard_trace"] = (guard_trace.replay(output, trace, ledger, by_id, slots, queue, policy_off, invalid,
                                               correlation_issues=guard_correlation_issues)
                             if mode == "protected" else None)
    if mode != "protected" and any((output / name).exists() for name in (guard_trace.RAW, guard_trace.METADATA)):
        invalid.append("unexpected_guard_trace_stream_for_comparator")
    for kind in ("compute", "light"):
        arrivals = [a for a in trace if a.kind == kind and a.phase == "measure"]
        selected = [by_id[a.id][0] for a in arrivals if len(by_id[a.id]) == 1]
        outcome_counts = Counter(r["outcome"] for r in selected)
        sent = [r for r in selected if r["actual_send_monotonic"] is not None]
        # A scheduled send delayed >10ms is counted as a generator miss;
        # this explicit local smoke criterion is NOT a gate interpretation.
        late = sum(r["actual_send_monotonic"] - r["planned_monotonic"] > .010 for r in sent)
        if arrivals and (len(arrivals) - len(sent) + late) / len(arrivals) > .01:
            invalid.append(f"{kind}_generator_misses_gt_1pct_at_10ms")
        per_outcome = {}
        for outcome in outcome_counts:
            selected_outcome = [r for r in sent if r["outcome"] == outcome]
            per_outcome[outcome] = {
                "from_planned_ms": distribution([(r["terminal_monotonic"] - r["planned_monotonic"]) * 1000 for r in selected_outcome]),
                "from_send_ms": distribution([(r["terminal_monotonic"] - r["actual_send_monotonic"]) * 1000 for r in selected_outcome]),
            }
        report["classes"][kind] = {"offered": len(arrivals), "sent": len(sent),
                                    "missing_or_duplicate_records": len(arrivals) - len(selected),
                                    "late_over_10ms": late, "outcomes": outcome_counts,
                                    "outcome_fractions_of_offered": {k: v / len(arrivals) for k, v in outcome_counts.items()},
                                    "correct_goodput_per_second": outcome_counts["correct_success"] / duration,
                                    "latency_by_outcome": per_outcome}
        if outcome_counts["incorrect_result"] or any(r["status"] is not None and r["status"] >= 500 and r["status"] != 503 for r in selected):
            invalid.append(f"{kind}_unexpected_http_error_or_incorrect_result")
        if kind == "compute":
            if not arrivals:
                invalid.append("no_measure_compute_arrivals")
            admitted, reserved, starts, finishes, abandoned_running, route_entered = 0, 0, 0, 0, 0, 0
            queue_ms, workload_cpu, unknown, checksum_failures = [], [], [], []
            reconciliation = []
            for a in arrivals:
                entry = ledger[a.id]
                counts = Counter(e["event"] for e in entry)
                times = {e["event"]: e["monotonic_ns"] for e in entry}
                admitted += bool(counts["admitted"])
                reserved += bool(counts["reserved"])
                route_entered += bool(counts["route_entered"])
                starts += counts["started"]
                finishes += counts["finished"]
                if counts["started"] > 1 or counts["finished"] > 1 or counts["finished"] > counts["started"]:
                    invalid.append(f"worker_ledger_inconsistency:{a.id}")
                if mode == "bounded":
                    duration_ms = queue_duration_ms(entry)
                    if duration_ms is not None:
                        queue_ms.append(duration_ms)
                starts_for_id = [e for e in entry if e["event"] == "started"]
                for e in entry:
                    if e["event"] == "finished":
                        if len(starts_for_id) == 1 and counts["finished"] == 1 and plausible_workload_cpu(starts_for_id[0], e):
                            workload_cpu.append(e["workload_cpu_ns"] / 1e9)
                        if e["checksum"] != a.expected:
                            checksum_failures.append(a.id)
                client = by_id[a.id][0] if len(by_id[a.id]) == 1 else None
                overlaps = False
                if client and client["outcome"] in ("disconnect", "client_timeout", "response_timeout") and counts["started"] and counts["finished"]:
                    terminal_ns = client["terminal_monotonic"] * 1e9
                    overlaps = times["started"] < terminal_ns < times["finished"]
                    abandoned_running += overlaps
                if counts["route_entered"] and not (counts["route_returned"] or counts["route_cancelled"] or counts["route_error"]):
                    unknown.append(a.id)
                reconciliation.append({"id": a.id, "client_outcome": client["outcome"] if client else None,
                                       "observed_events": counts, "observed_running_at_abandoned_client_terminal": overlaps})
            write_json(output / "reconciliation.json", reconciliation)
            report["execution_observations"] = {
                "route_entered": route_entered, "locally_admitted_bounded_comparator_only": admitted if mode == "bounded" else None,
                "locally_reserved_bounded_comparator_only": reserved if mode == "bounded" else None,
                "actual_worker_started": starts, "actual_worker_finished": finishes,
                "observed_peak_concurrent_worker_invocations_all_phases": peak_concurrent_workers,
                "execution_throughput_per_second_including_drain": finishes / duration,
                "abandoned_client_observed_overlapping_worker": abandoned_running,
                "worker_workload_cpu_seconds": sum(workload_cpu),
                "bounded_comparator_admission_to_reservation_ms": distribution(queue_ms),
                "checksum_failure_ids": checksum_failures, "unresolved_route_ids": unknown,
                "observed_peak_active_comparator": max((e["active"] for e in server_events if e["event"] in COMPARATOR_EVENTS), default=None) if mode == "bounded" else None,
                "observed_peak_waiting_comparator": max((e["waiting"] for e in server_events if e["event"] in COMPARATOR_EVENTS), default=None) if mode == "bounded" else None,
                "observed_peak_retained_direct": max((e["retained"] for e in server_events if e["event"] in BACKEND_EVENTS), default=None) if mode != "protected" else None,
                "protected_internal_accounting": "see guard_trace" if mode == "protected" else None,
            }
            if checksum_failures or outcome_counts["incorrect_result"]:
                invalid.append("incorrect_checksum")
            if unknown or starts != finishes:
                invalid.append("unresolved_work_observations")
    report["workload_classes"] = {}
    for name in sorted({a.workload_class or "exploratory" for a in trace if a.kind == "compute"}):
        arrivals = [a for a in trace if a.kind == "compute" and a.phase == "measure" and (a.workload_class or "exploratory") == name]
        selected = [by_id[a.id][0] for a in arrivals if len(by_id[a.id]) == 1]
        sent = [r for r in selected if r["actual_send_monotonic"] is not None]
        outcomes = Counter(r["outcome"] for r in selected)
        finished = sum(e["event"] == "finished" for a in arrivals for e in ledger[a.id])
        latencies = {outcome: {"from_planned_ms": distribution([(r["terminal_monotonic"] - r["planned_monotonic"]) * 1000 for r in sent if r["outcome"] == outcome]),
                               "from_send_ms": distribution([(r["terminal_monotonic"] - r["actual_send_monotonic"]) * 1000 for r in sent if r["outcome"] == outcome])}
                     for outcome in outcomes}
        report["workload_classes"][name] = {"offered": len(arrivals), "sent": len(sent),
            "missing_or_duplicate_records": len(arrivals) - len(selected), "outcomes": outcomes,
            "outcome_fractions_of_offered": {k: v / len(arrivals) for k, v in outcomes.items()},
            "correct_success_samples": outcomes["correct_success"],
            "correct_goodput_per_second": outcomes["correct_success"] / duration,
            "actual_worker_started": sum(e["event"] == "started" for a in arrivals for e in ledger[a.id]),
            "actual_worker_finished": finished, "execution_throughput_per_second_including_drain": finished / duration,
            "latency_by_outcome": latencies}
        if not arrivals:
            invalid.append(f"no_measure_arrivals_for_workload_class:{name}")
    resources = read_jsonl(output / "resources.jsonl", invalid)
    drain_resources = read_jsonl(output / "drain-resources.jsonl", invalid)
    measured = [s for s in resources if timing.get("measurement_start", math.inf) <= s["monotonic"] <= timing.get("measurement_end", -math.inf)]
    if "origin_monotonic" in timing:
        if not measured:
            invalid.append("missing_measurement_resource_samples")
        if not any(e["event"] == "event_loop_lag" for e in server_events):
            invalid.append("missing_event_loop_lag_samples")
        ready_pids = [e["pid"] for e in controls if e["event"] == "ready"]
        if len(ready_pids) == 1 and any(ready_pids[0] not in {p["pid"] for p in sample["processes"]} for sample in measured):
            invalid.append("measurement_resource_sample_missing_server")
    generator_ratios = []
    all_samples = resources + drain_resources
    for a, b in zip(all_samples, all_samples[1:]):
        delta = b["monotonic"] - a["monotonic"]
        if delta < 1e-6 or b["generator_cpu_seconds"] < a["generator_cpu_seconds"]:
            invalid.append("contradictory_resource_sample_order_or_cpu")
    last_cpu: dict[tuple[int, float], float] = {}
    declining_process_cpu = False
    for sample in all_samples:
        for process in sample["processes"]:
            identity = process["pid"], process["created"]
            if identity in last_cpu and process["cpu_seconds"] < last_cpu[identity]:
                invalid.append(f"process_cumulative_cpu_decreased:{identity[0]}")
                declining_process_cpu = True
            last_cpu[identity] = process["cpu_seconds"]
    for a, b in zip(measured, measured[1:]):
        delta = b["monotonic"] - a["monotonic"]
        if delta >= 1e-6 and b["generator_cpu_seconds"] >= a["generator_cpu_seconds"]:
            generator_ratios.append((b["generator_cpu_seconds"] - a["generator_cpu_seconds"]) / delta)
    if any(r >= .95 for r in generator_ratios):
        invalid.append("generator_cpu_near_one_core")
    # Difference in summed live process CPU is only interpretable with a
    # stable PID set. Keep raw per-PID samples even if not interpretable.
    stable = not declining_process_cpu and len(measured) >= 2 and all({(p["pid"], p["created"]) for p in s["processes"]} ==
                                      {(p["pid"], p["created"]) for p in measured[0]["processes"]} for s in measured)
    if stable:
        first_cpu = {(p["pid"], p["created"]): p["cpu_seconds"] for p in measured[0]["processes"]}
        cpu_delta = sum(p["cpu_seconds"] - first_cpu[p["pid"], p["created"]] for p in measured[-1]["processes"])
    else:
        cpu_delta = None
    report["resource_observations"] = {
        "sample_count_measurement": len(measured),
        "sampled_peak_summed_rss_bytes_not_unique_memory": max((s["summed_rss_bytes"] for s in measured), default=None),
        "peak_process_count": max((len(s["processes"]) for s in measured), default=None),
        "peak_thread_count": max((sum(p["threads"] for p in s["processes"]) for s in measured), default=None),
        "sample_span_seconds": measured[-1]["monotonic"] - measured[0]["monotonic"] if len(measured) >= 2 else None,
        "sampled_live_tree_cpu_seconds_delta": cpu_delta,
        "generator_cpu_max_sample_ratio": max(generator_ratios, default=None),
        "event_loop_lag_ms_all_phases": distribution([e["lag_seconds"] * 1000 for e in events if e["event"] == "event_loop_lag"]),
    }
    report["server_clean_close_observed"] = any(e["event"] == "closed" and e["id"] == "server" for e in events)
    if not report["server_clean_close_observed"]:
        invalid.append("no_clean_server_close_observed")
    return report


async def trial(args: argparse.Namespace, mode: str, output: Path, trace: list[Arrival], *,
                trace_sha256: str | None = None) -> dict[str, Any]:
    output.mkdir()
    command = [sys.executable, "-m", "benchmarks.server", "--mode", mode, "--output", str(output),
               "--slots", str(args.slots), "--queue", str(args.queue)]
    if getattr(args, "workloads", None) is not None:
        trace_path = output.parent / "trace.json"
        assert trace_sha256 is not None
        command.extend(("--calibrated-trace", str(trace_path), "--trace-sha256", trace_sha256))
    else:
        command.extend(("--iterations", str(args.iterations), "--payload-size", str(args.payload_size)))
    if args.policy_off:
        command.append("--policy-off")
    write_json(output / "launch.json", {"command": command, "started_at_unix": time.time()})
    timing: dict[str, Any] = {"invalid_reasons": []}
    requested_shutdown = False
    with (output / "server.log").open("w") as log:
        env = os.environ.copy()
        env.update({"OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1"})
        try:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True, env=env)
        except OSError as exc:
            timing["invalid_reasons"].append(f"server_launch_error:{type(exc).__name__}")
            report = summary(output, trace, timing, args.duration, mode=mode, slots=args.slots, queue=args.queue, policy_off=args.policy_off)
            write_json(output / "summary.json", report)
            return report
        try:
            url = await ready(process, output)
            timing = await run_traffic(url, trace, args.cap, output, process.pid, args.warmup, args.duration)
        except Exception as exc:
            timing["invalid_reasons"].append(f"trial_error:{type(exc).__name__}:{exc}")
        finally:
            if process.poll() is None:
                requested_shutdown = True
                process.terminate()
                drain_deadline = time.monotonic() + args.drain
                while process.poll() is None and time.monotonic() < drain_deadline:
                    append_json(output / "drain-resources.jsonl", await asyncio.to_thread(sample_processes, process.pid))
                    await asyncio.sleep(min(1, max(0, drain_deadline - time.monotonic())))
                if process.poll() is None:
                    timing["invalid_reasons"].append("forced_external_cleanup_after_drain_timeout")
                    os.killpg(process.pid, signal.SIGKILL)
                    await asyncio.to_thread(process.wait)
            timing["server_pid"] = process.pid
            timing["server_returncode"] = process.returncode
            timing["requested_sigterm_shutdown"] = requested_shutdown
            # Uvicorn may re-raise the original SIGTERM after clean lifespan
            # shutdown; require the independent closed event as well.
            if process.returncode != 0 and not (requested_shutdown and process.returncode == -signal.SIGTERM):
                timing["invalid_reasons"].append("unexpected_server_exit")
            def group_exists() -> bool:
                try:
                    os.killpg(process.pid, 0)
                except ProcessLookupError:
                    return False
                return True
            # Spawn's tracker can briefly outlive the app. Check the dedicated
            # process group rather than declaring orphan-free from server exit.
            for _ in range(20):
                if not group_exists():
                    break
                await asyncio.sleep(.05)
            timing["process_group_gone_observed"] = not group_exists()
            if not timing["process_group_gone_observed"]:
                timing["invalid_reasons"].append("process_group_remained_after_server_exit")
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
    report = summary(output, trace, timing, args.duration, mode=mode, slots=args.slots, queue=args.queue, policy_off=args.policy_off)
    write_json(output / "summary.json", report)
    return report


def parse() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True, help="new evidence directory")
    p.add_argument("--smoke", action="store_true", help="fixed short non-acceptance local run")
    p.add_argument("--slots", type=int, default=None)
    p.add_argument("--queue", type=int)
    p.add_argument("--iterations", type=int)
    p.add_argument("--rate", type=float, help="exploratory offered compute requests/s, not calibrated R")
    p.add_argument("--warmup", type=float, default=1.0)
    p.add_argument("--duration", type=float, default=3.0)
    p.add_argument("--drain", type=float, default=20.0)
    p.add_argument("--seed", type=int, default=3457)
    p.add_argument("--cap", type=int, default=256, help="outstanding client + unresolved transport safety cap")
    p.add_argument("--payload-size", type=int, choices=(0, 65536))
    p.add_argument("--workloads", type=Path, help="original frozen workloads.json")
    p.add_argument("--rates", type=Path, help="original frozen rates.json")
    p.add_argument("--profile", choices=("short", "primary", "long", "mixed", "serialization"))
    p.add_argument("--deployment", choices=calibrated.DEPLOYMENTS)
    p.add_argument("--envelope", choices=calibrated.ENVELOPES)
    p.add_argument("--rate-multiplier", type=float, choices=calibrated.MULTIPLIERS)
    p.add_argument("--calibration-smoke", action="store_true", help="explicitly allow smoke calibration artifacts (not reference)")
    p.add_argument("--policy-off", action="store_true")
    p.add_argument("--abandonment", action="store_true", help="select floor(10%%) of compute calls per phase, 50ms client timeout")
    args = p.parse_args()
    selection = (args.workloads, args.rates, args.profile, args.deployment, args.envelope, args.rate_multiplier)
    if any(v is not None for v in selection) or args.calibration_smoke:
        if not all(v is not None for v in selection):
            p.error("calibrated mode requires --workloads, --rates, --profile, --deployment, --envelope and --rate-multiplier")
        if args.smoke or any(v is not None for v in (args.iterations, args.payload_size, args.rate)):
            p.error("calibrated inputs cannot be combined with --smoke or manual iterations, payload or rate")
        try:
            frozen = load_inputs(args)
        except (OSError, ValueError, KeyError, IndexError, TypeError, OverflowError, AttributeError) as exc:
            p.error(f"invalid calibrated inputs: {exc}")
        if ((args.slots is not None and args.slots != frozen.slots)
                or (args.queue is not None and args.queue != frozen.queue)):
            p.error("explicit slots/queue mismatch frozen rate calibration")
        args.slots, args.queue, args.rate = frozen.slots, frozen.queue, frozen.rate
    else:
        for name, default in (("slots", 1), ("queue", 2), ("iterations", 100000), ("rate", 20.), ("payload_size", 0)):
            if getattr(args, name) is None:
                setattr(args, name, default)
        if args.smoke:
            args.slots, args.queue, args.iterations, args.rate, args.warmup, args.duration = 1, 2, 100000, 20., 1., 3.
    for value, minimum, maximum, label in ((args.slots, 1, 4, "slots"), (args.queue, 0, 32, "queue"),
                                            (args.rate, .1, 500., "rate"), (args.warmup, 0., 60., "warmup"),
                                            (args.duration, 1., 1800., "duration"), (args.drain, 1., 120., "drain"),
                                            (args.cap, 1, 512, "cap")):
        if not minimum <= value <= maximum:
            p.error(f"{label} must be between {minimum} and {maximum}")
    if args.iterations is not None and not 1 <= args.iterations <= 20_000_000:
        p.error("iterations must be between 1 and 20000000")
    if args.profile is not None and int(args.rate * args.duration) < (2 if args.profile == "mixed" else 1):
        p.error("measurement must offer at least one call to each frozen workload class")
    if (args.rate + 10) * (args.warmup + args.duration) > 100_000:
        p.error("trace exceeds 100,000 arrival safety ceiling")
    if args.output.exists():
        p.error("output directory already exists; evidence is never overwritten")
    if os.name != "posix":
        p.error("local runner currently requires POSIX process-group cleanup")
    return args


def load_inputs(args: argparse.Namespace) -> calibrated.CalibratedInputs:
    return calibrated.load(args.workloads, args.rates, profile=args.profile, deployment=args.deployment,
                           envelope=args.envelope, multiplier=args.rate_multiplier, smoke=args.calibration_smoke)


async def run(args: argparse.Namespace) -> None:
    import psutil

    output = args.output.resolve()
    frozen = load_inputs(args) if getattr(args, "workloads", None) is not None else None
    if frozen is not None and (args.rate != frozen.rate or args.slots != frozen.slots or args.queue != frozen.queue):
        raise ValueError("calibrated inputs changed after argument validation")
    output.mkdir(parents=True)
    if frozen is not None:
        for name, content in frozen.snapshots.items():
            path = output / "calibration-inputs" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
    trace = make_trace(args.warmup, args.duration, args.rate, args.seed, args.iterations,
                       args.payload_size, args.abandonment, frozen=frozen)
    write_json(output / "trace.json", [arrival_record(a) for a in trace])
    order = list(MODES)
    random.Random(args.seed).shuffle(order)
    git = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True)
    git_status = subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True)
    metadata = {"schema_version": 7, "private_guard_trace": guard_trace.settings(), "purpose": "local smoke/descriptive; not reference acceptance",
                "settings": {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
                "python": sys.version, "platform": platform.platform(), "machine": platform.machine(),
                "cpu_logical": os.cpu_count(), "host_memory_bytes": psutil.virtual_memory().total,
                "git_head": git.stdout.strip(), "git_status": git_status.stdout.splitlines(),
                "dependencies": {d.metadata["Name"]: d.version for d in importlib.metadata.distributions()},
                "mode_order": order, "candidate_source_hashes": {
                    str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                    for p in sorted([*Path("benchmarks").glob("*.py"), *Path("src/pycompute_guard").glob("*.py")])},
                "warmup_seconds": args.warmup, "measurement_seconds": args.duration,
                "client_timeout_seconds": 5, "queue_timeout_seconds": None if args.policy_off else 1,
                "response_timeout_seconds": None if args.policy_off else 3,
                "uvicorn_limit_concurrency": args.slots + args.queue,
                "transport": "localhost h11, one server process, no proxy/retries"}
    metadata["calibrated_inputs"] = frozen.provenance if frozen is not None else None
    metadata["trace_sha256"] = hashlib.sha256((output / "trace.json").read_bytes()).hexdigest()
    write_json(output / "manifest.json", metadata)
    comparison = {}
    for mode in order:
        report = await trial(args, mode, output / mode, trace, trace_sha256=metadata["trace_sha256"])
        comparison[mode] = {"classes": report["classes"], "invalid_reasons": report["invalid_reasons"],
                            "execution": report["execution_observations"], "resources": report["resource_observations"],
                            "workload_classes": report["workload_classes"], "guard_trace": report["guard_trace"]}
        print(f"{mode}: {report['classes']['compute']['outcomes']} invalid={report['invalid_reasons']}", flush=True)
    # Descriptive paired observations only, never a P1-G judgment. Compute
    # ratios only for the explicitly policy-off, no-abandonment condition
    # with complete successful client results and valid local observations.
    overhead: dict[str, Any] = {"eligible_for_descriptive_ratios": False,
                               "note": "no reference calibration/matched semantics; not a performance gate"}
    p, b = comparison["protected"], comparison["bounded"]
    pc, bc = p["classes"]["compute"], b["classes"]["compute"]
    if (args.policy_off and not args.abandonment and not p["invalid_reasons"] and not b["invalid_reasons"]
            and all(c["offered"] and c["outcomes"].get("correct_success") == c["offered"] for c in (pc, bc))):
        overhead["eligible_for_descriptive_ratios"] = True
        overhead["protected_to_bounded_correct_goodput"] = pc["correct_goodput_per_second"] / bc["correct_goodput_per_second"]
        pa, ba = [c["latency_by_outcome"]["correct_success"]["from_send_ms"]["p95"] for c in (pc, bc)]
        overhead["protected_to_bounded_success_p95"] = pa / ba if ba else None
        pr, br = p["resources"], b["resources"]
        if pr["sampled_peak_summed_rss_bytes_not_unique_memory"] is not None and br["sampled_peak_summed_rss_bytes_not_unique_memory"] is not None:
            overhead["protected_minus_bounded_sampled_summed_rss_bytes"] = pr["sampled_peak_summed_rss_bytes_not_unique_memory"] - br["sampled_peak_summed_rss_bytes_not_unique_memory"]
        overhead["cpu_overhead_ratio"] = None  # partial sample windows are not full CPU/correct-invocation
    write_json(output / "overhead-descriptive.json", overhead)
    write_json(output / "comparison.json", comparison)
    hashes = {str(p.relative_to(output)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(output.rglob("*")) if p.is_file()}
    write_json(output / "sha256.json", hashes)
    if any(entry["invalid_reasons"] for entry in comparison.values()):
        raise SystemExit(1)


def main() -> None:
    asyncio.run(run(parse()))


if __name__ == "__main__":
    main()
