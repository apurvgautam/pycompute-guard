"""Bounded local C12 functional waves, not a reference load test.

Run --lane churn for alternating healthy and churn waves over at least
1800 actual monotonic seconds. --lane healthy is a separate no-abandonment lane. --smoke is an explicitly short fixture check.
Only fresh synthetic loopback enrollments and finite cooperative worker
functions are used. Keep fixture-private separate from public raw evidence.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import redirect_stdout, redirect_stderr
from dataclasses import asdict
import hashlib
import json
import math
import multiprocessing
import os
from pathlib import Path
import re
import signal
import subprocess
from statistics import median
import stat
import sys
import tempfile
import time
from typing import Any

from benchmarks import shared_smoke as fixture
from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, SharedConfig
from pycompute_guard._coordinator_cli_local import _file_policy
from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient
from pycompute_guard._coordinator_config import parse_coordinator_config
from pycompute_guard._coordinator_files import load_credential
from pycompute_guard._coordinator_protocol import Operation, Result, Role, build_request
from pycompute_guard._coordinator_schema import MAX_PAGES, PAGE_SIZE
from pycompute_guard._coordinator_service import run_coordinator_service
from pycompute_guard._coordinator_store import bootstrap_store, open_store
from pycompute_guard._coordinator_tls import build_client_tls_context
from pycompute_guard._shared_trace import _SharedClientTrace

DURATION = 1800
SMOKE_DURATION = 12
WAVE_MIN = 1.5
WAVE_LIMIT = 1205
WAVE_TIMEOUT = 15
STARTUP_TIMEOUT = 90
CLEANUP_TIMEOUT = 50
WATCHDOG_JOIN = 5
TRACE_CAPACITY = 512
PROJECTS = fixture.PROJECTS
SLOTS = tuple("slot-" + p.rsplit("-", 1)[1] for p in PROJECTS)
PUBLIC_STREAMS = ("checkpoints.jsonl", "workers.jsonl", "resources.jsonl", "latency.jsonl",
                  *(f"{slot}-trace.jsonl" for slot in SLOTS))
PUBLIC_FILES = ("plan.json", "summary.json", *PUBLIC_STREAMS)
OPTIONAL_PUBLIC_FILES = ("process-baseline.json", "cleanup-start.json", "watchdog.json")
CHILD_SUMMARY = ".child-summary.json"
CALL_NAMES = ("a", "b", "c", "backlog", "reject")
MARKER_LIMIT = 64 * 1024
WORKER_STREAM_LIMIT = 32 * 1024**2


class EvidenceError(ValueError):
    pass


def require(value: bool, reason: str) -> None:
    if not value:
        raise EvidenceError(reason)


def plan(lane: str, smoke: bool) -> dict[str, Any]:
    require(lane in ("healthy", "churn") and type(smoke) is bool, "invalid_plan")
    return {"lane": lane, "smoke": smoke, "seconds": SMOKE_DURATION if smoke else DURATION,
            "startup_timeout_seconds": STARTUP_TIMEOUT, "cleanup_timeout_seconds": CLEANUP_TIMEOUT,
            "watchdog_join_seconds": WATCHDOG_JOIN,
            "wave_limit": WAVE_LIMIT, "wave_min_seconds": WAVE_MIN,
            "wave_timeout_seconds": WAVE_TIMEOUT, "global_limit": 1, "local_workers": 1,
            "local_queue": 1, "enrolled_lanes_per_slot": 1, "global_queue": 3,
            "trace_capacity_per_guard": TRACE_CAPACITY, "reference_certified": False,
            "os_controls_verified": False, "wave_kinds": ["churn", "healthy"] if lane == "churn" else ["healthy"],
            "observer_min_interval_seconds": .26}


def append(path: Path, value: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(value, allow_nan=False, sort_keys=True) + "\n")


def initialize_public_streams(output: Path) -> None:
    for name in PUBLIC_STREAMS:
        path = output / name
        try:
            path.touch(exist_ok=False)
        except FileExistsError:
            require(stat.S_ISREG(path.lstat().st_mode), "unexpected_evidence_path")


def atomic_json_file(path: Path, value: Any) -> None:
    """Publish one complete JSON document without an unlink/write gap."""
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, allow_nan=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def hash_public_evidence(output: Path) -> None:
    """Only hash the explicit workflow export, never transient/private files."""
    files = {}
    for name in sorted((*PUBLIC_FILES, *OPTIONAL_PUBLIC_FILES)):
        path = output / name
        try:
            info = path.lstat()
        except FileNotFoundError:
            require(name in OPTIONAL_PUBLIC_FILES, "missing_public_evidence")
            continue
        require(stat.S_ISREG(info.st_mode), "unexpected_evidence_path")
        files[name] = hashlib.sha256(path.read_bytes()).hexdigest()
    atomic_json_file(output / "sha256.json", files)


def read_marker(marker: Path) -> tuple[list[dict], bool]:
    """Keep complete, structured synthetic observations, even on bad evidence.

    Never publish arbitrary text, unknown fields or an incomplete line. Raw
    malformed data remains private, and cannot make the wave pass.
    """
    try:
        if not stat.S_ISREG(marker.lstat().st_mode):
            return [], False
        with marker.open("rb") as stream:
            raw = stream.read(MARKER_LIMIT + 1)
    except FileNotFoundError:
        return [], True
    except OSError:
        return [], False
    valid = len(raw) <= MARKER_LIMIT and (not raw or raw.endswith(b"\n"))
    raw = raw[:MARKER_LIMIT]
    rows = []
    for line in raw.splitlines(keepends=True):
        if not line.endswith(b"\n"):
            continue
        try:
            row = json.loads(line)
        except (ValueError, UnicodeError):
            valid = False
            continue
        if not isinstance(row, dict):
            valid = False
            continue
        event = row.get("event")
        fields = {"event", "pid", "value", "t"}
        if event == "finished":
            fields.add("checksum")
        if (event not in ("started", "finished") or set(row) != fields
                or any(type(row[key]) is not int for key in fields - {"event", "t"})
                or type(row["t"]) not in (int, float)
                or (type(row["t"]) is int and abs(row["t"]) > 2**63 - 1)
                or not math.isfinite(row["t"])):
            valid = False
            continue
        rows.append(row)
    return rows, valid


def marker_path(private: Path, wave: int, name: str, slot: str, value: int) -> Path:
    # Encode only synthetic IDs so a stopped supervisor can recover witnesses
    # without opening credentials, ledgers, or other provisioning data.
    return private / f"call-{wave}-{name}-{slot}-{value}.jsonl"


def export_partial_markers(output: Path) -> None:
    """Recover private worker observations after an externally stopped trial.

    Only call once owned processes are proven stopped. Complete, structured
    events are appended, never claiming successful execution or settlement.
    """
    private = output / fixture.PRIVATE
    try:
        info = private.lstat()
    except FileNotFoundError:
        return
    require(stat.S_ISDIR(info.st_mode), "unexpected_marker_directory")
    public = output / "workers.jsonl"
    prior = {}
    require(stat.S_ISREG(public.lstat().st_mode), "unexpected_evidence_path")
    with public.open("rb") as stream:
        for line in iter(lambda: stream.readline(MARKER_LIMIT * 4), b""):
            require(stream.tell() <= WORKER_STREAM_LIMIT and line.endswith(b"\n"),
                    "malformed_worker_evidence")
            try:
                row = json.loads(line)
                key = (row["wave"], row["name"])
                identity = (row["slot"], row["value"])
                events = row["events"]
                previous_identity, previous = prior.get(key, (identity, []))
                require(identity == previous_identity and row.get("event_offset", 0) == len(previous)
                        and isinstance(events, list), "malformed_worker_evidence")
                prior[key] = (identity, previous + events)
            except (ValueError, TypeError, KeyError):
                raise EvidenceError("malformed_worker_evidence") from None
    valid = True
    for index, marker in enumerate(private.glob("call-*.jsonl")):
        require(index < WAVE_LIMIT * len(CALL_NAMES), "marker_count_bound")
        match = re.fullmatch(r"call-([1-9][0-9]{0,3})-([a-z]+)-(slot-[abc])-([0-9]{1,5})\.jsonl",
                             marker.name)
        if match is None:
            valid = False
            continue
        wave_s, name, slot, value_s = match.groups()
        wave, value = int(wave_s), int(value_s)
        if not (wave <= WAVE_LIMIT and name in CALL_NAMES and slot in SLOTS
                and wave*10 <= value < wave*10+len(CALL_NAMES)):
            valid = False
            continue
        rows, complete = read_marker(marker)
        valid = valid and complete
        key = (wave, name)
        identity = (slot, value)
        previous_identity, previous = prior.get(key, (identity, []))
        if previous_identity != identity or rows[:len(previous)] != previous:
            valid = False
            continue
        if key not in prior or len(rows) > len(previous):
            observation = {"wave": wave, "name": name, "slot": slot,
                           "value": value, "events": rows[len(previous):]}
            if key in prior:
                observation["event_offset"] = len(previous)
            append(public, observation)
            prior[key] = (identity, rows)
    require(valid, "malformed_worker_marker")


def work(marker: str, value: int, payload: bytes) -> tuple[int, int, int]:
    """Actual spawn worker; append a duplicate-detecting, two-event witness."""
    path = Path(marker)
    pid = os.getpid()
    append(path, {"event": "started", "pid": pid, "value": value, "t": time.monotonic()})
    deadline = time.monotonic() + WAVE_TIMEOUT
    while not path.with_suffix(".release").exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("synthetic worker watchdog")
        time.sleep(.01)
    checksum = sum(payload) + value
    append(path, {"event": "finished", "pid": pid, "value": value, "t": time.monotonic(),
                  "checksum": checksum})
    return pid, value, checksum


PAYLOAD = b"\x07" * 4096


async def until(predicate, timeout: float = 5) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.02)


def _proc_row(pid: int) -> dict[str, Any] | None:
    """Read one Linux identity and RSS from the same stat observation."""
    path = Path("/proc") / str(pid)
    try:
        if path.stat().st_uid != os.geteuid():
            return None
        # comm can contain spaces and closing parentheses.
        fields = (path / "stat").read_text().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None
    return {"pid": pid, "state": fields[0], "ppid": int(fields[1]),
            "pgid": int(fields[2]), "sid": int(fields[3]), "start_ticks": int(fields[19]),
            "rss_bytes": int(fields[21]) * os.sysconf("SC_PAGE_SIZE")}


def _proc_rows() -> dict[int, dict[str, Any]]:
    require(sys.platform == "linux" and Path("/proc/self/stat").is_file(), "proc_unavailable")
    rows = {}
    for path in Path("/proc").glob("[0-9]*"):
        row = _proc_row(int(path.name))
        if row is not None:
            rows[row["pid"]] = row
    require(os.getpid() in rows, "parent_process_missing")
    return rows


def _identity(row: dict) -> tuple[int, int]:
    return row["pid"], row["start_ticks"]


def process_tree() -> list[dict]:
    """Actual same-UID Linux descendant identities (including zombies) and RSS."""
    seen = _proc_rows()
    selected = {os.getpid()}
    while True:
        expanded = selected | {pid for pid, row in seen.items() if row["ppid"] in selected}
        if expanded == selected:
            break
        selected = expanded
    return [seen[pid] for pid in sorted(selected)]


def cleanup_processes(baseline: list[dict], tracker: tuple[int, int] | None) -> dict:
    """Observe remaining descendants and still-present baseline child identities."""
    seen = _proc_rows()
    original = {_identity(row) for row in baseline if row["pid"] != os.getpid()}
    children = {_identity(row): row for row in process_tree() if row["pid"] != os.getpid()}
    children.update({_identity(row): row for row in seen.values() if _identity(row) in original})
    return {"remaining_owned_children": [row for key, row in sorted(children.items()) if key != tracker],
            "allowed_resource_tracker": children.get(tracker)}


def memory_assessment(samples: list[dict], smoke: bool) -> dict:
    if smoke:
        return {"status": "short_fixture_only"}
    windows = [(60, 360), (1500, 1800)]
    groups = [[row for row in samples if lo <= row["elapsed"] < hi] for lo, hi in windows]
    counts = [len(group) for group in groups]
    coverage = all(len(g) >= 20 and g[0]["elapsed"] <= lo+15 and g[-1]["elapsed"] >= hi-15
                   and all(b["elapsed"]-a["elapsed"] <= 15 for a, b in zip(g, g[1:]))
                   for g, (lo, hi) in zip(groups, windows))
    populations = {tuple(row["pids"]) for group in groups for row in group}
    if not coverage or len(populations) != 1:
        return {"status": "blocked", "counts": counts, "coverage": coverage,
                "populations": len(populations)}
    first, last = (median([row["rss_bytes"] for row in group]) for group in groups)
    allowance = max(first * .1, 32 * 1024**2)
    return {"status": "pass" if last <= first + allowance else "fail", "counts": counts,
            "first_median_bytes": first, "last_median_bytes": last, "allowance_bytes": allowance,
            "windows": windows}


def storage(directory: Path) -> dict[str, dict[str, int]]:
    result = {}
    for path in directory.iterdir():
        require(path.name in ("owner.lock", "ledger.db", "ledger.db-journal"), "unexpected_storage")
        try:
            info = path.lstat()
        except FileNotFoundError:
            require(path.name == "ledger.db-journal", "persistent_storage_missing")
            continue
        require(stat.S_ISREG(info.st_mode), "unexpected_storage")
        result[path.name] = {"bytes": info.st_size, "allocated": info.st_blocks*512}
    require({"owner.lock", "ledger.db"} <= result.keys(), "persistent_storage_missing")
    for name, limit in (("owner.lock", 4096), ("ledger.db", PAGE_SIZE*MAX_PAGES),
                        ("ledger.db-journal", 128*1024**2)):
        require(max(result.get(name, {"bytes": 0}).values()) <= limit, "storage_bound")
    return result


def drain_raw(guard: ComputeGuard, path: Path):
    trace = guard._shared_trace
    if trace is None:
        return None, ()
    rows = trace.drain()
    for event in rows:
        append(path, asdict(event))
    return trace, rows


def audit_trace(trace, rows, path: Path) -> Counter:
    require(trace is not None, "missing_trace")
    counts = Counter()
    issued = {}
    for event in rows:
        require(event.active <= 1 and event.waiting <= 1 and event.pending <= 1, "trace_owner_bound")
        if event.event == "rpc_issue" and event.operation in ("READ", "COMPLETE"):
            issued[event.rpc_attempt] = (event.operation, event.time)
        if event.event == "rpc_validated_receipt" and event.rpc_attempt in issued:
            operation, started = issued.pop(event.rpc_attempt)
            require(event.time >= started and event.reason is not None
                    and event.reason.startswith("result:"), "rpc_result_or_clock")
            counts[operation] += 1
            append(path.with_name("latency.jsonl"), {"operation": operation, "seconds": event.time-started,
                   "slot": event.slot_id, "seq": event.seq, "rpc_attempt": event.rpc_attempt})
    require(trace.dropped == 0 and not issued, "incomplete_rpc_trace")
    return counts


def drain(guard: ComputeGuard, path: Path) -> Counter:
    trace, rows = drain_raw(guard, path)
    return audit_trace(trace, rows, path)


def drain_all_raw(guards, output: Path):
    # Export all observed batches first; one invalid trace must not discard
    # another guard's evidence, nor any of its own later observations.
    batches = []
    for slot, guard in guards.items():
        path = output / f"{slot}-trace.jsonl"
        trace, rows = drain_raw(guard, path)
        batches.append((trace, rows, path))
    return batches


def drain_all(guards, output: Path) -> Counter:
    counts = Counter()
    for trace, rows, path in drain_all_raw(guards, output):
        counts.update(audit_trace(trace, rows, path))
    return counts


def serve(config_file, policy, stop, ready, log):
    # Logs stay inside fixture-private. Only their bounded size is sampled.
    # Do not leak configuration-bearing exception text to public evidence.
    with open(log, "x", encoding="utf-8", buffering=1) as stream:
        with redirect_stdout(stream), redirect_stderr(stream):
            try:
                run_coordinator_service(config_file, policy, stop=stop, ready=ready)
            except Exception:
                print("coordinator service failed", file=stream)
                raise SystemExit(1) from None


class Run:
    def __init__(self, output: Path, lane: str, smoke: bool):
        self.output = output
        self.plan = plan(lane, smoke)
        self.private = output / fixture.PRIVATE
        config_file = fixture._provision(self.private, fixture._coordinator_ports())
        self.config = parse_coordinator_config(config_file.read_bytes())
        self.policy = _file_policy()
        bootstrap_store(self.config, self.policy)
        ctx = multiprocessing.get_context("spawn")
        self.stop, self.ready = ctx.Event(), ctx.Event()
        self.log = self.private / "service.log"
        self.service = ctx.Process(target=serve, args=(str(config_file), self.policy, self.stop, self.ready, self.log))
        configs = [SharedConfig(**json.loads((self.private / p / "shared.json").read_text()))
                   for p in PROJECTS]
        first = configs[0]
        self.observer_next = 0.
        self.observer = CoordinatorClient(
            acquire_url=first.acquire_url, observe_url=first.observe_url, settlement_url=first.settlement_url,
            ssl_context=build_client_tls_context(str(self.private / "operator/ca.pem"), self.policy),
            domain_id=self.config.domain_id, role=Role.ADMIN,
            credential=load_credential(str(self.private / "operator/credential"), self.policy))
        self.guards = {s: ComputeGuard(GuardConfig(max_workers=1, max_queue=1, queue_timeout=None),
                                      shared=c) for s, c in zip(SLOTS, configs)}
        for g in self.guards.values():
            g._shared_trace = _SharedClientTrace(TRACE_CAPACITY)
        self.expected = dict.fromkeys(SLOTS, 0)
        self.workers = {}
        self.baseline = []
        self.tracker = None
        self.tasks = {}
        self.markers = {}
        self.marker_exported = {}
        self.samples = []
        self.counts = Counter()
        self.latencies = Counter()
        self.wave_kinds = Counter()
        self.kind = None
        self.wave = 0
        self.initial_storage = storage(Path(self.config.state_dir))

    async def read(self, operation, **fields):
        # The real admin observe bucket is 4/s; never overload it with our
        # independent measurements or retry a rejected observation.
        await asyncio.sleep(max(0, self.observer_next - time.monotonic()))
        self.observer_next = time.monotonic() + .26
        request = build_request(operation, {"domain_id": self.config.domain_id, **fields})
        attempt = self.observer.attempt(request, lanes=None)
        out = await attempt.run()
        require(attempt.cleanup_joined and out.kind == AttemptKind.REPLY
                and isinstance(out.reply, Result), f"observer_reply:{operation.name}:{out.kind.name}:" +
                (out.reply.name if hasattr(out.reply, "name") else "no_error_code"))
        return out.reply.fields

    async def row(self, slot):
        data = await self.read(Operation.STATUS, slot_id=slot, after_lane=0, limit=8)
        require(data["readiness"] == "READY" and data["lanes"] == 1
                and len(data["items"]) == 1 and data["next_after"] is None, "slot_diagnostic_bound")
        row = data["items"][0]
        require(row["lane"] == 1 and not row["uncertain"], "lane_identity")
        return {k: row[k] for k in ("lane", "seq", "state", "reason", "origin", "uncertain")}

    async def wait_row(self, slot, state):
        async with asyncio.timeout(5):
            while True:
                row = await self.row(slot)
                if row["state"] == state and row["seq"] == self.expected[slot]:
                    return row
                await asyncio.sleep(.02)

    def local(self, slot):
        g = self.guards[slot]
        s = g._shared
        require(s is not None and s.gate and len(s.lanes) == 1 and g._slots == 1
                and g._queue_capacity == 1, "owner_configuration")
        lane = s.lanes[0]
        driver, pool = g._registration_driver, g._executor.pool
        require(driver is not None and pool is not None, "missing_owner_or_pool")
        row = {"active": len(g._active), "waiting": len(g._waiting), "pending": len(g._pending),
               "claims": len(s.claims), "attempts": int(lane.attempt is not None),
               "timers": int(lane.timer is not None), "transport": len(s.rpc._client._active),
               "guard_timer": int(g._timer is not None), "registration_timer": int(driver._timer is not None),
               "registration_attempt": int(driver._attempt is not None), "pool_pending": len(pool._pending_work_items)}
        require(all(0 <= value <= 1 for value in row.values()), "owner_bound")
        return row

    async def checkpoint(self, label, active, queued):
        data = await self.read(Operation.STATUS, slot_id=None, after_lane=0, limit=8)
        require((data["global_limit"], data["active"], data["queued"], data["uncertain"]) ==
                (1, active, queued, 0), "aggregate_counts")
        rows = {slot: await self.row(slot) for slot in SLOTS}
        require(all(r["seq"] == self.expected[s] for s, r in rows.items()), "sequence_accounting")
        require(sum(r["state"] == "GRANTED" for r in rows.values()) == active
                and sum(r["state"] == "QUEUED" for r in rows.values()) == queued, "lane_counts")
        projects = await self.read(Operation.PROJECTS, after=0, limit=8)
        require(projects["next_after"] is None and len(projects["items"]) == 3
                and {p["project_id"] for p in projects["items"]} == set(PROJECTS)
                and all(p["cap"] == p["queue_limit"] == p["slots"] == 1 and p["uncertain"] == 0
                        for p in projects["items"])
                and sum(p["active"] for p in projects["items"]) == active
                and sum(p["queued"] for p in projects["items"]) == queued, "project_counts")
        require(all(p["active"] == (rows["slot-" + p["project_id"].rsplit("-", 1)[1]]["state"] == "GRANTED")
                    and p["queued"] == (rows["slot-" + p["project_id"].rsplit("-", 1)[1]]["state"] == "QUEUED")
                    for p in projects["items"]), "project_lane_mismatch")
        local = {s: self.local(s) for s in SLOTS}
        log_bytes = self.log.stat().st_size
        require(log_bytes == 0, "unexpected_service_log_growth")
        append(self.output / "checkpoints.jsonl", {"wave": self.wave, "kind": self.kind, "label": label,
               "monotonic": time.monotonic(), "active": active, "queued": queued, "rows": rows,
               "projects": [dict(p) for p in projects["items"]], "local": local, "service_log_bytes": log_bytes,
               "storage": storage(Path(self.config.state_dir))})
        return local

    def submit(self, name, slot, *, remote=True):
        value = self.wave * 10 + len(self.tasks)
        marker = marker_path(self.private, self.wave, name, slot, value)
        self.markers[name] = (marker, value, slot)
        if remote:
            self.expected[slot] += 1
        task = asyncio.create_task(self.guards[slot].run(work, str(marker), value, PAYLOAD))
        self.tasks[name] = task
        return task

    async def cancel(self, name):
        task = self.tasks[name]
        require(not task.done(), "premature_task_completion")
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            self.counts["cancelled"] += 1
        else:
            raise EvidenceError("cancellation_unconfirmed")

    async def release(self, name, *, abandoned=False):
        marker, value, slot = self.markers[name]
        await until(lambda: marker.exists() and marker.read_bytes().endswith(b"\n"))
        rows = [json.loads(line) for line in marker.read_text().splitlines()]
        require(len(rows) == 1 and rows[0]["pid"] == self.workers[slot], "unexpected_execution")
        marker.with_suffix(".release").touch()
        if not abandoned:
            require(await self.tasks[name] == (self.workers[slot], value, sum(PAYLOAD)+value),
                    "incorrect_result")
            self.counts["success"] += 1
        row = await self.wait_row(slot, "SETTLED")
        require(row["reason"] == "RETIRED" and row["origin"] == "CLIENT", "settlement_proof")
        await until(lambda: not self.guards[slot]._active)

    async def one_wave(self):
        a, b, c = (SLOTS[(self.wave+i) % 3] for i in range(3))
        if self.kind == "healthy":
            # No injected cancellation, overload, or concurrent eligible demand.
            for name, slot in zip(("a", "b", "c"), (a, b, c)):
                self.submit(name, slot)
                await until(self.markers[name][0].exists)
                await self.wait_row(slot, "GRANTED")
                await self.checkpoint("healthy_running", 1, 0)
                await self.release(name)
            ran = {"a", "b", "c"}
        else:
            ran = await self.churn_wave(a, b, c)
        await self.audit_wave(ran)

    async def churn_wave(self, a, b, c):
        self.submit("a", a)
        await until(self.markers["a"][0].exists)
        await self.wait_row(a, "GRANTED")
        self.submit("b", b)
        await self.wait_row(b, "QUEUED")
        self.submit("c", c)
        await self.wait_row(c, "QUEUED")
        await asyncio.sleep(.35)  # real queued polls while grant stays charged
        local = await self.checkpoint("saturated", 1, 2)
        require(local[a]["active"] == local[b]["active"] == local[c]["active"] == 1
                and local[a]["waiting"] == 0 and local[b]["waiting"] == local[c]["waiting"] == 1,
                "saturated_local_claims")
        self.submit("backlog", a, remote=False)
        await until(lambda: len(self.guards[a]._waiting) == 1)
        reject = self.submit("reject", a, remote=False)
        try:
            await reject
        except OverloadedError:
            self.counts["overloaded"] += 1
        else:
            raise EvidenceError("overload_unconfirmed")
        local = await self.checkpoint("overload", 1, 2)
        require(local[a]["waiting"] == 1 and local[a]["active"] == 1, "local_overload_bound")
        queued_record = next(iter(self.guards[b]._waiting))
        await self.cancel("backlog")
        require(not self.guards[a]._waiting, "local_abandonment_retained")
        await self.cancel("b")
        require(not queued_record.args and not queued_record.kwargs, "queued_payload_retained")
        del queued_record
        row = await self.wait_row(b, "CANCELLED")
        require(row["reason"] == "CLIENT_CANCELLED", "queued_cancellation")
        await until(lambda: not self.guards[b]._active)
        running_record = next(iter(self.guards[a]._active))
        await until(lambda: not running_record.args and not running_record.kwargs)
        await self.cancel("a")
        require(not running_record.args and not running_record.kwargs, "running_payload_retained")
        del running_record
        local = await self.checkpoint("abandoned_running", 1, 1)
        require(local[a]["active"] == local[a]["claims"] == 1 and local[a]["waiting"] == 0,
                "abandoned_grant_released_early")
        await self.release("a", abandoned=True)
        ran = {"a", "c"}
        await self.release("c")
        return ran

    def observe_workers(self):
        """Append each call's observation once, with only late deltas on failure."""
        observations = {}
        valid = True
        for name, (marker, value, slot) in self.markers.items():
            rows, complete = read_marker(marker)
            observations[name] = rows
            valid = valid and complete
            previous = self.marker_exported.get(name)
            offset = previous if previous is not None else 0
            if len(rows) < offset:
                valid = False
                continue
            if previous is None or len(rows) > offset:
                observation = {"wave": self.wave, "name": name, "slot": slot,
                               "value": value, "events": rows[offset:]}
                if previous is not None:
                    observation["event_offset"] = offset
                append(self.output / "workers.jsonl", observation)
                self.marker_exported[name] = len(rows)
        require(valid, "malformed_worker_marker")
        return observations

    async def audit_wave(self, ran):
        local = await self.checkpoint("drained", 0, 0)
        observations = self.observe_workers()
        wave_latencies = drain_all(self.guards, self.output)
        require(all(not any(row.values()) for row in local.values()), "drain_residual")
        require(storage(Path(self.config.state_dir)) == self.initial_storage, "idle_storage_growth")
        intervals = []
        for name, (_, value, slot) in self.markers.items():
            rows = observations[name]
            if name in ran:
                require([r["event"] for r in rows] == ["started", "finished"]
                        and all(r["pid"] == self.workers[slot] and r["value"] == value for r in rows)
                        and rows[0]["t"] <= rows[1]["t"] and rows[1]["checksum"] == sum(PAYLOAD)+value,
                        "worker_call_accounting")
                intervals.append((rows[0]["t"], rows[1]["t"]))
            else:
                require(not rows, "abandoned_or_rejected_payload_executed")
        intervals.sort()
        require(all(x[1] <= y[0] for x, y in zip(intervals, intervals[1:])), "worker_overlap")
        require((self.kind != "churn" or wave_latencies["READ"] > 0)
                and wave_latencies["COMPLETE"] == len(ran),
                "missing_latency")
        self.latencies.update(wave_latencies)
        for marker, _, _ in self.markers.values():
            marker.unlink(missing_ok=True)
            marker.with_suffix(".release").unlink(missing_ok=True)
        self.tasks.clear()
        self.markers.clear()
        self.marker_exported.clear()
        self.wave_kinds[self.kind] += 1

    async def exercise(self, interrupted):
        self.service.start()
        await until(self.ready.is_set, timeout=30)
        await asyncio.gather(*(g.start() for g in self.guards.values()))
        self.workers = {slot: next(iter(g._executor.initial_pids)) for slot, g in self.guards.items()}
        require(len(set(self.workers.values())) == 3 and all(len(g._executor.initial_pids) == 1
                for g in self.guards.values()), "worker_count")
        self.baseline = process_tree()
        # Spawn uses one stdlib resource tracker. Identify its exact process,
        # not any unrelated process with a matching command line.
        from multiprocessing import resource_tracker
        tracker_pid = resource_tracker._resource_tracker._pid
        tracker_rows = [r for r in self.baseline if r["pid"] == tracker_pid]
        require(len(tracker_rows) == 1, "resource_tracker_missing")
        self.tracker = _identity(tracker_rows[0])
        baseline_pids = {r["pid"] for r in self.baseline}
        baseline_ids = {_identity(r) for r in self.baseline}
        fixture._json_file(self.output / "process-baseline.json",
                           {"processes": self.baseline, "resource_tracker": tracker_rows[0]})
        require(baseline_pids == {os.getpid(), tracker_pid, self.service.pid, *self.workers.values()}
                and all(r["state"] != "Z" for r in self.baseline), "unexpected_process_population")
        started = time.monotonic()
        while time.monotonic() - started < self.plan["seconds"]:
            require(not interrupted() and self.service.is_alive() and self.wave < WAVE_LIMIT, "stop_or_wave_cap")
            before = time.monotonic()
            self.wave += 1
            self.kind = "churn" if self.plan["lane"] == "churn" and self.wave % 2 else "healthy"
            async with asyncio.timeout(WAVE_TIMEOUT):
                await self.one_wave()
            tree = process_tree()
            pids = [r["pid"] for r in tree]
            require({_identity(r) for r in tree} == baseline_ids
                    and all(r["state"] != "Z" for r in tree), "process_population_changed")
            sample = {"wave": self.wave, "elapsed": time.monotonic()-started, "pids": pids,
                      "rss_bytes": sum(r["rss_bytes"] for r in tree)}
            self.samples.append(sample)
            append(self.output/"resources.jsonl", {**sample, "processes": tree})
            await asyncio.sleep(max(0, WAVE_MIN - (time.monotonic()-before)))
        elapsed = time.monotonic() - started
        require(all(self.wave_kinds[k] >= (1 if self.plan["smoke"] else 60)
                    for k in self.plan["wave_kinds"]), "wave_kind_coverage")
        require(not interrupted() and self.wave >= (2 if self.plan["smoke"] else 120)
                and elapsed >= self.plan["seconds"], "duration_or_wave_coverage")
        churn, healthy = self.wave_kinds["churn"], self.wave_kinds["healthy"]
        require(self.counts["overloaded"] == churn and self.counts["cancelled"] == 3*churn
                and self.counts["success"] == churn + 3*healthy, "outcome_accounting")
        return elapsed

    async def close(self):
        try:
            async with asyncio.timeout(15):
                for marker, _, _ in self.markers.values():
                    marker.with_suffix(".release").touch()
                for task in self.tasks.values():
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*self.tasks.values(), return_exceptions=True)
                await asyncio.gather(*(g.close() for g in self.guards.values()))
                require(all(g.state == "closed" for g in self.guards.values()), "guard_close")
                drain_all(self.guards, self.output)
        finally:
            if self.service.pid:
                self.stop.set()
                await asyncio.to_thread(self.service.join, 15)
                # Only the external owner may escalate if orderly close fails.
                require(not self.service.is_alive(), "service_stop_timeout")
                require(self.service.exitcode == 0, "service_exit")
        with open_store(self.config, self.policy) as store:
            lanes = store.snapshot.lanes
            slots = store.snapshot.slots
            require(len(lanes) == len(slots) == 3 and all(s.status == "CLOSED" for s in slots),
                    "durable_row_or_registration_count")
            require(all(r.seq == self.expected[r.slot_id] and r.generation == 1
                        and r.state in ("SETTLED", "CANCELLED") and not r.uncertain for r in lanes),
                    "durable_final_sequence")
            final = {r.slot_id: {"seq": r.seq, "state": r.state, "generation": r.generation}
                     for r in lanes}
        observed = cleanup_processes(self.baseline, self.tracker)
        require(not observed["remaining_owned_children"], "child_cleanup")
        require(self.log.stat().st_size == 0, "service_log_growth")
        if not self.markers:
            require(not list(self.private.glob("call-*")), "late_worker_marker")
        return {"rows": final, "storage": storage(Path(self.config.state_dir)), **observed,
                "service_log_bytes": self.log.stat().st_size}


async def run(output: Path, lane: str, smoke: bool, interrupted=lambda: False, *, prepared=False) -> dict:
    if prepared:
        # This path is reserved by the external supervisor, not arbitrary
        # pre-existing fixture data. Its only file must be our matching plan.
        require(output.is_absolute() and output.is_dir() and not output.is_symlink()
                and output.stat().st_uid == os.geteuid() and output.stat().st_mode & 0o077 == 0
                and set(output.iterdir()) == {output / "plan.json"}
                and json.loads((output / "plan.json").read_text()) == plan(lane, smoke),
                "supervisor_output_mismatch")
    else:
        fixture._check_output(output)
    old = os.umask(0o077)
    try:
        if not prepared:
            fixture._new_directory(output)
        summary = {**plan(lane, smoke), "valid": False, "sustained": False, "issues": [],
                   "private_evidence": "Do not share fixture-private credentials, keys or ledger."}
        if not prepared:
            fixture._json_file(output / "plan.json", plan(lane, smoke))
        # The workflow stages this exact set even when provisioning fails.
        initialize_public_streams(output)
        trial = None
        try:
            trial = Run(output, lane, smoke)
            summary["elapsed"] = await trial.exercise(interrupted)
        except (Exception, KeyboardInterrupt) as exc:
            summary["issues"].append("exercise:" + (str(exc) if type(exc) is EvidenceError else type(exc).__name__))
        finally:
            if trial is not None:
                fixture._json_file(output / "cleanup-start.json", {"monotonic": time.monotonic()})
                if summary["issues"]:
                    # A failing exercise may precede a wedged cleanup. Flush
                    # observed evidence now, without asserting trace validity.
                    for observe in (trial.observe_workers, lambda: drain_all_raw(trial.guards, output)):
                        try:
                            observe()
                        except (Exception, KeyboardInterrupt) as exc:
                            summary["issues"].append("evidence:" + (str(exc) if type(exc) is EvidenceError else type(exc).__name__))
                try:
                    summary["cleanup"] = await trial.close()
                except (Exception, KeyboardInterrupt) as exc:
                    summary["issues"].append("cleanup:" + (str(exc) if type(exc) is EvidenceError else type(exc).__name__))
                    try:
                        summary["cleanup"] = cleanup_processes(trial.baseline, trial.tracker)
                    except Exception:
                        summary["issues"].append("cleanup:process_observation_unavailable")
                # Preserve current-wave observations even when exercise or
                # close failed early. Already exported events are not repeated.
                for observe in (trial.observe_workers, lambda: drain_all(trial.guards, output)):
                    try:
                        observe()
                    except (Exception, KeyboardInterrupt) as exc:
                        issue = "evidence:" + (str(exc) if type(exc) is EvidenceError else type(exc).__name__)
                        if issue not in summary["issues"]:
                            summary["issues"].append(issue)
                summary.update(waves=trial.wave, wave_kinds_completed=dict(trial.wave_kinds), outcomes=dict(trial.counts), rpc_samples=dict(trial.latencies),
                               memory=memory_assessment(trial.samples, smoke))
                if not smoke and summary["memory"]["status"] != "pass":
                    summary["issues"].append("memory_trend_unconfirmed")
        summary["valid"] = not summary["issues"]
        summary["sustained"] = summary["valid"] and not smoke
        # A child result is provisional. Only the external supervisor can
        # publish the final summary and hash after proving all writers stopped.
        atomic_json_file(output / (CHILD_SUMMARY if prepared else "summary.json"), summary)
        if not prepared:
            hash_public_evidence(output)
        return summary
    finally:
        os.umask(old)


def _owned_leader(process: subprocess.Popen, initial: dict | None = None) -> dict:
    """Verify our direct unreaped child is its own new session/group leader."""
    row = _proc_row(process.pid)
    require(row is not None and row["ppid"] == os.getpid()
            and row["pid"] == row["sid"] == row["pgid"] == process.pid
            and row["sid"] != os.getsid(0) and row["pgid"] != os.getpgrp()
            and (initial is None or _identity(initial) == _identity(row)),
            "watchdog_group_unconfirmed")
    return row


def _exited(process: subprocess.Popen) -> bool:
    # Do not poll()/wait() yet: retain the child (including a zombie) so its
    # PID/session cannot be recycled until we finish observing/stopping it.
    return os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None


def _owned_group(process: subprocess.Popen, initial: dict) -> list[dict]:
    _owned_leader(process, initial)
    return sorted((row for row in _proc_rows().values()
                   if row["pgid"] == row["sid"] == process.pid),
                  key=lambda row: row["pid"])


def _group_has_children(rows: list[dict], leader: int) -> bool:
    return any(row["pid"] != leader for row in rows)


def _watchdog(process: subprocess.Popen, output: Path, planned: dict,
              interrupted) -> tuple[list[str], dict]:
    started = time.monotonic()
    issues = []
    initial = _owned_leader(process)
    observed = {}
    phase = "startup"
    deadline = started + STARTUP_TIMEOUT
    absolute = deadline + planned["seconds"] + WAVE_TIMEOUT + CLEANUP_TIMEOUT
    forced = False
    group = []
    while True:
        group = _owned_group(process, initial)
        observed.update({_identity(row): row for row in group})
        now = time.monotonic()
        if interrupted():
            issues.append("watchdog:controlled_stop")
            break
        if _exited(process):
            # The resource tracker may finish after the parent exits.
            finish = time.monotonic() + WATCHDOG_JOIN
            while _group_has_children(group, process.pid):
                if time.monotonic() >= finish:
                    issues.append("watchdog:processes_remaining_after_exit")
                    break
                time.sleep(.05)
                group = _owned_group(process, initial)
                observed.update({_identity(row): row for row in group})
            break
        if now >= min(deadline, absolute):
            issues.append("watchdog:" + phase + "_timeout")
            break
        if phase != "cleanup" and (output / "cleanup-start.json").is_file():
            phase, deadline = "cleanup", now + CLEANUP_TIMEOUT
        elif phase == "startup" and (output / "process-baseline.json").is_file():
            phase, deadline = "exercise", now + planned["seconds"] + WAVE_TIMEOUT
        time.sleep(.1)
    if issues:
        # This child exists solely for our fresh synthetic loopback fixture.
        # Never accept a PID from an argument, file or another process; signal
        # only its positively verified, still-unreaped isolated process group.
        _owned_leader(process, initial)
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            # The group could already have exited, but still require proof.
            pass
        forced = True
    finish = time.monotonic() + WATCHDOG_JOIN
    while True:
        group = _owned_group(process, initial)
        observed.update({_identity(row): row for row in group})
        if _exited(process) and not _group_has_children(group, process.pid):
            break
        if time.monotonic() >= finish:
            issues.append("watchdog:group_cleanup_unconfirmed")
            break
        time.sleep(.05)
    exitcode = process.wait(timeout=WATCHDOG_JOIN) if _exited(process) else None
    # Cross-check the child baseline as well as every identity independently
    # seen by the supervisor. A surviving known identity does not become
    # invisible merely by being reparented or moving to another group.
    known = set(observed)
    baseline_file = output / "process-baseline.json"
    if baseline_file.exists():
        try:
            known.update(_identity(row) for row in json.loads(baseline_file.read_text())["processes"])
        except (OSError, ValueError, TypeError, KeyError):
            issues.append("watchdog:baseline_unavailable")
    remaining = [row for row in _proc_rows().values() if _identity(row) in known]
    remaining.sort(key=lambda row: row["pid"])
    if remaining:
        issues.append("watchdog:owned_identity_remaining")
    if exitcode != 0:
        issues.append("watchdog:child_exit")
    return issues, {"initial_child": initial, "observed_group_members": list(observed.values()),
                    "remaining_owned_children": remaining, "child_exitcode": exitcode,
                    "forced_cleanup": forced, "phase": phase,
                    "seconds": time.monotonic() - started}


def _child_main():
    # Called only by supervise's fixed command, never a user-provided script.
    # The child starts no work unless it belongs to the supervisor's own
    # separate session and reserved directory.
    output, lane, short = sys.argv[1:]
    require(sys.platform == "linux" and os.geteuid() != 0
            and os.getpid() == os.getsid(0) == os.getpgrp(), "child_session_required")
    result = asyncio.run(run(Path(output), lane, short == "1", prepared=True))
    raise SystemExit(0 if result["valid"] else 1)


def supervise(output: Path, lane: str, smoke: bool, interrupted=lambda: False) -> dict:
    """External wall-clock watchdog; not dependent on the child's event loop."""
    fixture._check_output(output)
    old = os.umask(0o077)
    try:
        fixture._new_directory(output)
        planned = plan(lane, smoke)
        fixture._json_file(output / "plan.json", planned)
        issues = []
        watchdog = None
        process = None
        try:
            process = subprocess.Popen(
                [sys.executable, "-c",
                 "from benchmarks.shared_reliability import _child_main; _child_main()",
                 str(output), lane, "1" if smoke else "0"],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                start_new_session=True)
        except Exception:
            issues.append("watchdog:child_start")
        else:
            # Establish ownership before any escalation. Fail closed if Linux
            # identity observation is unavailable rather than target guessing.
            try:
                issues, watchdog = _watchdog(process, output, planned, interrupted)
            except Exception:
                issues.append("watchdog:observation_unavailable")
                # A monitoring error must not silently leave our own blocked
                # fixture running. Retry only with fresh positive ownership;
                # don't signal if the leader was already reaped or is unknown.
                if process.returncode is None:
                    try:
                        _owned_leader(process)
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait(timeout=WATCHDOG_JOIN)
                    except Exception:
                        issues.append("watchdog:emergency_cleanup_unconfirmed")
        if watchdog is not None:
            fixture._json_file(output / "watchdog.json", watchdog)
        summary_file = output / "summary.json"
        candidate = output / CHILD_SUMMARY
        try:
            summary = json.loads(candidate.read_text())
        except (OSError, ValueError):
            summary = {**planned, "valid": False, "sustained": False,
                       "issues": ["watchdog:summary_unavailable"],
                       "private_evidence": "Do not share fixture-private credentials, keys or ledger."}
        summary["issues"].extend(issues)
        summary["valid"] = not summary["issues"] and summary.get("valid") is True
        summary["sustained"] = summary["valid"] and not smoke
        # Never hash concurrently mutating evidence or infer cleanup from the
        # lack of a summary. Preserve all files and the actual residual record.
        stopped = (process is None or
                   (watchdog is not None and watchdog["child_exitcode"] is not None
                    and all(row["state"] == "Z" for row in watchdog["remaining_owned_children"])))
        if not stopped:
            summary["valid"] = summary["sustained"] = False
            summary["issues"].append("watchdog:cleanup_unconfirmed")
            # Cannot establish immutable evidence. Do not alter files the
            # child might still own, or report a verified final hash.
            return summary
        # Remaining zombies, if any, cannot write but still invalidate the
        # cleanup proof. Never turn that invalid result into a passing summary.
        # Any incomplete marker audit is invalid, never invented.
        try:
            initialize_public_streams(output)
            export_partial_markers(output)
        except Exception:
            summary["issues"].append("watchdog:partial_marker_export")
            summary["valid"] = summary["sustained"] = False
        candidate.unlink(missing_ok=True)
        atomic_json_file(summary_file, summary)
        hash_public_evidence(output)
        return summary
    finally:
        os.umask(old)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--lane", choices=("churn", "healthy"), required=True)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args(argv)
    interrupted = False
    def stop(*_):
        nonlocal interrupted
        interrupted = True
    previous = {s: signal.signal(s, stop) for s in (signal.SIGINT, signal.SIGTERM)}
    try:
        summary = supervise(args.output, args.lane, args.smoke, lambda: interrupted)
    except (Exception, KeyboardInterrupt):
        print("Local shared reliability refused or incomplete.", file=sys.stderr)
        return 1
    finally:
        for s, handler in previous.items():
            signal.signal(s, handler)
    print("Local shared reliability " + ("valid" if summary["valid"] else "incomplete") +
          (" (short fixture only)" if args.smoke else " (not reference)"))
    return 0 if summary["valid"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
