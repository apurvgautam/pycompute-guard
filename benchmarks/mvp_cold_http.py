"""Finite local observation of light HTTP during protected spawn qualification."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import errno
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import re
import signal
import subprocess
import sys
import time
from typing import Any

import httpx

from benchmarks import guard_trace
from benchmarks.run import append_json, nonnegative_number, valid_event, write_json

TRIALS = 3
ATTEMPT_CAP = 200
PAUSE = .05
REQUEST_TIMEOUT = .1
STARTUP_WATCHDOG = 10.
SHUTDOWN_WATCHDOG = 5.
GROUP_WATCHDOG = 2.
UNAVAILABLE = {"connection_refused", "connection_unavailable", "client_timeout", "http_unavailable"}


def refused(exc: BaseException) -> bool:
    # httpx/httpcore/anyio may wrap the original connect exception.
    seen: set[int] = set()

    def visit(error: BaseException | None) -> bool:
        if error is None or id(error) in seen:
            return False
        seen.add(id(error))
        return (isinstance(error, OSError) and error.errno == errno.ECONNREFUSED
                or visit(error.__cause__) or visit(error.__context__)
                or isinstance(error, BaseExceptionGroup) and any(visit(e) for e in error.exceptions))

    return visit(exc)


def response_outcome(status: int, body: str) -> str:
    if status == 503:
        return "http_unavailable"
    try:
        correct = json.loads(body) == {"status": "ok"}
    except ValueError:
        correct = False
    if status == 200:
        return "correct_success" if correct else "incorrect_response"
    return "unexpected_http_status"


async def attempt(client: httpx.AsyncClient, port: int, index: int, deadline: float) -> dict:
    send = time.monotonic()
    result: dict[str, Any] = {"index": index, "send_monotonic": send,
                              "status": None, "body": None, "error": None,
                              "connect_errno": None}
    try:
        response = await asyncio.wait_for(
            client.get(f"http://127.0.0.1:{port}/light"),
            timeout=min(REQUEST_TIMEOUT, max(0., deadline - send)))
        result.update(status=response.status_code, body=response.text,
                      outcome=response_outcome(response.status_code, response.text))
    except httpx.ConnectError as exc:
        is_refused = refused(exc)
        result.update(error=type(exc).__name__, connect_errno=errno.ECONNREFUSED if is_refused else None,
                      outcome="connection_refused" if is_refused else "connection_unavailable")
    except (TimeoutError, httpx.TimeoutException) as exc:
        result.update(error=type(exc).__name__, outcome="client_timeout")
    except httpx.HTTPError as exc:
        result.update(error=type(exc).__name__, outcome="unexpected_transport_error")
    result["terminal_monotonic"] = time.monotonic()
    return result


def interval(send: float, terminal: float, start: float, ready: float) -> str:
    if terminal < start:
        return "before_qualification"
    if send >= ready:
        return "after_qualification"
    if send < start:
        return "starts_before_overlaps_qualification"
    if terminal < ready:
        return "within_qualification"
    return "starts_in_qualification_ends_after"


def summarize_attempts(rows: list[dict], start: float, ready: float, server_ready: float) -> dict:
    classified = []
    invalid = []
    prior = -1.
    if len(rows) > ATTEMPT_CAP:
        invalid.append("attempt_cap_exceeded")
    for i, row in enumerate(rows):
        if set(row) != {"index", "send_monotonic", "terminal_monotonic", "outcome", "status", "body",
                        "error", "connect_errno"} or not all(nonnegative_number(row[k]) for k in
                                                             ("send_monotonic", "terminal_monotonic")):
            invalid.append("malformed_attempt")
            continue
        send, terminal = row["send_monotonic"], row["terminal_monotonic"]
        outcome = row["outcome"]
        if type(row["index"]) is not int or row["index"] != i or not prior <= send <= terminal:
            invalid.append("invalid_attempt_sequence")
        prior = terminal
        phase = interval(send, terminal, start, ready)
        correct = outcome == "correct_success"
        status, body, error, connect_errno = (row[k] for k in ("status", "body", "error", "connect_errno"))
        if status is not None:
            if (type(status) is not int or not isinstance(body, str) or error is not None or
                    connect_errno is not None or response_outcome(status, body) != outcome):
                invalid.append("inconsistent_http_response")
        elif (body is not None or not isinstance(error, str) or
              (connect_errno is not None and connect_errno != errno.ECONNREFUSED) or
              (outcome == "connection_refused") != (connect_errno == errno.ECONNREFUSED) or
              outcome in ("correct_success", "http_unavailable")):
            invalid.append("inconsistent_transport_outcome")
        if correct and terminal < server_ready:
            invalid.append("inconsistent_correct_light_response")
        if outcome not in UNAVAILABLE | {"correct_success"}:
            invalid.append("unexpected_light_outcome:" + outcome)
        classified.append(dict(index=i, qualification_phase=phase,
                               send_during_qualification=start <= send < ready,
                               terminal_during_qualification=start <= terminal < ready,
                               send_after_server_ready=send >= server_ready,
                               outcome=outcome,
                               correct_latency_ms=(terminal-send)*1000 if correct else None))
    correct_rows = [row for row in classified if row["outcome"] == "correct_success"]
    if len(correct_rows) != 1 or not classified or classified[-1] not in correct_rows:
        invalid.append("missing_or_nonterminal_first_correct_light")
    during = [row for row in classified if row["send_during_qualification"]]
    if not during:
        invalid.append("no_light_send_during_guard_qualification")
    return dict(attempt_count=len(rows), outcomes=dict(Counter(r["outcome"] for r in rows)),
                qualification_send_count=len(during),
                qualification_send_outcomes=dict(Counter(r["outcome"] for r in during)),
                correct_latency_ms=[r["correct_latency_ms"] for r in correct_rows],
                attempts=classified, invalid_reasons=invalid)


def read_rows(path: Path) -> list[dict]:
    with path.open("rb") as stream:
        rows = []
        for line in stream:
            if not line.endswith(b"\n"):
                raise ValueError("incomplete raw row")
            row = json.loads(line, object_pairs_hook=guard_trace._unique_object)
            if not isinstance(row, dict):
                raise ValueError("invalid row")
            rows.append(row)
    return rows


def assess(output: Path, timing: dict) -> dict:
    invalid = list(timing["invalid_reasons"])
    report: dict[str, Any] = {}
    try:
        trace = guard_trace.replay(output, [], {}, {}, 1, 0, False, invalid)
        report["guard_replay"] = trace
        rows = read_rows(output / "attempts.jsonl")
        owner = read_rows(output / guard_trace.RAW)
        states = [r for r in owner if r["event"] == "state"]
        if [r["state"] for r in states] != ["starting", "ready", "closing", "closed"]:
            raise ValueError("missing clean guard lifecycle")
        start, ready, closing, closed = [r["time"] for r in states]
        if any(r["attempt"] is not None for r in owner):
            raise ValueError("unexpected compute attempt")
        server_path = output / "server.jsonl"
        server = read_rows(server_path)
        if any(not valid_event(r, server_path) or r["pid"] != timing["server_pid"] for r in server):
            raise ValueError("invalid server row")
        lifecycle = [r for r in server if r["event"] != "event_loop_lag"]
        if [(r["event"], r["id"]) for r in lifecycle] != [("ready", "server"), ("closed", "server")]:
            raise ValueError("missing clean server lifecycle")
        server_ready, server_closed = [r["monotonic_ns"] / 1e9 for r in lifecycle]
        if not timing["launch_monotonic"] <= start < ready <= server_ready <= closing <= closed <= server_closed:
            raise ValueError("inconsistent lifecycle clock order")
        if not timing["launch_monotonic"] <= timing["port_observed_monotonic"] <= rows[0]["send_monotonic"]:
            raise ValueError("attempt before observation of owned bound port")
        if timing["port"] != int((output / "port").read_text()):
            raise ValueError("port mismatch")
        if rows[-1]["terminal_monotonic"] > closing:
            raise ValueError("light terminal after closing")
        resources = json.loads((output / "guard-resources.json").read_text())
        if (resources["context"] != "startup" or resources["budget"]["max_workers"] != 1 or
                resources["budget"]["max_queue"] != 0 or resources["worker_context"]["initial_checked"] != 1):
            raise ValueError("missing one-worker startup witness")
        report.update(qualification_start_monotonic=start, qualification_ready_monotonic=ready,
                      qualification_elapsed_ms=(ready-start)*1000,
                      server_ready_monotonic=server_ready, server_closed_monotonic=server_closed)
        observations = summarize_attempts(rows, start, ready, server_ready)
        invalid.extend(observations.pop("invalid_reasons"))
        report.update(observations)
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
        invalid.append(f"evidence_error:{type(exc).__name__}:{exc}")
    return {**timing, **report, "valid": not invalid, "invalid_reasons": invalid}


def group_state(pid: int) -> str:
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return "gone"
    except PermissionError:
        # A transient unknown is not an observation of disappearance.
        return "unknown_permission"
    return "present"


async def cleanup(process: subprocess.Popen, timing: dict) -> None:
    invalid = timing["invalid_reasons"]
    requested = process.poll() is None
    timing["requested_sigterm_shutdown"] = requested
    if requested:
        process.terminate()
        until = time.monotonic() + SHUTDOWN_WATCHDOG
        while process.poll() is None and time.monotonic() < until:
            await asyncio.sleep(.025)
    if process.poll() is None or not requested:
        invalid.append("unexpected_server_exit_or_shutdown_watchdog")
    # The dedicated group includes the spawn worker and tracker, which can
    # briefly outlive the app. A returned process alone is not cleanup proof.
    permission_errors = 0

    async def wait_group() -> str:
        nonlocal permission_errors
        until = time.monotonic() + GROUP_WATCHDOG
        while True:
            process.poll()
            state = group_state(process.pid)
            permission_errors += state == "unknown_permission"
            if state == "gone" or time.monotonic() >= until:
                return state
            await asyncio.sleep(.025)

    state = await wait_group()
    if state == "present":
        invalid.append("forced_group_cleanup")
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except PermissionError:
            invalid.append("forced_group_cleanup_permission_denied")
        state = await wait_group()
    timing["server_returncode"] = process.poll()
    timing["group_probe_permission_errors"] = permission_errors
    timing["final_group_state"] = state
    timing["process_group_gone_observed"] = state == "gone"
    if timing["server_returncode"] not in (0, -signal.SIGTERM):
        invalid.append("unexpected_server_returncode")
    if not timing["process_group_gone_observed"]:
        invalid.append("group_disappearance_unproven")


async def observe(output: Path) -> dict:
    output.mkdir()
    command = [sys.executable, "-m", "benchmarks.server", "--mode", "protected",
               "--output", str(output), "--slots", "1", "--queue", "0",
               "--iterations", "10000", "--payload-size", "0"]
    timing: dict[str, Any] = {"command": command, "launch_monotonic": time.monotonic(), "invalid_reasons": []}
    rows: list[dict] = []
    write_json(output / "launch.json", timing)
    with (output / "server.log").open("w") as log:
        try:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                                       env={**os.environ, "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1",
                                            "MKL_NUM_THREADS": "1"})
        except OSError as exc:
            timing["invalid_reasons"].append(f"launch_error:{type(exc).__name__}")
        else:
            timing["server_pid"] = process.pid
            deadline = timing["launch_monotonic"] + STARTUP_WATCHDOG
            try:
                # This file is published only by our newly launched server,
                # immediately after exclusive bind to 127.0.0.1:0. No guessed,
                # user-supplied, pre-existing or external endpoint is used.
                port_path = output / "port"
                port = None
                while time.monotonic() < deadline and process.poll() is None:
                    if port_path.exists():
                        raw = port_path.read_text()
                        if re.fullmatch(r"[1-9][0-9]{0,4}", raw) and int(raw) <= 65535:
                            port = int(raw)
                            break
                    await asyncio.sleep(.005)
                if port is None:
                    raise ValueError("no owned bound port before watchdog")
                timing.update(port=port, port_observed_monotonic=time.monotonic())
                # No proxies, redirects, concurrency or catch-up traffic.
                async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT, trust_env=False,
                                             follow_redirects=False, limits=httpx.Limits(
                                                 max_connections=1, max_keepalive_connections=0)) as client:
                    for i in range(ATTEMPT_CAP):
                        if time.monotonic() >= deadline or process.poll() is not None:
                            break
                        row = await attempt(client, port, i, deadline)
                        append_json(output / "attempts.jsonl", row)
                        rows.append(row)
                        if row["outcome"] == "correct_success":
                            break
                        await asyncio.sleep(PAUSE)
                if not rows or rows[-1]["outcome"] != "correct_success":
                    timing["invalid_reasons"].append("no_correct_light_before_watchdog_or_cap")
            except Exception as exc:
                timing["invalid_reasons"].append(f"observation_error:{type(exc).__name__}:{exc}")
            finally:
                try:
                    await cleanup(process, timing)
                except OSError as exc:
                    timing["invalid_reasons"].append(f"cleanup_error:{type(exc).__name__}:{exc}")
    write_json(output / "timing.json", timing)
    result = assess(output, timing)
    write_json(output / "summary.json", result)
    return result


def sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


async def run(output: Path) -> int:
    output.mkdir()
    root = Path(__file__).resolve().parents[1]
    source = sorted([*root.glob("benchmarks/*.py"), *root.glob("src/pycompute_guard/**/*.py")])
    write_json(output / "plan.json", dict(
        schema=1, trials=TRIALS, max_workers=1, max_queue=0, start_method="spawn",
        destination="owned OS-assigned 127.0.0.1 port", request="GET /light", attempt_cap=ATTEMPT_CAP,
        min_pause_seconds=PAUSE, request_timeout_seconds=REQUEST_TIMEOUT, startup_watchdog_seconds=STARTUP_WATCHDOG,
        shutdown_watchdog_seconds=SHUTDOWN_WATCHDOG, group_watchdog_seconds=GROUP_WATCHDOG,
        python=sys.version, executable=sys.executable, platform=platform.platform(),
        monotonic_clock=vars(time.get_clock_info("monotonic")),
        versions={name: importlib.metadata.version(name) for name in ("httpx", "uvicorn", "fastapi")},
        source_sha256={str(p.relative_to(root)): sha(p) for p in source},
        reference_certified=False))
    reports = [await observe(output / f"trial-{i+1}") for i in range(TRIALS)]
    write_json(output / "summary.json", dict(valid=all(r["valid"] for r in reports), trials=reports))
    write_json(output / "sha256.json", {str(p.relative_to(output)): sha(p)
               for p in sorted(output.rglob("*")) if p.is_file()})
    return 0 if all(r["valid"] for r in reports) else 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new local evidence directory")
    args = parser.parse_args()
    if platform.python_implementation() != "CPython" or sys.platform not in ("linux", "darwin"):
        parser.error("observation requires CPython on Linux/macOS with comparable monotonic clocks and process groups")
    raise SystemExit(asyncio.run(run(args.output.resolve())))


if __name__ == "__main__":
    main()
