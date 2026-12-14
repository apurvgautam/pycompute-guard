"""Private Linux foreground coordinator trace harness for local benchmark evidence.

The provisioner supplies an explicit protected config and existing initialized
ledger. This wrapper does not bootstrap, reset, retry, establish deployment
containment, or certify reference measurements. The operator must retain
exclusive control of the process, provisioned paths and evidence directory.
SIGINT/SIGTERM request the ordinary service drain; they never interrupt the
owner's durable transaction. Only inspect trace history after a positive join.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import json
import os
import signal
import stat
import sys
from collections.abc import Callable, Iterator
from threading import Event, Thread
from time import monotonic
from types import FrameType
from typing import Any, TextIO

from pycompute_guard._coordinator_cli_local import _file_policy
from pycompute_guard._coordinator_config import validate_path
from pycompute_guard._coordinator_files import (
    ProtectedFilePolicy, _components, _linux_flags, _open_parent,
)
from pycompute_guard._coordinator_trace import (
    CoordinatorTrace, LaneTraceState, TransactionTrace, WeightedTransactionTrace,
)

RAW = "coordinator-trace.jsonl"
METADATA = "coordinator-trace-metadata.json"
READY_MARKER = "COORDINATOR_READY"
STARTUP_SECONDS = 30.
JOIN_SECONDS = 15.
POLL_SECONDS = .05
MAX_CAPACITY = 2**31 - 1


@contextmanager
def _output_directory(path: str, policy: ProtectedFilePolicy, *, create: bool = False) -> Iterator[int]:
    # Identical trusted-ancestry/no-symlink policy as provisioned inputs.
    # Keep the checked descriptor for all subsequent evidence operations.
    _, flags = _linux_flags()
    components = _components(path)
    if create:
        parent = _open_parent(components[:-1], flags, policy)
        try:
            os.mkdir(components[-1], mode=0o700, dir_fd=parent)
            fd = os.open(components[-1], flags, dir_fd=parent)
        finally:
            os.close(parent)
    else:
        fd = _open_parent(components, flags, policy)
    try:
        info = os.fstat(fd)
        if (info.st_uid != policy.owner_uid or stat.S_IMODE(info.st_mode) != 0o700
                or os.listdir(fd)):
            raise ValueError("Evidence must be an existing empty private directory")
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _open_evidence_file(fd: int, filename: str) -> Iterator[TextIO]:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
    out = os.open(filename, flags, 0o600, dir_fd=fd)
    with os.fdopen(out, "w", encoding="utf-8") as stream:
        os.fchmod(stream.fileno(), 0o600)
        yield stream


def _write_jsonl(fd: int, filename: str, rows: Iterator[dict[str, Any]]) -> None:
    with _open_evidence_file(fd, filename) as stream:
        for row in rows:
            stream.write(json.dumps(row, allow_nan=False) + "\n")


def _state_row(state: LaneTraceState) -> dict[str, Any]:
    return {"generation": state.generation, "seq": state.seq, "state": state.state,
            "uncertain": state.uncertain, "rank": state.rank}


def _event_row(event: TransactionTrace) -> dict[str, Any]:
    # Explicit allowlist rather than dumping a config, request, exception, or
    # evolving dataclass. Synthetic enrolled project/slot IDs are correlation
    # keys, not credentials. Samples remain in the owner's own clock domain.
    row = {
        "sequence": event.sequence, "operation": event.operation,
        "slot_id": event.slot_id, "generation": event.generation,
        "expected_generation": event.expected_generation, "lane": event.lane,
        "seq": event.seq, "framed_receipt_ns": event.framed_receipt_ns,
        "owner_entry_ns": event.owner_entry_ns, "commit_confirmed_ns": event.commit_confirmed_ns,
        "outcome": str(event.outcome),
        "changes": [
            {"slot_id": delta.slot_id, "project_id": delta.project_id, "lane": delta.lane,
             "before": _state_row(delta.before), "after": _state_row(delta.after)}
            for delta in event.changes
        ],
    }

    if isinstance(event, WeightedTransactionTrace):
        row["weighted_grants"] = [
            {"project_id": grant.project_id, "slot_id": grant.slot_id,
             "generation": grant.generation, "lane": grant.lane, "seq": grant.seq,
             "decision_ns": grant.decision_ns, "queued_deadline_ns": grant.queued_deadline_ns,
             "token_index": grant.token_index, "eligible_projects": list(grant.eligible_projects)}
            for grant in event.grants
        ]
    return row


def _run_service(config: str, policy: ProtectedFilePolicy, trace: CoordinatorTrace,
                 fd: int, capacity: int, serve: Callable[..., None]) -> int:
    """Run a single service epoch; caller must be the foreground process.

    On a join timeout there is no safe in-process retry. The daemon owner may
    still be inside a command. Fail the harness, omit raw history, and let the
    invoking process terminate (not proof of retirement or safe state reset).
    """
    stop, ready = Event(), Event()
    stop_requested = False
    ready_observed = False
    service_succeeded = False
    joined = False
    issues: list[str] = []

    def request_stop(signum: int, frame: FrameType | None) -> None:
        nonlocal stop_requested
        # No lock acquisition or I/O in the signal handler, including if
        # a second signal arrives while Event.set is in progress.
        stop_requested = True

    def own_service() -> None:
        nonlocal service_succeeded
        try:
            serve(config, policy, stop=stop, ready=ready, trace=trace)
        except BaseException:
            # Never publish a raw configuration/credential-bearing error.
            return
        service_succeeded = True

    owner = Thread(target=own_service, daemon=True)
    try:
        with ExitStack() as restore:
            for signum in (signal.SIGINT, signal.SIGTERM):
                previous = signal.getsignal(signum)
                if previous is None:
                    raise RuntimeError("Signal handler unavailable")
                signal.signal(signum, request_stop)
                restore.callback(signal.signal, signum, previous)

            owner.start()
            try:
                startup_deadline = monotonic() + STARTUP_SECONDS
                while owner.is_alive() and not stop_requested:
                    if ready.is_set() and not ready_observed:
                        ready_observed = True
                        print(READY_MARKER, flush=True)
                    if not ready_observed and monotonic() >= startup_deadline:
                        issues.append("startup_timeout")
                        break
                    if ready_observed:
                        owner.join(POLL_SECONDS)
                    else:
                        ready.wait(POLL_SECONDS)
            except BaseException:
                issues.append("observer_failure")
            finally:
                stop.set()
                owner.join(JOIN_SECONDS)
                joined = not owner.is_alive()
    except BaseException:
        issues.append("lifecycle_failure")

    if not joined:
        issues.append("service_join_unconfirmed")
    elif not service_succeeded:
        issues.append("service_failed")
    if not ready_observed:
        issues.append("readiness_unobserved")
    if not stop_requested:
        issues.append("controlled_stop_unobserved")

    dropped: int | None = None
    written: int | None = None
    finalized = False
    weighted = False
    # Both history and dropped counter are owner-written. Even on a
    # failed-but-joined service, do not claim a clean complete epoch.
    if joined and service_succeeded:
        try:
            events = trace.snapshot()
            weighted = bool(events) and all(isinstance(e, WeightedTransactionTrace) for e in events)
            dropped = trace.dropped
            _write_jsonl(fd, RAW, (_event_row(event) for event in events))
            written = len(events)
            finalized = ready_observed and stop_requested and not issues
            if dropped:
                issues.append("dropped_events")
            if not events:
                issues.append("empty_trace")
        except Exception:
            issues.append("trace_write_failed")
    status = "complete" if finalized and not issues else "incomplete"
    metadata = {
        "schema_version": 2 if weighted else 1, "capacity": capacity,
        "capacity_units": "event_plus_changed_lanes_and_grants" if weighted else "event_plus_changed_lanes",
        "clock": "coordinator monotonic_ns; no cross-host subtraction",
        "service_joined": joined, "service_succeeded": joined and service_succeeded,
        "ready_observed": ready_observed, "stop_requested": stop_requested,
        "collection_finalized": finalized, "written_events": written, "dropped": dropped,
        "status": status, "issues": issues, "reference_claim": False,
    }
    try:
        _write_jsonl(fd, METADATA, iter((metadata,)))
    except Exception:
        # Missing/malformed metadata, regardless of raw bytes, is incomplete.
        print("Coordinator evidence metadata unavailable.", file=sys.stderr)
        return 1 if joined and service_succeeded else 3
    if status != "complete":
        print("Coordinator evidence incomplete.", file=sys.stderr)
        return 1 if joined and service_succeeded else 3
    return 0


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # Do not echo paths or command-line values in parse errors.
        self.exit(2, "Invalid coordinator benchmark arguments. See --help.\n")


def main(argv: list[str] | None = None) -> int:
    parser = _Parser(description=__doc__)
    parser.add_argument("--config", required=True, help="Absolute protected existing config file")
    parser.add_argument("--output", required=True, help="Absolute existing empty mode-0700 directory")
    parser.add_argument("--trace-capacity", required=True, type=int,
                        help="Positive bound in units (one per event plus changed lanes)")
    args = parser.parse_args(argv)
    try:
        if not 0 < args.trace_capacity <= MAX_CAPACITY:
            raise ValueError("Invalid capacity")
        validate_path(args.config)
        policy = _file_policy()
        with _output_directory(args.output, policy) as fd:
            def serve(*args: Any, **kwargs: Any) -> None:
                # Treat a missing coordinator dependency like a failed
                # service startup, with explicit incomplete metadata.
                from pycompute_guard._coordinator_service import run_coordinator_service
                run_coordinator_service(*args, **kwargs)

            trace = CoordinatorTrace(args.trace_capacity)
            return _run_service(args.config, policy, trace, fd, args.trace_capacity, serve)
    except (Exception, KeyboardInterrupt):
        print("Coordinator benchmark unavailable or invalid configuration.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    status = main()
    if status == 3:
        # Service cleanup did not succeed (possibly with a live non-daemon
        # listener thread). Terminate this dedicated process, not a ledger or
        # any work it describes. All available evidence files are closed.
        # The external operator must retain and reconcile durable state.
        try:
            sys.stdout.flush()
            sys.stderr.flush()
        finally:
            os._exit(status)
    raise SystemExit(status)
