"""Record fixed collection ticks in a benchmark application or operator process."""

from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from collections.abc import Iterable
import json
import logging
import math
from pathlib import Path
from subprocess import CalledProcessError
from threading import Lock
import time
from typing import TYPE_CHECKING, TextIO
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from prometheus_client import CollectorRegistry
    from pycompute_guard.prometheus import GuardCollector

INTERVAL_NS = 15_000_000_000
START_JITTER_NS = 100_000_000
_PREFIX = "pycompute_guard_"
_GUARD_OUTCOMES = (
    "success", "cancelled", "overloaded", "queue_timeout", "response_timeout",
    "unavailable", "invalid_configuration", "invalid_callable", "submission_failed",
    "serialization_failed", "worker_error", "other_error",
)
_BUCKETS = ("0.0", "0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5",
            "1.0", "2.0", "5.0", "+Inf")
_MODES = {
    "standalone": (("immediate", "queued"), ("standalone_queue", "standalone_admission_abandoned")),
    "shared": (
        ("ordinary", "zero_wait"),
        ("shared_local_wait", "shared_permit_wait", "shared_admission_wait",
         "shared_zero_wait_handshake", "shared_zero_wait_policy_queue", "shared_admission_abandoned"),
    ),
}
_SampleKey = tuple[str, tuple[tuple[str, str], ...]]


def scheduled_ticks(origin_ns: int, end_ns: int) -> range:
    """Both clocks use the explicitly supplied same-host monotonic window."""
    if type(origin_ns) is not int or type(end_ns) is not int or not 0 <= origin_ns < end_ns:
        raise ValueError("Invalid collection window")
    return range(origin_ns, end_ns, INTERVAL_NS)


class GuardScrapes:
    """Attach before Guard startup and run the trial's in-process collection."""

    def __init__(self, window: tuple[int, int], output: Path) -> None:
        from prometheus_client import CollectorRegistry
        from pycompute_guard.prometheus import GuardCollector

        self._origin_ns, self._end_ns = window
        scheduled_ticks(*window)
        self._registry = CollectorRegistry()
        self._output = output
        self.collector: GuardCollector = GuardCollector(self._registry)
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(asyncio.to_thread(
            collect_on_schedule, self._registry, self._output,
            origin_ns=self._origin_ns, end_ns=self._end_ns,
        ))

    async def join(self) -> None:
        if self._task is not None:
            await self._task


def _sleep_until(due_ns: int) -> None:
    while (remaining_ns := due_ns - time.monotonic_ns()) > 0:
        time.sleep(remaining_ns / 1_000_000_000)


def _write(stream: TextIO, lock: Lock, **row: object) -> None:
    line = json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n"
    with lock:
        stream.write(line)
        stream.flush()


def _scrape(
    registry: CollectorRegistry, stream: TextIO, lock: Lock, due_ns: int, close_ns: int,
) -> int:
    from prometheus_client import generate_latest

    attempt_ns = time.monotonic_ns()
    if attempt_ns >= close_ns or attempt_ns - due_ns > START_JITTER_NS:
        _write(stream, lock, event="missed", due_ns=due_ns, reason="worker_started_late",
               observed_ns=attempt_ns)
        return attempt_ns
    # Persist an attempt even if the collector never returns. Check the
    # window again after flushing, since evidence I/O may block.
    _write(stream, lock, event="started", due_ns=due_ns, attempt_ns=attempt_ns)
    exposition = None
    started_ns = time.monotonic_ns()
    if started_ns >= close_ns or started_ns - due_ns > START_JITTER_NS:
        _write(stream, lock, event="missed", due_ns=due_ns, reason="start_record_delayed",
               observed_ns=started_ns)
        return started_ns
    try:
        exposition = generate_latest(registry).decode("utf-8")
    except Exception:
        pass
    completed_ns = time.monotonic_ns()
    _write(
        stream, lock, event="completed", due_ns=due_ns, started_ns=started_ns, completed_ns=completed_ns,
        outcome=("late" if completed_ns >= close_ns else
                 "collection_error" if exposition is None else "rendered"),
        exposition=exposition,
    )
    return completed_ns


def collect_on_schedule(
    registry: CollectorRegistry, output: Path, *, origin_ns: int, end_ns: int,
) -> None:
    """Run outside the owner loop with one worker, recording every missed tick.

    A late collection retains the only worker until it returns. Previously
    missed ticks are never caught up. A stalled final collection may hold
    this function indefinitely. Its attempt record remains in the evidence.
    """
    ticks = scheduled_ticks(origin_ns, end_ns)
    lock = Lock()
    with output.open("x", encoding="utf-8") as stream, ThreadPoolExecutor(max_workers=1) as executor:
        pending: Future[int] | None = None
        for due_ns in ticks:
            _sleep_until(due_ns)
            close_ns = min(end_ns, due_ns + INTERVAL_NS)
            if pending is not None and (not pending.done() or pending.result() >= due_ns):
                _write(stream, lock, event="missed", due_ns=due_ns, reason="previous_collection_pending",
                       observed_ns=time.monotonic_ns())
                continue
            now = time.monotonic_ns()
            if now >= close_ns or now - due_ns > START_JITTER_NS:
                _write(stream, lock, event="missed", due_ns=due_ns, reason="schedule_window_elapsed",
                       observed_ns=now)
                continue
            pending = executor.submit(_scrape, registry, stream, lock, due_ns, close_ns)
        # The operator and its process-set accounting span the whole window.
        _sleep_until(end_ns)
        if pending is not None:
            pending.result()


def _key(sample: str, **labels: str) -> _SampleKey:
    return _PREFIX + sample, tuple(sorted(labels.items()))


def expected_samples(role: str) -> set[_SampleKey]:
    """Independent sample inventory for the three-project reference fixture."""
    if role == "coordinator":
        states = ("charged", "queued", "uncertain")
        return {
            _key("coordinator_unmapped_projects"),
            *(_key("coordinator_snapshot_valid", view=view) for view in ("aggregate", "projects")),
            *(_key("coordinator_claims", state=state) for state in states),
            *(_key("coordinator_project_claims", project=alias, state=state)
              for alias in ("p01", "p02", "p03") for state in states),
        }
    paths, phases = _MODES[role]
    samples = {
        _key("metrics_valid"),
        _key("local_waiting", mode=role),
        *(_key("calls_total", mode=role, outcome=outcome) for outcome in _GUARD_OUTCOMES),
        *(_key("admitted_total", mode=role, path=path) for path in paths),
        *(_key("local_reservation_events_total", mode=role, event=event) for event in ("reserved", "retired")),
        *(_key("local_reservations", mode=role, state=state) for state in ("charged", "backend_uncertain")),
        *(_key("wait_seconds_bucket", phase=phase, le=bound) for phase in phases for bound in _BUCKETS),
        *(_key("wait_seconds_" + suffix, phase=phase) for phase in phases for suffix in ("count", "sum")),
    }
    if role == "shared":
        samples.update((_key("shared_grants_applied_total"), _key("shared_admission_open")))
    return samples


def _complete_exposition(exposition: object, expected: set[_SampleKey]) -> bool:
    from prometheus_client.parser import text_string_to_metric_families

    if not isinstance(exposition, str):
        return False
    observed: dict[_SampleKey, float] = {}
    try:
        for family in text_string_to_metric_families(exposition):
            for sample in family.samples:
                key = (sample.name, tuple(sorted(sample.labels.items())))
                if (
                    key in observed or key not in expected or sample.timestamp is not None
                    or not math.isfinite(sample.value) or sample.value < 0
                ):
                    return False
                observed[key] = sample.value
    except ValueError:
        return False
    return observed.keys() == expected and all(
        value == 1 for (name, _), value in observed.items()
        if name in {f"{_PREFIX}metrics_valid", f"{_PREFIX}coordinator_snapshot_valid"}
    ) and observed.get(_key("coordinator_unmapped_projects"), 0) == 0


def validate_schedule(
    rows: Iterable[dict[str, object]], *, role: str, origin_ns: int, end_ns: int,
) -> list[float]:
    """Return elapsed milliseconds per preregistered tick or reject the trial."""
    events = iter(rows)
    expected = expected_samples(role)
    elapsed = []
    for due_ns in scheduled_ticks(origin_ns, end_ns):
        started, completed = next(events, {}), next(events, {})
        attempt_ns = started.get("attempt_ns")
        start_ns, finish_ns = completed.get("started_ns"), completed.get("completed_ns")
        if (
            started.get("event") != "started" or completed.get("event") != "completed"
            or started.get("due_ns") != due_ns or completed.get("due_ns") != due_ns
            or any(type(stamp) is not int for stamp in (attempt_ns, start_ns, finish_ns))
            or not due_ns <= attempt_ns <= start_ns <= finish_ns < min(end_ns, due_ns + INTERVAL_NS)
            or start_ns - due_ns > START_JITTER_NS
            or completed.get("outcome") != "rendered"
            or not _complete_exposition(completed.get("exposition"), expected)
        ):
            raise ValueError("Missing, late, or invalid telemetry collection")
        elapsed.append((finish_ns - start_ns) / 1_000_000)
    if next(events, None) is not None:
        raise ValueError("Unexpected telemetry collection event")
    return elapsed


class _PrivateObserverLogs(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        return record.name.split(".", 1)[0] not in {"httpx", "httpcore"}


def coordinator_main() -> int:
    """Collect from an existing private synthetic observer deployment."""
    from prometheus_client import CollectorRegistry
    from benchmarks import inputs, matrix
    from benchmarks.shared_weighted_trial import _application_role, _origin
    from benchmarks.telemetry_play import _ready, _study, _window
    from benchmarks.telemetry_prepare import match_runtime
    from pycompute_guard import ComputeGuardError
    from pycompute_guard.prometheus import CoordinatorCollector

    parser = argparse.ArgumentParser(description=coordinator_main.__doc__)
    parser.add_argument("--study", required=True, type=Path)
    parser.add_argument("--pair", required=True, type=int, choices=range(1, 6))
    parser.add_argument("--observe-url", required=True)
    parser.add_argument("--domain-id", required=True)
    parser.add_argument("--ca-file", required=True)
    parser.add_argument("--credential-file", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--collection-window-ns", required=True, nargs=2, type=int, metavar=("ORIGIN", "END"))
    args = parser.parse_args()
    handler = logging.StreamHandler()
    handler.addFilter(_PrivateObserverLogs())
    logging.basicConfig(handlers=[handler], force=True)
    registry = CollectorRegistry()
    try:
        plan, pair, _ = _study(args.study, args.pair)
        role = _application_role(plan)
        provenance = match_runtime(plan, "operator")
        origin_ns, end_ns = args.collection_window_ns
        window = _window(plan, origin_ns)
        launch = args.output.with_suffix(".launch.json")
        inputs.require(window[1] == end_ns and not args.output.exists() and not args.output.is_symlink()
                       and not args.output.resolve().is_relative_to(args.study.resolve())
                       and not launch.resolve().is_relative_to(args.study.resolve()),
                       "operator needs a matching collection window and fresh evidence output")
        _origin(urlsplit(args.observe_url).netloc, plan["deployment"])
        CoordinatorCollector(
            registry, observe_url=args.observe_url, domain_id=args.domain_id,
            ca_file=args.ca_file, credential_file=args.credential_file,
            project_aliases={"project-a": "p01", "project-b": "p02", "project-c": "p03"},
        )
        matrix.write_new(launch, {
            "ready_record": _ready(plan, pair, profile="shared", variant="enabled", project=None, window=window),
            "process_identity": role["process_identity"], "runtime": provenance,
        })
        collect_on_schedule(registry, args.output, origin_ns=origin_ns, end_ns=end_ns)
    except (OSError, ValueError, KeyError, TypeError, ComputeGuardError, CalledProcessError):
        parser.error("Invalid coordinator collection configuration or evidence output")
    return 0


if __name__ == "__main__":
    raise SystemExit(coordinator_main())
