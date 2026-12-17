"""Bounded owner metrics and immutable snapshots, independent of exposition."""
from __future__ import annotations

import asyncio
from bisect import bisect_left
from dataclasses import dataclass, replace
from math import isfinite
from threading import Lock
from typing import TYPE_CHECKING, Literal

from .errors import (
    ConfigurationError, InvalidCallableError, OverloadedError, QueueTimeoutError,
    ResponseTimeoutError, SerializationError, SubmissionError, UnavailableError, WorkerError,
)

if TYPE_CHECKING:
    from ._scheduler import Record
    from .guard import ComputeGuard

_Mode = Literal["standalone", "shared"]
_Path = Literal["immediate", "queued", "ordinary", "zero_wait"]
_Event = Literal["state", "admit", "reserve", "retire", "abandon", "grant"]

_PATHS = {"standalone": ("immediate", "queued"), "shared": ("ordinary", "zero_wait")}
_PHASES = {
    "standalone": ("standalone_queue", "standalone_admission_abandoned"),
    "shared": ("shared_local_wait", "shared_permit_wait", "shared_admission_wait",
               "shared_zero_wait_handshake", "shared_zero_wait_policy_queue",
               "shared_admission_abandoned"),
}
_BOUNDS = (0., .001, .005, .010, .025, .050, .100, .250, .500, 1., 2., 5.)
_CALL_ERRORS = (
    (asyncio.CancelledError, "cancelled"),
    (OverloadedError, "overloaded"),
    (QueueTimeoutError, "queue_timeout"),
    (ResponseTimeoutError, "response_timeout"),
    (UnavailableError, "unavailable"),
    (ConfigurationError, "invalid_configuration"),
    (InvalidCallableError, "invalid_callable"),
    (SubmissionError, "submission_failed"),
    (SerializationError, "serialization_failed"),
    (WorkerError, "worker_error"),
)
_OUTCOMES = ("success", *(label for _, label in _CALL_ERRORS), "other_error")
_BINDING_ERROR = "Cannot attach the pycompute-guard metrics collector."


def _outcome(error: BaseException | None) -> int:
    if error is None:
        return 0
    for index, (kind, _) in enumerate(_CALL_ERRORS, 1):
        if isinstance(error, kind):
            return index
    return len(_OUTCOMES) - 1


@dataclass
class _AdmissionTiming:
    admitted_at: float
    reserved_at: float | None = None
    ordinary: bool = False


@dataclass(frozen=True, slots=True)
class _Histogram:
    # Store noncumulative buckets for constant-size updates.
    buckets: tuple[int, ...] = (0,) * (len(_BOUNDS) + 1)
    total: float = 0.

    def observe(self, seconds: float) -> _Histogram:
        index = bisect_left(_BOUNDS, seconds)
        return _Histogram(
            (*self.buckets[:index], self.buckets[index] + 1, *self.buckets[index + 1:]),
            self.total + seconds,
        )


@dataclass(frozen=True, slots=True)
class _Snapshot:
    mode: _Mode
    histograms: tuple[_Histogram, ...]
    calls: tuple[int, ...] = (0,) * len(_OUTCOMES)
    admitted: tuple[int, int] = (0, 0)
    reserved: int = 0
    retired: int = 0
    grants: int = 0
    charged: int = 0
    uncertain: int = 0
    waiting: int = 0
    gate_open: bool = False


class _GuardMetrics:
    def __init__(self) -> None:
        self.lock = Lock()
        self.current: _GuardAttachment | None = None
        self.snapshot: _Snapshot | None = None
        self.valid = True

    def bind(self, mode: _Mode) -> _GuardAttachment:
        with self.lock:
            current = self.current
            if current is not None and (current.mode != mode or not current.closed or current.calls):
                raise ConfigurationError(_BINDING_ERROR)
            if self.snapshot is None:
                self.snapshot = _Snapshot(mode, (_Histogram(),) * len(_PHASES[mode]))
            attachment = _GuardAttachment(self, mode)
            self.current = attachment
            return attachment

    def read(self) -> _Snapshot | None:
        with self.lock:
            return self.snapshot if self.valid else None

    def invalidate(self) -> None:
        with self.lock:
            self.valid = False


class _GuardAttachment:
    def __init__(self, metrics: _GuardMetrics, mode: _Mode) -> None:
        self._metrics = metrics
        self.mode = mode
        self.closed = False
        self.calls = 0

    def enter(self) -> bool:
        metrics = self._metrics
        with metrics.lock:
            if metrics.current is not self or not metrics.valid:
                return False
            self.calls += 1
            return True

    def finish(self, error: BaseException | None) -> None:
        metrics = self._metrics
        with metrics.lock:
            if metrics.current is not self:
                return
            try:
                if metrics.valid:
                    snapshot = metrics.snapshot
                    assert snapshot is not None
                    index = _outcome(error)
                    calls = snapshot.calls
                    metrics.snapshot = replace(
                        snapshot, calls=(*calls[:index], calls[index] + 1, *calls[index + 1:]),
                    )
            except Exception:
                metrics.valid = False
            finally:
                self.calls -= 1

    def close(self) -> None:
        metrics = self._metrics
        with metrics.lock:
            if metrics.current is self:
                self.closed = True

    def invalidate(self) -> None:
        metrics = self._metrics
        with metrics.lock:
            if metrics.current is self:
                metrics.valid = False

    def update(
        self, guard: ComputeGuard, event: _Event, record: Record | None,
        path: _Path | None, time: float | None,
    ) -> None:
        metrics = self._metrics
        with metrics.lock:
            if metrics.current is not self or not metrics.valid:
                return
            try:
                snapshot = metrics.snapshot
                assert snapshot is not None
                metrics.snapshot = self._updated(snapshot, guard, event, record, path, time)
            except Exception:
                metrics.valid = False

    def _updated(
        self, snapshot: _Snapshot, guard: ComputeGuard, event: _Event,
        record: Record | None, path: _Path | None, time: float | None,
    ) -> _Snapshot:
        admitted = snapshot.admitted
        histograms = snapshot.histograms
        if path is not None:
            first, second = admitted
            admitted = (first + 1, second) if path == _PATHS[self.mode][0] else (first, second + 1)

        samples: tuple[tuple[int, float], ...] = ()
        timing = record._metrics_timing if record is not None else None
        if event == "admit":
            assert record is not None and time is not None
            record._metrics_timing = _AdmissionTiming(time, ordinary=path == "ordinary")
        elif event == "reserve" and (path is not None or timing is not None):
            assert record is not None and time is not None
            if self.mode == "standalone":
                samples = ((0, time - timing.admitted_at if timing is not None else 0.),)
                record._metrics_timing = None
            elif timing is None:
                record._metrics_timing = _AdmissionTiming(time, time)
            else:
                timing.reserved_at = time
        elif event == "grant":
            assert record is not None and time is not None and timing is not None
            assert timing.reserved_at is not None
            permit = time - timing.reserved_at
            elapsed = time - timing.admitted_at
            if timing.ordinary:
                samples = ((0, timing.reserved_at - timing.admitted_at), (1, permit), (2, elapsed))
            else:
                samples = ((1, permit), (3, elapsed), (4, 0.))
            record._metrics_timing = None
        elif event == "abandon" and timing is not None:
            assert record is not None
            if time is None:
                assert guard._loop is not None
                time = guard._loop.time()
            samples = ((len(histograms) - 1, time - timing.admitted_at),)
            record._metrics_timing = None

        for index, seconds in samples:
            # Reject a corrupted clock sample rather than publishing invalid data.
            if seconds < 0 or not isfinite(seconds):
                raise ValueError("Invalid telemetry duration")
            histograms = (*histograms[:index], histograms[index].observe(seconds), *histograms[index + 1:])

        return _Snapshot(
            mode=self.mode, histograms=histograms, calls=snapshot.calls, admitted=admitted,
            reserved=snapshot.reserved + (event == "reserve"),
            retired=snapshot.retired + (event == "retire"),
            grants=snapshot.grants + (event == "grant"), charged=len(guard._active),
            uncertain=guard._telemetry_uncertain, waiting=len(guard._waiting),
            gate_open=guard._state == "ready" and guard._shared is not None and guard._shared.gate,
        )
