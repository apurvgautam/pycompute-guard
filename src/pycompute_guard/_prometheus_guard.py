"""Prometheus exposition for the local Guard owner."""
from __future__ import annotations

from collections.abc import Iterable
from itertools import accumulate
from typing import TYPE_CHECKING

from ._guard_telemetry import (
    _BOUNDS, _OUTCOMES, _PATHS, _PHASES, _GuardAttachment, _GuardMetrics, _Mode, _Snapshot,
)

if TYPE_CHECKING:
    from prometheus_client import CollectorRegistry
    from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric

_BUCKET_LABELS = (*(str(bound) for bound in _BOUNDS), "+Inf")


def _counter(name: str, help: str, *labels: str) -> CounterMetricFamily:
    from prometheus_client.core import CounterMetricFamily

    return CounterMetricFamily(f"pycompute_guard_{name}", help, labels=labels)


def _gauge(name: str, help: str, *labels: str) -> GaugeMetricFamily:
    from prometheus_client.core import GaugeMetricFamily

    return GaugeMetricFamily(f"pycompute_guard_{name}", help, labels=labels)


def _valid(value: int | None = None) -> GaugeMetricFamily:
    family = _gauge("metrics_valid", "Guard metric snapshot validity.")
    if value is not None:
        family.add_metric([], value)
    return family


def _families(snapshot: _Snapshot | None, *, describe: bool = False) -> Iterable[Metric]:
    from prometheus_client.core import HistogramMetricFamily

    if snapshot is None and not describe:
        yield _valid(0)
        return
    calls = _counter("calls", "Terminal Guard calls.", "mode", "outcome")
    admitted = _counter("admitted", "Accepted local admissions.", "mode", "path")
    reservations = _counter("local_reservation_events", "Local reservation transitions.", "mode", "event")
    grants = _counter("shared_grants_applied", "Eligible shared grants applied by the Guard.")
    charged = _gauge("local_reservations", "Current local reservations.", "mode", "state")
    waiting = _gauge("local_waiting", "Current local waiting records.", "mode")
    gate = _gauge("shared_admission_open", "Shared Guard ready with its acquisition gate open.")
    waits = HistogramMetricFamily(
        "pycompute_guard_wait_seconds", "Guard owner admission durations.", labels=["phase"],
    )

    if snapshot is not None:
        mode = snapshot.mode
        for outcome, count in zip(_OUTCOMES, snapshot.calls, strict=True):
            calls.add_metric([mode, outcome], count)
        for path, count in zip(_PATHS[mode], snapshot.admitted, strict=True):
            admitted.add_metric([mode, path], count)
        reservations.add_metric([mode, "reserved"], snapshot.reserved)
        reservations.add_metric([mode, "retired"], snapshot.retired)
        charged.add_metric([mode, "charged"], snapshot.charged)
        charged.add_metric([mode, "backend_uncertain"], snapshot.uncertain)
        waiting.add_metric([mode], snapshot.waiting)
        for phase, histogram in zip(_PHASES[mode], snapshot.histograms, strict=True):
            buckets = list(zip(_BUCKET_LABELS, accumulate(histogram.buckets), strict=True))
            waits.add_metric([phase], buckets, histogram.total)
    if snapshot is None or snapshot.mode == "shared":
        if snapshot is not None:
            grants.add_metric([], snapshot.grants)
            gate.add_metric([], int(snapshot.gate_open))
        yield grants
        yield gate
    yield from (calls, admitted, reservations, charged, waiting, waits)
    yield _valid(None if describe else 1)


class GuardCollector:
    """Register a collector for one instrumented Guard in a dedicated registry."""

    def __init__(self, registry: CollectorRegistry) -> None:
        from ._prometheus_registry import register_collector

        self._metrics = _GuardMetrics()
        register_collector(registry, self, role="guard")

    def _attach(self, mode: _Mode) -> _GuardAttachment:
        return self._metrics.bind(mode)

    def describe(self) -> Iterable[Metric]:
        return _families(None, describe=True)

    def collect(self) -> Iterable[Metric]:
        try:
            return tuple(_families(self._metrics.read()))
        except Exception:
            self._metrics.invalidate()
            return (_valid(0),)
