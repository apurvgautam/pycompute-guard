"""Deterministic adaptive admission for a serialized coordinator owner.

The collector verifies the envelope and selects its highest usage fraction.
The owner applies observations before deciding whether to grant. This policy
owns only the adaptive limit. All occupancy and settlement stay in the ledger.
"""
from __future__ import annotations

from dataclasses import dataclass

_SAMPLE_NS = 1_000_000_000
_MAX_AGE_NS = 2 * _SAMPLE_NS
_COOLDOWN_NS = 10 * _SAMPLE_NS
_STREAK_LENGTH = 5


@dataclass(frozen=True)
class PressureSample:
    """The highest verified usage fraction from one collector interval.

    Both byte counts come from the same finite cgroup. The collector schedules
    one interval per second on a fixed monotonic phase during enrollment.
    ``scheduled_ns`` is the start of the interval in which it made the reading.
    """

    scheduled_ns: int
    observed_ns: int
    current_bytes: int
    max_bytes: int


@dataclass(frozen=True)
class PressureUnknown:
    """An interval with transiently absent or incomplete measurement."""

    scheduled_ns: int
    observed_ns: int


@dataclass(frozen=True)
class PressureEnvelopeVerified:
    """Affirmative proof of enrollment in the configured accounting scope."""

    observed_ns: int


@dataclass(frozen=True)
class PressureEnvelopeLost:
    """Affirmative loss of enrollment or of the configured accounting scope."""

    observed_ns: int


PressureObservation = (
    PressureSample | PressureUnknown | PressureEnvelopeVerified | PressureEnvelopeLost
)


@dataclass(frozen=True)
class PressureAdmission:
    """The current effective limit, with ``None`` representing suspension."""

    effective_limit: int | None

    @property
    def suspended(self) -> bool:
        return self.effective_limit is None


class PressureController:
    """One owner's in-memory pressure state, initially suspended.

    The owner supplies nondecreasing evaluation times from the same monotonic
    clock as the collector. Duplicate or superseded intervals are ignored.
    Missing collector intervals and missing owner delivery intervals break a
    run. Each owner delivery interval can contribute at most one sample, so
    replaying a backlog cannot manufacture consecutive observations.
    """

    def __init__(self, *, minimum: int, hard_cap: int) -> None:
        if type(minimum) is not int or type(hard_cap) is not int or not 1 <= minimum <= hard_cap:
            raise ValueError("Pressure limits must satisfy 1 <= minimum <= hard_cap")
        self._minimum = minimum
        self._hard_cap = hard_cap
        self._limit: int | None = None
        self._now_ns: int | None = None
        self._envelope_event_ns: int | None = None
        self._active_since_ns: int | None = None
        self._last_interval: tuple[int, int] | None = None
        self._last_change_ns: int | None = None
        self._streak = 0

    @property
    def admission(self) -> PressureAdmission:
        return PressureAdmission(self._limit)

    def observe(self, observation: PressureObservation, *, now_ns: int) -> PressureAdmission:
        if type(now_ns) is not int or (self._now_ns is not None and now_ns < self._now_ns):
            raise ValueError("Invalid pressure clock progression")
        self._now_ns = now_ns
        if isinstance(observation, (PressureEnvelopeVerified, PressureEnvelopeLost)):
            self._update_envelope(observation, now_ns)
        else:
            self._update_measurement(observation, now_ns)
        return self.admission

    def _update_envelope(
        self, observation: PressureEnvelopeVerified | PressureEnvelopeLost, now_ns: int,
    ) -> None:
        observed_ns = observation.observed_ns
        if type(observed_ns) is not int or observed_ns > now_ns:
            return
        previous_ns = self._envelope_event_ns
        if previous_ns is not None and observed_ns < previous_ns:
            return
        if isinstance(observation, PressureEnvelopeVerified):
            if observed_ns == previous_ns or now_ns - observed_ns > _MAX_AGE_NS:
                return
            self._envelope_event_ns = observed_ns
            if self._limit is not None:
                return
            self._limit = self._minimum
            self._active_since_ns = observed_ns
        else:
            # A delayed loss still applies unless a newer proof superseded it.
            # A proof simultaneous with a loss cannot restore admission.
            self._envelope_event_ns = observed_ns
            self._limit = None
            self._active_since_ns = None
        self._last_interval = None
        self._streak = 0

    def _update_measurement(self, observation: PressureSample | PressureUnknown, now_ns: int) -> None:
        limit = self._limit
        active_since_ns = self._active_since_ns
        if limit is None or active_since_ns is None:
            return
        scheduled_ns = observation.scheduled_ns
        if type(scheduled_ns) is not int or scheduled_ns > now_ns:
            self._streak = 0
            return
        observed_ns = observation.observed_ns
        if (scheduled_ns + _SAMPLE_NS <= active_since_ns
                or (type(observed_ns) is int and observed_ns < active_since_ns)):
            return

        delivery_ns = now_ns - (now_ns - scheduled_ns) % _SAMPLE_NS
        previous = self._last_interval
        if previous is not None:
            previous_sample_ns, previous_delivery_ns = previous
            sample_gap_ns = scheduled_ns - previous_sample_ns
            if sample_gap_ns <= 0:
                return
            if sample_gap_ns % _SAMPLE_NS:
                self._streak = 0
                return
            if sample_gap_ns != _SAMPLE_NS or delivery_ns - previous_delivery_ns != _SAMPLE_NS:
                self._streak = 0
        self._last_interval = (scheduled_ns, delivery_ns)
        if previous is not None and delivery_ns == previous[1]:
            return

        step = self._qualifying_step(observation, now_ns, limit)
        if step == 0:
            self._streak = 0
            return
        if self._streak * step <= 0:
            self._streak = step
        elif abs(self._streak) < _STREAK_LENGTH:
            self._streak += step
        if abs(self._streak) < _STREAK_LENGTH:
            return
        if self._last_change_ns is not None and now_ns - self._last_change_ns < _COOLDOWN_NS:
            return
        self._limit = limit + step
        self._last_change_ns = now_ns
        self._streak = 0

    def _qualifying_step(
        self, observation: PressureSample | PressureUnknown, now_ns: int, limit: int,
    ) -> int:
        if isinstance(observation, PressureUnknown):
            return 0
        observed_ns = observation.observed_ns
        if (type(observed_ns) is not int
                or not 0 <= observed_ns - observation.scheduled_ns < _SAMPLE_NS
                or not 0 <= now_ns - observed_ns <= _MAX_AGE_NS):
            return 0
        current = observation.current_bytes
        maximum = observation.max_bytes
        if type(current) is not int or type(maximum) is not int or current < 0 or maximum <= 0:
            return 0
        if 100 * current >= 85 * maximum and limit > self._minimum:
            return -1
        if 100 * current <= 70 * maximum and limit < self._hard_cap:
            return 1
        return 0
