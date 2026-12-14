"""Deterministic adaptive admission for a serialized coordinator owner.

The collector verifies the envelope and selects its highest usage fraction.
The owner applies observations before deciding whether to grant. This policy
owns only the adaptive limit. All occupancy and settlement stay in the ledger.
"""
from __future__ import annotations

from dataclasses import dataclass

_SAMPLE_NS = 1_000_000_000
_MAX_AGE_NS = 2 * _SAMPLE_NS
# Use the nearest cadence so ordinary owner polling jitter can cross a slot boundary.
_DELIVERY_JITTER_NS = _SAMPLE_NS // 2
_COOLDOWN_NS = 10 * _SAMPLE_NS
_STREAK_LENGTH = 5


@dataclass(frozen=True)
class PressureSample:
    """The highest verified usage fraction from one collector interval.

    Both byte counts come from the same finite cgroup. The collector schedules
    successive one-second intervals on a monotonic clock.
    ``scheduled_ns`` names the interval and ``started_ns`` records when the
    collection began. With no start timestamp, spacing is measured from
    ``observed_ns``.
    """

    scheduled_ns: int
    observed_ns: int
    current_bytes: int
    max_bytes: int
    started_ns: int | None = None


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
    Missing collection or delivery intervals break a run. Consecutive
    observations must be collected at least a second apart and delivered at the
    regular cadence, with room for owner polling jitter.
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
        self._last_interval: tuple[int, int, int | None] | None = None
        self._last_change_ns: int | None = None
        self._streak = 0
        self._streak_delivery_offset_ns = 0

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
        if type(observed_ns) is int and observed_ns < active_since_ns:
            return

        started_ns = self._sample_start(observation, now_ns)
        # A valid read can begin in the previous slot and complete with the
        # proof that activates admission.
        if scheduled_ns + _SAMPLE_NS <= active_since_ns and (
            started_ns is None or observed_ns != active_since_ns
        ):
            return

        previous = self._last_interval
        if previous is not None:
            previous_slot_ns, previous_delivery_ns, previous_start_ns = previous
            slot_gap_ns = scheduled_ns - previous_slot_ns
            if slot_gap_ns <= 0:
                return
            if slot_gap_ns % _SAMPLE_NS:
                self._streak = 0
                return
            if started_ns is not None and previous_start_ns is not None:
                if started_ns - previous_start_ns < _SAMPLE_NS:
                    started_ns = None
            delivery_gap_ns = now_ns - previous_delivery_ns
            if (slot_gap_ns != _SAMPLE_NS
                    or abs(delivery_gap_ns - _SAMPLE_NS) >= _DELIVERY_JITTER_NS):
                self._streak = 0
            if delivery_gap_ns <= _DELIVERY_JITTER_NS:
                started_ns = None
        self._last_interval = (scheduled_ns, now_ns, started_ns)

        if started_ns is None:
            self._streak = 0
            return
        step = self._qualifying_step(observation, limit)
        if step == 0:
            self._streak = 0
            return
        delivery_offset_ns = now_ns - scheduled_ns
        if (self._streak * step <= 0
                or abs(delivery_offset_ns - self._streak_delivery_offset_ns) >= _DELIVERY_JITTER_NS):
            self._streak = step
            self._streak_delivery_offset_ns = delivery_offset_ns
        elif abs(self._streak) < _STREAK_LENGTH:
            self._streak += step
        if abs(self._streak) < _STREAK_LENGTH:
            return
        if self._last_change_ns is not None and now_ns - self._last_change_ns < _COOLDOWN_NS:
            return
        self._limit = limit + step
        self._last_change_ns = now_ns
        self._streak = 0

    @staticmethod
    def _sample_start(observation: PressureSample | PressureUnknown, now_ns: int) -> int | None:
        if isinstance(observation, PressureUnknown):
            return None
        observed_ns = observation.observed_ns
        actual_start = observation.started_ns
        started_ns = observed_ns if actual_start is None else actual_start
        if (type(observed_ns) is not int or type(started_ns) is not int
                or not observation.scheduled_ns <= started_ns <= observed_ns
                or started_ns - observation.scheduled_ns >= _SAMPLE_NS
                or observed_ns - started_ns >= _SAMPLE_NS
                or not 0 <= now_ns - observed_ns <= _MAX_AGE_NS):
            return None
        return started_ns

    def _qualifying_step(self, observation: PressureSample | PressureUnknown, limit: int) -> int:
        if isinstance(observation, PressureUnknown):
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
