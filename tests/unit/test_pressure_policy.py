"""Deterministic pressure-controller traces with a supplied monotonic clock."""
from __future__ import annotations

import pytest

from pycompute_guard._pressure_policy import (
    PressureAdmission,
    PressureController,
    PressureEnvelopeLost,
    PressureEnvelopeVerified,
    PressureSample,
    PressureUnknown,
)

NS = 1_000_000_000


def _verified(*, minimum: int = 1, hard_cap: int = 3) -> PressureController:
    controller = PressureController(minimum=minimum, hard_cap=hard_cap)
    assert controller.observe(PressureEnvelopeVerified(0), now_ns=0) == PressureAdmission(minimum)
    return controller


def _sample(
    controller: PressureController, second: int, current: int = 70, *, maximum: int = 100,
    observed_ns: int | None = None, now_ns: int | None = None, started_ns: int | None = None,
) -> int | None:
    scheduled_ns = second * NS
    captured = scheduled_ns if observed_ns is None else observed_ns
    applied = captured if now_ns is None else now_ns
    return controller.observe(
        PressureSample(scheduled_ns, captured, current, maximum, started_ns), now_ns=applied,
    ).effective_limit


@pytest.mark.parametrize(("minimum", "hard_cap"), [(0, 3), (4, 3), (1, 0), (True, 3), (1, True)])
def test_bounds_require_positive_integer_limits(minimum: int, hard_cap: int) -> None:
    with pytest.raises(ValueError, match="Pressure limits"):
        PressureController(minimum=minimum, hard_cap=hard_cap)


def test_startup_and_delayed_loss_require_ordered_fresh_verification() -> None:
    controller = PressureController(minimum=2, hard_cap=4)
    assert controller.admission.suspended
    for i in range(1, 6):
        assert _sample(controller, i) is None
    assert controller.observe(PressureEnvelopeVerified(3 * NS), now_ns=6 * NS).suspended
    assert controller.observe(PressureEnvelopeVerified(6 * NS), now_ns=6 * NS) == PressureAdmission(2)
    for i in range(7, 11):
        assert _sample(controller, i) == 2
    assert _sample(controller, 11) == 3

    assert controller.observe(PressureEnvelopeLost(12 * NS), now_ns=20 * NS).suspended
    assert _sample(controller, 21) is None
    assert controller.observe(PressureUnknown(22 * NS, 22 * NS), now_ns=22 * NS).suspended
    assert controller.observe(PressureEnvelopeVerified(20 * NS), now_ns=23 * NS).suspended
    assert controller.observe(PressureEnvelopeVerified(23 * NS), now_ns=23 * NS) == PressureAdmission(2)
    assert controller.observe(PressureEnvelopeLost(12 * NS), now_ns=23 * NS) == PressureAdmission(2)
    assert _sample(controller, 22, now_ns=23 * NS) == 2
    for i in range(24, 28):
        assert _sample(controller, i) == 2
    assert _sample(controller, 28) == 3


def test_same_timestamp_loss_wins_and_reaffirmation_keeps_an_active_streak() -> None:
    controller = _verified()
    assert controller.observe(PressureEnvelopeLost(0), now_ns=0).suspended
    assert controller.observe(PressureEnvelopeVerified(0), now_ns=0).suspended
    assert controller.observe(PressureEnvelopeVerified(NS), now_ns=NS) == PressureAdmission(1)
    for i in range(2, 6):
        assert _sample(controller, i) == 1
    assert controller.observe(PressureEnvelopeVerified(5 * NS), now_ns=5 * NS) == PressureAdmission(1)
    assert _sample(controller, 6) == 2
    assert controller.observe(PressureEnvelopeVerified(6 * NS), now_ns=6 * NS) == PressureAdmission(2)


def test_verification_and_measurement_from_the_same_capture_start_a_fresh_run() -> None:
    controller = PressureController(minimum=1, hard_cap=2)
    captured = NS + 100
    assert controller.observe(PressureEnvelopeVerified(captured), now_ns=captured) == PressureAdmission(1)
    assert _sample(controller, 1, observed_ns=captured, started_ns=NS) == 1
    for i in range(2, 5):
        assert _sample(controller, i) == 1
    assert _sample(controller, 5) == 2


@pytest.mark.parametrize("restoring", [False, True], ids=["startup", "restoration"])
@pytest.mark.parametrize(
    ("proof_delay_ns", "start_offset_ns", "final_limit"),
    [
        pytest.param(0, 990_000_000, 2, id="same-capture"),
        pytest.param(1, 990_000_000, 1, id="older-capture"),
        pytest.param(0, None, 1, id="no-actual-start"),
        pytest.param(0, NS, 1, id="invalid-actual-start"),
    ],
)
def test_cross_slot_capture_can_start_a_run_with_its_own_verification(
    restoring: bool, proof_delay_ns: int, start_offset_ns: int | None, final_limit: int,
) -> None:
    controller = _verified() if restoring else PressureController(minimum=1, hard_cap=3)
    if restoring:
        assert _sample(controller, 1) == 1
        assert controller.observe(PressureEnvelopeLost(2 * NS), now_ns=2 * NS).suspended

    for slot in range(3, 8):
        captured = (slot + 1) * NS + 10_000_000
        delivered = captured + 30_000_000
        if slot == 3:
            proof_ns = captured + proof_delay_ns
            assert controller.observe(PressureEnvelopeVerified(proof_ns), now_ns=delivered) == PressureAdmission(1)
            start = None if start_offset_ns is None else slot * NS + start_offset_ns
        else:
            start = slot * NS + 990_000_000
        assert _sample(controller, slot, observed_ns=captured, now_ns=delivered,
                       started_ns=start) == (final_limit if slot == 7 else 1)


def test_exact_thresholds_and_one_slot_changes_at_cooldown_boundary() -> None:
    controller = _verified(minimum=2, hard_cap=4)
    scale = 1 << 60
    maximum = 100 * scale
    low = 70 * scale
    high = 85 * scale

    for i in range(1, 6):
        assert _sample(controller, i, low + 1, maximum=maximum) == 2
    for i in range(6, 10):
        assert _sample(controller, i, low, maximum=maximum) == 2
    assert _sample(controller, 10, low, maximum=maximum) == 3
    for i in range(11, 20):
        assert _sample(controller, i, low, maximum=maximum) == 3
    assert _sample(controller, 20, low, maximum=maximum) == 4
    for i in range(21, 26):
        assert _sample(controller, i, low, maximum=maximum) == 4
    for i in range(26, 31):
        assert _sample(controller, i, high - 1, maximum=maximum) == 4
    for i in range(31, 35):
        assert _sample(controller, i, high, maximum=maximum) == 4
    assert _sample(controller, 35, high, maximum=maximum) == 3
    for i in range(36, 45):
        assert _sample(controller, i, maximum + 1, maximum=maximum) == 3
    assert _sample(controller, 45, high, maximum=maximum) == 2
    for i in range(46, 61):
        assert _sample(controller, i, high, maximum=maximum) == 2


@pytest.mark.parametrize("gap", ["missing", "unknown", "middle", "opposite", "unlimited", "negative"])
def test_gap_or_nonqualifying_interval_restarts_the_streak(gap: str) -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i) == 1

    if gap == "unknown":
        assert controller.observe(PressureUnknown(5 * NS, 5 * NS), now_ns=5 * NS) == PressureAdmission(1)
    elif gap == "middle":
        assert _sample(controller, 5, 80) == 1
    elif gap == "opposite":
        assert _sample(controller, 5, 85) == 1
    elif gap == "unlimited":
        assert _sample(controller, 5, maximum=0) == 1
    elif gap == "negative":
        assert _sample(controller, 5, -1) == 1

    for i in range(6, 10):
        assert _sample(controller, i) == 1
    assert _sample(controller, 10) == 2


def test_stale_fifth_sample_breaks_run_even_while_delivery_stays_on_cadence() -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i, now_ns=(i + 2) * NS) == 1
    assert _sample(controller, 5, now_ns=7 * NS + 1) == 1
    for i in range(6, 10):
        assert _sample(controller, i, now_ns=(i + 2) * NS) == 1
    assert _sample(controller, 10, now_ns=12 * NS) == 2


def test_late_capture_does_not_replace_a_missed_collector_interval() -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i, now_ns=(i + 1) * NS) == 1
    assert _sample(controller, 5, observed_ns=6 * NS) == 1
    assert _sample(controller, 6) == 1
    for i in range(7, 11):
        assert _sample(controller, i) == 1
    assert _sample(controller, 11) == 2


def test_duplicate_or_out_of_order_intervals_cannot_change_a_fresh_run() -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i) == 1
    for _ in range(10):
        assert _sample(controller, 4, now_ns=4 * NS) == 1
        assert _sample(controller, 2, 80, now_ns=4 * NS) == 1
    assert _sample(controller, 5) == 2


def test_distinct_fresh_intervals_delivered_in_one_bucket_cannot_count_as_a_burst() -> None:
    controller = _verified()
    for i in range(1, 4):
        assert _sample(controller, i, now_ns=(i + 1) * NS) == 1
    assert _sample(controller, 4, now_ns=5 * NS) == 1
    assert _sample(controller, 5, now_ns=5 * NS + 1) == 1
    for i in range(6, 10):
        assert _sample(controller, i) == 1
    assert _sample(controller, 10) == 2


def test_measured_slots_with_a_gap_in_delivery_cannot_finish_a_run() -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i) == 1
    for i in range(5, 9):
        assert _sample(controller, i, now_ns=(i + 1) * NS) == 1
    assert _sample(controller, 9, now_ns=10 * NS) == 2


def test_cooldown_survives_loss_and_fresh_restoration_at_minimum() -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i) == 1
    assert _sample(controller, 5) == 2
    assert controller.observe(PressureEnvelopeLost(6 * NS), now_ns=6 * NS).suspended
    assert controller.observe(PressureEnvelopeVerified(7 * NS), now_ns=7 * NS) == PressureAdmission(1)
    for i in range(8, 15):
        assert _sample(controller, i) == 1
    assert _sample(controller, 15) == 2


def test_nonmonotonic_owner_clock_cannot_apply_an_event() -> None:
    controller = _verified()
    assert _sample(controller, 1) == 1
    with pytest.raises(ValueError, match="clock progression"):
        controller.observe(PressureEnvelopeLost(0), now_ns=0)
    assert controller.admission == PressureAdmission(1)
    for i in range(2, 5):
        assert _sample(controller, i) == 1
    assert _sample(controller, 5) == 2


@pytest.mark.parametrize("mode", ["neutral", "unknown", "silent"])
def test_hour_without_qualifying_pressure_holds_limit_and_breaks_old_streak(mode: str) -> None:
    controller = _verified()
    for i in range(1, 5):
        assert _sample(controller, i) == 1
    assert _sample(controller, 5) == 2
    for i in range(6, 10):
        assert _sample(controller, i) == 2
    for i in range(10, 3610):
        if mode == "neutral":
            assert _sample(controller, i, 80) == 2
        elif mode == "unknown":
            assert controller.observe(PressureUnknown(i * NS, i * NS), now_ns=i * NS) == PressureAdmission(2)
        else:
            assert controller.admission == PressureAdmission(2)
    for i in range(3610, 3614):
        assert _sample(controller, i) == 2
    assert _sample(controller, 3614) == 3


def test_shrink_and_owner_restart_leave_existing_occupancy_with_the_caller() -> None:
    controller = _verified(hard_cap=2)
    for i in range(1, 6):
        _sample(controller, i)
    before = controller.admission
    assert before == PressureAdmission(2)
    charges = ("running", "uncertain")
    for i in range(6, 15):
        assert _sample(controller, i, 85) == 2
    assert _sample(controller, 15, 85) == 1 < len(charges)
    assert before == PressureAdmission(len(charges))

    reopened = PressureController(minimum=1, hard_cap=2)
    assert reopened.admission.suspended
    assert reopened.observe(PressureEnvelopeVerified(16 * NS), now_ns=16 * NS) == PressureAdmission(1)
    assert charges == ("running", "uncertain")


def test_boundary_bursts_cannot_increase_admission() -> None:
    controller = _verified()
    for slot, observed in enumerate((2 * NS - 1, 2 * NS, 4 * NS - 1, 4 * NS, 5 * NS), 1):
        assert _sample(controller, slot, observed_ns=observed) == 1
    for slot in range(6, 9):
        assert _sample(controller, slot) == 1
    assert _sample(controller, 9) == 2


def test_captures_spaced_a_second_apart_tolerate_read_and_owner_jitter() -> None:
    controller = _verified()
    # The valid starts are a second apart. One owner observation crosses the
    # nominal slot boundary, even though its neighbor is delivered on time.
    for slot in range(1, 6):
        start = slot * NS + 900_000_000
        observed = start + (50_000_000 if slot % 2 else 20_000_000)
        delivered = observed + (75_000_000 if slot % 2 else 15_000_000)
        assert _sample(controller, slot, started_ns=start, observed_ns=observed,
                       now_ns=delivered) == (2 if slot == 5 else 1)


@pytest.mark.parametrize(
    ("start_offset", "duration", "final_limit"),
    [
        pytest.param(990_000_000, 20_000_000, 2, id="read-crosses-slot-end"),
        pytest.param(NS, 20_000_000, 1, id="start-in-next-slot"),
        pytest.param(10_000_000, NS, 1, id="read-takes-a-full-interval"),
    ],
)
def test_capture_slot_is_checked_at_start_and_duration_is_checked_at_completion(
    start_offset: int, duration: int, final_limit: int,
) -> None:
    controller = _verified()
    for slot in range(1, 6):
        started = slot * NS + start_offset
        observed = started + duration
        assert _sample(controller, slot, started_ns=started, observed_ns=observed,
                       now_ns=observed + 30_000_000) == (final_limit if slot == 5 else 1)


def test_close_capture_starts_break_a_run_even_with_regular_owner_delivery() -> None:
    controller = _verified()
    for slot in range(1, 6):
        started = slot * NS + (NS - 1 if slot == 1 else 0)
        assert _sample(controller, slot, started_ns=started, observed_ns=(slot + 1) * NS - 1,
                       now_ns=(slot + 1) * NS) == 1


def test_progressively_replayed_backlog_does_not_count_as_live_delivery() -> None:
    controller = _verified()
    for slot in range(1, 6):
        delivered = 3 * NS + (slot - 1) * 600_000_000
        assert _sample(controller, slot, now_ns=delivered) == 1
    for slot in range(6, 9):
        assert _sample(controller, slot) == 1
    assert _sample(controller, 9) == 2
