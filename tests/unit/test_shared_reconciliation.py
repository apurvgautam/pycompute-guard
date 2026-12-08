"""Pure owner gate: no I/O, clocks, transport/task ownership or sleeps."""
from __future__ import annotations

import pytest

from pycompute_guard._shared_reconciliation import _GateState, _ReconciliationGate


def started(lanes: int = 3) -> _ReconciliationGate:
    gate = _ReconciliationGate(lanes)
    assert gate.open_after_startup(verified=True)
    return gate


def attest_registration(gate: _ReconciliationGate, epoch: object | None) -> bool:
    return gate.confirm_registration(epoch, compatible=True, cleanup_joined=True)


def attest_lane(
    gate: _ReconciliationGate, epoch: object | None, lane: int, marker: object | None,
) -> bool:
    return gate.confirm_lane(epoch, lane, marker, compatible=True,
                             cleanup_joined=True, resolved=True)


def attest_all(gate: _ReconciliationGate, epoch: object | None) -> None:
    assert attest_registration(gate, epoch)
    for lane in gate.pending_lanes:
        assert attest_lane(gate, epoch, lane, gate.lane_marker(lane))


def test_starting_is_closed_and_verified_startup_is_one_shot() -> None:
    gate = _ReconciliationGate(3)
    assert gate.state is _GateState.STARTING and not gate.is_open
    assert gate.epoch is None and gate.pending_lanes == ()
    assert not gate.registration_pending
    assert not gate.open_after_startup(verified=False)
    assert not gate.try_reopen(None, pool_usable=True)
    assert gate.open_after_startup(verified=True)
    assert gate.state is _GateState.OPEN and gate.is_open
    assert not gate.open_after_startup(verified=True)
    assert not gate.try_reopen(None, pool_usable=True)


@pytest.mark.parametrize("lanes", [0, -1, 65, True, 1.0])
def test_reject_invalid_provisioned_count(lanes: int) -> None:
    with pytest.raises(ValueError):
        _ReconciliationGate(lanes)


@pytest.mark.parametrize("lane", [0, -1, 4, True, 1.0])
def test_invalid_lane_cannot_attest_or_invalidate(lane: int) -> None:
    gate = started()
    epoch = gate.observe_uncertainty()
    with pytest.raises(ValueError):
        gate.lane_marker(lane)
    with pytest.raises(ValueError):
        gate.invalidate_lane(lane)
    with pytest.raises(ValueError):
        attest_lane(gate, epoch, lane, None)
    assert gate.pending_lanes == (1, 2, 3)


def test_every_provisioned_lane_including_idle_and_registration_required() -> None:
    gate = started(64)
    epoch = gate.observe_uncertainty()
    assert epoch is not None and gate.epoch is epoch
    assert gate.state is _GateState.RECOVERING and not gate.is_open
    assert gate.pending_lanes == tuple(range(1, 65))
    assert gate.registration_pending
    assert not gate.open_after_startup(verified=True)
    # Only a few lanes might have claims, but no idle lane may be omitted.
    for lane in range(1, 64):
        marker = gate.lane_marker(lane)
        assert marker is not None
        assert attest_lane(gate, epoch, lane, marker)
        assert not gate.try_reopen(epoch, pool_usable=True)
    assert gate.pending_lanes == (64,)
    assert attest_registration(gate, epoch)
    assert not gate.registration_pending
    assert not gate.try_reopen(epoch, pool_usable=True)
    assert attest_lane(gate, epoch, 64, gate.lane_marker(64))
    assert gate.pending_lanes == ()
    assert not gate.is_open  # Never auto-open on last observation.
    assert not gate.try_reopen(epoch, pool_usable=False)
    assert gate.try_reopen(epoch, pool_usable=True)
    assert gate.is_open and gate.epoch is None
    assert not attest_registration(gate, epoch)
    assert not gate.try_reopen(epoch, pool_usable=True)


@pytest.mark.parametrize("compatible,joined", [(False, True), (True, False), (False, False)])
def test_registration_requires_compatible_authority_and_join(compatible: bool, joined: bool) -> None:
    gate = started(1)
    epoch = gate.observe_uncertainty()
    assert attest_lane(gate, epoch, 1, gate.lane_marker(1))
    assert not gate.confirm_registration(epoch, compatible=compatible, cleanup_joined=joined)
    assert gate.registration_pending
    assert not gate.try_reopen(epoch, pool_usable=True)
    assert attest_registration(gate, epoch)
    assert gate.try_reopen(epoch, pool_usable=True)


@pytest.mark.parametrize("compatible,joined,resolved", [
    (False, True, True), (True, False, True), (True, True, False),
])
def test_lane_requires_compatible_authority_join_and_local_resolution(
    compatible: bool, joined: bool, resolved: bool,
) -> None:
    gate = started(1)
    epoch = gate.observe_uncertainty()
    assert attest_registration(gate, epoch)
    marker = gate.lane_marker(1)
    assert not gate.confirm_lane(epoch, 1, marker, compatible=compatible,
                                 cleanup_joined=joined, resolved=resolved)
    assert gate.pending_lanes == (1,)
    assert not gate.try_reopen(epoch, pool_usable=True)
    assert attest_lane(gate, epoch, 1, marker)
    assert gate.try_reopen(epoch, pool_usable=True)


def test_each_new_uncertainty_discards_entire_scan_and_stale_epochs() -> None:
    gate = started(64)
    # A fixed allocation even when epochs churn; no retained scan history.
    evidence_slots = tuple(id(slot) for slot in gate._evidence)
    for _ in range(100):
        old_epoch = gate.observe_uncertainty()
        attest_all(gate, old_epoch)
        old_marker = gate.lane_marker(64)
        epoch = gate.observe_uncertainty()
        assert epoch is not None and epoch is not old_epoch
        assert gate.registration_pending
        assert gate.pending_lanes == tuple(range(1, 65))
        assert not attest_registration(gate, old_epoch)
        assert not attest_lane(gate, old_epoch, 64, old_marker)
        assert not attest_lane(gate, epoch, 64, old_marker)
        assert not gate.try_reopen(old_epoch, pool_usable=True)
        assert not gate.try_reopen(epoch, pool_usable=True)
        attest_all(gate, epoch)
        assert not gate.try_reopen(old_epoch, pool_usable=True)
        assert gate.try_reopen(epoch, pool_usable=True)
        assert tuple(id(slot) for slot in gate._evidence) == evidence_slots


def test_lane_state_change_invalidates_only_its_evidence_and_marker() -> None:
    gate = started()
    epoch = gate.observe_uncertainty()
    attest_all(gate, epoch)
    old_marker = gate.lane_marker(2)
    unchanged = gate.lane_marker(3)
    # Running charged work retires before reopening; its old matching
    # GRANTED observation cannot resolve now-terminal local ownership.
    gate.invalidate_lane(2)
    assert gate.epoch is epoch
    assert not gate.registration_pending
    assert gate.pending_lanes == (2,)
    assert gate.lane_marker(3) is unchanged
    assert gate.lane_marker(2) is not old_marker
    assert not attest_lane(gate, epoch, 2, old_marker)
    assert not gate.try_reopen(epoch, pool_usable=True)
    assert not gate.confirm_lane(epoch, 2, gate.lane_marker(2), compatible=True,
                                 cleanup_joined=True, resolved=False)
    assert not gate.try_reopen(epoch, pool_usable=True)
    # Only the fresh authoritative terminal acknowledgement with join
    # and the owner's independent resolution proof can attest the lane.
    assert attest_lane(gate, epoch, 2, gate.lane_marker(2))
    assert gate.try_reopen(epoch, pool_usable=True)



def test_failed_current_attestation_clears_previous_confirmation() -> None:
    gate = started()
    epoch = gate.observe_uncertainty()
    attest_all(gate, epoch)
    marker = gate.lane_marker(1)
    # Failed current proof is never silently masked by a previous success.
    assert not gate.confirm_registration(epoch, compatible=False, cleanup_joined=True)
    assert not gate.confirm_lane(epoch, 1, marker, compatible=True,
                                 cleanup_joined=True, resolved=False)
    assert gate.registration_pending and gate.pending_lanes == (1,)
    assert not gate.try_reopen(epoch, pool_usable=True)
    assert attest_registration(gate, epoch)
    assert attest_lane(gate, epoch, 1, marker)
    assert gate.try_reopen(epoch, pool_usable=True)


def test_stale_negative_attestation_cannot_erase_new_evidence() -> None:
    gate = started()
    old = gate.observe_uncertainty()
    old_marker = gate.lane_marker(2)
    epoch = gate.observe_uncertainty()
    attest_all(gate, epoch)
    assert not gate.confirm_registration(old, compatible=False, cleanup_joined=False)
    assert not gate.confirm_lane(old, 2, old_marker, compatible=False,
                                 cleanup_joined=False, resolved=False)
    assert not gate.confirm_lane(epoch, 2, old_marker, compatible=False,
                                 cleanup_joined=False, resolved=False)
    assert not gate.registration_pending and gate.pending_lanes == ()
    assert gate.try_reopen(epoch, pool_usable=True)


def test_marker_cannot_transfer_from_other_lane_or_incarnation() -> None:
    gate = started()
    other = started()
    epoch = gate.observe_uncertainty()
    other_epoch = other.observe_uncertainty()
    assert epoch is not other_epoch
    assert not attest_registration(gate, other_epoch)
    assert not attest_lane(gate, epoch, 1, other.lane_marker(1))
    assert not attest_lane(gate, epoch, 1, gate.lane_marker(2))
    assert not attest_lane(gate, None, 1, gate.lane_marker(1))
    assert not attest_lane(gate, epoch, 1, None)
    assert gate.pending_lanes == (1, 2, 3)


@pytest.mark.parametrize("state", [_GateState.STARTING, _GateState.OPEN, _GateState.RECOVERING])
def test_permanent_stop_absorbs_all_reopening_paths(state: _GateState) -> None:
    gate = _ReconciliationGate(1)
    if state is not _GateState.STARTING:
        assert gate.open_after_startup(verified=True)
    if state is _GateState.RECOVERING:
        gate.observe_uncertainty()
        attest_all(gate, gate.epoch)
    saved_epoch = gate.epoch
    saved_marker = gate.lane_marker(1)
    gate.stop()
    for _ in range(100):
        assert gate.state is _GateState.STOPPED and not gate.is_open
        assert gate.epoch is None and gate.pending_lanes == ()
        assert gate.lane_marker(1) is None and not gate.registration_pending
        assert gate.observe_uncertainty() is None
        assert not gate.open_after_startup(verified=True)
        assert not attest_registration(gate, saved_epoch)
        assert not attest_lane(gate, saved_epoch, 1, saved_marker)
        assert not gate.try_reopen(saved_epoch, pool_usable=True)
        gate.invalidate_lane(1)
        gate.stop()


def test_uncertain_startup_cannot_bypass_recovery() -> None:
    gate = _ReconciliationGate(1)
    epoch = gate.observe_uncertainty()
    assert not gate.open_after_startup(verified=True)
    assert not gate.try_reopen(epoch, pool_usable=True)
    attest_all(gate, epoch)
    assert gate.try_reopen(epoch, pool_usable=True)
