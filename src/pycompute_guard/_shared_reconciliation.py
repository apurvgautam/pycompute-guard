"""Private, synchronous shared admission reconciliation gate.

The guard's asyncio owner alone mutates this state. It counts attestations,
not RPC attempts, ledger rows, or claims; the session remains responsible
for checking identity/history, local handoff and retirement evidence, and
positive transport cleanup. No observations here authorize a dispatch,
release a claim, perform I/O, or schedule a retry.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto


class _GateState(Enum):
    STARTING = auto()
    OPEN = auto()
    RECOVERING = auto()
    STOPPED = auto()


@dataclass(slots=True)
class _LaneEvidence:
    marker: object | None = None
    confirmed: bool = False


class _ReconciliationGate:
    """One incarnation's admission gate and bounded recovery evidence.

    One registration bit, one current opaque epoch and one evidence slot per
    provisioned lane (including idle lanes). Old epochs/markers are never
    retained here. The owner snapshots tokens at attempt issuance, not at
    response receipt, and supplies them only after current matched history
    application and positive physical join. Attempt matching and scheduling
    (including the separate aggregate RPC bound) stay with the session.
    """

    def __init__(self, lanes: int) -> None:
        if type(lanes) is not int or not 1 <= lanes <= 64:
            raise ValueError("Invalid provisioned lane count")
        self._state = _GateState.STARTING
        self._epoch: object | None = None
        self._registration_confirmed = False
        self._evidence = [_LaneEvidence() for _ in range(lanes)]

    @property
    def state(self) -> _GateState:
        return self._state

    @property
    def is_open(self) -> bool:
        return self._state is _GateState.OPEN

    @property
    def epoch(self) -> object | None:
        """Current recovery epoch; absent outside RECOVERING."""
        return self._epoch

    @property
    def registration_pending(self) -> bool:
        return self._state is _GateState.RECOVERING and not self._registration_confirmed

    @property
    def pending_lanes(self) -> tuple[int, ...]:
        """Bounded ordered snapshot, not a queue of work or reservations."""
        if self._state is not _GateState.RECOVERING:
            return ()
        return tuple(i for i, lane in enumerate(self._evidence, 1) if not lane.confirmed)

    def open_after_startup(self, *, verified: bool) -> bool:
        """Owner attests verified fresh registration, startup and usable pool.

        This one-shot entry cannot bypass reconciliation after an observed
        outage, nor reopen a permanently stopped incarnation.
        """
        if self._state is not _GateState.STARTING or verified is not True:
            return False
        self._state = _GateState.OPEN
        return True

    def _reset_evidence(self) -> None:
        self._registration_confirmed = False
        for lane in self._evidence:
            lane.confirmed = False
            lane.marker = object() if self._epoch is not None else None

    def observe_uncertainty(self) -> object | None:
        """Close admissions and invalidate the entire prior observation scan.

        Call for each new owner-observed uncertainty, even during recovery.
        The surrounding owner also disarms/withdraws unresolved work as
        required; the gate does not make or replay any workload decisions.
        Permanent stop is absorbing.
        """
        if self._state is _GateState.STOPPED:
            return None
        self._state = _GateState.RECOVERING
        self._epoch = object()
        self._reset_evidence()
        return self._epoch

    def stop(self) -> None:
        """Irreversible stop (close, fence, inconsistency, exhaustion, failure)."""
        self._state = _GateState.STOPPED
        self._epoch = None
        self._reset_evidence()

    def _lane(self, lane: int) -> _LaneEvidence:
        if type(lane) is not int or not 1 <= lane <= len(self._evidence):
            raise ValueError("Invalid lane")
        return self._evidence[lane - 1]

    def lane_marker(self, lane: int) -> object | None:
        """Capture alongside epoch when issuing the current lane attempt."""
        return self._lane(lane).marker

    def invalidate_lane(self, lane: int) -> None:
        """Discard just this lane's evidence if its local state changes.

        For example, a still-running, charged grant can retire during a
        scan and need terminal acknowledgement instead. Invalidate before
        an obsolete observation could attest the new state. Evidence on
        other lanes is unaffected; a new transport uncertainty instead
        requires observe_uncertainty().
        """
        evidence = self._lane(lane)
        if self._state is _GateState.RECOVERING:
            evidence.marker = object()
            evidence.confirmed = False

    def _current(self, epoch: object | None) -> bool:
        return self._state is _GateState.RECOVERING and epoch is self._epoch

    def confirm_registration(
        self, epoch: object | None, *, compatible: bool, cleanup_joined: bool,
    ) -> bool:
        """Record current authenticated ACTIVE same-incarnation status.

        A missing or unjoined observation is not evidence; incompatible
        authority, a permanent fence or poisoned cleanup must stop the gate
        via the owner, not be treated as retryable missing evidence.
        """
        if not self._current(epoch):
            return False
        if compatible is not True or cleanup_joined is not True:
            self._registration_confirmed = False
            return False
        self._registration_confirmed = True
        return True

    def confirm_lane(
        self, epoch: object | None, lane: int, marker: object | None, *,
        compatible: bool, cleanup_joined: bool, resolved: bool,
    ) -> bool:
        """Record current authoritative compatible history, joined cleanup.

        The session must separately attest that the current local ownership
        is reconciled: idle history verified, a retired/disarmed claim
        terminal-acknowledged and joined, or irrevocably handed-off work
        still backed by its matching charged GRANTED state. In particular
        mere UNSEEN_NEXT, QUEUED, or GRANTED observation does not resolve a
        disarmed claim; caller completion does not resolve retired work.
        """
        evidence = self._lane(lane)
        if not self._current(epoch) or marker is not evidence.marker:
            return False
        if compatible is not True or cleanup_joined is not True or resolved is not True:
            evidence.confirmed = False
            return False
        evidence.confirmed = True
        return True

    def try_reopen(self, epoch: object | None, *, pool_usable: bool) -> bool:
        """Owner samples local generation usability at the reopening transaction.

        Neither the last lane attestation nor registration automatically
        reopens admissions. The owner must first apply all preceding state
        changes/invalidation and then attest a usable current local pool.
        """
        if (not self._current(epoch) or pool_usable is not True
                or not self._registration_confirmed
                or not all(lane.confirmed for lane in self._evidence)):
            return False
        self._state = _GateState.OPEN
        self._epoch = None
        self._reset_evidence()
        return True
