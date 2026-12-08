"""Bounded, synchronous protocol history for one shared-admission lane.

The local owner alone may mutate this state. Registration validation, caller
deadlines, the admission gate, executor evidence and transport cleanup remain
the responsibility of the owner; this module neither performs nor awaits I/O.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum, auto
from typing import cast

from ._coordinator_protocol import (
    MAX_COUNTER,
    ErrorCode,
    Operation,
    ProtocolError,
    Request,
    Result,
    Role,
    WireValue,
    build_request,
    check_response_identity,
)
from ._scheduler import _RetirementProof


_TERMINAL = frozenset({"REJECTED", "CANCELLED", "EXPIRED", "SETTLED"})
_STATUS_RANK = {"ACTIVE": 0, "FENCED": 1, "CLOSED": 2}


@dataclass(frozen=True, slots=True)
class _LaneRow:
    seq: int
    state: str
    wait_ms: int | None = None
    reason: str | None = None
    uncertain: bool = False
    origin: str | None = None

    @classmethod
    def from_fields(cls, fields: Mapping[str, WireValue]) -> _LaneRow:
        # Result has already enforced the exact snapshot schema and types.
        return cls(
            cast(int, fields["seq"]), cast(str, fields["state"]),
            cast(int | None, fields["wait_ms"]), cast(str | None, fields["reason"]),
            cast(bool, fields["uncertain"]), cast(str | None, fields["origin"]),
        )

    def follows(self, old: _LaneRow) -> bool:
        """Allow skipped intermediate states, never a rollback."""
        if self == old:
            return True
        if self.seq != old.seq or self.wait_ms != old.wait_ms:
            return False
        if old.state == "QUEUED":
            return self.state in ("GRANTED", "CANCELLED", "EXPIRED")
        if old.state == "GRANTED":
            return self.state == "SETTLED" or (
                self.state == "GRANTED" and not old.uncertain and self.uncertain
            )
        return False


@dataclass(frozen=True, eq=False, slots=True)
class _LaneAttempt:
    """Opaque owner-issued identity; equality is deliberately object identity."""
    request: Request
    registration_status: str


class _LaneObservation(Enum):
    DISCARDED = auto()      # superseded or duplicate callback
    OBSERVED = auto()       # compatible observation; no execution permission
    AUTHORIZED = auto()     # one-shot grant application, same owner transaction
    TERMINAL_ACK = auto()   # authoritative terminal proof; wait for joined cleanup
    RECONCILE = auto()      # no execution permission; reconcile this lane
    UNAVAILABLE = auto()    # transient RPC outcome; close admission gate


class _LaneHistory:
    """One generation/lane, one prior high-water, one current claim/attempt.

    Construct only after an independently matched fresh REGISTER response;
    this deliberately cannot adopt an incumbent registration. A returned
    AUTHORIZED is valid only in the apply transaction, not a reusable token.
    """

    def __init__(self, registration: Result, lane: int) -> None:
        f = registration.fields
        if (registration.operation != Operation.REGISTER or f["status"] != "ACTIVE"
                or type(lane) is not int or not 1 <= lane <= cast(int, f["lanes"])):
            raise ProtocolError()
        self._identity: dict[str, object] = {
            key: f[key] for key in ("domain_id", "generation", "boot_nonce")
        }
        self._identity["lane"] = lane
        self._slot_id = cast(str, f["slot_id"])
        self._lanes = cast(int, f["lanes"])
        self._prior = _LaneRow(0, "INITIAL")
        self._wait_ms: int | None = None
        self._observed: _LaneRow | None = None
        self._status = "ACTIVE"
        self._failed = False
        self._authorized = False
        self._proof: _RetirementProof | None = None
        self._acquire_issued = False
        self._cancel_issued = False
        self._complete_issued = False
        self._attempt: _LaneAttempt | None = None
        self._applied = False

    @property
    def prior(self) -> _LaneRow:
        return self._prior

    @property
    def observed(self) -> _LaneRow | None:
        return self._observed

    @property
    def sequence(self) -> int | None:
        return None if self._wait_ms is None else self._prior.seq + 1

    @property
    def wait_ms(self) -> int | None:
        return self._wait_ms

    @property
    def proof(self) -> _RetirementProof | None:
        return self._proof

    @property
    def registration_status(self) -> str:
        return self._status

    @property
    def failed(self) -> bool:
        return self._failed

    @property
    def exhausted(self) -> bool:
        return self._prior.seq == MAX_COUNTER or self.sequence == MAX_COUNTER

    @property
    def available(self) -> bool:
        return (self.sequence is None and self._attempt is None and not self._failed
                and self._status == "ACTIVE" and not self.exhausted)

    def allocate(self, wait_ms: int) -> int:
        if not self.available:
            raise ProtocolError()
        seq = self._prior.seq + 1
        # Reuse the wire bounds for immutable acquire parameters.
        build_request(Operation.ACQUIRE, {**self._identity, "seq": seq, "wait_ms": wait_ms})
        self._wait_ms = wait_ms
        return seq

    def record_retirement(self, proof: _RetirementProof) -> None:
        """Seal dispatch with evidence already validated by the executor owner.

        Before authorization only NOT_SUBMITTED is possible. After authorization,
        the caller MUST establish synchronized withdrawal, positive adapter
        evidence or actual backend/whole-generation retirement as appropriate.
        """
        if (self.sequence is None or not isinstance(proof, _RetirementProof)
                or (not self._authorized and proof is not _RetirementProof.NOT_SUBMITTED)
                or (self._proof is not None and self._proof is not proof)):
            raise ProtocolError()
        self._proof = proof

    def note_registration_status(self, status: str) -> None:
        """Apply an independently validated same-incarnation observation.

        Other lanes/lifecycle operations may have learned a fence before this
        lane's reply arrives. Never regress; the owner must propagate the
        high-water to every lane and keep the admission gate closed.
        """
        if status not in _STATUS_RANK:
            raise ProtocolError()
        if _STATUS_RANK[status] > _STATUS_RANK[self._status]:
            self._status = status
        if self._status != "ACTIVE":
            self._seal_if_unapplied()

    def _seal_if_unapplied(self) -> None:
        if self.sequence is not None and not self._authorized:
            self.record_retirement(_RetirementProof.NOT_SUBMITTED)

    def issue(self, operation: Operation) -> _LaneAttempt:
        """Create an immutable attempt; never replace an unjoined attempt."""
        if self._attempt is not None:
            raise ProtocolError()
        seq = self.sequence
        if seq is None:
            if operation != Operation.READ:
                raise ProtocolError()
            # Verify idle terminal high-water, or INITIAL via READ(1).
            seq = self._prior.seq or 1
        elif operation == Operation.ACQUIRE:
            if (self._failed or self._status != "ACTIVE" or self._proof is not None
                    or self._authorized):
                raise ProtocolError()
        elif operation == Operation.CANCEL:
            if self._proof is not _RetirementProof.NOT_SUBMITTED:
                raise ProtocolError()
        elif operation == Operation.COMPLETE:
            if (self._proof is None or self._observed is None
                    or self._observed.state != "GRANTED"):
                raise ProtocolError()
        elif operation != Operation.READ:
            raise ProtocolError()

        fields = {**self._identity, "seq": seq}
        if operation == Operation.ACQUIRE:
            fields["wait_ms"] = self._wait_ms
        if operation == Operation.COMPLETE:
            assert self._proof is not None
            fields["reason"] = self._proof.name
        attempt = _LaneAttempt(build_request(operation, fields), self._status)
        self._attempt = attempt
        self._applied = False
        self._acquire_issued |= operation == Operation.ACQUIRE
        self._cancel_issued |= operation == Operation.CANCEL
        self._complete_issued |= operation == Operation.COMPLETE
        return attempt

    def finish_attempt(self, attempt: _LaneAttempt) -> bool:
        """Owner attests positive cleanup join; return whether claim freed.

        A missing/failed reply does not release an identity. Duplicate or
        superseded cleanup events cannot free a newer claim.
        """
        if self._attempt is not attempt:
            return False
        self._attempt = None
        if not self._applied:
            self._seal_if_unapplied()
        if self._observed is None or self._observed.state not in _TERMINAL:
            return False
        self._prior = self._observed
        self._wait_ms = None
        self._observed = None
        self._authorized = False
        self._proof = None
        self._acquire_issued = False
        self._cancel_issued = False
        self._complete_issued = False
        return True

    def apply(
        self, attempt: _LaneAttempt, result: Result | ErrorCode, *, eligible: bool,
    ) -> _LaneObservation:
        """Apply one current reply; owner samples gate/deadlines in this call.

        Caller must independently join cleanup before finish_attempt. Missing
        replies are reconciled after joining via finish_attempt (no apply); no
        HTTP error is a ledger observation or terminal acknowledgment.
        RECONCILE alone need not freeze other lanes (e.g. local abandonment);
        UNAVAILABLE, failed history or non-ACTIVE status must close the gate.
        """
        if self._attempt is not attempt or self._applied:
            return _LaneObservation.DISCARDED
        self._applied = True
        try:
            if isinstance(result, ErrorCode):
                if result not in (ErrorCode.RATE_LIMITED, ErrorCode.UNAVAILABLE):
                    raise ProtocolError()
                self._seal_if_unapplied()
                return _LaneObservation.UNAVAILABLE
            return self._apply_result(attempt, result, eligible)
        except ProtocolError:
            self._failed = True
            self._seal_if_unapplied()
            raise

    def _apply_result(
        self, attempt: _LaneAttempt, result: Result, eligible: bool,
    ) -> _LaneObservation:
        check_response_identity(attempt.request, result, role=Role.SLOT,
                                slot_id=self._slot_id, lanes=self._lanes)
        f = result.fields
        status = cast(str, f["registration_status"])
        if _STATUS_RANK[status] < _STATUS_RANK[attempt.registration_status]:
            # This is not a superseded response from an old attempt. The
            # current request was issued after observing the higher status.
            raise ProtocolError()
        self.note_registration_status(status)
        row = _LaneRow.from_fields(f)
        if self.sequence is None:
            if self._prior.seq == 0:
                if row.state != "UNSEEN_NEXT" or self._unseen_prior(f) != self._prior:
                    raise ProtocolError()
            elif row != self._prior:
                raise ProtocolError()
            return self._observed_disposition()
        if not eligible:
            self._seal_if_unapplied()
        if row.state == "UNSEEN_NEXT":
            if self._observed is not None or self._unseen_prior(f) != self._prior:
                raise ProtocolError()
            return self._observed_disposition()
        if row.reason == "SEALED_UNSEEN":
            if not self._cancel_issued:
                raise ProtocolError()
        elif not self._acquire_issued or row.wait_ms != self._wait_ms:
            raise ProtocolError()
        if row.reason == "CLIENT_CANCELLED" and not self._cancel_issued:
            raise ProtocolError()
        if self._observed is not None and not row.follows(self._observed):
            raise ProtocolError()
        if row.state == "SETTLED":
            # Do not accept unexpected administrative containment as proof.
            # A future explicit admin-recovery reconciliation path would
            # need independently established local evidence.
            if (row.origin != "CLIENT" or self._proof is None
                    or row.reason != self._proof.name or not self._complete_issued
                    or self._observed is None or self._observed.state != "GRANTED"):
                raise ProtocolError()
        elif row.state in _TERMINAL:
            if self._authorized or self._proof not in (None, _RetirementProof.NOT_SUBMITTED):
                raise ProtocolError()
            self.record_retirement(_RetirementProof.NOT_SUBMITTED)
        self._observed = row
        if row.state in _TERMINAL:
            return _LaneObservation.TERMINAL_ACK
        if row.state == "GRANTED" and not self._authorized:
            if (eligible and self._status == "ACTIVE" and not self._failed
                    and self._proof is None):
                self._authorized = True
                return _LaneObservation.AUTHORIZED
            self._seal_if_unapplied()
            return _LaneObservation.RECONCILE
        return self._observed_disposition()

    @staticmethod
    def _unseen_prior(fields: Mapping[str, WireValue]) -> _LaneRow:
        return _LaneRow.from_fields(cast(Mapping[str, WireValue], fields["prior"]))

    def _observed_disposition(self) -> _LaneObservation:
        if self._failed or self._status != "ACTIVE" or self._proof is not None:
            return _LaneObservation.RECONCILE
        return _LaneObservation.OBSERVED
