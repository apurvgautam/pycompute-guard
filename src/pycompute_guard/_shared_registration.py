"""Private, synchronous registration bookkeeping for the shared guard owner.

No I/O, timers, execution authority, or independent lifecycle task. The owner
supplies one fresh incarnation nonce, maps authenticated transport outcomes
to replies (None for uncertainty), and joins each physical attempt separately.
Registration alone cannot authorize admission or prove lane history consistent.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import cast

from ._coordinator_config import validate_domain_id, validate_id
from ._coordinator_protocol import (
    MAX_COUNTER,
    ErrorCode,
    Operation,
    ProtocolError,
    Request,
    Result,
    Role,
    build_request,
    check_response_identity,
)


@dataclass(frozen=True, slots=True)
class RegistrationIdentity:
    domain_id: str
    project_id: str
    slot_id: str
    generation: int
    boot_nonce: str = field(repr=False)
    lanes: int


class RegistrationClosure(StrEnum):
    UNRESOLVED = "UNRESOLVED"
    NEVER_ENROLLED = "NEVER_ENROLLED"
    CLOSED = "CLOSED"


class RegistrationLifecycle:
    """One incarnation; callers must serialize every method on the owner.

    The predecessor and nonce are immutable after the first status observation
    and no subsequent status may replace them. A lost REGISTER requires status
    reconciliation and, if it still shows the exact predecessor, an identical
    CAS retry even during shutdown: that observation cannot exclude a delayed
    REGISTER commit. Never create a fresh generation to escape ambiguity.

    The owner is responsible for scheduling bounded attempts/backoff, checking
    the local pool and every lane before admission, and permanently stopping
    submissions and proving all lane sequences settled before attest_close().
    It must separately join any other owned work before guard shutdown.
    """

    def __init__(
        self, *, domain_id: str, project_id: str, slot_id: str, boot_nonce: str,
    ) -> None:
        self._domain = validate_domain_id(domain_id)
        self._project = validate_id(project_id)
        self._slot = validate_id(slot_id)
        self._nonce = validate_domain_id(boot_nonce)
        self._predecessor: Result | None = None
        self._register: Request | None = None
        self._may_be_registered = False
        self._prior_register_uncertain = False
        self._identity: RegistrationIdentity | None = None
        self._attempt: Request | None = None
        self._applied = False
        self._cleanup_poisoned = False
        self._status_invalidated = False
        self._check_status = True
        self._active = False
        self._fenced = False
        self._closing = False
        self._proved_close = False
        self._close_ack = False
        self._failed = False
        self._closure = RegistrationClosure.UNRESOLVED

    @property
    def identity(self) -> RegistrationIdentity | None:
        """Only this process's confirmed generation, never an adopted one."""
        return self._identity

    @property
    def registration_active(self) -> bool:
        """Registration compatibility only, not an admission decision."""
        return self._active and self._attempt is None and not self._closing and not self._failed

    @property
    def closing(self) -> bool:
        return self._closing

    @property
    def failed(self) -> bool:
        """Permanent incompatibility or unconfirmed physical cleanup."""
        return self._failed

    @property
    def closure(self) -> RegistrationClosure:
        return self._closure

    def begin_close(self) -> None:
        self._closing = True
        self._active = False
        self._update_closure()

    def attest_close(self, *, submissions_stopped: bool, lanes_settled: bool) -> None:
        """Only positive proof of permanent local stop and terminal lanes counts.

        The sole owner must ensure the proof remains true; bools describe that
        external proof, not state inferred by this registration helper.
        """
        if self._closing and submissions_stopped is True and lanes_settled is True:
            self._proved_close = True
            self._update_closure()

    def require_status(self) -> None:
        """Invalidate registration readiness pending a current status check."""
        self._active = False
        self._check_status = True
        if self._attempt is not None and not self._applied:
            self._status_invalidated = True

    def _update_closure(self) -> None:
        if (not self._closing or not self._proved_close or self._attempt is not None
                or self._closure != RegistrationClosure.UNRESOLVED):
            return
        if self._close_ack:
            self._closure = RegistrationClosure.CLOSED
        elif not self._may_be_registered and self._identity is None:
            # No possible REGISTER commit for this process. This is NOT a claim
            # that the slot is free, or that some other incarnation is closed.
            self._closure = RegistrationClosure.NEVER_ENROLLED

    def _fail(self) -> None:
        self._failed = True
        self.begin_close()

    def next_request(self) -> Request | None:
        """Reserve at most one logical and physical lifecycle operation.

        Request object identity correlates the attempt; every retry freshly
        copies the same immutable fields, rather than reusing its event token.
        Calling this method treats REGISTER as potentially sent immediately.
        """
        if (self._attempt is not None or self._failed
                or self._closure != RegistrationClosure.UNRESOLVED):
            return None
        identity = self._identity
        if identity is not None and self._closing and self._proved_close:
            request = build_request(Operation.CLOSE, {
                "domain_id": self._domain, "generation": identity.generation,
                "boot_nonce": self._nonce,
            })
        elif self._closing and not self._may_be_registered:
            return None
        elif self._check_status:
            request = build_request(Operation.REGISTRATION_STATUS, {"domain_id": self._domain})
        elif identity is None and self._register is not None:
            request = build_request(Operation.REGISTER, self._register.fields)
            self._prior_register_uncertain = self._may_be_registered
            self._may_be_registered = True
        else:
            return None
        self._attempt = request
        self._applied = False
        self._status_invalidated = False
        return request

    def apply(self, request: Request, reply: Result | ErrorCode | None) -> None:
        """Apply only the current attempt's first logical outcome.

        A timeout, cancellation or unvalidated reply is None; this never
        releases a reservation or demonstrates anything about durable state.
        Authenticated validated ErrorCode replies are not registration receipts.
        """
        if request is not self._attempt or self._applied or self._cleanup_poisoned:
            return
        self._applied = True
        if not isinstance(reply, Result):
            self._active = False
            if request.operation == Operation.REGISTER:
                self._check_status = True
                if isinstance(reply, ErrorCode) and reply != ErrorCode.UNAVAILABLE:
                    # Authenticated, validated non-503 errors cannot mutate
                    # this request. They do not resolve any earlier ambiguity.
                    self._may_be_registered = self._prior_register_uncertain
            elif request.operation == Operation.REGISTRATION_STATUS:
                self._check_status = True
            # Without a prior independently established absence, even a
            # rejection does not resolve a potentially committed REGISTER.
            if reply not in (None, ErrorCode.UNAVAILABLE, ErrorCode.RATE_LIMITED):
                self._fail()
            return
        predecessor = self._predecessor
        try:
            check_response_identity(
                request, reply, role=Role.SLOT, slot_id=self._slot,
                project_id=self._project,
                lanes=None if predecessor is None else cast(int, predecessor.fields["lanes"]),
            )
        except ProtocolError:
            self._fail()
            return
        if request.operation == Operation.CLOSE:
            # Constructed only after the irreversible local proof. The wire
            # schema and identity check require current generation/nonce CLOSED.
            self._close_ack = True
        elif request.operation == Operation.REGISTER:
            self._install(reply)
        elif self._identity is not None:
            fields = reply.fields
            if (fields["generation"] != self._identity.generation
                    or fields["boot_nonce"] != self._nonce):
                self._fail()
            else:
                self._observe_own(reply)
        elif predecessor is None:
            self._observe_predecessor(reply)
        elif self._may_be_registered:
            fields = reply.fields
            if fields == predecessor.fields:
                # A delayed request may still commit. Exact retry, never
                # conclude never-enrolled from this observation.
                self._check_status = False
            elif (fields["generation"] == cast(int, predecessor.fields["generation"]) + 1
                    and fields["boot_nonce"] == self._nonce):
                self._install(reply)
            else:
                self._fail()
        else:
            # Before issuing REGISTER the original predecessor is immutable.
            if reply.fields != predecessor.fields:
                self._fail()
            else:
                self._check_status = False
        if self._status_invalidated:
            # Still record compatible identity/history, but an invalidation
            # after this attempt started requires a fresh observation.
            self._active = False
            self._check_status = True

    def joined(self, request: Request, *, cleanup_joined: bool) -> None:
        """Release only the matching physical reservation after logical apply.

        Unconfirmed cleanup poisons the reservation indefinitely. A duplicate
        or superseded callback cannot free a new attempt or change history.
        """
        if request is not self._attempt or self._cleanup_poisoned:
            return
        if cleanup_joined is not True:
            self._cleanup_poisoned = True
            self._fail()
            return
        if not self._applied:
            self.apply(request, None)
        self._attempt = None
        self._update_closure()

    def _observe_predecessor(self, reply: Result) -> None:
        fields = reply.fields
        if (fields["status"] not in ("NEVER", "CLOSED")
                or fields["generation"] == MAX_COUNTER or fields["boot_nonce"] == self._nonce):
            self._fail()
            return
        self._predecessor = reply
        self._register = build_request(Operation.REGISTER, {
            "domain_id": self._domain, "expected_generation": fields["generation"],
            "boot_nonce": self._nonce,
        })
        self._check_status = False

    def _install(self, reply: Result) -> None:
        fields = reply.fields
        self._identity = RegistrationIdentity(
            self._domain, self._project, self._slot, cast(int, fields["generation"]),
            self._nonce, cast(int, fields["lanes"]),
        )
        self._observe_own(reply)

    def _observe_own(self, reply: Result) -> None:
        self._check_status = False
        status = reply.fields["status"]
        if status == "ACTIVE":
            if self._fenced:
                self._fail()  # FENCE cannot regress to ACTIVE in this generation.
            else:
                self._active = not self._closing and not self._failed
        elif status == "FENCED":
            self._fenced = True
            self.begin_close()
        else:
            # An unexplained CLOSED is not our CLOSE acknowledgement.
            # Retain identity; external containment/recovery may be required.
            self._fail()
