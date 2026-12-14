"""Private authenticated admission; no owner reservations or ledger access.

Framing is not authentication. Only after authentication, fixed role/routing,
request schema and configured scope checks may a request consume a token from
its provisioned principal's listener bucket. The owner must separately check
incarnation, ledger state, deadlines and command admission before execution.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from threading import Lock
from time import monotonic_ns
from types import MappingProxyType
from typing import TYPE_CHECKING

from ._coordinator_config import CoordinatorConfig, hostname_part
from ._coordinator_files import Principal, PrincipalRegistry
from ._coordinator_http import FramedRequest
from ._coordinator_protocol import (
    ROUTES,
    ErrorCode,
    Listener,
    Operation,
    Request,
    Role,
    WireError,
    authorize_route,
    check_request_scope,
    parse_request,
)
from .errors import ConfigurationError

if TYPE_CHECKING:
    from ._coordinator_trace import CoordinatorTrace

_NS = 1_000_000_000
_MAX_CLOCK_NS = 2**63 - 1


@dataclass(frozen=True, slots=True)
class AuthenticatedRequest:
    """An immutable schema-validated, scoped and rate-admitted request.

    The principal, never the request's supplied labels, determines the slot and
    project identity of slot operations. Admin targets remain explicit request
    fields. This envelope does not establish owner admission or a ledger reply.
    """

    principal: Principal
    request: Request
    listener: Listener
    # Private timing only: absent for direct synthetic envelopes or trace off.
    framed_receipt_ns: int | None = None


@dataclass(slots=True)
class _Bucket:
    rate: int
    burst: int
    # One token is _NS integer units. This preserves fractional replenishment
    # without floating-point drift or rounding at a request boundary.
    credit: int
    last_ns: int | None = None

    def consume(self, now: int) -> bool:
        if self.last_ns is not None:
            self.credit = min(self.burst * _NS, self.credit + (now - self.last_ns) * self.rate)
        self.last_ns = now
        if self.credit < _NS:
            return False
        self.credit -= _NS
        return True


class DispatchAdmission:
    """Fixed registry/config binding and independent per-class token buckets.

    A single instance is shared by the listener handlers for the process. No
    runtime enrollment or new bucket keys; only validated commands contend on
    the short rate-accounting lock, which also orders monotonic clock samples.
    """

    def __init__(
        self, config: CoordinatorConfig, registry: PrincipalRegistry, *,
        clock_ns: Callable[[], int] = monotonic_ns,
        trace: CoordinatorTrace | None = None,
    ) -> None:
        if type(config) is not CoordinatorConfig or type(registry) is not PrincipalRegistry:
            raise ConfigurationError("Invalid dispatch enrollment")
        admin = Principal(config.admin.id)
        slots = {
            slot.id: (Principal(slot.id, project.id, slot.id), slot.lanes)
            for project in config.projects for slot in project.slots
        }
        expected = {admin, *(principal for principal, _ in slots.values())}
        # The registry has already been loaded and verified by the protected
        # credential loader. Inspect only its principal bindings, not tokens.
        # An incomplete or mismatched registry is a startup configuration fault.
        if (len(registry._entries) != len(expected)
                or {principal for principal, _ in registry._entries} != expected):
            raise ConfigurationError("Invalid dispatch enrollment")
        self._registry = registry
        self._domain_id = config.domain_id
        self._dns_slot_id = config.dns_slot_id
        self._slots = MappingProxyType(slots)
        self._authorities = MappingProxyType({
            Listener.ACQUIRE: frozenset(config.transport.acquire_authorities),
            Listener.OBSERVE: frozenset(config.transport.observe_authorities),
            Listener.SETTLEMENT: frozenset(config.transport.settlement_authorities),
        })
        buckets = {
            (principal, listener): _Bucket(10 * lanes, 2 * lanes, 2 * lanes * _NS)
            for principal, lanes in slots.values() for listener in Listener
        }
        for listener in (Listener.OBSERVE, Listener.SETTLEMENT):
            buckets[admin, listener] = _Bucket(4, 8, 8 * _NS)
        self._buckets = MappingProxyType(buckets)
        self._trace = trace
        self._clock_ns = clock_ns
        self._last_ns: int | None = None
        self._lock = Lock()

    def _check_scope(self, principal: Principal, request: Request) -> None:
        role = Role.ADMIN if principal.is_admin else Role.SLOT
        lanes = None if principal.slot_id is None else self._slots[principal.slot_id][1]
        check_request_scope(
            request, role=role, domain_id=self._domain_id,
            slot_id=principal.slot_id, lanes=lanes,
        )
        if role == Role.ADMIN and request.operation in (
            Operation.STATUS, Operation.FENCE, Operation.RECOVER,
        ):
            target = request.fields["slot_id"]
            if target is None and request.operation == Operation.STATUS:
                return  # Aggregate status was checked by the schema/scope adapter.
            if type(target) is not str or target not in self._slots:
                raise WireError(ErrorCode.DENIED)
            if request.operation == Operation.RECOVER:
                lanes = self._slots[target][1]
                charged = request.fields["charged"]
                # Already recursively validated by the schema adapter; enforce
                # the target enrollment's narrower lane bound, if any.
                if not isinstance(charged, tuple):
                    raise WireError()
                for entry in charged:
                    if not isinstance(entry, Mapping):
                        raise WireError()
                    lane = entry["lane"]
                    if type(lane) is not int or not 1 <= lane <= lanes:
                        raise WireError()

    def _take_token(self, principal: Principal, listener: Listener) -> None:
        with self._lock:
            try:
                now = self._clock_ns()
            except Exception:
                now = -1
            # Fail closed without changing bucket credit or timestamps on bad
            # clock samples. Sample while holding the lock to prevent races.
            if (type(now) is not int or not 0 <= now <= _MAX_CLOCK_NS
                    or (self._last_ns is not None and now < self._last_ns)):
                raise WireError(ErrorCode.UNAVAILABLE)
            self._last_ns = now
            if not self._buckets[principal, listener].consume(now):
                raise WireError(ErrorCode.RATE_LIMITED)

    def admit(self, listener: Listener, framed: FramedRequest) -> AuthenticatedRequest:
        """Authorize one framed RPC and charge its process-local rate bucket."""
        receipt_ns = self._trace.sample_ns() if self._trace is not None else None
        if type(framed) is not FramedRequest:
            raise WireError()
        if (type(listener) is not Listener or type(framed.operation) is not Operation
                or ROUTES[framed.operation].listener != listener):
            raise WireError(ErrorCode.UNKNOWN_OPERATION)
        if type(framed.authority) is not str or framed.authority not in self._authorities[listener]:
            raise WireError()
        principal = self._registry.authenticate(framed.authorization)
        if principal is None:
            raise WireError(ErrorCode.UNAUTHENTICATED)
        if self._dns_slot_id is not None and (
            (hostname_part(framed.authority) is not None) != (principal.slot_id == self._dns_slot_id)
        ):
            raise WireError(ErrorCode.DENIED)
        authorize_route(framed.operation, Role.ADMIN if principal.is_admin else Role.SLOT)
        request = parse_request(framed.operation, framed.body)
        self._check_scope(principal, request)
        self._take_token(principal, listener)
        return AuthenticatedRequest(principal, request, listener, receipt_ns)
