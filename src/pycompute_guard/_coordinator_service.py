"""Private coordinator lifecycle; no public entry point or implicit bootstrap.

The thread invoking run_coordinator_service owns the writer for the entire
service. Stop/ready are local lifecycle signals, not ledger observations.
A successful return proves only controlled service cleanup, not retirement
of the work represented by any residual durable grants.
"""
from __future__ import annotations

from collections.abc import Callable
from contextlib import ExitStack
from pathlib import PurePosixPath
from threading import Event
from time import monotonic, monotonic_ns

from ._coordinator_config import CoordinatorConfig, parse_coordinator_config, require_public_dns_enrollment
from ._coordinator_dispatch import AuthenticatedRequest, DispatchAdmission
from ._coordinator_files import (
    CredentialEnrollment, FileKind, Principal, ProtectedFilePolicy,
    load_principal_registry, load_protected_file,
)
from ._coordinator_mailbox import OwnerCommand, OwnerMailbox
from ._coordinator_owner import CoordinatorOwner
from ._coordinator_protocol import ErrorCode, Listener, Operation, Result, WireError
from ._coordinator_store import open_store
from ._coordinator_tls import build_server_tls_context
from ._coordinator_trace import CoordinatorTrace
from ._coordinator_transport import CoordinatorTransport
from ._coordinator_views import Readiness
from ._memory_pressure import CgroupMemoryProbe, CgroupPressureMonitor
from .errors import ConfigurationError, UnavailableError

_TICK = 0.05
_DRAIN_SECONDS = 5.0

# If transport/command cleanup cannot be confirmed, keep the open store
# context (and thus its exclusive flock) alive until process termination.
# The store's existing single-process guard excludes further open attempts;
# no replacement service may serve in this process. No retry of uncertain
# descriptor closure, automatic recovery or fabricated clean return.
_QUARANTINED: tuple[ExitStack, CoordinatorTransport] | None = None

_Mailbox = OwnerMailbox[AuthenticatedRequest, Result | ErrorCode]
_Command = OwnerCommand[AuthenticatedRequest, Result | ErrorCode]


class ServiceCleanupError(UnavailableError):
    """The process must stop before another service may own its ledger."""


def _enrollments(config: CoordinatorConfig) -> tuple[CredentialEnrollment, ...]:
    return (
        CredentialEnrollment(Principal(config.admin.id), config.admin.credential_file),
        *(CredentialEnrollment(
            Principal(slot.id, project.id, slot.id), slot.credential_file,
        ) for project in config.projects for slot in project.slots),
    )


def _unavailable() -> UnavailableError:
    return UnavailableError("Coordinator service unavailable")


def _check_live(owner: CoordinatorOwner, transport: CoordinatorTransport) -> None:
    if transport.failed or owner.readiness == Readiness.UNAVAILABLE:
        raise _unavailable()


def _execute(
    owner: CoordinatorOwner, transport: CoordinatorTransport, mailbox: _Mailbox,
    command: _Command, *, execute: bool, draining: bool = False,
) -> None:
    # Always settle a taken command, including a fault after a potentially
    # committed transaction. UNAVAILABLE conveys neither absence nor release
    # of a durable grant. Only execute an authenticated, class-matched payload.
    result: Result | ErrorCode = ErrorCode.UNAVAILABLE
    try:
        _check_live(owner, transport)
        payload = command.payload
        if type(payload) is not AuthenticatedRequest or payload.listener != command.listener:
            raise _unavailable()
        if execute and not (draining and (
            command.listener == Listener.ACQUIRE or payload.request.operation == Operation.REGISTER
        )):
            response: Result | ErrorCode
            try:
                response = owner.execute(payload)
            except WireError as error:
                response = error.code
            _check_live(owner, transport)
            if type(response) not in (Result, ErrorCode):
                raise _unavailable()
            result = response
    finally:
        mailbox.finish(command, result)


def _serve(
    owner: CoordinatorOwner, transport: CoordinatorTransport, mailbox: _Mailbox,
    stop: Event, ready: Event, pressure: CgroupPressureMonitor | None = None,
) -> None:
    # Take at most one command before checking timers/faults/stop again,
    # including under continuously nonempty mailboxes. A stalled SQLite
    # operation cannot be preempted; these are scheduling bounds, not I/O
    # deadlines. Only the owner samples admission/expiry time for its ledger.
    next_tick = monotonic() + _TICK
    while not stop.is_set():
        _check_live(owner, transport)
        if monotonic() >= next_tick:
            if pressure is None:
                owner.tick()
            else:
                owner.tick(pressure.latest())
            _check_live(owner, transport)
            next_tick = monotonic() + _TICK
            continue
        command = mailbox.take_next(max(0.0, next_tick - monotonic()))
        if command is not None:
            _execute(owner, transport, mailbox, command, execute=not stop.is_set())
    ready.clear()
    _check_live(owner, transport)
    try:
        transport.stop_acquiring()
    except BaseException:
        # May have failed after a socket/selector detached its descriptor.
        # Later all-lane closure is best effort, not proof of the first
        # cleanup's completion. Do not begin the durable drain transaction.
        raise ServiceCleanupError(
            "Coordinator service cleanup uncertain; process must stop",
        ) from None
    _check_live(owner, transport)
    # No execution or expiry/promotion tick between admission seal and
    # durable shutdown. Owner.shutdown cancels queues, not charged grants.
    owner.shutdown()
    if owner.readiness != Readiness.DRAINING:
        raise _unavailable()
    deadline = monotonic() + _DRAIN_SECONDS
    while monotonic() < deadline:
        _check_live(owner, transport)
        command = mailbox.take_next(max(0.0, min(_TICK, deadline - monotonic())))
        if command is not None:
            _execute(owner, transport, mailbox, command,
                     execute=monotonic() < deadline, draining=True)
    _check_live(owner, transport)


def _cleanup(mailbox: _Mailbox, transport: CoordinatorTransport) -> None:
    # Closure prevents all new reservations; any racing submission either
    # succeeded before closure and is settled here, or was refused. No owner
    # invocation at all after shutdown/freeze. Taken commands were settled
    # in _execute's finally; withdrawals and this drain are synchronized.
    try:
        mailbox.close()
        while (command := mailbox.take_next(0)) is not None:
            mailbox.finish(command, ErrorCode.UNAVAILABLE)
    finally:
        transport.close()
    if any(mailbox.owned_counts().values()) or any(transport.accepted_counts().values()):
        raise ServiceCleanupError("Coordinator service cleanup uncertain; process must stop")


def run_coordinator_service(
    config_file: str, policy: ProtectedFilePolicy, *, stop: Event, ready: Event,
    trace: CoordinatorTrace | None = None, enforce_dns_profile: bool = False,
    verify_config: Callable[[CoordinatorConfig], None] | None = None,
) -> None:
    """Run one private foreground service using protected existing state.

    The caller provisions a distinct stop signal and readiness observer
    (never modified by the observer), and supplies the explicit file-owner
    trust policy. All three listeners are started only after protected
    configuration/credentials/TLS and durable startup recovery succeed.
    A stop request is observed at owner scheduling boundaries; a fault
    instead closes admissions without performing a shutdown transaction.
    An explicit private trace is diagnostic only; inspect after service join.
    An optional verifier checks the parsed config before any startup effects.
    """
    global _QUARANTINED
    ready.clear()
    config = parse_coordinator_config(load_protected_file(
        config_file, FileKind.CONFIG, policy,
    ).data)
    if verify_config is not None:
        verify_config(config)
    if enforce_dns_profile:
        require_public_dns_enrollment(config)
        if config.dns_slot_id is not None:
            from ._coordinator_dns_profile import verify_dns_coordinator

            verify_dns_coordinator(serving=True)
    registry = load_principal_registry(_enrollments(config), policy)
    context = build_server_tls_context(
        config.transport.tls_cert_file, config.transport.tls_key_file, policy, policy,
    )
    admission = DispatchAdmission(config, registry, trace=trace)
    mailbox: _Mailbox = OwnerMailbox()
    transport = CoordinatorTransport(config, context, admission, mailbox)
    stack = ExitStack()
    try:
        store = stack.enter_context(open_store(config, policy))
        owner = CoordinatorOwner(store.connection, config, check_headroom=store.check_headroom,
                                 clock_ns=monotonic_ns, trace=trace)
        pressure_monitor = None
        if config.pressure is not None:
            pressure_monitor = CgroupPressureMonitor(CgroupMemoryProbe(
                PurePosixPath(config.pressure.envelope),
                tuple(PurePosixPath(group) for group in config.pressure.participant_groups),
            ))
            stack.callback(pressure_monitor.close)
            pressure_monitor.start()
        startup_cleanup_uncertain = False
        stop_cleanup_uncertain = False
        try:
            if owner.readiness != Readiness.READY:
                raise _unavailable()
            try:
                transport.start()
            except ConfigurationError:
                # Transport.start reports its ordinary startup failure only
                # after its own complete cleanup of partially started lanes.
                raise
            except BaseException:
                # Unexpected close failure during startup is not demonstrated
                # clean merely by calling close again on detached descriptors.
                startup_cleanup_uncertain = True
                raise
            _check_live(owner, transport)
            if not stop.is_set():
                ready.set()
            if pressure_monitor is None:
                _serve(owner, transport, mailbox, stop, ready)
            else:
                _serve(owner, transport, mailbox, stop, ready, pressure_monitor)
        except ServiceCleanupError:
            stop_cleanup_uncertain = True
            raise
        except Exception:
            raise _unavailable() from None
        finally:
            ready.clear()
            try:
                if startup_cleanup_uncertain:
                    mailbox.close()
                    raise ServiceCleanupError(
                        "Coordinator service cleanup uncertain; process must stop",
                    )
                _cleanup(mailbox, transport)
                if stop_cleanup_uncertain:
                    # Even after other lanes join, the failed acquire stop
                    # cannot be retroactively certified by another close.
                    raise ServiceCleanupError(
                        "Coordinator service cleanup uncertain; process must stop",
                    )
            except BaseException:
                _QUARANTINED = (stack, transport)
                raise ServiceCleanupError(
                    "Coordinator service cleanup uncertain; process must stop",
                ) from None
        _check_live(owner, transport)
    finally:
        # Do not run the store exit callback if cleanup was unconfirmed.
        # Keep both objects strongly retained; GC cannot close the lock.
        if _QUARANTINED is None or _QUARANTINED[0] is not stack:
            stack.close()
