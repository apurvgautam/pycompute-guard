"""Private bounded, in-process command handoff to one coordinator state owner.

Network handlers submit already validated and rate-checked commands. Only
the state owner takes and finishes them. An elapsed reply deadline, a local
wait timeout or a lost connection is not a cancellation or a ledger outcome.
The mailbox itself performs no I/O or ledger operations.
"""
from __future__ import annotations

import math
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from threading import TIMEOUT_MAX, Condition, Event
from time import monotonic
from types import MappingProxyType
from typing import Final, Generic, TypeAlias, TypeVar

from ._coordinator_protocol import Listener

_P = TypeVar("_P")
_R = TypeVar("_R")

_CAPACITY: Final[Mapping[Listener, int]] = MappingProxyType({
    Listener.ACQUIRE: 48,
    Listener.OBSERVE: 8,
    Listener.SETTLEMENT: 8,
})
_SERVICE_ROUND: Final = (
    Listener.SETTLEMENT, Listener.SETTLEMENT,
    Listener.SETTLEMENT, Listener.SETTLEMENT,
    Listener.OBSERVE, Listener.OBSERVE,
    Listener.ACQUIRE,
)


def _validate_timeout(timeout: float) -> None:
    if not math.isfinite(timeout) or not 0 <= timeout <= TIMEOUT_MAX:
        raise ValueError("expected finite wait timeout")


@dataclass(frozen=True, slots=True)
class CommandFinished(Generic[_R]):
    """Owner's actual outcome of the finished command (not reply delivery)."""

    result: _R = field(repr=False)


@dataclass(frozen=True, slots=True)
class CommandWithdrawn:
    """The command was removed with proof that the owner never took it."""


CommandOutcome: TypeAlias = CommandFinished[_R] | CommandWithdrawn


class CommandTicket(Generic[_R]):
    """Handler's one-shot wait handle; does not retain the command payload.

    Waiting or abandoning the ticket cannot change owner reservation state.
    There are no callbacks or mailbox-owned result caches. The handler may
    discard its ticket on departure, independently of owner progress.
    """

    __slots__ = ("_ready", "_outcome")

    def __init__(self) -> None:
        self._ready = Event()
        self._outcome: CommandOutcome[_R] | None = None

    def wait(self, timeout: float) -> CommandOutcome[_R] | None:
        """Wait a finite interval, or poll with 0; None proves only timeout."""
        _validate_timeout(timeout)
        if not self._ready.wait(timeout):
            return None
        # All published outcomes are immutable once the Event is set.
        return self._outcome

    def _publish(self, outcome: CommandOutcome[_R]) -> None:
        # Called only within the mailbox lock after proving ownership.
        if self._outcome is not None:
            raise RuntimeError("command already resolved")
        self._outcome = outcome
        self._ready.set()


@dataclass(frozen=True, slots=True, eq=False)
class OwnerCommand(Generic[_P, _R]):
    listener: Listener
    payload: _P = field(repr=False)
    ticket: CommandTicket[_R] = field(repr=False)


class OwnerMailbox(Generic[_P, _R]):
    """Class-isolated ownership reservations, independent of handler sockets.

    The lock protects only bounded in-memory operations, never network or
    database work. At most 48 acquire, 8 observe and 8 settlement commands
    are owned, counting the single running command as well as queued ones.
    Each outstanding handler request may submit only once; the surrounding
    dispatcher owns that rule and must route commands to the correct class.

    The owner calls take_next and finish serially. On storage uncertainty it
    must not manufacture a result or finish merely to free capacity. The
    caller owns durable shutdown ordering and the decision whether any work
    can safely continue. No operation here retires a durable ledger record.
    """

    def __init__(self) -> None:
        self._condition = Condition()
        self._queues: dict[Listener, deque[OwnerCommand[_P, _R]]] = {
            kind: deque() for kind in _CAPACITY
        }
        self._running: OwnerCommand[_P, _R] | None = None
        self._round_index = 0
        self._acquiring = True
        self._closed = False

    def _owned_count(self, listener: Listener) -> int:
        return len(self._queues[listener]) + int(
            self._running is not None and self._running.listener == listener
        )

    def owned_counts(self) -> dict[Listener, int]:
        """Fresh bounded snapshot, including detached and running commands."""
        with self._condition:
            return {kind: self._owned_count(kind) for kind in _CAPACITY}

    def submit(
        self, listener: Listener, payload: _P, *, deadline: float | None = None
    ) -> CommandTicket[_R] | None:
        """Try to reserve without waiting for capacity.

        Optionally check an absolute monotonic admission deadline under the
        same lock. None means not admitted (full, disabled, closed or expired),
        not a durable capacity/policy rejection.
        """
        if not isinstance(listener, Listener):
            raise ValueError("invalid command class")
        if deadline is not None and not math.isfinite(deadline):
            raise ValueError("expected finite admission deadline")
        with self._condition:
            if (
                self._closed
                or (listener == Listener.ACQUIRE and not self._acquiring)
                or self._owned_count(listener) >= _CAPACITY[listener]
                or (deadline is not None and monotonic() >= deadline)
            ):
                return None
            ticket: CommandTicket[_R] = CommandTicket()
            self._queues[listener].append(OwnerCommand(listener, payload, ticket))
            self._condition.notify()
            return ticket

    def _has_work(self) -> bool:
        return self._closed or any(self._queues.values())

    def take_next(self, timeout: float = 0.05) -> OwnerCommand[_P, _R] | None:
        """Owner waits at most one finite tick for work (no indefinite wait).

        Each service opportunity advances the persistent 4:2:1 round,
        including skipped empty classes. Take and withdrawal are mutually
        exclusive under the lock. None denotes no work at this tick; the
        caller remains responsible for expiry, promotion and shutdown.
        """
        _validate_timeout(timeout)
        with self._condition:
            if self._running is not None:
                raise RuntimeError("owner already has a running command")
            self._condition.wait_for(self._has_work, timeout)
            if self._running is not None:
                raise RuntimeError("owner already has a running command")
            for _ in _SERVICE_ROUND:
                listener = _SERVICE_ROUND[self._round_index]
                self._round_index = (self._round_index + 1) % len(_SERVICE_ROUND)
                queue = self._queues[listener]
                if queue:
                    self._running = queue.popleft()
                    return self._running
            return None

    def finish(self, command: OwnerCommand[_P, _R], result: _R) -> None:
        """Owner publishes its outcome and releases exactly this reservation."""
        with self._condition:
            if self._running is not command:
                raise RuntimeError("command not running")
            command.ticket._publish(CommandFinished(result))
            self._running = None

    def withdraw(self, ticket: CommandTicket[_R]) -> bool:
        """Remove a still-queued command only, with positive synchronized proof.

        False supplies no proof of non-execution, even after timeout or
        disconnect. A taken command must instead be finished by the owner.
        """
        with self._condition:
            for queue in self._queues.values():
                for index, command in enumerate(queue):
                    if command.ticket is ticket:
                        del queue[index]
                        ticket._publish(CommandWithdrawn())
                        return True
            return False

    def stop_acquiring(self) -> None:
        """Permanently disable new acquire commands; keep owned work charged.

        The service must independently prevent registration/promotion while
        draining and resolve commands already admitted under its ledger rules.
        """
        with self._condition:
            self._acquiring = False

    def close(self) -> None:
        """Permanently disable all new commands and wake the owner.

        Already admitted work remains owned until proved withdrawn or finished;
        close alone does not imply a command, committed charge or grant retired.
        """
        with self._condition:
            self._closed = True
            self._condition.notify_all()
