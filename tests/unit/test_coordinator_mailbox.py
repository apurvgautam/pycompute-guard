"""Bounded command ownership and service-order tests, without I/O or ledger."""
from __future__ import annotations

import gc
import weakref
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from time import monotonic

import pytest

from pycompute_guard._coordinator_mailbox import (
    CommandFinished,
    CommandTicket,
    CommandWithdrawn,
    OwnerCommand,
    OwnerMailbox,
)
from pycompute_guard._coordinator_protocol import Listener


_CAPACITY = {
    Listener.ACQUIRE: 48,
    Listener.OBSERVE: 8,
    Listener.SETTLEMENT: 8,
}
_ROUND = (
    Listener.SETTLEMENT, Listener.SETTLEMENT,
    Listener.SETTLEMENT, Listener.SETTLEMENT,
    Listener.OBSERVE, Listener.OBSERVE,
    Listener.ACQUIRE,
)


def _submit(
    mailbox: OwnerMailbox[int, int | None], listener: Listener, value: int
) -> CommandTicket[int | None]:
    ticket = mailbox.submit(listener, value)
    assert ticket is not None
    return ticket


def _take(mailbox: OwnerMailbox[int, int | None]) -> OwnerCommand[int, int | None]:
    command = mailbox.take_next(0)
    assert command is not None
    return command


def test_exact_capacity_isolated_and_running_is_counted() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    tickets = {
        kind: [_submit(mailbox, kind, n) for n in range(capacity)]
        for kind, capacity in _CAPACITY.items()
    }
    assert mailbox.owned_counts() == _CAPACITY
    # Running settlement is still charged; no class borrows reservations.
    running = _take(mailbox)
    assert running.listener == Listener.SETTLEMENT
    for kind in _CAPACITY:
        assert mailbox.submit(kind, -1) is None
    assert mailbox.owned_counts() == _CAPACITY
    assert running.ticket is tickets[Listener.SETTLEMENT][0]
    assert running.ticket.wait(0) is None
    assert not mailbox.withdraw(running.ticket)
    assert mailbox.owned_counts() == _CAPACITY
    mailbox.finish(running, None)
    assert running.ticket.wait(0) == CommandFinished(None)
    replacement = _submit(mailbox, Listener.SETTLEMENT, 9)
    assert mailbox.owned_counts() == _CAPACITY
    assert replacement.wait(0) is None


def test_observation_and_acquisition_saturation_leave_settlement_available() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    for kind in (Listener.ACQUIRE, Listener.OBSERVE):
        for n in range(_CAPACITY[kind]):
            _submit(mailbox, kind, n)
        assert mailbox.submit(kind, -1) is None
    for n in range(8):
        _submit(mailbox, Listener.SETTLEMENT, n)
    for n in range(8):
        command = _take(mailbox)
        assert command.listener == _ROUND[n % len(_ROUND)]
        mailbox.finish(command, command.payload)


def test_weighted_round_and_per_class_fifo() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    for kind, capacity in _CAPACITY.items():
        for n in range(capacity):
            _submit(mailbox, kind, n)

    seen: dict[Listener, list[int]] = {kind: [] for kind in _CAPACITY}
    for index in range(sum(_CAPACITY.values())):
        command = _take(mailbox)
        if index < 14:
            assert command.listener == _ROUND[index % 7]
        seen[command.listener].append(command.payload)
        mailbox.finish(command, command.payload)
    assert seen == {kind: list(range(capacity)) for kind, capacity in _CAPACITY.items()}
    assert mailbox.take_next(0) is None
    assert mailbox.owned_counts() == dict.fromkeys(_CAPACITY, 0)


def test_skip_empty_classes_advances_round_without_resetting() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    _submit(mailbox, Listener.OBSERVE, 1)
    first = _take(mailbox)
    assert first.listener == Listener.OBSERVE
    mailbox.finish(first, 1)

    # The first four empty opportunities were consumed, and the first
    # observe ran; settlement arriving now cannot restart the round.
    _submit(mailbox, Listener.SETTLEMENT, 2)
    _submit(mailbox, Listener.OBSERVE, 3)
    _submit(mailbox, Listener.ACQUIRE, 4)
    for expected in (Listener.OBSERVE, Listener.ACQUIRE, Listener.SETTLEMENT):
        command = _take(mailbox)
        assert command.listener == expected
        mailbox.finish(command, command.payload)


def test_queued_withdrawal_is_proof_and_reuses_only_that_reservation() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    tickets = [_submit(mailbox, Listener.OBSERVE, n) for n in range(8)]
    assert mailbox.withdraw(tickets[3])
    assert tickets[3].wait(0) == CommandWithdrawn()
    assert not mailbox.withdraw(tickets[3])
    assert mailbox.owned_counts()[Listener.OBSERVE] == 7
    _submit(mailbox, Listener.OBSERVE, 8)
    for expected in (0, 1, 2, 4, 5, 6, 7, 8):
        command = _take(mailbox)
        assert command.payload == expected
        mailbox.finish(command, 0)
        assert command.ticket.wait(0) == CommandFinished(0)


def test_local_timeout_and_handler_departure_never_release_running_or_queued() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    ticket = _submit(mailbox, Listener.ACQUIRE, 1)
    assert ticket.wait(0) is None
    del ticket  # No handler remains, but the mailbox keeps ownership.
    assert mailbox.owned_counts()[Listener.ACQUIRE] == 1
    running = _take(mailbox)
    assert running.payload == 1
    assert running.ticket.wait(0) is None
    assert mailbox.owned_counts()[Listener.ACQUIRE] == 1

    for n in range(47):
        # Simulate repeated handlers departing without waiting for results.
        assert mailbox.submit(Listener.ACQUIRE, n) is not None
    assert mailbox.submit(Listener.ACQUIRE, 100) is None
    assert mailbox.owned_counts()[Listener.ACQUIRE] == 48
    mailbox.finish(running, 42)
    assert running.ticket.wait(0) == CommandFinished(42)
    assert mailbox.owned_counts()[Listener.ACQUIRE] == 47


def test_only_current_running_command_can_finish() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    other: OwnerMailbox[int, int | None] = OwnerMailbox()
    ticket = _submit(mailbox, Listener.ACQUIRE, 1)
    other_ticket = _submit(other, Listener.ACQUIRE, 1)
    assert not mailbox.withdraw(other_ticket)
    command = _take(mailbox)
    foreign = _take(other)
    with pytest.raises(RuntimeError, match="command not running"):
        mailbox.finish(foreign, 9)
    with pytest.raises(RuntimeError, match="owner already"):
        mailbox.take_next(0)
    assert ticket.wait(0) is None
    assert mailbox.owned_counts()[Listener.ACQUIRE] == 1
    mailbox.finish(command, 2)
    next_ticket = _submit(mailbox, Listener.OBSERVE, 3)
    successor = _take(mailbox)
    with pytest.raises(RuntimeError, match="command not running"):
        mailbox.finish(command, 5)
    assert next_ticket.wait(0) is None
    assert mailbox.owned_counts()[Listener.OBSERVE] == 1
    mailbox.finish(successor, 4)
    other.finish(foreign, 11)
    assert ticket.wait(0) == CommandFinished(2)
    assert other_ticket.wait(0) == CommandFinished(11)
    assert next_ticket.wait(0) == CommandFinished(4)


def test_stop_acquiring_and_close_reject_new_work_without_false_retirement() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    acquire = _submit(mailbox, Listener.ACQUIRE, 1)
    settlement = _submit(mailbox, Listener.SETTLEMENT, 2)
    running = _take(mailbox)
    assert running.ticket is settlement
    mailbox.stop_acquiring()
    assert mailbox.submit(Listener.ACQUIRE, 3) is None
    observe = _submit(mailbox, Listener.OBSERVE, 4)
    mailbox.close()
    mailbox.close()
    mailbox.stop_acquiring()
    for kind in _CAPACITY:
        assert mailbox.submit(kind, 5) is None
    assert mailbox.owned_counts() == dict.fromkeys(_CAPACITY, 1)
    assert acquire.wait(0) is None
    assert settlement.wait(0) is None
    assert observe.wait(0) is None
    mailbox.finish(running, 6)
    assert mailbox.withdraw(acquire)
    next_command = _take(mailbox)
    assert next_command.ticket is observe
    mailbox.finish(next_command, 7)
    assert mailbox.owned_counts() == dict.fromkeys(_CAPACITY, 0)
    assert mailbox.take_next(0) is None


def test_finite_waits_and_deadline_checked_before_admission() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    assert mailbox.submit(Listener.ACQUIRE, 1, deadline=monotonic() - 1) is None
    ticket = mailbox.submit(Listener.ACQUIRE, 1, deadline=monotonic() + 10)
    assert ticket is not None
    for invalid in (float("inf"), float("-inf"), float("nan"), -1.0, 1e100):
        with pytest.raises(ValueError):
            ticket.wait(invalid)
        with pytest.raises(ValueError):
            mailbox.take_next(invalid)
    with pytest.raises(ValueError):
        mailbox.submit(Listener.ACQUIRE, 1, deadline=float("nan"))
    assert mailbox.withdraw(ticket)


def test_waiting_owner_wakes_on_submit_and_on_close() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    ready = Barrier(2, timeout=5)
    again = Barrier(2, timeout=5)

    def owner() -> None:
        ready.wait()
        command = mailbox.take_next(15)
        assert command is not None
        mailbox.finish(command, 42)
        again.wait()
        assert mailbox.take_next(15) is None

    with ThreadPoolExecutor(max_workers=1) as pool:
        done = pool.submit(owner)
        ready.wait()
        ticket = _submit(mailbox, Listener.OBSERVE, 0)
        assert ticket.wait(5) == CommandFinished(42)
        again.wait()
        mailbox.close()
        done.result(timeout=5)


def test_concurrent_producers_cannot_overbook_any_class() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    classes = tuple(_CAPACITY) * 4
    ready = Barrier(len(classes) + 1, timeout=5)

    def producer(kind: Listener) -> tuple[Listener, list[CommandTicket[int | None]]]:
        ready.wait()
        tickets = []
        for n in range(20):
            ticket = mailbox.submit(kind, n)
            if ticket is not None:
                tickets.append(ticket)
        return kind, tickets

    with ThreadPoolExecutor(max_workers=len(classes)) as pool:
        futures = [pool.submit(producer, kind) for kind in classes]
        ready.wait()
        admitted: dict[Listener, list[CommandTicket[int | None]]] = {
            kind: [] for kind in _CAPACITY
        }
        for future in futures:
            kind, tickets = future.result(timeout=5)
            admitted[kind].extend(tickets)
    assert {kind: len(tickets) for kind, tickets in admitted.items()} == _CAPACITY
    assert mailbox.owned_counts() == _CAPACITY


def test_handler_disconnect_races_with_take() -> None:
    mailbox: OwnerMailbox[int, int | None] = OwnerMailbox()
    with ThreadPoolExecutor(max_workers=2) as pool:
        for n in range(32):
            ticket = _submit(mailbox, Listener.SETTLEMENT, n)
            barrier = Barrier(3, timeout=5)
            finish = Event()

            def owner() -> bool:
                barrier.wait()
                command = mailbox.take_next(0)
                if command is None:
                    return False
                # Keep execution owned until the caller has attempted
                # withdrawal, even if it has already stopped waiting.
                assert finish.wait(5)
                mailbox.finish(command, command.payload)
                return True

            def withdrawer() -> bool:
                barrier.wait()
                assert ticket.wait(0) is None
                return mailbox.withdraw(ticket)

            owned = pool.submit(owner)
            withdrawn = pool.submit(withdrawer)
            barrier.wait()
            try:
                removed = withdrawn.result(timeout=5)
                assert mailbox.owned_counts()[Listener.SETTLEMENT] == (0 if removed else 1)
            finally:
                finish.set()
            taken = owned.result(timeout=5)
            assert taken != removed
            expected = CommandWithdrawn() if removed else CommandFinished(n)
            assert ticket.wait(0) == expected
            assert mailbox.owned_counts()[Listener.SETTLEMENT] == 0


class _Payload:
    pass


def test_no_mailbox_result_cache_or_ticket_payload_retention_after_resolution() -> None:
    mailbox: OwnerMailbox[_Payload, _Payload] = OwnerMailbox()
    payload = _Payload()
    payload_ref = weakref.ref(payload)
    ticket = mailbox.submit(Listener.ACQUIRE, payload)
    assert ticket is not None
    del payload
    assert payload_ref() is not None
    assert mailbox.withdraw(ticket)
    gc.collect()
    assert payload_ref() is None
    assert ticket.wait(0) == CommandWithdrawn()

    payload = _Payload()
    result = _Payload()
    payload_ref = weakref.ref(payload)
    result_ref = weakref.ref(result)
    completed = mailbox.submit(Listener.OBSERVE, payload)
    assert completed is not None
    del payload
    command = mailbox.take_next(0)
    assert command is not None
    mailbox.finish(command, result)
    del command, result
    gc.collect()
    assert payload_ref() is None
    assert result_ref() is not None
    del completed
    gc.collect()
    assert result_ref() is None
    assert mailbox.owned_counts() == dict.fromkeys(_CAPACITY, 0)
