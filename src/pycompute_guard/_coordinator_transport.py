"""Private, Linux-only bounded synchronous coordinator socket transport.

This component owns sockets and fixed threads, not the ledger, state owner,
readiness, or durable shutdown transaction. Its caller must verify TLS and
owner readiness before starting, and perform the owner-side drain separately.
There is no public server entry point.
"""
from __future__ import annotations

import queue
import selectors
import socket
import ssl
import sys
import threading
from dataclasses import dataclass
from time import monotonic, monotonic_ns

from ._coordinator_config import CoordinatorConfig
from ._coordinator_dispatch import AuthenticatedRequest, DispatchAdmission
from ._coordinator_http import RequestFramer
from ._coordinator_mailbox import CommandFinished, OwnerMailbox
from ._coordinator_protocol import ErrorCode, Listener, Result, WireError
from .errors import ConfigurationError

_CAPACITIES = {Listener.ACQUIRE: 48, Listener.OBSERVE: 8, Listener.SETTLEMENT: 8}
_RATE = 128
_NS = 1_000_000_000
_TICK = 0.05
_TLS_SECONDS = 0.75
_INPUT_SECONDS = 1.25
_RPC_SECONDS = 2.0
_READ_CHUNK = 4096


@dataclass(slots=True)
class _Accepted:
    sock: socket.socket
    accepted_at: float


class _AcceptBucket:
    """One acceptor's fixed monotonic token bucket (integer fractional credit)."""

    def __init__(self, burst: int) -> None:
        self._maximum = burst * _NS
        self._credit = self._maximum
        self._last = monotonic_ns()

    def delay(self) -> float:
        now = monotonic_ns()
        self._credit = min(self._maximum, self._credit + (now - self._last) * _RATE)
        self._last = now
        return max(0, _NS - self._credit) / (_NS * _RATE)

    def consume(self) -> None:
        # Called only following delay() == 0, before the nonblocking accept.
        self._credit -= _NS


def _require_linux() -> None:
    if sys.platform != "linux":
        raise ConfigurationError("Coordinator transport requires Linux")


def _validate_context(context: ssl.SSLContext) -> None:
    if (context.protocol != ssl.PROTOCOL_TLS_SERVER
            or context.minimum_version != ssl.TLSVersion.TLSv1_2
            or context.keylog_filename is not None):
        raise ConfigurationError("Invalid coordinator server TLS context")


def _remaining(deadline: float) -> float:
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError()
    return remaining


class _Listener:
    def __init__(
        self, kind: Listener, sock: socket.socket, authorities: tuple[str, ...],
        context: ssl.SSLContext, admission: DispatchAdmission,
        mailbox: OwnerMailbox[AuthenticatedRequest, Result | ErrorCode],
        ready: threading.Event, failed: threading.Event,
    ) -> None:
        self.kind = kind
        self.sock = sock
        self._authorities = authorities
        self._context = context
        self._admission = admission
        self._mailbox = mailbox
        self._ready = ready
        self._failed = failed
        capacity = _CAPACITIES[kind]
        self._slots = threading.BoundedSemaphore(capacity)
        self._queue: queue.Queue[_Accepted] = queue.Queue(maxsize=capacity)
        self._bucket = _AcceptBucket(capacity)
        self._accept_stop = threading.Event()
        self._worker_stop = threading.Event()
        self._count_lock = threading.Lock()
        self._accepted = 0
        self._selector: selectors.BaseSelector | None = None
        self._workers = [threading.Thread(
            target=self._worker, name=f"pcg-{kind.value}-worker-{i}", daemon=False,
        ) for i in range(capacity)]
        self._acceptor = threading.Thread(
            target=self._accept, name=f"pcg-{kind.value}-acceptor", daemon=False,
        )

    def start(self) -> None:
        self._selector = selectors.DefaultSelector()
        self._selector.register(self.sock, selectors.EVENT_READ)
        for worker in self._workers:
            worker.start()
        self._acceptor.start()

    def accepted_count(self) -> int:
        with self._count_lock:
            return self._accepted

    def _stopping(self) -> bool:
        return self._accept_stop.is_set() or self._failed.is_set()

    def _accept(self) -> None:
        self._ready.wait()
        try:
            if self._selector is None:
                raise RuntimeError("Listener admission unavailable")
            self._accept_loop(self._selector)
        except Exception:
            # Unexpected admission failure is a service fault, not a reason
            # to log exception details or spin on repeated accept failures.
            self._failed.set()

    def _accept_loop(self, selector: selectors.BaseSelector) -> None:
        while not self._stopping():
            delay = self._bucket.delay()
            if delay > 0:
                self._accept_stop.wait(delay)
                continue
            if not self._slots.acquire(timeout=_TICK):
                continue
            # A reserved slot precedes every accept; a reserved slot that
            # does not yield a socket is returned before the next attempt.
            transferred = False
            raw: socket.socket | None = None
            try:
                if self._stopping():
                    continue
                readable = selector.select(_TICK)
                if not readable or self._stopping():
                    continue
                if self._bucket.delay() > 0:
                    continue
                self._bucket.consume()
                accepted_at = monotonic()
                try:
                    raw, _ = self.sock.accept()
                except (BlockingIOError, InterruptedError, ConnectionAbortedError):
                    continue
                with self._count_lock:
                    self._accepted += 1
                self._queue.put_nowait(_Accepted(raw, accepted_at))
                transferred = True
            finally:
                if not transferred:
                    if raw is not None:
                        self._release(raw)
                    else:
                        self._slots.release()

    def _release(self, raw: socket.socket) -> None:
        # Close the currently owned handle (raw or transferred TLS socket)
        # before returning the reservation.
        try:
            raw.close()
        finally:
            if raw.fileno() == -1:
                with self._count_lock:
                    self._accepted -= 1
                self._slots.release()
            else:
                self._failed.set()

    def _rpc(self, accepted: _Accepted) -> None:
        deadline = accepted.accepted_at + _RPC_SECONDS
        handshake_deadline = accepted.accepted_at + _TLS_SECONDS
        input_deadline = accepted.accepted_at + _INPUT_SECONDS
        raw = accepted.sock
        raw.settimeout(_remaining(handshake_deadline))
        tls = self._context.wrap_socket(raw, server_side=True, do_handshake_on_connect=False)
        # wrap_socket transfers the descriptor; make the worker finally
        # close and check the actual TLS handle, not the detached raw socket.
        accepted.sock = tls
        tls.settimeout(_remaining(handshake_deadline))
        tls.do_handshake()
        _remaining(handshake_deadline)
        if tls.selected_alpn_protocol() not in (None, "http/1.1"):
            return
        framer = RequestFramer(self.kind, self._authorities)
        response: Result | ErrorCode
        try:
            while True:
                tls.settimeout(_remaining(input_deadline))
                budget = min(_READ_CHUNK, framer.receive_budget)
                if budget <= 0:
                    return
                chunk = tls.recv(budget)
                _remaining(input_deadline)
                try:
                    framed = framer.feed(chunk)
                except WireError:
                    _remaining(input_deadline)
                    raise
                _remaining(input_deadline)
                if framed is not None:
                    break
            authenticated = self._admission.admit(self.kind, framed)
            _remaining(deadline)
            if self._failed.is_set() or self._worker_stop.is_set():
                return
            ticket = self._mailbox.submit(self.kind, authenticated, deadline=deadline)
            if ticket is None:
                response = ErrorCode.UNAVAILABLE
            else:
                try:
                    outcome = ticket.wait(_remaining(deadline))
                    _remaining(deadline)
                    if not isinstance(outcome, CommandFinished):
                        return
                    response = outcome.result
                finally:
                    # This may remove only a still-queued command. If
                    # taken, the mailbox retains ownership independently
                    # of the connection, including on an elapsed deadline.
                    self._mailbox.withdraw(ticket)
        except WireError as exc:
            response = exc.code
        # The framer itself refuses a response to malformed/incomplete
        # input. No raw parser/error content reaches network or logs.
        _remaining(deadline)
        data = framer.serialize_response(response)
        tls.settimeout(_remaining(deadline))
        tls.sendall(data)
        # No SSL unwrap/shutdown handshake or reuse; close unconditionally.

    def _worker(self) -> None:
        self._ready.wait()
        while True:
            try:
                accepted = self._queue.get(timeout=_TICK)
            except queue.Empty:
                if self._worker_stop.is_set():
                    return
                continue
            try:
                if not self._worker_stop.is_set() and not self._failed.is_set():
                    self._rpc(accepted)
            except (OSError, WireError):
                # Includes TLS protocol failure, socket timeout and EOF.
                pass
            except Exception:
                self._failed.set()
            finally:
                try:
                    self._release(accepted.sock)
                except OSError:
                    self._failed.set()

    def request_stop_accepting(self) -> None:
        self._accept_stop.set()

    def join_acceptor(self) -> None:
        if self._acceptor.ident is not None:
            self._acceptor.join()
        if self._selector is not None:
            self._selector.close()
            self._selector = None
        self.sock.close()

    def request_stop_workers(self) -> None:
        # Call only after the acceptor is joined; no worker can miss a late
        # enqueue by observing this event and exiting on an empty queue.
        self._worker_stop.set()

    def join_workers(self) -> None:
        for worker in self._workers:
            if worker.ident is not None:
                worker.join()
        if self.accepted_count() != 0:
            raise RuntimeError("Transport socket cleanup incomplete")


class CoordinatorTransport:
    """Three independently bounded listeners, all started or none serving.

    Control methods are called serially by the service lifecycle owner. The
    context/admission are the already verified, immutable server provision;
    this class never opens certificate files, registers participants, or
    changes owner state other than disabling new acquire mailbox admission.
    After close/start failure the instance cannot be restarted. `close()`
    joins real socket workers; it does not claim owner/DB cleanup or roll
    back commands retained by the mailbox.
    """

    def __init__(
        self, config: CoordinatorConfig, context: ssl.SSLContext,
        admission: DispatchAdmission,
        mailbox: OwnerMailbox[AuthenticatedRequest, Result | ErrorCode],
    ) -> None:
        _require_linux()
        _validate_context(context)
        self._config = config.transport
        self._context = context
        self._admission = admission
        self._mailbox = mailbox
        self._ready = threading.Event()
        self._failed = threading.Event()
        self._listeners: dict[Listener, _Listener] = {}
        self._used = False

    @property
    def failed(self) -> bool:
        """An unexpected transport fault; no implicit ledger/readiness claim."""
        return self._failed.is_set()

    def start(self) -> None:
        if self._used:
            raise ConfigurationError("Coordinator transport already used")
        self._used = True
        config = self._config
        endpoints = (
            (Listener.ACQUIRE, config.acquire_port, config.acquire_authorities),
            (Listener.OBSERVE, config.observe_port, config.observe_authorities),
            (Listener.SETTLEMENT, config.settlement_port, config.settlement_authorities),
        )
        # Bind all three before any listen, and hold all workers behind the
        # startup gate until every listener/thread is successfully created.
        try:
            for kind, port, authorities in endpoints:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind((config.bind_host, port))
                    sock.setblocking(False)
                    self._listeners[kind] = _Listener(
                        kind, sock, authorities, self._context, self._admission,
                        self._mailbox, self._ready, self._failed,
                    )
                except BaseException:
                    sock.close()
                    raise
            for kind, listener in self._listeners.items():
                listener.sock.listen(_CAPACITIES[kind])
            for listener in self._listeners.values():
                listener.start()
        except BaseException as exc:
            self._failed.set()
            self.close()
            if not isinstance(exc, Exception):
                raise
        else:
            self._ready.set()
            return
        raise ConfigurationError("Coordinator listeners could not start")

    def stop_acquiring(self) -> None:
        self._mailbox.stop_acquiring()
        listener = self._listeners.get(Listener.ACQUIRE)
        if listener is not None:
            listener.request_stop_accepting()
            listener.join_acceptor()

    def close(self) -> None:
        self._used = True
        for listener in self._listeners.values():
            listener.request_stop_accepting()
        self._ready.set()
        for listener in self._listeners.values():
            listener.join_acceptor()
        for listener in self._listeners.values():
            listener.request_stop_workers()
        for listener in self._listeners.values():
            listener.join_workers()

    def accepted_counts(self) -> dict[Listener, int]:
        """Per-class process accepted sockets, excluding the kernel backlog."""
        return {
            kind: self._listeners[kind].accepted_count() if kind in self._listeners else 0
            for kind in _CAPACITIES
        }
