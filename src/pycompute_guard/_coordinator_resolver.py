"""Private, single owned IPv4 DNS lookup for one Linux RPC reservation.

The caller retains this object until physical thread exit and explicit join,
even if the logical request deadline or caller cancellation has won. No
resolver executor, shared worker pool, queue, cache, or abandoned daemon.
The post-return row cap does not bound platform-owned NSS/DNS allocations.
"""
from __future__ import annotations

import asyncio
import ipaddress
import socket
import threading
from typing import cast

_MAX_ADDRESSES = 32
# The normal completion notification wakes promptly. These checks detect
# actual thread exit beyond notification and fail closed on lost notification.
_NOTIFICATION_CHECK_SECONDS = 0.1
_EXIT_CHECK_SECONDS = 0.001


class ResolverCleanupError(RuntimeError):
    """Resolver ownership/cleanup cannot be positively certified."""

    def __init__(self) -> None:
        super().__init__("Coordinator resolver cleanup unconfirmed")


def _lookup_ipv4(host: str, port: int) -> str | None:
    """One lookup, requiring every row to match the requested address kind."""
    raw: object = socket.getaddrinfo(
        host, port, socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP,
        socket.AI_NUMERICSERV,
    )
    if type(raw) is not list or not 1 <= len(raw) <= _MAX_ADDRESSES:
        return None
    first: str | None = None
    for row in cast(list[object], raw):
        if type(row) is not tuple or len(row) != 5:
            return None
        family, kind, protocol, canonname, sockaddr = cast(tuple[object, ...], row)
        if (
            type(family) not in (int, socket.AddressFamily)
            or family != socket.AF_INET
            or type(kind) not in (int, socket.SocketKind)
            or kind != socket.SOCK_STREAM
            or type(protocol) is not int
            or protocol != socket.IPPROTO_TCP
            or type(canonname) is not str
            or type(sockaddr) is not tuple
            or len(sockaddr) != 2
        ):
            return None
        address, actual_port = cast(tuple[object, ...], sockaddr)
        if (
            type(address) is not str
            or not 1 <= len(address) <= 15
            or type(actual_port) is not int
            or actual_port != port
        ):
            return None
        try:
            if str(ipaddress.IPv4Address(address)) != address:
                return None
        except ValueError:
            return None
        if first is None:
            first = address
    return first


class Resolver:
    """One non-daemon worker and one completion notification.

    Worker arguments include only the normalized host, operation port, and
    this resolver's own notification/result fields. No owner, credentials,
    RPC body, or ledger identities enter the resolver.
    """

    def __init__(self, host: str, port: int) -> None:
        self._loop = asyncio.get_running_loop()
        self._complete: asyncio.Future[None] = self._loop.create_future()
        self._address: str | None = None
        self._unexpected_failure = False
        self._notification_failed = False
        self._thread = threading.Thread(
            target=self._worker, args=(host, port),
            name="pcg-coordinator-resolver", daemon=False,
        )
        self._started = False
        self._joined = False

    @property
    def cleanup_joined(self) -> bool:
        return self._joined

    def _notify(self) -> None:
        if not self._complete.done():
            self._complete.set_result(None)

    def _worker(self, host: str, port: int) -> None:
        try:
            self._address = _lookup_ipv4(host, port)
        except OSError:
            # Ordinary resolver failure; never move exception contents to
            # the event loop or retain the result list.
            self._address = None
        except BaseException:
            # Never let the threading excepthook print raw resolver errors.
            self._unexpected_failure = True
        try:
            self._loop.call_soon_threadsafe(self._notify)
        except BaseException:
            self._notification_failed = True

    async def resolve(self) -> str | None:
        if self._started or asyncio.get_running_loop() != self._loop:
            raise ResolverCleanupError()
        self._started = True
        try:
            self._thread.start()
        except Exception:
            # A failed start may have left ambiguous ownership; retain
            # the thread reference and do not reuse this reservation.
            pass
        else:
            # A completed notification is not proof the worker has returned:
            # only actual physical termination followed by join suffices.
            while self._thread.is_alive():
                if not self._complete.done():
                    await asyncio.wait({self._complete}, timeout=_NOTIFICATION_CHECK_SECONDS)
                else:
                    await asyncio.sleep(_EXIT_CHECK_SECONDS)
            try:
                self._thread.join()
                if self._thread.is_alive():
                    raise ResolverCleanupError()
            except Exception:
                pass
            else:
                # Normal notification was scheduled before the thread
                # exited; let the loop consume it even on a fast lookup.
                await asyncio.sleep(0)
                if (
                    not self._notification_failed
                    and not self._unexpected_failure
                    and self._complete.done()
                    and not self._complete.cancelled()
                ):
                    self._joined = True
                    address, self._address = self._address, None
                    return address
        raise ResolverCleanupError()
