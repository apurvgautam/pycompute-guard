"""Private adapter from a real reserved RPC attempt to shared-owner events.

Import does not load the optional HTTP transport. The owner supplies an
already provisioned client, starts this coroutine only for an owned request,
and consumes its first logical event separately from its physical completion.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import TYPE_CHECKING

from ._coordinator_protocol import ErrorCode, ProtocolError, Request, Result
from ._shared_trace import _RpcTraceTap

if TYPE_CHECKING:
    from ._coordinator_client import CoordinatorClient


class _SharedRpc:
    """One instance per owner/client, including its registration operations.

    Before learning the authenticated enrollment lane limit, lifecycle requests
    use lanes=None. The owner must set the independently verified limit before
    issuing *any* lane operation. Never derive a limit from the requesting lane
    or an unchecked network response.

    A logical event of UNAVAILABLE is an uncertainty marker, not a claim that
    the server responded 503 or that a mutation did not commit. Only a true
    return permits the owner to release the attempt reservation (and then only
    according to its separate ledger/history checks). False means permanently
    fail closed: it also covers protocol contradictions, for which cleanup may
    be physically joined but continuing on this seam is unsafe.
    """

    def __init__(self, client: CoordinatorClient) -> None:
        self._client = client
        self._lanes: int | None = None

    def set_lanes(self, lanes: int) -> None:
        """Pin the verified enrollment limit for this incarnation."""
        if (type(lanes) is not int or not 1 <= lanes <= 64
                or (self._lanes is not None and self._lanes != lanes)):
            raise ProtocolError()
        self._lanes = lanes

    async def run(self, request: Request, emit: Callable[[Result | ErrorCode], None]) -> bool:
        """Emit at most one logical event; positively join before returning.

        The owner must also enforce its own independent eligibility deadline
        (which may precede transport reservation) and disarm immediately on
        cancellation. There is no adapter child task, retry, or queue. The
        real attempt itself owns all HTTP/resolver work; cancellation never
        cancels or abandons that work.
        """
        return await self._run(request, emit, None)

    async def run_traced(self, request: Request, emit: Callable[[Result | ErrorCode], None],
                         tap: _RpcTraceTap) -> bool:
        """Private lane-only diagnostic tap; never changes reply eligibility."""
        return await self._run(request, emit, tap)

    async def _run(self, request: Request, emit: Callable[[Result | ErrorCode], None],
                   tap: _RpcTraceTap | None) -> bool:
        from ._coordinator_client import AttemptKind

        loop = asyncio.get_running_loop()
        emitted = False
        delivery_failed = False

        def emit_once(reply: Result | ErrorCode, *, validated: bool = False) -> None:
            nonlocal emitted, delivery_failed
            if emitted:
                return
            emitted = True
            if tap is not None:
                try:
                    tap("rpc_logical_emit", "validated_reply" if validated else "uncertainty", loop.time())
                except Exception:
                    pass
            try:
                emit(reply)
            except Exception:
                # Owner event delivery failure is not evidence of application.
                delivery_failed = True

        try:
            attempt = (self._client.attempt(request, lanes=self._lanes) if tap is None
                       else self._client.attempt(request, lanes=self._lanes, _trace_tap=tap))
        except Exception:
            # Scope failure, duplicate reservation, or unexpected construction
            # failure: never issue a replacement or fabricate a rejection.
            emit_once(ErrorCode.UNAVAILABLE)
            return False

        timer: asyncio.TimerHandle | None = None

        def expired() -> None:
            nonlocal timer
            # asyncio may deliver a scheduled callback slightly early.
            if loop.time() < attempt.deadline:
                timer = loop.call_at(attempt.deadline, expired)
                return
            emit_once(ErrorCode.UNAVAILABLE)

        timer = loop.call_at(attempt.deadline, expired)
        try:
            try:
                outcome = await attempt.run()
            except asyncio.CancelledError:
                # RpcAttempt.run delays raising until its owned work has
                # finished. Do not infer join from cancellation alone.
                emit_once(ErrorCode.UNAVAILABLE)
                return attempt.cleanup_joined is True and not delivery_failed
            except Exception:
                emit_once(ErrorCode.UNAVAILABLE)
                return False
            # Never emit a late valid grant. The deadline callback independently
            # delivers uncertainty even if physical cleanup is still pending.
            if (outcome.kind == AttemptKind.REPLY and attempt.cleanup_joined
                    and loop.time() < attempt.deadline
                    and isinstance(outcome.reply, (Result, ErrorCode))):
                emit_once(outcome.reply, validated=True)
            else:
                emit_once(ErrorCode.UNAVAILABLE)
                if outcome.kind in (AttemptKind.PROTOCOL_ERROR, AttemptKind.CLEANUP_UNCONFIRMED):
                    # In particular, a synthetic 4xx would be mistaken for an
                    # authenticated rejection of a possibly committed REGISTER.
                    return False
                if outcome.kind == AttemptKind.REPLY and not isinstance(outcome.reply, (Result, ErrorCode)):
                    return False
            return attempt.cleanup_joined is True and not delivery_failed
        finally:
            if timer is not None:
                timer.cancel()
