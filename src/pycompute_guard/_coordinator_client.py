"""Private one-attempt coordinator HTTPS client (Linux DNS/IPv4 foundation).

An owner must reserve its lane/lifecycle operation before constructing an
attempt, and independently disarm it at the exposed absolute deadline. A
timeout is a logical decision, never proof that the request did not commit.
The attempt remains accounted until its transport cleanup positively joins.

A Linux DNS origin uses one owned, positively joined IPv4 resolver thread
before the HTTP attempt. The numeric connection preserves the original Host
authority and verified DNS SAN identity using HTTPX's public sni_hostname
extension. Deployment/backend resource and performance certification is still
required; no universal NSS bound or public DNS support claim follows.
"""
from __future__ import annotations

import asyncio
import ipaddress
import re
import ssl
import sys
from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import dataclass, field
from enum import StrEnum
from http import HTTPStatus
from http.cookiejar import Cookie, CookieJar, DefaultCookiePolicy
from typing import cast
from urllib.request import Request as CookieRequest

from ._coordinator_config import SharedConfig, normalize_origin, validate_domain_id, validate_id
from ._coordinator_dns_profile import _DnsProfile
from ._coordinator_files import ProtectedFilePolicy, load_credential
from ._coordinator_protocol import (
    ERROR_STATUS,
    MAX_BODY_BYTES,
    ROUTES,
    ErrorCode,
    Listener,
    Operation,
    ProtocolError,
    Request,
    Result,
    Role,
    WireError,
    _check_diagnostic_response_identity,
    check_request_scope,
    check_response_identity,
    encode_request,
    parse_response,
)
from ._coordinator_resolver import Resolver
from ._coordinator_tls import build_client_tls_context
from ._shared_trace import _RpcTraceTap
from .errors import ConfigurationError, LifecycleError, UnavailableError

try:
    import httpx
except ModuleNotFoundError as exc:
    if exc.name != "httpx":
        raise
    raise ImportError("Install pycompute-guard[shared] for coordinator HTTPS") from None


RPC_DEADLINE_SECONDS = 2.0
# Inactivity timeouts, not elapsed-time guarantees. The owner accounts for
# work past the absolute deadline until positive cleanup.
_PHASE_TIMEOUT_SECONDS = 0.75
_MAX_HEADER_BYTES = 8192
_MAX_HEADER_FIELDS = 32
_STATUSES = frozenset({200, *ERROR_STATUS.values()})
_TOKEN = re.compile(rb"[a-f0-9]{64}")


class _DenyCookies(DefaultCookiePolicy):
    def set_ok(self, cookie: Cookie, request: CookieRequest) -> bool:
        return False

    def return_ok(self, cookie: Cookie, request: CookieRequest) -> bool:
        return False


class AttemptKind(StrEnum):
    REPLY = "REPLY"
    UNAVAILABLE = "UNAVAILABLE"
    PROTOCOL_ERROR = "PROTOCOL_ERROR"
    TIMEOUT = "TIMEOUT"
    CANCELLED = "CANCELLED"
    CLEANUP_UNCONFIRMED = "CLEANUP_UNCONFIRMED"


@dataclass(frozen=True, slots=True)
class AttemptOutcome:
    kind: AttemptKind
    reply: Result | ErrorCode | None = field(default=None, repr=False)


def _response_length(response: httpx.Response) -> int:
    """Check *parser-visible* response status and headers, not raw wire bytes."""
    status = response.status_code
    if response.http_version != "HTTP/1.1" or status not in _STATUSES:
        raise ProtocolError()
    # HTTPX documents these response extensions as byte strings. Checking the
    # raw reason phrase avoids a lossy ASCII decode in its convenience accessor.
    reason = response.extensions.get("reason_phrase")
    phrases = {HTTPStatus(status).phrase.encode("ascii")}
    if status == 413:
        # Standard phrase changed across supported Python minors.
        phrases.update({b"Request Entity Too Large", b"Content Too Large"})
    if type(reason) is not bytes or reason not in phrases:
        raise ProtocolError()
    headers = response.headers.raw
    if len(headers) > _MAX_HEADER_FIELDS:
        raise ProtocolError()
    expected = {
        b"content-type": b"application/json",
        b"connection": b"close",
        b"cache-control": b"no-store",
    }
    if status == 401:
        expected[b"www-authenticate"] = b"Bearer"
    elif status == 405:
        expected[b"allow"] = b"POST"
    length: int | None = None
    seen: set[bytes] = set()
    # HTTP/1.1 SP status SP phrase CRLF; final CRLF. Account for reconstructed
    # decoded fields, including ': ' and CRLF. Parser normalization can hide
    # equivalent raw Content-Length duplicates or original whitespace.
    total = len(b"HTTP/1.1 000 \r\n\r\n") + len(reason)
    for name, value in headers:
        total += len(name) + len(value) + 4
        if total > _MAX_HEADER_BYTES:
            raise ProtocolError()
        name = name.lower()
        if name in seen:
            raise ProtocolError()
        seen.add(name)
        if name == b"content-length":
            if not 1 <= len(value) <= 4 or not value.isdigit():
                raise ProtocolError()
            length = int(value)
            if not 2 <= length <= MAX_BODY_BYTES or str(length).encode("ascii") != value:
                raise ProtocolError()
        elif name not in expected or value != expected[name]:
            # Includes Set-Cookie/Set-Cookie2, encoding, redirects and arbitrary
            # additions. They cannot become valid owner observations.
            raise ProtocolError()
    if length is None or seen != {b"content-length", *expected}:
        raise ProtocolError()
    return length


class _RpcTransportOwner:
    """Common attempt ownership and verified transport, without role policy."""

    def __init__(
        self, *, origins: dict[Listener, str], ssl_context: ssl.SSLContext,
        credential: bytes, domain_id: str,
    ) -> None:
        host = next(iter(origins.values()))[8:].rsplit(":", 1)[0]
        # Numeric origins bypass the helper. The candidate explicit DNS
        # lookup path is Linux-only and never falls back to ambient HTTPX DNS.
        try:
            ipaddress.IPv4Address(host)
        except ValueError:
            if sys.platform != "linux":
                raise UnavailableError("Coordinator DNS transport requires Linux") from None
            self._dns_host: str | None = host
        else:
            self._dns_host = None
        if (
            not ssl.HAS_NEVER_CHECK_COMMON_NAME
            or ssl_context.protocol != ssl.PROTOCOL_TLS_CLIENT
            or ssl_context.verify_mode != ssl.CERT_REQUIRED
            or not ssl_context.check_hostname
            or ssl_context.hostname_checks_common_name
            or ssl_context.minimum_version != ssl.TLSVersion.TLSv1_2
            or ssl_context.keylog_filename is not None
            or ssl_context.cert_store_stats()["x509_ca"] < 1
        ):
            raise ConfigurationError("Invalid coordinator client TLS context")
        if type(credential) is not bytes or not _TOKEN.fullmatch(credential):
            raise ConfigurationError("Invalid coordinator credential")
        self._origins: dict[Listener, str] = origins
        # Must be created by build_client_tls_context by the provisioner and
        # never modified by the owner while serving.
        self._ssl_context: ssl.SSLContext = ssl_context
        self._credential: bytes = credential
        self._domain_id: str = validate_domain_id(domain_id)
        self._active: dict[int | None, RpcAttempt] = {}
        self._dns_profile: _DnsProfile | None = None

    def _new_attempt(
        self, request: Request, *, lanes: int | None = None,
        trace_tap: _RpcTraceTap | None = None,
    ) -> RpcAttempt:
        lane = request.fields.get("lane")
        reservation = lane if type(lane) is int else None
        if reservation in self._active:
            raise LifecycleError("Previous coordinator attempt cleanup has not joined")
        attempt = RpcAttempt(self, request, lanes=lanes, reservation=reservation,
                             trace_tap=trace_tap)
        self._active[reservation] = attempt
        return attempt

    def _check_response(self, request: Request, result: Result, lanes: int | None) -> None:
        raise NotImplementedError


class CoordinatorClient(_RpcTransportOwner):
    """Validated, immutable provisioned settings; no persistent HTTP client.

    The state owner sets the concurrency ceiling across reservations and supplies
    authoritative lane limits. This class additionally refuses reuse of a lane
    or lifecycle reservation until its previous attempt positively joins.
    A failed close leaves that reservation poisoned, not released. The owner
    must stop admissions but can still use different settlement reservations.
    """

    def __init__(
        self, *, acquire_url: str, observe_url: str, settlement_url: str,
        ssl_context: ssl.SSLContext, credential: bytes,
        role: Role, domain_id: str, slot_id: str | None = None,
        project_id: str | None = None,
    ) -> None:
        origins = tuple(normalize_origin(value) for value in (
            acquire_url, observe_url, settlement_url,
        ))
        hosts = {origin[8:].rsplit(":", 1)[0] for origin in origins}
        if len(hosts) != 1 or len(set(origins)) != 3:
            raise ConfigurationError("Invalid coordinator origins")
        super().__init__(
            origins=dict(zip((Listener.ACQUIRE, Listener.OBSERVE, Listener.SETTLEMENT), origins)),
            ssl_context=ssl_context, credential=credential, domain_id=domain_id,
        )
        if not isinstance(role, Role):
            raise ConfigurationError("Invalid coordinator role")
        if role == Role.SLOT and (slot_id is None or project_id is None):
            raise ConfigurationError("Missing coordinator enrollment identity")
        if role == Role.ADMIN and slot_id is not None:
            raise ConfigurationError("Invalid coordinator admin identity")
        self._role = role
        self._slot_id = None if slot_id is None else validate_id(slot_id)
        self._project_id = None if project_id is None else validate_id(project_id)

    @classmethod
    def from_shared_config(cls, config: SharedConfig, policy: ProtectedFilePolicy, *,
                           dns_profile: _DnsProfile | None = None) -> CoordinatorClient:
        """Explicit provisioning step; not invoked by standalone guards."""
        context = build_client_tls_context(config.ca_file, policy)
        credential = load_credential(config.credential_file, policy)
        client = cls(
            acquire_url=config.acquire_url, observe_url=config.observe_url,
            settlement_url=config.settlement_url, ssl_context=context, credential=credential,
            role=Role.SLOT, domain_id=config.domain_id, slot_id=config.slot_id,
            project_id=config.project_id,
        )
        client._dns_profile = dns_profile
        return client

    def attempt(self, request: Request, *, lanes: int | None = None,
                _trace_tap: _RpcTraceTap | None = None) -> RpcAttempt:
        check_request_scope(
            request, role=self._role, domain_id=self._domain_id,
            slot_id=self._slot_id, lanes=lanes,
        )
        if self._dns_profile is not None:
            if lanes is not None and lanes != 1:
                raise LifecycleError("The DNS enrollment must have exactly one lane")
            self._dns_profile.verify_runtime()
        return self._new_attempt(request, lanes=lanes, trace_tap=_trace_tap)

    def _check_response(self, request: Request, result: Result, lanes: int | None) -> None:
        check_response_identity(
            request, result, role=self._role, slot_id=self._slot_id,
            project_id=self._project_id, lanes=lanes,
        )


class _DiagnosticClient(_RpcTransportOwner):
    """One explicit origin and exactly one diagnostic/admin request.

    The authenticated coordinator determines the credential's enrolled role.
    Unlike the guard, the CLI has no provisioned project or self-slot claim.
    It may not submit any guard/lifecycle/work operation.
    """

    def __init__(
        self, *, origin: str, request: Request, ssl_context: ssl.SSLContext,
        credential: bytes,
    ) -> None:
        if request.operation not in (
            Operation.STATUS, Operation.PROJECTS, Operation.FENCE, Operation.RECOVER,
        ):
            raise WireError()
        super().__init__(
            origins={ROUTES[request.operation].listener: normalize_origin(origin)},
            ssl_context=ssl_context, credential=credential,
            domain_id=validate_domain_id(request.fields["domain_id"]),
        )
        self._request = request
        self._used = False

    def attempt(self) -> RpcAttempt:
        if self._used:
            raise LifecycleError("Diagnostic client allows one attempt")
        self._used = True
        return self._new_attempt(self._request)

    def _check_response(self, request: Request, result: Result, lanes: int | None) -> None:
        _check_diagnostic_response_identity(request, result)


class RpcAttempt:
    """One execution and one cleanup, both under the same owner reservation.

    `deadline` is usable by the owner without waiting for cleanup. `outcome`
    reports logical timeout/cancellation while cleanup may still be pending.
    `run` returns only after joining the exchange; CLEANUP_UNCONFIRMED or a
    false cleanup_joined flag permanently retain the reservation. The caller
    must not infer any ledger state from a non-REPLY outcome.
    """

    def __init__(
        self, owner: _RpcTransportOwner, request: Request, *,
        lanes: int | None, reservation: int | None,
        trace_tap: _RpcTraceTap | None = None,
    ) -> None:
        self._owner = owner
        self._request = request
        self._lanes = lanes
        self._reservation = reservation
        self._trace_tap = trace_tap
        self._loop = asyncio.get_running_loop()
        self._deadline = self._loop.time() + RPC_DEADLINE_SECONDS
        self._started = False
        self._stop_requested = False
        self._cleanup_joined = False
        self._outcome: AttemptOutcome | None = None
        self._resolver: Resolver | None = None
        self._runner: asyncio.Task[object] | None = None
        self._runner_cancel_count = 0

    @property
    def deadline(self) -> float:
        return self._deadline

    @property
    def outcome(self) -> AttemptOutcome | None:
        return self._outcome

    @property
    def cleanup_joined(self) -> bool:
        return self._cleanup_joined

    def _trace_observation(self, event: str, reason: str | None = None) -> None:
        if self._trace_tap is not None:
            try:
                self._trace_tap(event, reason, self._loop.time())
            except Exception:
                # Diagnostic failure is never a logical reply or a reason to
                # skip physical cleanup.
                pass

    def _stopped(self) -> bool:
        # A cancellation request can be pending on the wrapper while the
        # exchange resumes from resolution. Observe it before starting HTTP,
        # even if run() has not yet received CancelledError and set its flag.
        return (
            self._stop_requested
            or self._loop.time() >= self.deadline
            or (self._runner is not None
                and self._runner.cancelling() > self._runner_cancel_count)
        )

    async def _exchange(self) -> AttemptOutcome:
        """Never detached. Let HTTPX finish its own timeout/close pathway.

        In particular, injecting asyncio.CancelledError into HTTPcore's TLS
        setup can interrupt it before the connected stream is owned by the
        pool. We do not cancel the child at logical expiry; signal stop
        cooperatively, close as soon as the active phase unwinds and join.
        Inactivity-limited phases may outlast the deadline (e.g. a drip of
        response headers). A stalled cleanup stays reserved indefinitely.
        """
        client: httpx.AsyncClient | None = None
        transport: httpx.AsyncHTTPTransport | None = None
        response: httpx.Response | None = None
        outcome = AttemptOutcome(AttemptKind.UNAVAILABLE)
        cleanup_ok = True
        try:
            if self._stopped():
                return AttemptOutcome(AttemptKind.TIMEOUT)
            request = self._request
            origin = self._owner._origins[ROUTES[request.operation].listener]
            destination = origin
            extensions: dict[str, str] = {}
            dns_host = self._owner._dns_host
            if dns_host is not None:
                port = int(origin.rsplit(":", 1)[1])
                self._resolver = Resolver(dns_host, port)
                # Construction does not start the thread. Do not start any
                # work after the deadline/owner cancellation has won.
                if self._stopped():
                    self._resolver = None
                    return AttemptOutcome(AttemptKind.TIMEOUT)
                address = await self._resolver.resolve()
                if not self._resolver.cleanup_joined:
                    return AttemptOutcome(AttemptKind.CLEANUP_UNCONFIRMED)
                self._resolver = None
                if self._stopped():
                    return AttemptOutcome(AttemptKind.TIMEOUT)
                if address is None:
                    return AttemptOutcome(AttemptKind.UNAVAILABLE)
                profile = self._owner._dns_profile
                if profile is not None and not profile.allows_address(address):
                    return AttemptOutcome(AttemptKind.UNAVAILABLE)
                destination = f"https://{address}:{port}"
                extensions["sni_hostname"] = dns_host
            context = self._owner._ssl_context
            limits = httpx.Limits(max_connections=1, max_keepalive_connections=0)
            transport = httpx.AsyncHTTPTransport(
                verify=context, trust_env=False, http1=True, http2=False,
                limits=limits, proxy=None, retries=0,
            )
            jar = CookieJar(policy=_DenyCookies())
            client = httpx.AsyncClient(
                verify=context, trust_env=False, http1=True, http2=False,
                limits=limits, proxy=None, follow_redirects=False, transport=transport,
                cookies=jar, timeout=httpx.Timeout(_PHASE_TIMEOUT_SECONDS),
            )
            body = encode_request(request)
            headers = {
                "Host": origin[8:], "Content-Type": "application/json",
                "Content-Length": str(len(body)), "Connection": "close",
                "Accept": "application/json", "Accept-Encoding": "identity",
                "User-Agent": "pycompute-guard/1",
                "Authorization": "Bearer " + self._owner._credential.decode("ascii"),
            }
            outgoing = httpx.Request("POST", destination + request.operation.value,
                                     headers=headers, content=body, extensions=extensions)
            if self._stopped():
                return AttemptOutcome(AttemptKind.TIMEOUT)
            self._trace_observation("rpc_http_send")
            response = await client.send(outgoing, stream=True, follow_redirects=False)
            if self._stopped():
                return AttemptOutcome(AttemptKind.TIMEOUT)
            length = _response_length(response)
            data = bytearray()
            # HTTPX 0.28's public iterator is an async generator. Close it
            # explicitly even when rejecting midway; do not defer its
            # finalization to a background async-generator hook.
            stream = cast(AsyncGenerator[bytes, None], response.aiter_raw())
            async with aclosing(stream):
                async for chunk in stream:
                    if self._stopped():
                        return AttemptOutcome(AttemptKind.TIMEOUT)
                    if len(data) + len(chunk) > length:
                        raise ProtocolError()
                    data.extend(chunk)
            if len(data) != length or len(jar):
                raise ProtocolError()
            reply = parse_response(request.operation, response.status_code, bytes(data))
            if isinstance(reply, Result):
                self._owner._check_response(request, reply, self._lanes)
            # The validated response exists before explicit response/client
            # cleanup below. HTTPX may internally finish closing its body
            # stream earlier; this is parser completion, not raw arrival.
            if self._trace_tap is not None:
                # Allowlisted parsed row/status or error category only. A
                # later owner timeout may discard even a GRANTED receipt.
                state = reply.fields.get("state") if isinstance(reply, Result) else None
                category = ("result:" + state if isinstance(state, str) else
                            "result" if isinstance(reply, Result) else "error:" + reply.name)
                self._trace_observation("rpc_validated_receipt", category)
            outcome = AttemptOutcome(AttemptKind.REPLY, reply)
        except (ProtocolError, httpx.RemoteProtocolError):
            outcome = AttemptOutcome(AttemptKind.PROTOCOL_ERROR)
        except httpx.RequestError:
            # Sanitized transport uncertainty, including inactive phase timeout.
            pass
        except asyncio.CancelledError:
            # Event-loop teardown or unauthorized child cancellation is not a
            # positive join of backend resources. Poison this reservation.
            cleanup_ok = False
            outcome = AttemptOutcome(AttemptKind.CLEANUP_UNCONFIRMED)
        except Exception:
            # An unexpected backend/decoder failure may have interrupted close
            # before the library can report it. Do not permit another attempt.
            cleanup_ok = False
            outcome = AttemptOutcome(AttemptKind.CLEANUP_UNCONFIRMED)
        finally:
            if response is not None:
                try:
                    await response.aclose()
                except (Exception, asyncio.CancelledError):
                    cleanup_ok = False
            try:
                if client is not None:
                    await client.aclose()
                elif transport is not None:
                    await transport.aclose()
            except (Exception, asyncio.CancelledError):
                cleanup_ok = False
            if self._resolver is not None and not self._resolver.cleanup_joined:
                cleanup_ok = False
            self._cleanup_joined = cleanup_ok
        if not cleanup_ok:
            return AttemptOutcome(AttemptKind.CLEANUP_UNCONFIRMED)
        return outcome

    async def run(self) -> AttemptOutcome:
        if self._started or asyncio.get_running_loop() != self._loop:
            raise LifecycleError("Coordinator attempt cannot be run twice or on another loop")
        self._started = True
        self._runner = asyncio.current_task()
        if self._runner is not None:
            self._runner_cancel_count = self._runner.cancelling()
        task = self._loop.create_task(self._exchange())
        cancelled = False
        try:
            try:
                # asyncio.wait does not propagate timeout/cancellation to the
                # child. At logical expiry request cooperative close, then
                # continue owning its physical cleanup even under cancellation.
                await asyncio.wait({task}, timeout=max(0.0, self.deadline - self._loop.time()))
            except asyncio.CancelledError:
                cancelled = True
            if cancelled or self._stopped() or not task.done():
                self._stop_requested = True
                self._outcome = AttemptOutcome(
                    AttemptKind.CANCELLED if cancelled else AttemptKind.TIMEOUT,
                )
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    cancelled = True
                    self._stop_requested = True
                    self._outcome = AttemptOutcome(AttemptKind.CANCELLED)
            if task.cancelled() or not self._cleanup_joined:
                self._outcome = AttemptOutcome(AttemptKind.CLEANUP_UNCONFIRMED)
            else:
                result = task.result()
                if cancelled:
                    self._outcome = AttemptOutcome(AttemptKind.CANCELLED)
                elif self._stopped():
                    self._outcome = AttemptOutcome(AttemptKind.TIMEOUT)
                else:
                    self._outcome = result
            if cancelled:
                raise asyncio.CancelledError()
            return self._outcome
        finally:
            self._runner = None
            if self._cleanup_joined and task.done() and not task.cancelled():
                del self._owner._active[self._reservation]
