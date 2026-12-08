"""Private bounded HTTP/1.1 framing adapter, with no networking or dispatch.

Import only from the optional coordinator server; the base package and
configuration remain independent of h11. The socket owner must enforce all
admission reservations and absolute deadlines and close after the single
reply, or immediately on a framing failure. No parser cycle is reused.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from http import HTTPStatus

import h11

from ._coordinator_config import normalize_authority
from ._coordinator_protocol import (
    MAX_BODY_BYTES,
    ErrorCode,
    Listener,
    Operation,
    Result,
    WireError,
    encode_response,
    resolve_route,
)
from .errors import ConfigurationError

MAX_HEADER_BYTES = 8192
MAX_HEADER_FIELDS = 32
_ALLOWED_HEADERS = frozenset({
    b"host", b"content-type", b"content-length", b"authorization",
    b"connection", b"accept", b"accept-encoding", b"user-agent",
})


@dataclass(frozen=True, slots=True)
class FramedRequest:
    """Validated framing and routing only; authenticate before decoding body."""

    operation: Operation
    authority: str
    authorization: bytes = field(repr=False)
    body: bytes = field(repr=False)


class RequestFramer:
    """One inbound request and at most one bounded response.

    The caller must receive at most `receive_budget` bytes at a time, feed
    the actual received bytes (empty bytes means EOF), and stop receiving
    on completion or any WireError. No response is available on a framing
    failure; a fully consumed, structurally valid but rejected request may
    permit only its fixed error response. In all cases the caller closes.
    """

    def __init__(self, listener: Listener, authorities: tuple[str, ...]) -> None:
        self._listener = listener
        self._authorities = frozenset(authorities)
        self._connection = h11.Connection(
            h11.SERVER, max_incomplete_event_size=MAX_HEADER_BYTES,
        )
        self._header_received = 0
        self._length: int | None = None
        self._body_received = 0
        self._body = bytearray()
        self._operation: Operation | None = None
        self._authority = ""
        self._authorization = b""
        self._request_error: ErrorCode | None = None
        self._safe_error: ErrorCode | None = None
        self._complete = False
        self._failed = False
        self._response_sent = False

    @property
    def receive_budget(self) -> int:
        """Exact remaining plaintext receive allowance for the current phase."""
        if self._complete or self._failed:
            return 0
        if self._length is None:
            return MAX_HEADER_BYTES - self._header_received
        return self._length - self._body_received

    def _validate_headers(self, request: h11.Request) -> None:
        if request.http_version != b"1.1":
            raise WireError()
        headers: dict[bytes, bytes] = {}
        if len(request.headers) > MAX_HEADER_FIELDS:
            raise WireError(ErrorCode.HEADERS_TOO_LARGE)
        for name, value in request.headers:
            if name not in _ALLOWED_HEADERS or name in headers:
                raise WireError()
            headers[name] = value

        # h11 owns parsing and normalizes equivalent Content-Length entries.
        # Require one finite, canonical *parsed* length, not a count of raw
        # header occurrences. The separate received-byte cap covers raw bytes.
        length = headers.get(b"content-length", b"")
        if not length.isdigit() or (len(length) > 1 and length.startswith(b"0")):
            raise WireError()
        if len(length) > 4:
            raise WireError(ErrorCode.BODY_TOO_LARGE)
        size = int(length)
        if size > MAX_BODY_BYTES:
            raise WireError(ErrorCode.BODY_TOO_LARGE)
        if size < 2:
            raise WireError()
        self._length = size

        try:
            authority = normalize_authority(
                headers.get(b"host", b"").decode("ascii"), allow_omitted_port=True,
            )
        except (UnicodeError, ConfigurationError):
            raise WireError() from None
        if authority not in self._authorities:
            raise WireError()
        self._authority = authority

        if headers.get(b"connection", b"").lower() != b"close":
            raise WireError()
        if headers.get(b"accept-encoding", b"identity").lower() != b"identity":
            raise WireError()
        if headers.get(b"accept", b"application/json") not in (b"application/json", b"*/*"):
            raise WireError()

        # Semantic errors on an otherwise valid frame can receive their
        # fixed response, but only once all declared bytes have been consumed.
        try:
            self._operation = resolve_route(
                self._listener, request.method.decode("ascii"), request.target.decode("ascii"),
            )
        except UnicodeError:
            raise WireError() from None
        except WireError as exc:
            self._request_error = exc.code
        if self._request_error is None:
            if headers.get(b"content-type") != b"application/json":
                self._request_error = ErrorCode.UNSUPPORTED_MEDIA
            elif b"authorization" not in headers:
                self._request_error = ErrorCode.UNAUTHENTICATED
        # The registry validates the Bearer syntax and authenticates the
        # credential; do not parse the secret, perform JSON work, or log here.
        self._authorization = headers.get(b"authorization", b"")

    def _finish(self) -> FramedRequest:
        if self._length is None or len(self._body) != self._length:
            raise WireError()
        self._complete = True
        if self._request_error is not None:
            self._safe_error = self._request_error
            raise WireError(self._request_error)
        if self._operation is None:
            raise WireError()
        return FramedRequest(
            operation=self._operation,
            authority=self._authority,
            authorization=self._authorization,
            body=bytes(self._body),
        )

    def _consume(self) -> FramedRequest | None:
        while True:
            event = self._connection.next_event()
            if event is h11.NEED_DATA:
                if self.receive_budget == 0:
                    code = (ErrorCode.HEADERS_TOO_LARGE if self._length is None
                            else ErrorCode.INVALID_REQUEST)
                    raise WireError(code)
                return None
            if isinstance(event, h11.Request) and self._length is None:
                self._validate_headers(event)
                # At Request, h11's public trailing_data is precisely the
                # received plaintext not consumed by the request-line/headers.
                # It may include some or all of the body.
                pending, closed = self._connection.trailing_data
                header_bytes = self._header_received - len(pending)
                if closed or not 1 <= header_bytes <= MAX_HEADER_BYTES:
                    raise WireError()
                if self._length is None or len(pending) > self._length:
                    raise WireError()
                self._header_received = header_bytes
                self._body_received = len(pending)
            elif isinstance(event, h11.Data) and self._length is not None:
                if len(self._body) + len(event.data) > self._body_received:
                    raise WireError()
                self._body.extend(event.data)
            elif isinstance(event, h11.EndOfMessage) and self._length is not None:
                if (len(event.headers) != 0 or self._connection.trailing_data != (b"", False)
                        or self._body_received != self._length):
                    raise WireError()
                return self._finish()
            else:
                # EOF, PAUSED, or any other event cannot complete this RPC.
                raise WireError()

    def feed(self, chunk: bytes) -> FramedRequest | None:
        """Consume only a caller-bounded receive; errors prohibit dispatch."""
        try:
            if type(chunk) is not bytes or not 1 <= len(chunk) <= self.receive_budget:
                # EOF/truncation, excess data, or calls after completion.
                self._safe_error = None
                raise WireError()
            if self._length is None:
                self._header_received += len(chunk)
            else:
                self._body_received += len(chunk)
            self._connection.receive_data(chunk)
            return self._consume()
        except h11.ProtocolError:
            self._failed = True
            self._safe_error = None
            raise WireError() from None
        except WireError:
            self._failed = True
            raise

    def serialize_response(self, response: Result | ErrorCode) -> bytes:
        """Serialize exactly one validated protocol response, or fail closed.

        Only fixed schema envelopes and headers are accepted; the caller
        sends these bytes under the original logical deadline, then closes.
        """
        if (not self._complete or self._response_sent
                or (self._failed and (self._safe_error is None or response != self._safe_error))):
            raise WireError()
        # Even a serializer failure must not permit a second attempt using
        # a parser that may have advanced its response state.
        self._response_sent = True
        if isinstance(response, Result):
            if response.operation != self._operation:
                raise WireError()
        elif not isinstance(response, ErrorCode):
            raise WireError()
        status, body = encode_response(response)
        if not 1 <= len(body) <= MAX_BODY_BYTES:
            raise WireError()
        headers = [
            (b"Content-Length", str(len(body)).encode("ascii")),
            (b"Content-Type", b"application/json"),
            (b"Connection", b"close"),
            (b"Cache-Control", b"no-store"),
        ]
        if status == 401:
            headers.append((b"WWW-Authenticate", b"Bearer"))
        elif status == 405:
            headers.append((b"Allow", b"POST"))
        try:
            head = self._connection.send(h11.Response(
                status_code=status, reason=HTTPStatus(status).phrase.encode("ascii"),
                headers=headers,
            ))
            if head is None or not 1 <= len(head) <= MAX_HEADER_BYTES:
                raise WireError()
            data = self._connection.send(h11.Data(data=body))
            end = self._connection.send(h11.EndOfMessage())
            if data != body or end != b"":
                raise WireError()
            return head + data + end
        except h11.ProtocolError:
            raise WireError() from None
