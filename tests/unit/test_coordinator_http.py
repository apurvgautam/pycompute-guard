"""Pure framing tests; no sockets, TLS, owner commands or mutation."""
from __future__ import annotations

from collections.abc import Iterable

import h11
import pytest

from pycompute_guard._coordinator_http import (
    MAX_HEADER_BYTES,
    FramedRequest,
    RequestFramer,
)
from pycompute_guard._coordinator_protocol import (
    MAX_BODY_BYTES,
    ERROR_STATUS,
    ErrorCode,
    Listener,
    Operation,
    WireError,
    build_result,
    parse_response,
)

_AUTH = b"Bearer " + b"f" * 64
_BODY = b'{"domain_id":"' + b"1" * 32 + b'"}'


def _headers(
    body: bytes = _BODY,
    *,
    method: bytes = b"POST",
    target: bytes = b"/v1/registration/status",
    version: bytes = b"1.1",
    host: bytes = b"server.example:8744",
    changes: Iterable[tuple[bytes, bytes | None]] = (),
    additional: Iterable[tuple[bytes, bytes]] = (),
) -> bytes:
    fields = {
        b"Host": host,
        b"Content-Length": str(len(body)).encode("ascii"),
        b"Content-Type": b"application/json",
        b"Authorization": _AUTH,
        b"Connection": b"close",
    }
    for name, value in changes:
        if value is None:
            del fields[name]
        else:
            fields[name] = value
    start = method + b" " + target + b" HTTP/" + version + b"\r\n"
    return start + b"".join(
        name + b": " + value + b"\r\n"
        for name, value in [*fields.items(), *additional]
    ) + b"\r\n"


def _framer(*authorities: str) -> RequestFramer:
    return RequestFramer(Listener.OBSERVE, authorities or ("server.example:8744",))


def _frame(framer: RequestFramer, data: bytes) -> FramedRequest:
    offset = 0
    while offset < len(data):
        amount = min(framer.receive_budget, len(data) - offset)
        assert amount > 0
        request = framer.feed(data[offset:offset + amount])
        offset += amount
        if request is not None:
            assert offset == len(data)
            return request
    raise AssertionError("request did not complete")


def _assert_closed(framer: RequestFramer) -> None:
    assert framer.receive_budget == 0
    with pytest.raises(WireError):
        framer.serialize_response(ErrorCode.INVALID_REQUEST)


@pytest.mark.parametrize("chunk_size", [1, 7, 4096, MAX_HEADER_BYTES])
def test_incremental_valid_request(chunk_size: int) -> None:
    framer = _framer()
    data = _headers(additional=(
        (b"Accept", b"application/json"),
        (b"Accept-Encoding", b"identity"),
        (b"User-Agent", b"test-client"),
    )) + _BODY
    request = None
    offset = 0
    while offset < len(data):
        assert framer.receive_budget > 0
        amount = min(chunk_size, framer.receive_budget, len(data) - offset)
        request = framer.feed(data[offset:offset + amount])
        offset += amount
        if request is not None:
            assert offset == len(data)
    assert request is not None
    assert request.operation == Operation.REGISTRATION_STATUS
    assert request.authority == "server.example:8744"
    assert request.authorization == _AUTH and request.body == _BODY
    assert "Bearer" not in repr(request) and "domain_id" not in repr(request)
    assert "Bearer" not in repr(framer)
    assert framer.receive_budget == 0


def test_prefetch_counts_only_unconsumed_header_budget_bytes() -> None:
    framer = _framer()
    head = _headers()
    assert framer.receive_budget == MAX_HEADER_BYTES
    assert framer.feed(head[:-10]) is None
    assert framer.receive_budget == MAX_HEADER_BYTES - len(head) + 10
    # Upon Request, already buffered body bytes count against the body budget.
    assert framer.feed(head[-10:] + _BODY[:12]) is None
    assert framer.receive_budget == len(_BODY) - 12
    request = framer.feed(_BODY[12:])
    assert request is not None
    assert request.body == _BODY


def _padded_headers(size: int) -> bytes:
    base = _headers(additional=((b"User-Agent", b"x"),))
    return _headers(additional=((b"User-Agent", b"x" * (size - len(base) + 1)),))


def test_exact_raw_header_bound_independent_of_body_size() -> None:
    framer = _framer()
    head = _padded_headers(MAX_HEADER_BYTES)
    assert len(head) == MAX_HEADER_BYTES
    assert framer.feed(head) is None
    assert framer.receive_budget == len(_BODY)
    assert framer.feed(_BODY) is not None

    framer = _framer()
    larger = _padded_headers(MAX_HEADER_BYTES + 1)
    with pytest.raises(WireError):
        framer.feed(larger[:MAX_HEADER_BYTES])
    _assert_closed(framer)


def test_body_accepts_exact_maximum_and_rejects_oversize_declared_length() -> None:
    body = b"{" + b" " * (MAX_BODY_BYTES - 2) + b"}"
    framer = _framer()
    request = _frame(framer, _headers(body) + body)
    assert request.body == body
    framer = _framer()
    with pytest.raises(WireError) as error:
        framer.feed(_headers(body + b" "))
    assert error.value.code == ErrorCode.BODY_TOO_LARGE
    _assert_closed(framer)


@pytest.mark.parametrize("host", [b"SERVER.EXAMPLE", b"server.example:443", b"Server.Example:00443"])
def test_https_default_and_canonical_authorities(host: bytes) -> None:
    request = _frame(_framer("server.example:443"), _headers(host=host) + _BODY)
    assert request.authority == "server.example:443"


def test_omitted_host_port_does_not_use_listener_port() -> None:
    framer = _framer()
    with pytest.raises(WireError):
        framer.feed(_headers(host=b"server.example") + _BODY)
    _assert_closed(framer)


@pytest.mark.parametrize(
    "changes",
    [
        ((b"Content-Length", None),),
        ((b"Content-Length", b"1"),),
        ((b"Content-Length", b"0"),),
        ((b"Content-Length", b"0049"),),
        ((b"Content-Length", b"invalid"),),
        ((b"Host", None),),
        ((b"Host", b"other.example:8744"),),
        ((b"Host", b"server.example.:8744"),),
        ((b"Connection", None),),
        ((b"Connection", b"keep-alive"),),
        ((b"Accept-Encoding", b"gzip"),),
        ((b"Accept", b"text/plain"),),
    ],
)
def test_invalid_required_headers_fail_closed(
    changes: tuple[tuple[bytes, bytes | None], ...],
) -> None:
    framer = _framer()
    with pytest.raises(WireError) as error:
        framer.feed(_headers(changes=changes) + _BODY)
    assert "Bearer" not in str(error.value)
    _assert_closed(framer)


@pytest.mark.parametrize(
    "additional",
    [
        ((b"Accept", b"*/*"), (b"Accept", b"*/*")),
        ((b"Cookie", b"test=1"),),
        ((b"Content-Encoding", b"gzip"),),
        ((b"Expect", b"100-continue"),),
        ((b"Forwarded", b"for=unknown"),),
        ((b"Host", b"server.example:8744"),),
        ((b"Authorization", _AUTH),),
        tuple((b"User-Agent", b"test") for _ in range(33)),
    ],
)
def test_duplicate_unrecognized_and_excess_parsed_headers(
    additional: tuple[tuple[bytes, bytes], ...],
) -> None:
    framer = _framer()
    with pytest.raises(WireError):
        framer.feed(_headers(additional=additional) + _BODY)
    _assert_closed(framer)


def test_parser_can_normalize_identical_canonical_content_lengths() -> None:
    # Exercise the documented h11 normalization on a single ordinary body.
    # Parsed header-count validation is not raw duplicate-field detection.
    length = str(len(_BODY)).encode("ascii")
    request = _frame(_framer(), _headers(additional=((b"Content-Length", length),)) + _BODY)
    assert request.body == _BODY


def test_wrong_http_version_and_truncated_request_close() -> None:
    framer = _framer()
    with pytest.raises(WireError):
        framer.feed(_headers(version=b"1.0") + _BODY)
    _assert_closed(framer)

    for data in (_headers()[:-1], _headers() + _BODY[:-1]):
        framer = _framer()
        assert framer.feed(data) is None
        with pytest.raises(WireError):
            framer.feed(b"")
        _assert_closed(framer)


def test_receive_over_budget_and_unexpected_trailing_data_fail_closed() -> None:
    framer = _framer()
    with pytest.raises(WireError):
        framer.feed(b"x" * (MAX_HEADER_BYTES + 1))
    _assert_closed(framer)

    # The caller must respect the body budget after the header transition.
    framer = _framer()
    assert framer.feed(_headers()) is None
    with pytest.raises(WireError):
        framer.feed(_BODY + b" ")
    _assert_closed(framer)

    # Prefetched bytes outside the declared body are not part of this RPC.
    framer = _framer()
    with pytest.raises(WireError):
        framer.feed(_headers() + _BODY + b" ")
    _assert_closed(framer)


def _decode_response(wire: bytes, request: bytes) -> tuple[int, dict[bytes, bytes], bytes]:
    # Use the public h11 parser as an ordinary HTTP client, with the same
    # request state that the server responded to.
    client = h11.Connection(h11.CLIENT)
    client.send(h11.Request(method=b"POST", target=b"/v1/registration/status",
                            headers=[(b"Host", b"server.example:8744"),
                                     (b"Content-Length", str(len(request)).encode("ascii")),
                                     (b"Connection", b"close")]))
    client.send(h11.Data(data=request))
    client.send(h11.EndOfMessage())
    client.receive_data(wire)
    head = client.next_event()
    assert isinstance(head, h11.Response)
    body = client.next_event()
    assert isinstance(body, h11.Data)
    assert isinstance(client.next_event(), h11.EndOfMessage)
    assert client.trailing_data == (b"", False)
    fields = dict(head.headers)
    assert fields[b"content-length"] == str(len(body.data)).encode("ascii")
    assert fields[b"content-type"] == b"application/json"
    assert fields[b"connection"] == b"close"
    assert fields[b"cache-control"] == b"no-store"
    expected = {b"content-length", b"content-type", b"connection", b"cache-control"}
    if head.status_code == 401:
        assert fields[b"www-authenticate"] == b"Bearer"
        expected.add(b"www-authenticate")
    if head.status_code == 405:
        assert fields[b"allow"] == b"POST"
        expected.add(b"allow")
    assert fields.keys() == expected
    return head.status_code, fields, bytes(body.data)


@pytest.mark.parametrize("code", list(ErrorCode))
def test_fixed_bounded_response_error_serialization(code: ErrorCode) -> None:
    framer = _framer()
    _frame(framer, _headers() + _BODY)
    wire = framer.serialize_response(code)
    status, _, body = _decode_response(wire, _BODY)
    assert status == ERROR_STATUS[code]
    assert len(wire) - len(body) <= MAX_HEADER_BYTES
    assert len(body) <= MAX_BODY_BYTES
    assert parse_response(Operation.REGISTRATION_STATUS, status, body) == code
    with pytest.raises(WireError):
        framer.serialize_response(code)
    with pytest.raises(WireError):
        framer.feed(_headers() + _BODY)


@pytest.mark.parametrize(
    ("kwargs", "code"),
    [
        ({"method": b"GET"}, ErrorCode.METHOD_NOT_ALLOWED),
        ({"target": b"/v1/acquire"}, ErrorCode.UNKNOWN_OPERATION),
        ({"target": b"/v1/registration/status/"}, ErrorCode.UNKNOWN_OPERATION),
        ({"changes": ((b"Content-Type", b"text/plain"),)}, ErrorCode.UNSUPPORTED_MEDIA),
        ({"changes": ((b"Authorization", None),)}, ErrorCode.UNAUTHENTICATED),
    ],
)
def test_fully_framed_semantic_error_allows_only_fixed_reply(
    kwargs: dict[str, object], code: ErrorCode,
) -> None:
    framer = _framer()
    head = _headers(**kwargs)  # type: ignore[arg-type]
    assert framer.feed(head) is None
    with pytest.raises(WireError) as error:
        framer.feed(_BODY)
    assert error.value.code == code
    assert framer.receive_budget == 0
    wire = framer.serialize_response(code)
    status, _, body = _decode_response(wire, _BODY)
    assert parse_response(Operation.REGISTRATION_STATUS, status, body) == code
    with pytest.raises(WireError):
        framer.serialize_response(code)


def test_success_serialization_and_one_request() -> None:
    result = build_result(Operation.REGISTRATION_STATUS, {
        "domain_id": "1" * 32,
        "project_id": "project",
        "slot_id": "slot",
        "generation": 0,
        "boot_nonce": None,
        "status": "NEVER",
        "lanes": 2,
    })
    framer = _framer()
    _frame(framer, _headers() + _BODY)
    status, _, body = _decode_response(framer.serialize_response(result), _BODY)
    assert status == 200
    assert parse_response(Operation.REGISTRATION_STATUS, status, body) == result

    framer = _framer()
    _frame(framer, _headers() + _BODY)
    # A completed framer never returns another request even if erroneously fed.
    with pytest.raises(WireError):
        framer.feed(_headers() + _BODY)
    _assert_closed(framer)
