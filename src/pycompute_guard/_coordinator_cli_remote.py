"""Private remote coordinator CLI backend; one typed authenticated request."""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
import sys
from typing import TYPE_CHECKING

from ._coordinator_config import hostname_part, normalize_origin, validate_domain_id, validate_path
from ._coordinator_files import (
    FileKind, ProtectedFilePolicy, _effective_uid, load_credential, load_protected_file,
)
from ._coordinator_protocol import (
    ErrorCode, Operation, Request, Result, WireError, WireValue,
    _json_value, build_request, encode_request, parse_recovery_request_file,
)
from ._coordinator_tls import build_client_tls_context
from ._diagnostic_cli import emit_human_result, emit_json
from .errors import ConfigurationError

if TYPE_CHECKING:
    from ._coordinator_client import _DiagnosticClient, AttemptOutcome

_COMMANDS = {
    "status": Operation.STATUS,
    "projects": Operation.PROJECTS,
    "doctor": Operation.STATUS,
    "fence": Operation.FENCE,
    "recover": Operation.RECOVER,
}
_COUNT = re.compile(r"[0-9]+", re.ASCII)
_VALIDATION_ERRORS = frozenset({
    ErrorCode.INVALID_REQUEST, ErrorCode.BODY_TOO_LARGE,
    ErrorCode.HEADERS_TOO_LARGE, ErrorCode.UNSUPPORTED_MEDIA,
})
_RECOVERY_RECOMMENDATIONS = {
    "NONE": None,
    "RETAIN_RECONCILE": "WAIT_FOR_RECONCILIATION",
    "VERIFY_CONTAINMENT": "VERIFY_CONTAINMENT",
    "FULL_DOMAIN_RECOVERY": "FOLLOW_DOMAIN_RECOVERY_RUNBOOK",
}


def _count(value: object, default: int | None = None) -> int:
    if value is None and default is not None:
        return default
    if type(value) is int:
        return value
    if type(value) is not str or len(value) > 16 or not _COUNT.fullmatch(value):
        raise ConfigurationError("Invalid count")
    return int(value)


def _policy() -> ProtectedFilePolicy:
    uid = _effective_uid()
    return ProtectedFilePolicy(uid, tuple(sorted({0, uid})))


def _request(command: str, args: argparse.Namespace, domain_id: str) -> Request:
    operation = _COMMANDS[command]
    fields: dict[str, object] = {"domain_id": domain_id}
    if command == "doctor":
        fields.update(slot_id=getattr(args, "slot_id", None), after_lane=0, limit=1)
    elif operation == Operation.STATUS:
        fields.update(slot_id=getattr(args, "slot_id", None),
                      after_lane=_count(getattr(args, "after_lane", None), 0),
                      limit=_count(getattr(args, "limit", None), 8))
    elif operation == Operation.PROJECTS:
        fields.update(after=_count(getattr(args, "after", None), 0),
                      limit=_count(getattr(args, "limit", None), 8))
    elif operation == Operation.FENCE:
        fields.update(slot_id=args.slot_id, generation=_count(args.generation))
    else:
        body = load_protected_file(
            validate_path(args.request_file), FileKind.RECOVERY, _policy(),
        ).data
        return parse_recovery_request_file(domain_id, body)
    return build_request(operation, fields)


async def _run_attempt(client: _DiagnosticClient) -> AttemptOutcome:
    return await client.attempt().run()


def _human_value(value: WireValue) -> str:
    if value is None:
        return "unknown"
    return json.dumps(_json_value(value), allow_nan=False, sort_keys=True)


def _doctor_result(result: Result) -> dict[str, object]:
    fields = result.fields
    hint = fields["recovery_hint"]
    recommendation = _RECOVERY_RECOMMENDATIONS[str(hint)]
    return {
        "context": fields["scope"],
        "readiness": fields["readiness"],
        "counts": {
            "charged": fields["active"],
            "queued": fields["queued"],
            "uncertain": fields["uncertain"],
        },
        "recovery_hint": hint,
        "recommendations": [recommendation] if recommendation is not None else [],
    }


def _emit(command: str, *, machine: bool, result: Result | None, error: str | None,
          exit_code: int) -> int:
    projection = _doctor_result(result) if command == "doctor" and result is not None else None
    if machine:
        if command == "doctor":
            emit_json("coordinator_doctor", projection, error)
        else:
            emit_json(command, _json_value(result.fields) if result is not None else None, error)
    else:
        if projection is not None:
            emit_human_result(projection)
        elif result is not None:
            print(f"Coordinator {command} snapshot/outcome:")
            for key, value in result.fields.items():
                print(f"  {key}: {_human_value(value)}")
        if error is not None:
            hint = ("; install pycompute-guard[coordinator]" if error == "DEPENDENCY_MISSING"
                    else "; outcome unknown" if result is None and error in (
                        "RPC_UNAVAILABLE", "PROTOCOL_ERROR", "UNAVAILABLE",
                    ) else "")
            print(f"pycompute-guard: {error}{hint}", file=sys.stderr)
    return exit_code


class _DependencyMissing(Exception):
    pass


def _execute(command: str, args: argparse.Namespace) -> tuple[Result | None, str | None, int]:
    operation = _COMMANDS[command]
    origin = normalize_origin(args.observe_url if operation in (
        Operation.STATUS, Operation.PROJECTS,
    ) else args.settlement_url)
    if hostname_part(origin) is not None:
        raise ConfigurationError("Remote coordinator commands require a numeric IPv4 origin")
    domain_id = validate_domain_id(args.domain_id)
    ca_file = validate_path(args.ca_file)
    credential_file = validate_path(args.credential_file)
    request = _request(command, args, domain_id)
    # A recovery file uses a smaller field set than the wire body. Do not
    # initiate the attempt if adding the domain would exceed the wire cap.
    encode_request(request)
    try:
        import httpx  # noqa: F401 -- distinguish missing optional extra
    except ModuleNotFoundError as exc:
        if exc.name != "httpx":
            raise
        raise _DependencyMissing() from None
    from ._coordinator_client import AttemptKind, _DiagnosticClient

    policy = _policy()
    context = build_client_tls_context(ca_file, policy)
    credential = load_credential(credential_file, policy)
    client = _DiagnosticClient(origin=origin, request=request, ssl_context=context,
                               credential=credential)
    outcome = asyncio.run(_run_attempt(client))
    if outcome.kind == AttemptKind.PROTOCOL_ERROR:
        return None, "PROTOCOL_ERROR", 1
    if outcome.kind != AttemptKind.REPLY:
        return None, "RPC_UNAVAILABLE", 1
    reply = outcome.reply
    if isinstance(reply, ErrorCode):
        return None, reply.value, 2 if reply in _VALIDATION_ERRORS else 1
    if not isinstance(reply, Result):
        return None, "PROTOCOL_ERROR", 1
    if operation == Operation.STATUS and reply.fields["readiness"] == "UNAVAILABLE":
        # A verified snapshot may retain known counts during unavailability.
        # Preserve that bounded information, but do not report success.
        return reply, "UNAVAILABLE", 1
    return reply, None, 0


def run_remote(args: argparse.Namespace) -> int:
    """Execute exactly one remote command from an already syntax-checked CLI."""
    command = args.coordinator_command
    if not isinstance(command, str) or command not in _COMMANDS:
        print("pycompute-guard: invalid command syntax; use --help.", file=sys.stderr)
        return 2
    # The CLI runs as a foreground process. Library debug/info logging can
    # include URL, headers and exception details; disable it throughout the
    # operation and restore prior logging state for embedded CLI test callers.
    previous = logging.root.manager.disable
    logging.disable(max(logging.CRITICAL, previous))
    try:
        try:
            result, error, code = _execute(command, args)
        except (ConfigurationError, WireError):
            result, error, code = None, "INVALID_CONFIGURATION", 2
        except _DependencyMissing:
            result, error, code = None, "DEPENDENCY_MISSING", 2
        except (Exception, KeyboardInterrupt):
            result, error, code = None, "RPC_UNAVAILABLE", 1
    finally:
        logging.disable(previous)
    return _emit(command, machine=getattr(args, "json", False), result=result,
                 error=error, exit_code=code)
