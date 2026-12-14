"""Synthetic remote CLI contract tests with local TLS only."""
from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
import shutil
import ssl
import subprocess
import sys
from pathlib import Path

import pytest

from pycompute_guard import _coordinator_cli_remote as remote
from pycompute_guard._coordinator_files import FileIdentity, FileKind, OpenedFile, ProtectedFilePolicy
from pycompute_guard._coordinator_protocol import (
    ErrorCode, Operation, build_result, parse_request, parse_recovery_request_file,
    WireError,
)
from test_coordinator_client import CREDENTIAL, DOMAIN, encoded_reply, endpoints, tls

RECOVERY = {
    "slot_id": "slot", "generation": 3, "charged": [{"lane": 1, "seq": 4}],
    "evidence_ref": "operator-ticket:42",
}
PATHS = {
    "ca_file": "/synthetic/ca.pem",
    "credential_file": "/synthetic/token",
    "request_file": "/synthetic/recovery",
}


def args(command, ports, **overrides):
    values = dict(coordinator_command=command, domain_id=DOMAIN, json=True,
                  observe_url=f"https://127.0.0.1:{ports[1]}",
                  settlement_url=f"https://127.0.0.1:{ports[2]}",
                  **PATHS)
    values.update(overrides)
    return argparse.Namespace(**values)


def recovery_body(**changes):
    return json.dumps({**RECOVERY, **changes}).encode("ascii")


def status(*, aggregate=False, **changes):
    fields = dict(
        domain_id=DOMAIN, scope="aggregate" if aggregate else "slot",
        readiness="READY", budget_source="OPERATOR_EXPLICIT",
        global_limit=8 if aggregate else None,
        project_id=None if aggregate else "project",
        slot_id=None if aggregate else "slot",
        generation=None if aggregate else 3,
        registration_status=None if aggregate else "ACTIVE",
        lanes=None if aggregate else 2,
        active=1, queued=0, uncertain=0, oldest_queue_age_ms=None,
        oldest_grant_age_ms=17, recovery_hint="NONE", items=[], next_after=None,
    )
    if not aggregate:
        fields["items"] = [{
            "lane": 1, "seq": 4, "state": "GRANTED", "wait_ms": 0,
            "reason": None, "uncertain": False, "origin": None, "age_ms": 17,
        }]
        fields["next_after"] = 1
    fields.update(changes)
    return build_result(Operation.STATUS, fields)


def projects():
    return build_result(Operation.PROJECTS, {
        "domain_id": DOMAIN, "items": [{
            "project_id": "project", "cap": 8, "queue_limit": 4,
            "active": 1, "queued": 0, "uncertain": 0, "slots": 1,
        }], "next_after": None,
    })


def admin(operation, **changes):
    fields = dict(domain_id=DOMAIN, slot_id="slot", project_id="project",
                  generation=3, status="FENCED" if operation == Operation.FENCE else "CLOSED",
                  lanes=2)
    if operation == Operation.RECOVER:
        fields["settled_count"] = 1
    fields.update(changes)
    return build_result(operation, fields)


@pytest.fixture
def provisioned(monkeypatch, tls):
    """Portable transport tests mock only explicit protected file provisioning."""
    client, server = tls
    policy = ProtectedFilePolicy(1001, (0, 1001))
    seen = []

    def ca(path, received_policy):
        assert path == PATHS["ca_file"] and received_policy == policy
        seen.append("ca")
        return client()

    def credential(path, received_policy):
        assert path == PATHS["credential_file"] and received_policy == policy
        seen.append("token")
        return CREDENTIAL

    def recover(path, kind, received_policy):
        assert path == PATHS["request_file"] and received_policy == policy
        assert kind == FileKind.RECOVERY
        seen.append("recovery")
        return OpenedFile(recovery_body(), FileIdentity(1, 1))

    monkeypatch.setattr(remote, "_policy", lambda: policy)
    monkeypatch.setattr(remote, "build_client_tls_context", ca)
    monkeypatch.setattr(remote, "load_credential", credential)
    monkeypatch.setattr(remote, "load_protected_file", recover)
    return server(), seen


@pytest.mark.asyncio
@pytest.mark.parametrize("command,reply,overrides,expected_fields,endpoint", [
    ("status", status(), {}, {"slot_id": None, "after_lane": 0, "limit": 8}, 1),
    ("status", status(aggregate=True), {}, {"slot_id": None, "after_lane": 0, "limit": 8}, 1),
    ("status", status(), {"slot_id": "slot", "limit": "1"},
     {"slot_id": "slot", "after_lane": 0, "limit": 1}, 1),
    ("projects", projects(), {"after": "2", "limit": "1"}, {"after": 2, "limit": 1}, 1),
    ("fence", admin(Operation.FENCE), {"slot_id": "slot", "generation": "3"},
     {"slot_id": "slot", "generation": 3}, 2),
    ("recover", admin(Operation.RECOVER), {}, RECOVERY, 2),
])
async def test_one_explicit_authenticated_command(
    provisioned, capsys, command, reply, overrides, expected_fields, endpoint,
):
    context, files = provisioned

    async def respond(request, writer):
        writer.write(encoded_reply(reply))
        await writer.drain()

    async with endpoints(context, respond) as (ports, seen):
        invocation = args(command, ports, **overrides)
        code = await asyncio.to_thread(remote.run_remote, invocation)
    output = capsys.readouterr()
    envelope = json.loads(output.out)
    assert code == 0 and not output.err
    assert envelope == {"schema_version": 1, "command": command, "status": "ok",
                        "result": json.loads(encoded_reply(reply).split(b"\r\n\r\n")[1])["result"],
                        "error": None}
    assert len(seen) == 1 and seen[0].endpoint == endpoint
    assert seen[0].path == reply.operation.value
    assert seen[0].headers[b"authorization"] == b"Bearer " + CREDENTIAL
    assert json.loads(seen[0].body) == {"domain_id": DOMAIN, **expected_fields}
    assert parse_request(reply.operation, seen[0].body).operation == reply.operation
    assert files == (["recovery"] if command == "recover" else []) + ["ca", "token"]
    assert CREDENTIAL.decode() not in output.out
    assert RECOVERY["evidence_ref"] not in output.out


@pytest.mark.asyncio
@pytest.mark.parametrize("command,reply,overrides,code,error", [
    ("status", ErrorCode.DENIED, {}, 1, "DENIED"),
    ("projects", ErrorCode.INVALID_REQUEST, {}, 2, "INVALID_REQUEST"),
    ("recover", ErrorCode.CONFLICT, {}, 1, "CONFLICT"),
    ("status", status(aggregate=True, domain_id="b" * 32), {}, 1, "PROTOCOL_ERROR"),
    ("status", status(aggregate=True), {"slot_id": "slot"}, 1, "PROTOCOL_ERROR"),
    ("status", status(aggregate=True), {"after_lane": "1"}, 1, "PROTOCOL_ERROR"),
    ("status", status(slot_id="another"), {"slot_id": "slot"}, 1, "PROTOCOL_ERROR"),
    ("status", status(), {"after_lane": "1"}, 1, "PROTOCOL_ERROR"),
    ("fence", admin(Operation.FENCE, generation=4), {"slot_id": "slot", "generation": "3"},
     1, "PROTOCOL_ERROR"),
    ("recover", admin(Operation.RECOVER, settled_count=0), {}, 1, "PROTOCOL_ERROR"),
])
async def test_remote_errors_not_retried_or_echoed(provisioned, capsys, command, reply, overrides, code, error):
    context, _ = provisioned

    async def respond(request, writer):
        writer.write(encoded_reply(reply))
        await writer.drain()

    async with endpoints(context, respond) as (ports, seen):
        actual = await asyncio.to_thread(remote.run_remote, args(command, ports, **overrides))
    output = capsys.readouterr()
    assert actual == code
    assert not output.err
    assert json.loads(output.out) == {
        "schema_version": 1, "command": command, "status": "error",
        "result": None, "error": {"code": error},
    }
    assert len(seen) == 1


@pytest.mark.parametrize("fields", [
    {"generation": True}, {"generation": 0}, {"slot_id": "INVALID"},
    {"charged": [{"lane": 1, "seq": 0}]}, {"charged": [{"lane": 1, "seq": 1}, {"lane": 1, "seq": 2}]},
    {"evidence_ref": "not an allowlisted identifier"}, {"extra": 1}, {"domain_id": DOMAIN},
])
def test_recovery_file_requires_exact_fields(fields):
    with pytest.raises(WireError):
        parse_recovery_request_file(DOMAIN, recovery_body(**fields))


@pytest.mark.parametrize("body", [b"[]", b'{"slot_id":"slot","slot_id":"slot"}',
                                 b" " * 4097, b"{}"])
def test_recovery_file_bounded_and_strict(body):
    with pytest.raises(WireError):
        parse_recovery_request_file(DOMAIN, body)


@pytest.mark.parametrize("command,overrides", [
    ("status", {"limit": "9"}), ("projects", {"after": "-1"}),
    ("fence", {"slot_id": "slot", "generation": "0"}),
    ("status", {"observe_url": "not-a-provisioned-origin"}),
    ("status", {"observe_url": "https://coordinator.example:8744"}),
    ("recover", {"settlement_url": "https://coordinator.example:8745"}),
    ("status", {"ca_file": "relative"}),
])
def test_invalid_local_values_preclude_file_or_network_use(provisioned, capsys, command, overrides):
    _, files = provisioned
    code = remote.run_remote(args(command, (1, 2, 3), **overrides))
    output = capsys.readouterr()
    assert code == 2 and files == [] and not output.err
    assert json.loads(output.out)["error"] == {"code": "INVALID_CONFIGURATION"}


@pytest.mark.skipif(sys.platform != "linux" or not shutil.which("openssl"),
                    reason="Actual protected Linux descriptor loading and local TLS")
@pytest.mark.asyncio
async def test_actual_protected_files_and_local_tls(capsys):
    with tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-cli-tls-") as directory:
        folder = Path(directory)
        ca, key, token, request_file = (folder / name for name in ("ca", "key", "token", "request"))
        config = folder / "req.cnf"
        config.write_text("[req]\ndistinguished_name=dn\n[dn]\n", encoding="ascii")
        subprocess.run(
            ["openssl", "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
             "-config", str(config), "-days", "2", "-subj", "/CN=Synthetic",
             "-addext", "basicConstraints=critical,CA:TRUE",
             "-addext", "subjectAltName=IP:127.0.0.1",
             "-keyout", str(key), "-out", str(ca)],
            timeout=30, check=True, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        token.write_bytes(CREDENTIAL + b"\n")
        request_file.write_bytes(recovery_body())
        for path in (ca, key, token, request_file):
            path.chmod(0o600)
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.minimum_version = ssl.TLSVersion.TLSv1_2
        server.load_cert_chain(ca, key)

        async def respond(request, writer):
            writer.write(encoded_reply(admin(Operation.RECOVER)))
            await writer.drain()

        async with endpoints(server, respond) as (ports, seen):
            code = await asyncio.to_thread(remote.run_remote, args(
                "recover", ports, ca_file=str(ca), credential_file=str(token),
                request_file=str(request_file)))
            assert code == 0 and len(seen) == 1
            assert json.loads(seen[0].body) == {"domain_id": DOMAIN, **RECOVERY}
            assert seen[0].headers[b"authorization"] == b"Bearer " + CREDENTIAL
        assert json.loads(capsys.readouterr().out)["result"]["settled_count"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("machine", [False, True])
async def test_unavailable_snapshot_preserves_unknown_counts_not_success(provisioned, capsys, machine):
    context, _ = provisioned
    reply = status(aggregate=True, readiness="UNAVAILABLE", active=None, queued=None,
                   uncertain=None, oldest_grant_age_ms=None, recovery_hint="RETAIN_RECONCILE")

    async def respond(request, writer):
        writer.write(encoded_reply(reply))
        await writer.drain()

    async with endpoints(context, respond) as (ports, seen):
        code = await asyncio.to_thread(remote.run_remote, args("status", ports, json=machine))
    assert code == 1 and len(seen) == 1
    output = capsys.readouterr()
    if machine:
        envelope = json.loads(output.out)
        assert envelope["status"] == "error"
        assert envelope["error"] == {"code": "UNAVAILABLE"}
        assert envelope["result"]["active"] is None
        assert envelope["result"]["readiness"] == "UNAVAILABLE"
        assert not output.err
    else:
        assert "active: unknown" in output.out
        assert "UNAVAILABLE" in output.err


@pytest.mark.parametrize("missing", ["httpx", "unrelated_module"])
def test_optional_dependency_is_distinguished_without_raw_import_details(monkeypatch, capsys, missing):
    import builtins
    original = builtins.__import__

    def import_module(name, *positional, **keyword):
        if name == "httpx":
            raise ModuleNotFoundError("private details", name=missing)
        return original(name, *positional, **keyword)

    monkeypatch.setattr(builtins, "__import__", import_module)
    actual = remote.run_remote(args("status", (1, 2, 3), json=False))
    output = capsys.readouterr()
    assert not output.out
    assert "private details" not in output.err
    if missing == "httpx":
        assert actual == 2
        assert "DEPENDENCY_MISSING" in output.err
        assert "pycompute-guard[coordinator]" in output.err
    else:
        assert actual == 1
        assert "RPC_UNAVAILABLE" in output.err
        assert "DEPENDENCY_MISSING" not in output.err
