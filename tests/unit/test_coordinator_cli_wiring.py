"""Public coordinator grammar, backend dispatch and optional-import isolation."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pytest

from pycompute_guard import cli

_DOMAIN = "a" * 32
_CONFIG = "/synthetic/config.json"
_OBSERVE = "https://localhost:8744"
_SETTLEMENT = "https://localhost:8745"
_COMMON = [
    "--domain-id", _DOMAIN, "--ca-file", "/synthetic/ca.pem",
    "--credential-file", "/synthetic/credential",
]
_REQUIRED = {
    "bootstrap": ["--config", _CONFIG],
    "serve": ["--config", _CONFIG],
    "status": ["--observe-url", _OBSERVE, *_COMMON],
    "projects": ["--observe-url", _OBSERVE, *_COMMON],
    "doctor": ["--observe-url", _OBSERVE, *_COMMON],
    "fence": ["--settlement-url", _SETTLEMENT, *_COMMON,
              "--slot-id", "slot", "--generation", "3"],
    "recover": ["--settlement-url", _SETTLEMENT, *_COMMON,
                "--request-file", "/synthetic/request.json"],
}
_OPTIONAL = {
    "bootstrap": [],
    "serve": [],
    "status": ["--slot-id", "slot", "--after-lane", "2", "--limit", "4", "--json"],
    "projects": ["--after", "2", "--limit", "4", "--json"],
    "doctor": ["--slot-id", "slot", "--json"],
    "fence": ["--json"],
    "recover": ["--json"],
}
_SYNTAX_ERROR = "pycompute-guard: invalid command syntax; use --help.\n"


def _invocation(command, *, optional=False):
    return ["coordinator", command, *_REQUIRED[command],
            *(_OPTIONAL[command] if optional else [])]


@pytest.mark.parametrize("command", ["bootstrap", "serve"])
def test_local_foreground_dispatch(command):
    with (
        patch("pycompute_guard._coordinator_cli_local.run_local", return_value=1) as local,
        patch("pycompute_guard._coordinator_cli_remote.run_remote") as remote,
        patch.object(cli, "inspect_resources") as inspect,
    ):
        assert cli.main(["coordinator", command, "--config=" + _CONFIG]) == 1
    local.assert_called_once_with(command, _CONFIG)
    remote.assert_not_called()
    inspect.assert_not_called()


@pytest.mark.parametrize("command,extras", [
    ("status", {"slot_id": "slot", "after_lane": "2", "limit": "4", "json": True}),
    ("projects", {"after": "2", "limit": "4", "json": True}),
    ("doctor", {"slot_id": "slot", "json": True}),
    ("fence", {"slot_id": "slot", "generation": "3", "json": True}),
    ("recover", {"request_file": "/synthetic/request.json", "json": True}),
])
def test_remote_exact_namespace_dispatch(command, extras):
    with (
        patch("pycompute_guard._coordinator_cli_remote.run_remote", return_value=2) as remote,
        patch("pycompute_guard._coordinator_cli_local.run_local") as local,
        patch.object(cli, "inspect_resources") as inspect,
    ):
        assert cli.main(_invocation(command, optional=True)) == 2
    remote.assert_called_once()
    endpoint = {"observe_url": _OBSERVE} if command in ("status", "projects", "doctor") else {
        "settlement_url": _SETTLEMENT,
    }
    assert vars(remote.call_args.args[0]) == {
        "command": "coordinator", "coordinator_command": command,
        "domain_id": _DOMAIN, "ca_file": "/synthetic/ca.pem",
        "credential_file": "/synthetic/credential", **endpoint, **extras,
    }
    local.assert_not_called()
    inspect.assert_not_called()


@pytest.mark.parametrize("command,fields", [
    ("status", {"slot_id": None, "after_lane": 0, "limit": 8}),
    ("projects", {"after": 0, "limit": 8}),
])
def test_default_pages_and_json_envelope_are_backend_owned(command, fields, capsys):
    from pycompute_guard import _coordinator_cli_remote as remote

    def execute(name, args):
        assert name == command and args.coordinator_command == command
        request = remote._request(name, args, _DOMAIN)
        assert dict(request.fields) == {"domain_id": _DOMAIN, **fields}
        return None, "RPC_UNAVAILABLE", 1

    with patch.object(remote, "_execute", side_effect=execute) as execute_once:
        assert cli.main([*_invocation(command), "--json"]) == 1
    execute_once.assert_called_once()
    output = capsys.readouterr()
    assert not output.err and len(output.out.splitlines()) == 1
    assert json.loads(output.out) == {
        "schema_version": 1, "command": command, "status": "error",
        "result": None, "error": {"code": "RPC_UNAVAILABLE"},
    }


def _invalid_grammar():
    yield ["coordinator"]
    yield ["coordinator", "private-input"]
    yield ["coord", "status"]
    for command, required in _REQUIRED.items():
        valid = _invocation(command)
        # Every mandatory flag and its operand are indispensable.
        for index in range(0, len(required), 2):
            yield ["coordinator", command, *required[:index], *required[index + 2:]]
            yield ["coordinator", command, *required[:index], *required[index + 2:],
                   required[index]]
            yield [*valid, required[index] + "=private-input"]
            yield ["coordinator", command, *required[:index],
                   required[index][:-1], *required[index + 1:]]
        for flag in ("--token", "--force", "--exec", "--reset", "--config-file"):
            yield [*valid, flag + "=private-input"]
        yield [*valid, "private-input"]
        yield [*valid, "--", "private-input"]
        yield [*valid, "--", "--help"]
        # Every optional flag, like each required flag, is single-use.
        optional = _OPTIONAL[command]
        for index in range(0, len(optional), 2):
            yield [*valid, *optional, *optional[index:index + 2]]
            yield [*valid, optional[index][:-1], *optional[index + 1:index + 2]]
    for command in ("bootstrap", "serve"):
        yield [*_invocation(command), "--json"]
        yield [*_invocation(command), "--observe-url", _OBSERVE]
    for command in ("status", "projects", "doctor"):
        yield [*_invocation(command), "--settlement-url", _SETTLEMENT]
    for command in ("fence", "recover"):
        yield [*_invocation(command), "--observe-url", _OBSERVE]
        yield [*_invocation(command), "--limit", "2"]
    yield [*_invocation("status"), "--after", "1"]
    for flag in ("--after", "--after-lane", "--limit", "--request-file", "--generation"):
        yield [*_invocation("doctor"), flag + "=private-input"]
    yield [*_invocation("projects"), "--after-lane", "1"]
    yield [*_invocation("projects"), "--slot-id", "slot"]
    yield [*_invocation("recover"), "--slot-id", "slot"]
    yield [*_invocation("recover"), "--generation", "3"]
    yield [*_invocation("fence"), "--request-file", "/synthetic/request.json"]


@pytest.mark.parametrize("argv", list(_invalid_grammar()))
def test_invalid_grammar_never_dispatches(argv, capsys):
    with (
        patch("pycompute_guard._coordinator_cli_local.run_local") as local,
        patch("pycompute_guard._coordinator_cli_remote.run_remote") as remote,
        patch.object(cli, "inspect_resources") as inspect,
        pytest.raises(SystemExit) as result,
    ):
        cli.main(argv)
    assert result.value.code == 2
    assert capsys.readouterr() == ("", _SYNTAX_ERROR)
    local.assert_not_called()
    remote.assert_not_called()
    inspect.assert_not_called()


@pytest.mark.parametrize("command,flag,bad_value", [
    ("status", "--observe-url", "https://private-input:1/path"),
    ("status", "--slot-id", "x" * 33),
    ("status", "--after-lane", "65"),
    ("status", "--limit", "9"),
    ("status", "--limit", "١"),
    ("status", "--domain-id", "a" * 33),
    ("doctor", "--observe-url", "https://private-input:1/path"),
    ("doctor", "--slot-id", "x" * 33),
    ("projects", "--after", "-1"),
    ("projects", "--limit", "0" * 17),
    ("projects", "--credential-file", "relative/private-input"),
    ("fence", "--generation", "9007199254740992"),
    ("fence", "--generation", "+1"),
    ("recover", "--request-file", "/" + "x" * 1024),
])
def test_semantic_failures_use_remote_envelope_before_files_or_network(
    command, flag, bad_value, capsys,
):
    from pycompute_guard import _coordinator_cli_remote as remote

    argv = _invocation(command)
    if flag in argv:
        at = argv.index(flag)
        argv[at:at + 2] = [flag + "=" + bad_value]
    else:
        argv.append(flag + "=" + bad_value)
    with (
        patch.object(remote, "_policy") as policy,
        patch.object(remote, "load_protected_file") as load,
        patch.object(remote, "build_client_tls_context") as tls,
        patch.object(remote, "load_credential") as credential,
    ):
        assert cli.main([*argv, "--json"]) == 2
    for dependency in (policy, load, tls, credential):
        dependency.assert_not_called()
    output = capsys.readouterr()
    assert not output.err and len(output.out.splitlines()) == 1
    assert json.loads(output.out) == {
        "schema_version": 1, "command": "coordinator_doctor" if command == "doctor" else command,
        "status": "error",
        "result": None, "error": {"code": "INVALID_CONFIGURATION"},
    }
    assert "private-input" not in output.out


def test_help_exposes_only_approved_commands_and_containment_prerequisites(capsys):
    for argv, expected in (
        (["--help"], ("inspect", "config", "doctor", "coordinator", "--version")),
        (["coordinator", "--help"], tuple(_REQUIRED)),
        (["coordinator", "bootstrap", "--help"], (
            "--config", "exclusive clean containment", "does not verify process death",
        )),
        (["coordinator", "recover", "--help"], (
            "--request-file", "externally verify the exact containment scope",
            "charged set", "does not discover processes or prove containment",
        )),
        (["coordinator", "fence", "--help"], ("does not release charges",)),
        (["coordinator", "status", "--help"], ("default: 0", "default: 8")),
        (["coordinator", "projects", "--help"], ("default: 0", "default: 8")),
        (["coordinator", "doctor", "--help"], ("--observe-url", "--slot-id", "--json")),
    ):
        with pytest.raises(SystemExit) as result:
            cli.main(argv)
        assert result.value.code == 0
        output = capsys.readouterr()
        normalized = " ".join(output.out.split())
        assert not output.err
        for phrase in expected:
            assert phrase in normalized
        for forbidden in ("--force", "--reset", "--token", "--exec"):
            assert forbidden not in normalized


@pytest.mark.parametrize("entry", ["module", "console"])
def test_clean_entrypoints_without_private_backends_or_network_extras(entry):
    # Use the installed console entry-point target, not a separate CLI; the
    # module path executes __main__ itself. Deny imports in a fresh interpreter
    # before either entrypoint is loaded so a caught optional import also fails.
    script = r"""
import importlib.abc, importlib.metadata, json, runpy, sys
from contextlib import redirect_stdout, redirect_stderr
from io import StringIO

class Deny(importlib.abc.MetaPathFinder):
    def __init__(self):
        self.attempts = []
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in ('h11', 'httpx', 'prometheus_client') or fullname in (
            'pycompute_guard._coordinator_cli_local',
            'pycompute_guard._coordinator_cli_remote',
            'pycompute_guard._coordinator_service',
            'pycompute_guard._coordinator_client',
        ):
            self.attempts.append(fullname)
            raise ModuleNotFoundError('private-input', name=fullname)
        return None

denial = Deny()
sys.meta_path.insert(0, denial)
entry = sys.argv[1]
for args, expected in [
    (['--help'], 0), (['--version'], 0),
    (['inspect', '--help'], 0), (['inspect', '--json', '--max-queue=0'], None),
    (['config', '--help'], 0), (['config', '--json', '--max-queue=0'], None),
    (['doctor', '--help'], 0), (['doctor', '--json', '--max-queue=0'], None),
    (['config', '--json', '--json'], 2), (['doctor', '--js=private-input'], 2),
    (['coordinator', '--help'], 0),
    *[(['coordinator', name, '--help'], 0) for name in
      ('bootstrap', 'serve', 'status', 'projects', 'doctor', 'fence', 'recover')],
    (['coordinator', 'recover', '--token=private-input'], 2),
    (['coordinator', 'bootstrap', '--config=/synthetic/config', '--config=/private-input'], 2),
]:
    output, errors = StringIO(), StringIO()
    sys.argv = ['pycompute-guard', *args]
    with redirect_stdout(output), redirect_stderr(errors):
        try:
            if entry == 'module':
                runpy.run_module('pycompute_guard', run_name='__main__')
            else:
                points = importlib.metadata.entry_points(group='console_scripts',
                                                         name='pycompute-guard')
                raise SystemExit(next(iter(points)).load()())
        except SystemExit as exc:
            actual = exc.code
        else:
            raise AssertionError('entrypoint did not exit')
    if expected is None:
        assert actual in (0, 2), (actual, errors.getvalue())
        data = json.loads(output.getvalue())
        assert data['schema_version'] == 1 and not errors.getvalue()
        if args[0] == 'inspect':
            assert 'tool_version' in data
        else:
            assert set(data) == {'schema_version', 'command', 'status', 'result', 'error'}
            assert data['command'] == args[0]
    else:
        assert expected == actual
        if actual == 0:
            assert output.getvalue() and not errors.getvalue()
        else:
            assert not output.getvalue()
            assert errors.getvalue() == 'pycompute-guard: invalid command syntax; use --help.\n'
    if args == ['--version']:
        assert output.getvalue() == 'pycompute-guard ' + importlib.metadata.version('pycompute-guard') + '\n'
    assert not denial.attempts, denial.attempts
"""
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"))
    result = subprocess.run(
        [sys.executable, "-c", script, entry], env=env, text=True,
        capture_output=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert not result.stdout and not result.stderr
