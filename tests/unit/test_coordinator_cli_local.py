"""Local coordinator CLI backend; synthetic files, owner and lifecycle only."""
from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from dataclasses import asdict, replace
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from types import ModuleType
from unittest.mock import patch

from pycompute_guard import _coordinator_cli_local as local
from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_files import (
    FileIdentity, FileKind, OpenedFile, ProtectedFilePolicy,
)
from pycompute_guard._coordinator_schema import LedgerError
from pycompute_guard.errors import ConfigurationError, UnavailableError

_CONFIG_PATH = "/synthetic/config.json"
_POLICY = ProtectedFilePolicy(1234, (0, 1234))
_SECRET = "SECRET-fixture\nUNTRUSTED-path"
_SERVICE = "pycompute_guard._coordinator_service"


def _config(state_dir="/synthetic/state"):
    return CoordinatorConfig(
        schema_version=1, domain_id="ab" * 16, state_dir=state_dir,
        global_limit=2, admin=AdminConfig(id="admin", credential_file="/synthetic/admin"),
        projects=(ProjectConfig(id="proj", cap=2, slots=(
            SlotConfig(id="worker", lanes=1, credential_file="/synthetic/worker"),
        )),),
        transport=TransportConfig(
            tls_cert_file="/synthetic/cert", tls_key_file="/synthetic/key",
            acquire_authorities=("127.0.0.1:1",), observe_authorities=("127.0.0.1:2",),
            settlement_authorities=("127.0.0.1:3",),
        ),
    )


def _invoke(command, path=_CONFIG_PATH):
    stdout, stderr = io.StringIO(), io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        status = local.run_local(command, path)
    return status, stdout.getvalue(), stderr.getvalue()


def _service(module_function):
    # No optional imports or actual sockets are needed for lifecycle wiring.
    module = ModuleType(_SERVICE)
    module.run_coordinator_service = module_function
    return patch.dict(sys.modules, {_SERVICE: module})


class LocalCommandTests(unittest.TestCase):
    def test_policy_uses_receiver_uid_and_root_not_file_owner(self):
        for uid in (0, 1234):
            with (
                patch.object(local.sys, "platform", "linux"),
                patch.object(local.os, "geteuid", return_value=uid, create=True),
            ):
                self.assertEqual(local._file_policy(),
                                 ProtectedFilePolicy(uid, tuple(sorted({0, uid}))))

    def test_non_linux_refusal_before_any_files_or_service(self):
        with (
            patch.object(local.sys, "platform", "not-linux"),
            patch.object(local, "_bootstrap") as bootstrap,
            patch.object(local, "_serve") as serve,
        ):
            for cmd in ("bootstrap", "serve"):
                status, stdout, stderr = _invoke(cmd)
                self.assertEqual(status, 2)
                self.assertEqual(stdout, "")
                self.assertIn("INVALID_CONFIGURATION", stderr)
            bootstrap.assert_not_called()
            serve.assert_not_called()

    def test_requires_bounded_absolute_path_and_known_local_command(self):
        with patch.object(local, "_file_policy") as policy:
            for cmd, path in (
                ("bootstrap", ""), ("serve", "relative"),
                ("bootstrap", "/a/../b"), ("serve", "/" + "x" * 1024),
                ("bootstrap", "/" + _SECRET), (_SECRET, _CONFIG_PATH),
            ):
                status, stdout, stderr = _invoke(cmd, path)
                self.assertEqual(status, 2)
                self.assertEqual(stdout, "")
                self.assertIn("INVALID_CONFIGURATION", stderr)
                self.assertNotIn(_SECRET, stderr)
            policy.assert_not_called()

    def test_bootstrap_uses_protected_config_and_exclusive_store(self):
        config = _config()
        opened = OpenedFile(json.dumps(asdict(config)).encode(), FileIdentity(1, 2))
        with (
            patch.object(local, "_file_policy", return_value=_POLICY),
            patch.object(local, "load_protected_file", return_value=opened) as load,
            patch("pycompute_guard._coordinator_store.bootstrap_store") as bootstrap,
            patch.object(local, "_serve") as serve,
        ):
            status, stdout, stderr = _invoke("bootstrap")
            self.assertEqual(status, 0)
            self.assertEqual(stdout, f"Coordinator bootstrap completed for domain {config.domain_id}.\n")
            self.assertEqual(stderr, "")
            load.assert_called_once_with(_CONFIG_PATH, FileKind.CONFIG, _POLICY)
            bootstrap.assert_called_once_with(config, _POLICY)
            serve.assert_not_called()

    def test_invalid_protected_or_parsed_config_never_bootstraps(self):
        for effect, result in (
            (ConfigurationError(_SECRET), None),
            (None, OpenedFile(b"invalid " + _SECRET.encode(), FileIdentity(1, 2))),
        ):
            with (
                patch.object(local, "_file_policy", return_value=_POLICY),
                patch.object(local, "load_protected_file", side_effect=effect, return_value=result),
                patch("pycompute_guard._coordinator_store.bootstrap_store") as bootstrap,
            ):
                status, stdout, stderr = _invoke("bootstrap")
                self.assertEqual(status, 2)
                self.assertEqual(stdout, "")
                self.assertIn("INVALID_CONFIGURATION", stderr)
                self.assertNotIn(_SECRET, stderr)
                bootstrap.assert_not_called()

    def test_public_bootstrap_refuses_unmarked_hostname_authority(self):
        numeric = _config()
        config = replace(numeric, transport=replace(
            numeric.transport, acquire_authorities=("coordinator.example:8743",),
        ))
        opened = OpenedFile(json.dumps(asdict(config)).encode(), FileIdentity(1, 2))
        with (
            patch.object(local, "_file_policy", return_value=_POLICY),
            patch.object(local, "load_protected_file", return_value=opened),
            patch("pycompute_guard._coordinator_store.bootstrap_store") as bootstrap,
        ):
            status, _, stderr = _invoke("bootstrap")
        assert status == 2 and "INVALID_CONFIGURATION" in stderr
        bootstrap.assert_not_called()

    def test_ledger_error_unavailable_no_retry_or_detail(self):
        opened = OpenedFile(json.dumps(asdict(_config())).encode(), FileIdentity(1, 2))
        with (
            patch.object(local, "_file_policy", return_value=_POLICY),
            patch.object(local, "load_protected_file", return_value=opened),
            patch("pycompute_guard._coordinator_store.bootstrap_store",
                  side_effect=LedgerError(_SECRET)) as bootstrap,
        ):
            status, stdout, stderr = _invoke("bootstrap")
            self.assertEqual(status, 1)
            self.assertEqual(stdout, "")
            self.assertIn("RPC_UNAVAILABLE", stderr)
            self.assertNotIn(_SECRET, stderr)
            bootstrap.assert_called_once()

    def test_serve_uses_distinct_events_and_restores_handlers(self):
        original = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
        for first in (signal.SIGINT, signal.SIGTERM):
            def run(path, policy, *, stop, ready, enforce_dns_profile):
                self.assertEqual((path, policy), (_CONFIG_PATH, _POLICY))
                self.assertTrue(enforce_dns_profile)
                self.assertIsNot(stop, ready)
                self.assertFalse(stop.is_set())
                self.assertFalse(ready.is_set())
                ready.set()
                # Exercise the installed Python handlers directly; actual
                # Linux process signals are tested independently.
                handler = signal.getsignal(first)
                self.assertTrue(callable(handler))
                handler(first, None)
                self.assertTrue(stop.is_set())
                self.assertTrue(ready.is_set())  # handler does not own readiness
                again = signal.getsignal(signal.SIGTERM)
                again(signal.SIGTERM, None)
                ready.clear()

            with patch.object(local, "_file_policy", return_value=_POLICY), _service(run):
                status, stdout, stderr = _invoke("serve")
            self.assertEqual(status, 0)
            self.assertEqual(stdout, "")
            self.assertIn("starting", stderr)
            self.assertIn("stopped", stderr)
            for sig, previous in original.items():
                self.assertEqual(signal.getsignal(sig), previous)

    def test_serve_failure_restores_handlers_and_hides_details(self):
        original = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
        for fault, expected, code in (
            (ConfigurationError(_SECRET), 2, "INVALID_CONFIGURATION"),
            (UnavailableError(_SECRET), 1, "RPC_UNAVAILABLE"),
            (RuntimeError(_SECRET), 1, "RPC_UNAVAILABLE"),
            (KeyboardInterrupt(), 1, "RPC_UNAVAILABLE"),
        ):
            def run(*args, **kwargs):
                raise fault
            with patch.object(local, "_file_policy", return_value=_POLICY), _service(run):
                status, stdout, stderr = _invoke("serve")
            self.assertEqual(status, expected)
            self.assertEqual(stdout, "")
            self.assertIn(code, stderr)
            self.assertNotIn("stopped", stderr)
            self.assertNotIn(_SECRET, stderr)
            for sig, previous in original.items():
                self.assertEqual(signal.getsignal(sig), previous)

    def test_partial_handler_registration_restores_first(self):
        original = signal.getsignal(signal.SIGINT)
        original_signal = signal.signal
        def set_handler(signum, handler):
            if signum == signal.SIGTERM:
                raise RuntimeError(_SECRET)
            return original_signal(signum, handler)

        with (
            patch.object(local, "_file_policy", return_value=_POLICY),
            patch.object(local.signal, "signal", side_effect=set_handler),
            _service(lambda *args, **kwargs: self.fail("must not start a service")),
        ):
            status, stdout, stderr = _invoke("serve")
        self.assertEqual(status, 1)
        self.assertEqual(stdout, "")
        self.assertNotIn(_SECRET, stderr)
        self.assertEqual(signal.getsignal(signal.SIGINT), original)

    def test_local_backend_import_and_bootstrap_without_server_extra(self):
        # A clean process denies both optional dependencies. Bootstrap can
        # still parse a config and call its exclusive store primitive; serve
        # should report only the fixed missing-server-extra diagnostic.
        script = """
import builtins, io, json, sys
from contextlib import redirect_stdout, redirect_stderr
from unittest.mock import patch
original_import = builtins.__import__
def denying_import(name, *args, **kwargs):
    if name.split('.')[0] in ('h11', 'httpx'):
        raise ModuleNotFoundError('PRIVATE', name=name)
    return original_import(name, *args, **kwargs)
builtins.__import__ = denying_import
from pycompute_guard import _coordinator_cli_local as local
from pycompute_guard._coordinator_files import OpenedFile, FileIdentity
config = OpenedFile(sys.argv[1].encode(), FileIdentity(1, 2))
with patch.object(local, '_file_policy'), patch.object(local, 'load_protected_file', return_value=config), patch('pycompute_guard._coordinator_store.bootstrap_store') as bootstrap:
    assert local.run_local('bootstrap', '/synthetic/config') == 0
    bootstrap.assert_called_once()
    assert 'pycompute_guard._coordinator_service' not in sys.modules
with patch.object(local, '_file_policy'):
    assert local.run_local('serve', '/synthetic/config') == 2
"""
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[2] / "src"))
        result = subprocess.run(
            [sys.executable, "-c", script, json.dumps(asdict(_config()))], env=env,
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("domain " + _config().domain_id, result.stdout)
        self.assertIn("DEPENDENCY_MISSING", result.stderr)
        self.assertIn("pycompute-guard[coordinator]", result.stderr)
        self.assertNotIn("PRIVATE", result.stderr)


@unittest.skipUnless(sys.platform == "linux", "requires actual protected Linux files")
class LinuxLocalBootstrapTests(unittest.TestCase):
    def test_actual_bootstrap_refuses_permissions_and_preexisting_state(self):
        with tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-cli-local-") as tmp:
            root = Path(tmp)
            state = root / "state"
            state.mkdir(mode=0o700)
            config_file = root / "config.json"
            config = _config(str(state))
            config_file.write_text(json.dumps(asdict(config)), encoding="ascii")
            config_file.chmod(0o644)
            status, stdout, stderr = _invoke("bootstrap", str(config_file))
            self.assertEqual(status, 2)
            self.assertEqual(stdout, "")
            self.assertEqual(list(state.iterdir()), [])
            config_file.chmod(0o600)
            status, stdout, stderr = _invoke("bootstrap", str(config_file))
            self.assertEqual(status, 0, stderr)
            self.assertEqual(stdout, f"Coordinator bootstrap completed for domain {config.domain_id}.\n")
            files = set(state.iterdir())
            self.assertEqual(files, {state / "owner.lock", state / "ledger.db"})
            before = {file: (file.stat().st_ino, file.read_bytes()) for file in files}
            status, stdout, stderr = _invoke("bootstrap", str(config_file))
            self.assertEqual(status, 1)
            self.assertEqual(stdout, "")
            self.assertNotIn(tmp, stderr)
            self.assertEqual(before, {file: (file.stat().st_ino, file.read_bytes()) for file in files})
