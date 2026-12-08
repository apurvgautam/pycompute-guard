"""Defensive tests with only synthetic data and locally provisioned files."""

from __future__ import annotations

import hmac
import os
import sys
import tempfile
import traceback
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pycompute_guard import _coordinator_files
from pycompute_guard._coordinator_files import (
    CredentialEnrollment,
    FileIdentity,
    FileKind,
    OpenedFile,
    Principal,
    ProtectedFilePolicy,
    load_credential,
    load_principal_registry,
    load_protected_file,
)
from pycompute_guard.errors import ConfigurationError


_SLOT = Principal("slot-a", "project-a", "slot-a")
_ADMIN = Principal("admin")
_SLOT_TOKEN = b"ab" * 32
_ADMIN_TOKEN = b"cd" * 32
_FAKE_PATH = "/synthetic-protected/credential"
_POLICY = ProtectedFilePolicy(1001, (0, 1001))


class CredentialValidationTests(unittest.TestCase):
    def test_file_policy_is_explicit_and_immutable(self):
        for owner, owners in [
            (True, (0,)), (-1, (0,)), (0, ()), (1000, (0,)),
            (0, (0, True)), (0, [0]),
        ]:
            with self.subTest(owner=owner, owners=owners), self.assertRaises(ConfigurationError):
                ProtectedFilePolicy(owner, owners)

        with self.assertRaises(FrozenInstanceError):
            _POLICY.owner_uid = 0

    def test_path_grammar_before_io(self):
        for path in [
            "", "/", "relative", "/tmp/../secret", "//tmp/secret",
            "/tmp/./secret", "/tmp//secret", "/tmp/secret/",
            "/synthetic\x00credential", "/synthetic\x85credential",
            "/synthetic\ud800credential", "/" + "é" * 512,
        ]:
            with self.subTest(path=repr(path)), self.assertRaises(ConfigurationError):
                load_protected_file(path, FileKind.CREDENTIAL, _POLICY)

    def test_principal_cannot_assert_an_unbound_slot_or_project(self):
        self.assertFalse(_SLOT.is_admin)
        self.assertTrue(_ADMIN.is_admin)
        for args in [
            ("SLOT", "project-a", "SLOT"), ("slot", None, "slot"),
            ("slot", "project-a", None), ("slot", "project-a", "another"),
            ("_invalid", None, None), ("x" * 33, None, None),
        ]:
            with self.subTest(args=args), self.assertRaises(ConfigurationError):
                Principal(*args)
        with self.assertRaises(FrozenInstanceError):
            _SLOT.project_id = "other"

    def test_redaction_and_full_constant_time_scan(self):
        slot_file = OpenedFile(_SLOT_TOKEN, FileIdentity(1, 1))
        admin_file = OpenedFile(_ADMIN_TOKEN + b"\n", FileIdentity(1, 2))
        entries = (
            CredentialEnrollment(_SLOT, _FAKE_PATH),
            CredentialEnrollment(_ADMIN, "/synthetic-protected/admin"),
        )
        with patch(
            "pycompute_guard._coordinator_files.load_protected_file",
            side_effect=[slot_file, admin_file],
        ):
            registry = load_principal_registry(entries, _POLICY)

        for value in (entries, slot_file, registry, _SLOT, _ADMIN):
            self.assertNotIn(_SLOT_TOKEN.decode(), repr(value))
            self.assertNotIn(_ADMIN_TOKEN.decode(), repr(value))
            self.assertNotIn(_FAKE_PATH, repr(value))
        with self.assertRaises(FrozenInstanceError):
            registry._entries = ()

        with patch(
            "pycompute_guard._coordinator_files.hmac.compare_digest",
            wraps=hmac.compare_digest,
        ) as compared:
            for token, expected in (
                (_SLOT_TOKEN, _SLOT), (_ADMIN_TOKEN, _ADMIN), (b"ef" * 32, None)
            ):
                compared.reset_mock()
                self.assertEqual(registry.authenticate(b"Bearer " + token), expected)
                self.assertEqual(compared.call_count, 2)
        for header in [
            b"", b"Basic " + _SLOT_TOKEN, b"bearer " + _SLOT_TOKEN,
            b"Bearer  " + _SLOT_TOKEN, b"Bearer " + _SLOT_TOKEN + b"\n",
            b"Bearer " + _SLOT_TOKEN.upper(), b"Bearer " + b"x" * 64,
        ]:
            self.assertIsNone(registry.authenticate(header))

    def test_registry_policy_precedes_file_loading(self):
        admin = CredentialEnrollment(_ADMIN, "/synthetic/admin")
        slot = CredentialEnrollment(_SLOT, "/synthetic/slot")
        duplicate = CredentialEnrollment(Principal("slot-a"), "/synthetic/admin2")
        extra_admin = CredentialEnrollment(Principal("admin2"), "/synthetic/admin2")
        too_many_slots = tuple(
            CredentialEnrollment(Principal(f"slot-{i}", "project-a", f"slot-{i}"),
                                 f"/synthetic/slot-{i}")
            for i in range(17)
        )
        for entries in [
            (), (admin,), (slot, slot), (slot, duplicate), (slot, admin, extra_admin),
            (admin, *too_many_slots),
        ]:
            with patch("pycompute_guard._coordinator_files.load_protected_file") as loader:
                with self.assertRaises(ConfigurationError):
                    load_principal_registry(entries, _POLICY)
                loader.assert_not_called()

    def test_missing_linux_capabilities_refused_before_open(self):
        # Simulate incomplete platform support without altering the host OS
        # module or falling back to the host's available constants.
        open_file = Mock()
        capabilities = {
            "open": open_file, "supports_dir_fd": {open_file},
            "geteuid": lambda: _POLICY.owner_uid, "O_RDONLY": 0,
            "O_NOFOLLOW": 0x01, "O_NONBLOCK": 0x02,
            "O_CLOEXEC": 0x04, "O_DIRECTORY": 0x08,
        }
        for name in ("supports_dir_fd", "geteuid", "O_NOFOLLOW", "O_NONBLOCK",
                     "O_CLOEXEC", "O_DIRECTORY"):
            for missing in (True, False):
                partial = dict(capabilities)
                if missing:
                    del partial[name]
                else:
                    partial[name] = None
                with (
                    self.subTest(name=name, missing=missing),
                    patch.object(_coordinator_files, "sys", SimpleNamespace(platform="linux")),
                    patch.object(_coordinator_files, "os", SimpleNamespace(**partial)),
                    self.assertRaisesRegex(ConfigurationError, "requires Linux"),
                ):
                    load_protected_file(_FAKE_PATH, FileKind.CREDENTIAL, _POLICY)
                open_file.assert_not_called()

        # Supported directory-relative opens and nonzero flags are mandatory.
        for overrides in ({"supports_dir_fd": set()}, {"O_DIRECTORY": 0}, {"O_NOFOLLOW": True}):
            modified = dict(capabilities)
            modified.update(overrides)
            with (
                self.subTest(overrides=overrides),
                patch.object(_coordinator_files, "sys", SimpleNamespace(platform="linux")),
                patch.object(_coordinator_files, "os", SimpleNamespace(**modified)),
                self.assertRaisesRegex(ConfigurationError, "requires Linux"),
            ):
                load_protected_file(_FAKE_PATH, FileKind.CREDENTIAL, _POLICY)
            open_file.assert_not_called()

        with (
            patch.object(_coordinator_files, "sys", SimpleNamespace(platform="linux")),
            patch.object(_coordinator_files, "os", SimpleNamespace(**capabilities)),
        ):
            self.assertEqual(_coordinator_files._linux_flags(), (0x07, 0x0f))

    @unittest.skipIf(sys.platform == "linux", "non-Linux rejection only")
    def test_unsupported_platform_refuses(self):
        with self.assertRaisesRegex(ConfigurationError, "requires Linux"):
            load_protected_file(_FAKE_PATH, FileKind.CREDENTIAL, _POLICY)


@unittest.skipUnless(sys.platform == "linux", "requires actual Linux descriptor behavior")
class LinuxProtectedFileTests(unittest.TestCase):
    def setUp(self):
        # An actual protected home is necessary; /tmp and other shared writable
        # ancestors are intentionally not accepted by the loader.
        self.temp = tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-file-test-")
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.uid = os.geteuid()
        self.policy = ProtectedFilePolicy(self.uid, tuple({0, self.uid}))

    def provision(self, name, data, mode=0o600):
        path = self.directory / name
        path.write_bytes(data)
        path.chmod(mode)
        return path

    def test_credential_read_modes_and_optional_newline(self):
        for mode, suffix in [(0o400, b""), (0o600, b"\n")]:
            path = self.provision(f"credential-{mode}", _SLOT_TOKEN + suffix, mode)
            self.assertEqual(load_credential(str(path), self.policy), _SLOT_TOKEN)
            file = load_protected_file(str(path), FileKind.CREDENTIAL, self.policy)
            info = path.stat()
            self.assertEqual(file.identity, FileIdentity(info.st_dev, info.st_ino))

    def test_private_and_public_modes(self):
        for kind in (FileKind.CONFIG, FileKind.CREDENTIAL, FileKind.KEY, FileKind.RECOVERY):
            for mode in (0o644, 0o440, 0o464, 0o700, 0o200):
                path = self.provision(f"private-{kind.value}-{mode}", b"x", mode)
                with self.subTest(kind=kind, mode=mode), self.assertRaises(ConfigurationError):
                    load_protected_file(str(path), kind, self.policy)
        for kind in (FileKind.CA, FileKind.CERTIFICATE):
            for mode in (0o400, 0o444, 0o600, 0o644):
                path = self.provision(f"public-{kind.value}-{mode}", b"x", mode)
                self.assertEqual(load_protected_file(str(path), kind, self.policy).data, b"x")
            for mode in (0o666, 0o620, 0o755):
                path = self.provision(f"public-{kind.value}-{mode}", b"x", mode)
                with self.subTest(kind=kind, mode=mode), self.assertRaises(ConfigurationError):
                    load_protected_file(str(path), kind, self.policy)

    def test_owner_and_ancestors(self):
        path = self.provision("credential", _SLOT_TOKEN)
        wrong_uid = 10001 if self.uid != 10001 else 10002
        wrong_owner = ProtectedFilePolicy(wrong_uid, (*self.policy.trusted_directory_uids, wrong_uid))
        with self.assertRaises(ConfigurationError):
            load_protected_file(str(path), FileKind.CA, wrong_owner)
        # A policy and file with matching owner still cannot authorize a
        # private credential for a different receiving service UID.
        with patch.object(os, "geteuid", return_value=wrong_uid):
            with self.assertRaises(ConfigurationError):
                load_credential(str(path), self.policy)
        for mode in (0o770, 0o777, 0o1777):
            self.directory.chmod(mode)
            try:
                with self.subTest(mode=mode), self.assertRaises(ConfigurationError):
                    load_credential(str(path), self.policy)
            finally:
                self.directory.chmod(0o700)
        # A protected directory still needs the owner to be trusted.
        with self.assertRaises(ConfigurationError):
            load_protected_file(str(path), FileKind.CA, ProtectedFilePolicy(wrong_uid, (wrong_uid,)))

    def test_reject_symlink_or_special_file_at_any_component(self):
        path = self.provision("credential", _SLOT_TOKEN)
        alias = self.directory / "link"
        alias.symlink_to(path)
        subdir = self.directory / "subdir"
        subdir.mkdir(mode=0o700)
        nested = subdir / "credential"
        nested.write_bytes(_SLOT_TOKEN)
        nested.chmod(0o600)
        alias_dir = self.directory / "link-dir"
        alias_dir.symlink_to(subdir)
        fifo = self.directory / "fifo"
        os.mkfifo(fifo, 0o600)
        for invalid in (alias, alias_dir / "credential", subdir, fifo, path / "not-directory"):
            with self.subTest(name=invalid.name), self.assertRaises(ConfigurationError):
                load_credential(str(invalid), self.policy)

    def test_exact_size_caps_and_bad_credential_grammar(self):
        for kind, limit in [
            (FileKind.CONFIG, 262144), (FileKind.CREDENTIAL, 65), (FileKind.CA, 65536),
            (FileKind.CERTIFICATE, 65536), (FileKind.KEY, 65536), (FileKind.RECOVERY, 4096),
        ]:
            path = self.provision(f"bounded-{kind.value}", b"x" * limit)
            self.assertEqual(len(load_protected_file(str(path), kind, self.policy).data), limit)
            path.write_bytes(b"x" * (limit + 1))
            with self.subTest(kind=kind), self.assertRaises(ConfigurationError):
                load_protected_file(str(path), kind, self.policy)

        for data in (
            b"", b"\n", b"ab", _SLOT_TOKEN.upper(), _SLOT_TOKEN[:-1] + b" ",
            _SLOT_TOKEN + b"\r", _SLOT_TOKEN + b"\r\n", _SLOT_TOKEN + b"\n\n",
            b"g" * 64, b"\xff" * 64,
        ):
            path = self.provision("invalid-token", data)
            with self.assertRaises(ConfigurationError):
                load_credential(str(path), self.policy)

    def test_bounded_reads_and_file_metadata_stability(self):
        path = self.provision("stable", _SLOT_TOKEN)
        real_read = os.read

        def change_mode(fd, count):
            chunk = real_read(fd, count)
            if chunk:
                os.fchmod(fd, 0o400)
            return chunk

        with patch("pycompute_guard._coordinator_files.os.read", side_effect=change_mode):
            with self.assertRaises(ConfigurationError):
                load_credential(str(path), self.policy)
        with patch("pycompute_guard._coordinator_files.os.read",
                   side_effect=[_SLOT_TOKEN[:-1], b""]):
            with self.assertRaises(ConfigurationError):
                load_credential(str(path), self.policy)
        with patch("pycompute_guard._coordinator_files.os.read",
                   side_effect=[_SLOT_TOKEN, b"\n", b"x"]) as read:
            with self.assertRaises(ConfigurationError):
                load_credential(str(path), self.policy)
            self.assertEqual([call.args[1] for call in read.call_args_list], [66, 2, 1])

    def test_duplicate_credential_values_and_opened_file_identities(self):
        slot_path = self.provision("slot", _SLOT_TOKEN)
        admin_path = self.provision("admin", _ADMIN_TOKEN + b"\n")
        entries = (CredentialEnrollment(_SLOT, str(slot_path)),
                   CredentialEnrollment(_ADMIN, str(admin_path)))
        self.assertEqual(load_principal_registry(entries, self.policy).authenticate(
            b"Bearer " + _ADMIN_TOKEN), _ADMIN)

        admin_path.write_bytes(_SLOT_TOKEN + b"\n")
        with self.assertRaises(ConfigurationError):
            load_principal_registry(entries, self.policy)

        alias = self.directory / "hard-link"
        alias.hardlink_to(slot_path)
        with self.assertRaises(ConfigurationError):
            load_principal_registry((entries[0], CredentialEnrollment(_ADMIN, str(alias))), self.policy)

    def test_errors_do_not_echo_paths_or_contents(self):
        path = self.directory / "synthetic-private-marker-not-for-diagnostics"
        try:
            load_credential(str(path), self.policy)
        except ConfigurationError as exc:
            rendered = "".join(traceback.format_exception(exc))
            self.assertNotIn(str(path), rendered)
            self.assertNotIn(path.name, str(exc))
            self.assertIsNone(exc.__context__)
        else:
            self.fail("Missing protected file accepted")
        path.write_bytes(b"synthetic-secret-marker")
        path.chmod(0o600)
        with self.assertRaises(ConfigurationError) as raised:
            load_credential(str(path), self.policy)
        self.assertNotIn("synthetic-secret-marker", repr(raised.exception))


if __name__ == "__main__":
    unittest.main()
