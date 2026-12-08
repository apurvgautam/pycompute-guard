"""Defensive filesystem/ledger checks with synthetic state only."""
from __future__ import annotations

from contextlib import closing
from dataclasses import replace
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_files import ProtectedFilePolicy
from pycompute_guard._coordinator_schema import LedgerError
from pycompute_guard._coordinator_store import bootstrap_store, open_store


def _config(directory: str | Path) -> CoordinatorConfig:
    return CoordinatorConfig(
        schema_version=1, domain_id="ab" * 16, state_dir=str(directory),
        global_limit=2, global_queue_limit=2,
        admin=AdminConfig(id="op", credential_file="/synthetic/op"),
        transport=TransportConfig(
            tls_cert_file="/synthetic/cert", tls_key_file="/synthetic/key",
            acquire_authorities=("host:1",), observe_authorities=("host:2",),
            settlement_authorities=("host:3",)),
        projects=(ProjectConfig(id="a", cap=2, queue_limit=2, slots=(
            SlotConfig(id="s", lanes=2, credential_file="/synthetic/s"),)),),
    )


@unittest.skipIf(sys.platform == "linux", "non-Linux refusal only")
class UnsupportedStoreTests(unittest.TestCase):
    def test_refuse_non_linux_before_touching_filesystem(self):
        # Configuration uses POSIX paths even on unsupported hosts. A host
        # Path would turn this synthetic path into backslashes on Windows
        # and test configuration rejection instead of the Linux store gate.
        config = _config("/synthetic/unused")
        policy = ProtectedFilePolicy(1001, (0, 1001))
        with patch("pycompute_guard._coordinator_store.os.open") as open_fd, patch(
            "pycompute_guard._coordinator_store.sqlite3.connect"
        ) as connect:
            with self.assertRaisesRegex(LedgerError, "requires Linux"):
                bootstrap_store(config, policy)
            with self.assertRaisesRegex(LedgerError, "requires Linux"), open_store(config, policy):
                self.fail("Unexpected open")
            open_fd.assert_not_called()
            connect.assert_not_called()


@unittest.skipUnless(sys.platform == "linux", "requires actual Linux storage behavior")
class LinuxStoreTests(unittest.TestCase):
    def setUp(self):
        # Shared writable ancestors (/tmp) are deliberately not trusted.
        temp = tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-store-test-")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.directory = self.root / "state"
        self.directory.mkdir(mode=0o700)
        self.config = _config(self.directory)
        uid = os.geteuid()
        self.policy = ProtectedFilePolicy(uid, tuple(sorted({0, uid})))
        self.lock = self.directory / "owner.lock"
        self.db = self.directory / "ledger.db"

    def bootstrap(self):
        return bootstrap_store(self.config, self.policy)

    def refuse_open(self):
        with self.assertRaises(LedgerError), open_store(self.config, self.policy):
            self.fail("Unexpected open")

    def test_bootstrap_and_existing_open_never_replace_lock(self):
        initial = self.bootstrap()
        before = self.db.read_bytes()
        lock_before = self.lock.stat()
        self.assertEqual(set(os.listdir(self.directory)), {"owner.lock", "ledger.db"})
        self.assertEqual(lock_before.st_mode & 0o7777, 0o600)
        self.assertEqual(self.db.stat().st_mode & 0o7777, 0o600)
        with self.assertRaises(LedgerError):
            self.bootstrap()
        for _ in range(2):
            with open_store(self.config, self.policy) as store:
                self.assertEqual(store.snapshot, initial)
                store.check_headroom()
                db = store.connection
                for pragma, expected in (
                    ("journal_mode", "delete"), ("synchronous", 3),
                    ("page_size", 4096), ("max_page_count", 16384),
                    ("temp_store", 2), ("busy_timeout", 0), ("foreign_keys", 1),
                ):
                    self.assertEqual(db.execute(f"PRAGMA {pragma}").fetchone(), (expected,))
            with self.assertRaises(sqlite3.ProgrammingError):
                db.execute("SELECT 1")
        self.assertEqual(self.db.read_bytes(), before)
        self.assertEqual(self.lock.stat().st_ino, lock_before.st_ino)

    def test_runtime_does_not_create_missing_directory_lock_or_database(self):
        self.refuse_open()
        self.assertEqual(os.listdir(self.directory), [])
        self.directory.rmdir()
        self.refuse_open()
        with self.assertRaises(LedgerError):
            self.bootstrap()
        self.assertFalse(self.directory.exists())
        self.directory.mkdir(mode=0o700)
        self.bootstrap()
        self.db.unlink()
        self.refuse_open()
        self.assertFalse(self.db.exists())
        with self.assertRaises(LedgerError):
            self.bootstrap()

    def test_partial_bootstrap_no_runtime_repair(self):
        # Simulate a maintenance interruption before DB initialization.
        with patch("pycompute_guard._coordinator_store.bootstrap_ledger",
                   side_effect=LedgerError("fixture")):
            with self.assertRaises(LedgerError):
                self.bootstrap()
        self.assertTrue(self.lock.exists())
        self.assertTrue(self.db.exists())
        self.assertEqual(self.lock.stat().st_size, 0)
        self.refuse_open()
        with self.assertRaises(LedgerError):
            self.bootstrap()
        self.assertEqual(self.db.stat().st_size, 0)

    def test_durable_db_without_bootstrap_seal_refused(self):
        self.bootstrap()
        # A committed file alone cannot authorize startup if maintenance
        # never durably completed the initialization boundary.
        self.lock.write_bytes(b"")
        before = self.db.read_bytes()
        self.refuse_open()
        with self.assertRaises(LedgerError):
            self.bootstrap()
        self.assertEqual(self.db.read_bytes(), before)

    def test_corrupt_existing_db_and_mismatched_configuration(self):
        self.bootstrap()
        before = self.db.read_bytes()
        with self.assertRaises(LedgerError), open_store(
            replace(self.config, domain_id="cd" * 16), self.policy
        ):
            self.fail("Unexpected open")
        self.assertEqual(self.db.read_bytes(), before)
        self.db.write_bytes(b"synthetic invalid ledger")
        self.refuse_open()
        self.assertEqual(self.db.read_bytes(), b"synthetic invalid ledger")
        with self.assertRaises(LedgerError):
            self.bootstrap()

    def test_preexisting_file_prevents_bootstrap_without_lock_creation(self):
        self.db.write_bytes(b"synthetic preexisting state")
        self.db.chmod(0o600)
        with self.assertRaises(LedgerError):
            self.bootstrap()
        self.assertFalse(self.lock.exists())

    def test_wrong_directory_permissions_and_aliases(self):
        for mode in (0o755, 0o770):
            self.directory.chmod(mode)
            with self.assertRaises(LedgerError):
                self.bootstrap()
            self.directory.chmod(0o700)
        self.root.chmod(0o777)
        try:
            with self.assertRaises(LedgerError):
                self.bootstrap()
        finally:
            self.root.chmod(0o700)
        alias = self.root / "alias"
        alias.symlink_to(self.directory, target_is_directory=True)
        with self.assertRaises(LedgerError):
            bootstrap_store(_config(alias), self.policy)
        self.assertEqual(os.listdir(self.directory), [])

    def test_untrusted_or_wrong_service_uid(self):
        uid = os.geteuid()
        other = uid + 1
        wrong = ProtectedFilePolicy(other, (0, other, uid))
        with self.assertRaises(LedgerError):
            bootstrap_store(self.config, wrong)
        self.assertEqual(os.listdir(self.directory), [])

    def test_invalid_existing_file_metadata(self):
        self.bootstrap()
        for target in (self.db, self.lock):
            target.chmod(0o644)
            self.refuse_open()
            target.chmod(0o600)
            alias = self.root / "hardlink"
            os.link(target, alias)
            self.refuse_open()
            alias.unlink()
        stored = self.root / "held"
        for target in (self.db, self.lock):
            target.rename(stored)
            try:
                target.symlink_to(stored)
                self.refuse_open()
                target.unlink()
                os.mkfifo(target, mode=0o600)
                self.refuse_open()
                target.unlink()
            finally:
                if target.exists() or target.is_symlink():
                    target.unlink()
                stored.rename(target)

    def test_sidecars_checked_before_sqlite_open(self):
        self.bootstrap()
        journal = self.directory / "ledger.db-journal"
        unexpected = self.directory / "ledger.db-wal"
        unexpected.touch(mode=0o600)
        with patch("pycompute_guard._coordinator_store.sqlite3.connect") as connect:
            self.refuse_open()
            connect.assert_not_called()
        unexpected.unlink()
        journal.mkdir(mode=0o700)
        with patch("pycompute_guard._coordinator_store.sqlite3.connect") as connect:
            self.refuse_open()
            connect.assert_not_called()
        journal.rmdir()
        journal.touch(mode=0o644)
        journal.chmod(0o644)
        self.refuse_open()
        journal.unlink()

    def test_file_cap_and_space_headroom(self):
        self.bootstrap()
        # Sparse file cap fixture; do not fill a volume to test headroom.
        journal = self.directory / "ledger.db-journal"
        journal.touch(mode=0o600)
        with journal.open("r+b") as file:
            file.truncate(128 * 1024 * 1024 + 1)
        self.refuse_open()
        journal.unlink()
        with open_store(self.config, self.policy) as store:
            with patch("pycompute_guard._coordinator_store.os.fstatvfs") as statvfs:
                statvfs.return_value.f_bavail = 0
                statvfs.return_value.f_frsize = 4096
                with self.assertRaises(LedgerError):
                    store.check_headroom()
        with patch("pycompute_guard._coordinator_store.os.fstatvfs") as statvfs:
            statvfs.return_value.f_bavail = 0
            statvfs.return_value.f_frsize = 4096
            self.refuse_open()

    def test_lifetime_identity_recheck(self):
        self.bootstrap()
        with open_store(self.config, self.policy) as store:
            # Operator fixture temporarily moves the synthetic file while
            # idle; the next headroom/identity check must refuse use.
            held = self.root / "held-db"
            self.db.rename(held)
            try:
                self.db.write_bytes(held.read_bytes())
                self.db.chmod(0o600)
                with self.assertRaises(LedgerError):
                    store.check_headroom()
            finally:
                self.db.unlink()
                held.rename(self.db)
        with open_store(self.config, self.policy):
            pass

    def test_separate_process_lock_failure_does_not_open_sqlite(self):
        self.bootstrap()
        before = self.db.read_bytes()
        inode = self.lock.stat().st_ino
        # Independently hold the stable flock in a child process, then
        # release on a pipe signal. This exercises OS-level contention.
        child = subprocess.Popen(
            [sys.executable, "-c", """
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
print("held", flush=True)
sys.stdin.readline()
os.close(fd)
""", str(self.lock)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True,
        )
        try:
            self.assertIsNotNone(child.stdout)
            self.assertEqual(child.stdout.readline().strip(), "held")
            with patch("pycompute_guard._coordinator_store.sqlite3.connect") as connect:
                self.refuse_open()
                connect.assert_not_called()
                with self.assertRaises(LedgerError):
                    self.bootstrap()
                connect.assert_not_called()
            self.assertEqual(self.db.read_bytes(), before)
            self.assertEqual(self.lock.stat().st_ino, inode)
        finally:
            child.communicate("\n", timeout=10)
        self.assertEqual(child.returncode, 0)
        with open_store(self.config, self.policy):
            pass

    def test_open_failure_releases_lock_and_closes_connection(self):
        self.bootstrap()
        original = sqlite3.connect
        opened = []

        def capture(*args, **kwargs):
            connection = original(*args, **kwargs)
            opened.append(connection)
            return connection

        with patch("pycompute_guard._coordinator_store.sqlite3.connect", side_effect=capture), patch(
            "pycompute_guard._coordinator_store.validate_ledger", side_effect=LedgerError("fixture")
        ):
            self.refuse_open()
        self.assertEqual(len(opened), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            opened[0].execute("SELECT 1")
        with open_store(self.config, self.policy) as store:
            self.assertFalse(store.connection.in_transaction)

    def test_existing_wal_database_is_not_converted(self):
        self.bootstrap()
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",))
        self.refuse_open()

    def test_owner_body_exception_preserved_after_normal_cleanup(self):
        self.bootstrap()

        class OwnerFailure(Exception):
            pass

        cause = OwnerFailure("synthetic owner failure")
        with self.assertRaises(OwnerFailure) as caught:
            with open_store(self.config, self.policy) as store:
                connection = store.connection
                raise cause
        self.assertIs(caught.exception, cause)
        with self.assertRaises(sqlite3.ProgrammingError):
            connection.execute("SELECT 1")
        with open_store(self.config, self.policy):
            pass

    def test_uncertain_cleanup_quarantines_process_and_holds_flock(self):
        self.bootstrap()
        before = self.db.read_bytes()
        # A quarantined owner must not reopen or release its lock until
        # process exit. Isolate each injected fault in a separate synthetic
        # owner process so the tests cannot reset production quarantine.
        for scenario in ("before", "after", "body", "open", "fd-before", "fd-after", "lock-before"):
            with self.subTest(scenario=scenario):
                child = subprocess.Popen(
                    [sys.executable, "-c", r"""
from contextlib import nullcontext
import os, sqlite3, sys, traceback
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, sys.argv[3])
from test_coordinator_store import _config
from pycompute_guard._coordinator_files import ProtectedFilePolicy
from pycompute_guard._coordinator_schema import CommitUncertainError, LedgerError
from pycompute_guard._coordinator_store import open_store, StoreCleanupError

dir, scenario = Path(sys.argv[1]), sys.argv[2]
config = _config(dir)
uid = os.geteuid()
policy = ProtectedFilePolicy(uid, tuple(sorted({0, uid})))
raw_message = "/synthetic/private/unavailable/device"
real_connect = sqlite3.connect
real_close = os.close

class InjectedClose(sqlite3.Connection):
    def close(self):
        if scenario == "after":
            super().close()
        raise sqlite3.OperationalError(raw_message)

def connect(*args, **kwargs):
    return real_connect(*args, **kwargs, factory=InjectedClose)

def fail_fd(fd):
    if fd == selected_fd:
        if scenario == "fd-after":
            real_close(fd)
        raise OSError(raw_message)
    return real_close(fd)

# Patch only after bootstrap. For fd failure the SQLite close is normal;
# the separate held DB descriptor then reports an uncertain close.
validation = (
    patch("pycompute_guard._coordinator_store.validate_ledger",
          side_effect=CommitUncertainError("synthetic commit uncertainty"))
    if scenario == "open" else nullcontext()
)
fd_failure = scenario in ("fd-before", "fd-after", "lock-before")
patch_connect = (
    nullcontext() if fd_failure
    else patch("pycompute_guard._coordinator_store.sqlite3.connect", side_effect=connect)
)
patch_close = nullcontext()
try:
    with patch_connect, validation:
        with open_store(config, policy) as store:
            if scenario == "body":
                raise LedgerError("synthetic owner failure")
            if fd_failure:
                selected_fd = store._lock if scenario == "lock-before" else store._db
                patch_close = patch("pycompute_guard._coordinator_store.os.close", side_effect=fail_fd)
                patch_close.start()
except LedgerError as error:
    if scenario == "open":
        assert type(error) is CommitUncertainError
        assert str(error) == "synthetic commit uncertainty"
    elif scenario == "body":
        assert type(error) is LedgerError
        assert str(error) == "synthetic owner failure"
    else:
        assert type(error) is StoreCleanupError
    rendered = "".join(traceback.format_exception(error))
    assert raw_message not in rendered
    assert "process must stop" in rendered
else:
    raise AssertionError("Unexpected cleanup success")
finally:
    if fd_failure:
        patch_close.stop()
if scenario != "open":
    try:
        store.check_headroom()
        raise AssertionError("Unexpected use of quarantined owner")
    except StoreCleanupError:
        pass
with patch("pycompute_guard._coordinator_store.sqlite3.connect") as again:
    try:
        with open_store(config, policy):
            raise AssertionError("Unexpected reopen")
    except StoreCleanupError:
        again.assert_not_called()

print("quarantined", flush=True)
sys.stdin.readline()
""", str(self.directory), scenario, str(Path(__file__).resolve().parent)],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, text=True,
                )
                try:
                    self.assertIsNotNone(child.stdout)
                    self.assertEqual(child.stdout.readline().strip(), "quarantined")
                    self.refuse_open()
                finally:
                    _, stderr = child.communicate("\n", timeout=10)
                    self.assertEqual(child.returncode, 0, stderr)
                # Only actual independent process teardown permits reopen;
                # there is no cleanup retry or quarantine reset API.
                with open_store(self.config, self.policy):
                    pass
                self.assertEqual(self.db.read_bytes(), before)

    def test_one_owner_per_process_and_context_bound_headroom(self):
        self.bootstrap()
        with open_store(self.config, self.policy) as store:
            with patch("pycompute_guard._coordinator_store.sqlite3.connect") as connect:
                self.refuse_open()
                connect.assert_not_called()
            store.check_headroom()
        with self.assertRaises(LedgerError):
            store.check_headroom()
        with open_store(self.config, self.policy):
            with self.assertRaises(LedgerError):
                store.check_headroom()
