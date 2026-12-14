"""Private Linux storage boundary for the coordinator's serialized owner.

The operator must provision a dedicated, empty, protected directory on a
trusted host-local durable filesystem and ensure exclusive domain ownership.
The declared path owners, service identity and mount owners must not replace
or edit state while in use. Stdlib SQLite opens files by name, not by supplied
FD; descriptor checks and the protected directory enforce the cooperative
trust boundary, not independent attestation against those trusted identities.

Only bootstrap creates files. It must be separately authorized and preceded
by verified clean-domain provisioning. A persistent completion seal is
written in the stable lock file only after the initial ledger is durable.
Partial or failed bootstrap state is preserved for operator investigation;
there is no repair, deletion, re-bootstrap or automatic creation on open.
"""
from __future__ import annotations

import os
import sqlite3
import stat
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol, cast

from ._coordinator_config import CoordinatorConfig
from ._coordinator_files import (
    ProtectedFilePolicy, _components, _linux_flags, _open_parent,
)
from ._coordinator_schema import (
    PAGE_SIZE, MAX_PAGES, LedgerError, LedgerSnapshot, bootstrap_ledger,
    configure_writer, validate_ledger,
)
from .errors import ConfigurationError

_LOCK = "owner.lock"
_DB = "ledger.db"
_JOURNAL = _DB + "-journal"
_SEAL = b"pycompute-guard coordinator state v1\n"
_WEIGHTED_SEAL = b"pycompute-guard coordinator state v2\n"
_MAX_DB = PAGE_SIZE * MAX_PAGES
_MAX_JOURNAL = 128 * 1024 * 1024
_MIN_VOLUME = 256 * 1024 * 1024


class StoreCleanupError(LedgerError):
    """Resource closure is uncertain; the entire process must stop."""


# Exactly one store context per coordinator process. A failed cleanup poisons
# that process permanently, including attempts to open a different directory.
# Keep strong references to the one quarantined resource set, not a growing
# collection. Never fork a child inheriting this owner/lock. The supervisor
# must stop the affected process (and not continue serving) before replacement.
_PROCESS_GUARD = threading.Lock()
_ACTIVE: _Resources | None = None
_QUARANTINED: _Resources | None = None
_CLEANUP_MESSAGE = "Protected ledger cleanup uncertain; process must stop"


@dataclass(slots=True)
class _Resources:
    directory: int | None = None
    lock: int | None = None
    db: int | None = None
    connection: sqlite3.Connection | None = None

    def close(self) -> None:
        # If SQLite close raises, even after actually closing, we cannot prove
        # closure. Do not release the flock, drop the connection reference, or
        # close the separate DB fd (POSIX same-inode descriptor close hazard).
        if self.connection is not None:
            self.connection.close()
            self.connection = None
        # Release the flock last, only after positive connection closure.
        # Do not retry an uncertain os.close: Linux may already have released
        # the descriptor number even if close reported an error.
        if self.db is not None:
            os.close(self.db)
            self.db = None
        if self.directory is not None:
            os.close(self.directory)
            self.directory = None
        if self.lock is not None:
            os.close(self.lock)
            self.lock = None


def _claim_process(resources: _Resources) -> None:
    global _ACTIVE
    with _PROCESS_GUARD:
        if _QUARANTINED is not None:
            raise StoreCleanupError(_CLEANUP_MESSAGE)
        _require(_ACTIVE is None)
        _ACTIVE = resources


def _finish_process(resources: _Resources) -> bool:
    """Close once; on any uncertain cleanup retain resources until OS exit.

    A bool avoids propagating raw diagnostic context from the caught error,
    including when an owner failure already needs to be propagated.
    """
    global _ACTIVE, _QUARANTINED
    try:
        resources.close()
    except BaseException:
        with _PROCESS_GUARD:
            _QUARANTINED = resources
            _ACTIVE = None
        return False
    with _PROCESS_GUARD:
        _ACTIVE = None
    return True


def _require(condition: bool) -> None:
    if not condition:
        raise LedgerError("Protected ledger unavailable")


def _identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


def _regular(info: os.stat_result, policy: ProtectedFilePolicy, cap: int) -> None:
    _require(
        stat.S_ISREG(info.st_mode) and info.st_uid == policy.owner_uid
        and stat.S_IMODE(info.st_mode) == 0o600 and info.st_nlink == 1
        and info.st_dev > 0 and info.st_ino > 0 and 0 <= info.st_size <= cap
    )


def _at(directory: int, name: str) -> os.stat_result:
    return os.stat(name, dir_fd=directory, follow_symlinks=False)


def _check_file(directory: int, name: str, fd: int, policy: ProtectedFilePolicy,
                cap: int) -> os.stat_result:
    actual = os.fstat(fd)
    named = _at(directory, name)
    _regular(actual, policy, cap)
    _regular(named, policy, cap)
    _require(_identity(actual) == _identity(named) and not os.get_inheritable(fd))
    _require(actual.st_dev == os.fstat(directory).st_dev)
    return actual


def _check_directory(directory: int, policy: ProtectedFilePolicy) -> os.stat_result:
    info = os.fstat(directory)
    _require(stat.S_ISDIR(info.st_mode) and info.st_uid == policy.owner_uid
             and stat.S_IMODE(info.st_mode) == 0o700 and info.st_nlink > 0
             and not os.get_inheritable(directory))
    return info


def _check_path(config: CoordinatorConfig, directory: int,
                policy: ProtectedFilePolicy) -> None:
    # Check both the originally pinned directory and the current configured
    # absolute path via a fresh trusted walk; never follow a substituted link.
    actual = _check_directory(directory, policy)
    _, directory_flags = _linux_flags()
    fd = _open_parent(_components(config.state_dir), directory_flags, policy)
    try:
        _require(_identity(_check_directory(fd, policy)) == _identity(actual))
    finally:
        os.close(fd)
    _require(_identity(os.stat(f"/proc/self/fd/{directory}")) == _identity(actual))


def _names(directory: int, allowed: set[str]) -> None:
    # Use an iterator; unrelated entries in the dedicated directory are not
    # silently adopted, deleted, nor loaded into an unbounded list.
    with os.scandir(directory) as entries:
        for entry in entries:
            _require(entry.name in allowed)


def _open_file(resources: _Resources, directory: int, name: str, *,
               creating: bool, policy: ProtectedFilePolicy, cap: int) -> int:
    # Never open special nodes, even to inspect them. The post-open descriptor
    # check verifies the actual file and its still-current directory entry.
    file_flags, _ = _linux_flags()
    flags = os.O_RDWR | file_flags
    if creating:
        flags |= os.O_CREAT | os.O_EXCL
    else:
        _regular(_at(directory, name), policy, cap)
    fd = os.open(name, flags, 0o600, dir_fd=directory)
    if name == _LOCK:
        resources.lock = fd
    else:
        resources.db = fd
    _check_file(directory, name, fd, policy, cap)
    return fd


class _SpaceInfo(Protocol):
    @property
    def f_bavail(self) -> int: ...

    @property
    def f_frsize(self) -> int: ...


def _allocated(info: os.stat_result) -> int:
    blocks: object = getattr(info, "st_blocks", None)
    if type(blocks) is not int or blocks < 0:
        raise LedgerError("Protected ledger unavailable")
    return min(info.st_size, blocks * 512)


def _check_seal(fd: int, seal: bytes) -> None:
    pread = cast(Callable[[int, int, int], bytes], getattr(os, "pread"))
    _require(pread(fd, len(seal) + 1, 0) == seal)


def _headroom(directory: int, db_size: int, journal_size: int) -> None:
    # This is a conservative live-space observation, NOT proof of exclusive
    # allocation or of filesystem/controller durability. The operator must
    # reserve >=256 MiB exclusive capacity separately; other users of the
    # volume must not consume it. No probe writes/preallocation here.
    fstatvfs = cast(Callable[[int], _SpaceInfo], getattr(os, "fstatvfs"))
    space = fstatvfs(directory)
    free = space.f_bavail * space.f_frsize
    # st_size can include sparse extents; count only genuinely allocated
    # blocks in the free-space credit (provided below via st_blocks).
    _require(space.f_frsize > 0 and space.f_bavail >= 0
             and free >= _MIN_VOLUME - db_size - journal_size)


def _check_storage(config: CoordinatorConfig, policy: ProtectedFilePolicy,
                   directory: int, lock: int, db: int, *, initializing: bool = False) -> None:
    _check_path(config, directory, policy)
    _names(directory, {_LOCK, _DB, _JOURNAL})
    seal = _WEIGHTED_SEAL if config.weighted_policy else _SEAL
    lock_info = _check_file(directory, _LOCK, lock, policy, len(seal))
    if initializing:
        _require(lock_info.st_size == 0)
    else:
        _require(lock_info.st_size == len(seal))
        _check_seal(lock, seal)
    db_info = _check_file(directory, _DB, db, policy, _MAX_DB)
    _require(initializing or db_info.st_size > 0)
    journal_credit = 0
    try:
        journal = _at(directory, _JOURNAL)
    except FileNotFoundError:
        pass
    else:
        _regular(journal, policy, _MAX_JOURNAL)
        _require(journal.st_dev == db_info.st_dev)
        journal_credit = _allocated(journal)
    _headroom(directory, _allocated(db_info), journal_credit)


@dataclass(frozen=True, slots=True)
class CoordinatorStore:
    """Validated starting snapshot, not service readiness or live cached state.

    The caller must only use the connection from the single owning thread
    within its context. Before new grants/promotions it must call
    check_headroom and fail closed on errors. After an uncertain commit,
    close/discard and fully validate an existing open before further use;
    restart reconciliation is the state owner's separate responsibility.
    If cleanup is uncertain the process is poisoned and must be stopped by
    its supervisor; a same-process retry is never allowed. The owner must
    also ensure no outstanding SQLite cursors escape its store context.
    """

    connection: sqlite3.Connection = field(repr=False)
    snapshot: LedgerSnapshot = field(repr=False)
    _config: CoordinatorConfig = field(repr=False)
    _policy: ProtectedFilePolicy = field(repr=False)
    _directory: int = field(repr=False)
    _lock: int = field(repr=False)
    _db: int = field(repr=False)
    _resources: _Resources = field(repr=False)

    def check_headroom(self) -> None:
        """Recheck held identity, permitted sidecars, size and free space."""
        with _PROCESS_GUARD:
            if _QUARANTINED is not None:
                raise StoreCleanupError(_CLEANUP_MESSAGE)
            _require(_ACTIVE is self._resources)
        try:
            _check_storage(self._config, self._policy, self._directory,
                           self._lock, self._db)
        except (OSError, ConfigurationError, ValueError, OverflowError):
            raise LedgerError("Protected ledger unavailable") from None


@contextmanager
def _held_store(config: CoordinatorConfig, policy: ProtectedFilePolicy,
                *, initializing: bool) -> Iterator[CoordinatorStore]:
    if (
        sys.platform != "linux"
        or not all(hasattr(os, name) for name in ("pread", "pwrite", "fstatvfs"))
    ):
        raise LedgerError("Protected ledger requires Linux descriptor support")
    import fcntl

    _require(type(config) is CoordinatorConfig and type(policy) is ProtectedFilePolicy
             and policy.owner_uid == os.geteuid())
    resources = _Resources()
    seal = _WEIGHTED_SEAL if config.weighted_policy else _SEAL
    _claim_process(resources)
    original_error: BaseException | None = None
    try:
        try:
            _, directory_flags = _linux_flags()
            directory = _open_parent(_components(config.state_dir), directory_flags, policy)
            resources.directory = directory
            _check_path(config, directory, policy)
            if initializing:
                # Check before any mutation. O_EXCL on the stable lock then
                # resolves concurrent bootstrap attempts without replacement.
                _names(directory, set())
                _headroom(directory, 0, 0)
            lock = _open_file(resources, directory, _LOCK, creating=initializing,
                              policy=policy, cap=len(seal))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            _check_file(directory, _LOCK, lock, policy, len(seal))
            _check_path(config, directory, policy)
            if initializing:
                _names(directory, {_LOCK})
                # A durable lock exists before any initial DB mutation.
                os.fsync(lock)
                os.fsync(directory)
            else:
                _check_seal(lock, seal)
                _names(directory, {_LOCK, _DB, _JOURNAL})
            db = _open_file(resources, directory, _DB, creating=initializing,
                            policy=policy, cap=_MAX_DB)
            _check_storage(config, policy, directory, lock, db, initializing=initializing)
            # Anchor the SQLite filename to the held, verified directory;
            # mode=rw prevents accidental creation on every SQLite open.
            # Keep the DB descriptor until SQLite closes (closing same-inode
            # descriptors while SQLite is using POSIX locks is unsafe).
            uri = Path(f"/proc/self/fd/{directory}/{_DB}").as_uri() + "?mode=rw"
            connection = sqlite3.connect(uri, uri=True, isolation_level=None, timeout=0)
            resources.connection = connection
            main = connection.execute("PRAGMA database_list").fetchall()
            _require(len(main) == 1 and main[0][1] == "main")
            actual_path = Path(main[0][2])
            _require(actual_path.is_absolute()
                     and _identity(actual_path.stat()) == _identity(os.fstat(db))
                     and _identity(actual_path.parent.stat()) == _identity(os.fstat(directory)))
            _check_storage(config, policy, directory, lock, db, initializing=initializing)
            # Keep bounded temporary sorting/materialization in memory, not
            # the shared system temp directory; validated schema/cardinality
            # is still required before the owner may serve.
            connection.execute("PRAGMA temp_store = MEMORY")
            _require(connection.execute("PRAGMA temp_store").fetchone() == (2,))
            if initializing:
                snapshot = bootstrap_ledger(connection, config)
                _check_storage(config, policy, directory, lock, db, initializing=True)
                _require(os.fstat(db).st_size > 0)
                os.fsync(db)
                os.fsync(directory)
                _require(os.pwrite(lock, seal, 0) == len(seal))
                os.fsync(lock)
                os.fsync(directory)
            else:
                configure_writer(connection)
                snapshot = validate_ledger(connection, config)
            store = CoordinatorStore(connection, snapshot, config, policy, directory, lock, db, resources)
            store.check_headroom()
        except (OSError, sqlite3.Error, ConfigurationError, ValueError, OverflowError):
            raise LedgerError("Protected ledger unavailable") from None
        # Exceptions from owner code are not misclassified as open failures.
        yield store
    except BaseException as error:
        original_error = error
        raise
    finally:
        if not _finish_process(resources):
            if original_error is not None:
                # Preserve the original status (notably CommitUncertainError)
                # and annotate with a fixed diagnostic, not a raw close error.
                original_error.add_note(_CLEANUP_MESSAGE)
            else:
                raise StoreCleanupError(_CLEANUP_MESSAGE) from None


def bootstrap_store(config: CoordinatorConfig, policy: ProtectedFilePolicy) -> LedgerSnapshot:
    """Explicit maintenance bootstrap, never called from runtime startup.

    Operator clean-domain verification and authorization are preconditions,
    not established by this private filesystem primitive.
    """
    with _held_store(config, policy, initializing=True) as store:
        return store.snapshot


@contextmanager
def open_store(config: CoordinatorConfig, policy: ProtectedFilePolicy) -> Iterator[CoordinatorStore]:
    """Hold exclusive lifetime lock around a validated existing writer only.

    This is not startup/restart readiness; the state owner must complete the
    required restart transaction before accepting requests.
    """
    with _held_store(config, policy, initializing=False) as store:
        yield store
