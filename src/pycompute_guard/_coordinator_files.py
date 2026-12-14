"""Protected, bounded coordinator file loads and immutable credential bindings.

Only Linux descriptor-relative opens are supported here. The provisioner must
ensure that the explicitly trusted owners, mount owners and the service itself
do not replace or rewrite provisioned files during validation or use. File
checks do not constitute independent attestation of a mount or a trusted
operator, nor do they establish deployment/container isolation.
"""
from __future__ import annotations

import hmac
import os
import re
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import Final

from .errors import ConfigurationError


class FileKind(Enum):
    CONFIG = "config"
    CREDENTIAL = "credential"
    CA = "ca"
    CERTIFICATE = "certificate"
    KEY = "key"
    RECOVERY = "recovery"
    DNS_PROFILE = "dns-profile"


_FILE_CAPS: Final = {
    FileKind.CONFIG: 256 * 1024,
    FileKind.CREDENTIAL: 65,
    FileKind.CA: 64 * 1024,
    FileKind.CERTIFICATE: 64 * 1024,
    FileKind.KEY: 64 * 1024,
    FileKind.RECOVERY: 4096,
    FileKind.DNS_PROFILE: 2048,
}
_PUBLIC_KINDS: Final = frozenset({FileKind.CA, FileKind.CERTIFICATE})
_ID: Final = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}", re.ASCII)
_HEX: Final = re.compile(rb"[0-9a-f]{64}")
_BEARER: Final = b"Bearer "


def _file_error() -> ConfigurationError:
    return ConfigurationError("Invalid or unavailable protected file")


def _identity_error() -> ConfigurationError:
    return ConfigurationError("Invalid credential enrollment")


def _valid_uid(value: object) -> bool:
    return type(value) is int and 0 <= value < 2**32 - 1


@dataclass(frozen=True, slots=True)
class ProtectedFilePolicy:
    """Explicit trust boundary: expected file owner and trusted path owners.

    Private files must belong to the effective receiving service identity.
    Public certificate files may have another explicitly trusted owner.
    Root and the service UID are usual path owners on a native deployment;
    trust is declared, never inferred from the supplied path or file metadata.
    """

    owner_uid: int
    trusted_directory_uids: tuple[int, ...]

    def __post_init__(self) -> None:
        if (
            not _valid_uid(self.owner_uid)
            or type(self.trusted_directory_uids) is not tuple
            or not self.trusted_directory_uids
            or not all(_valid_uid(uid) for uid in self.trusted_directory_uids)
            or self.owner_uid not in self.trusted_directory_uids
        ):
            raise _file_error()


@dataclass(frozen=True, slots=True)
class FileIdentity:
    device: int
    inode: int


@dataclass(frozen=True, slots=True)
class OpenedFile:
    """Snapshot bytes and descriptor identity; contents omitted from repr."""

    data: bytes = field(repr=False)
    identity: FileIdentity = field(repr=False)


def _components(path: object) -> tuple[str, ...]:
    if type(path) is not str or len(path) > 1024 or not path.startswith("/"):
        raise _file_error()
    try:
        encoded_length = len(path.encode("utf-8", "strict"))
    except UnicodeError:
        encoded_length = 1025
    if encoded_length > 1024:
        raise _file_error()
    if any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in path):
        raise _file_error()
    components = tuple(path[1:].split("/"))
    if any(part in ("", ".", "..") for part in components):
        raise _file_error()
    return components


def _linux_support_error() -> ConfigurationError:
    return ConfigurationError("Protected file loading requires Linux descriptor support")


def _required_open_flag(name: str) -> int:
    # These Linux flags are not present on all platforms and must never be
    # replaced by zero (which would silently weaken an open).
    flag: object = getattr(os, name, None)
    if type(flag) is not int or flag <= 0:
        raise _linux_support_error()
    return flag


def _linux_flags() -> tuple[int, int]:
    if sys.platform != "linux":
        raise _linux_support_error()
    supports = getattr(os, "supports_dir_fd", None)
    if (
        not isinstance(supports, set)
        or os.open not in supports
        or not callable(getattr(os, "geteuid", None))
    ):
        raise _linux_support_error()
    flags = (
        os.O_RDONLY
        | _required_open_flag("O_NOFOLLOW")
        | _required_open_flag("O_NONBLOCK")
        | _required_open_flag("O_CLOEXEC")
    )
    return flags, flags | _required_open_flag("O_DIRECTORY")


def _effective_uid() -> int:
    geteuid = getattr(os, "geteuid", None)
    if not callable(geteuid):
        raise _linux_support_error()
    uid: object = geteuid()
    if type(uid) is not int or not _valid_uid(uid):
        raise _linux_support_error()
    return uid


def _stable_identity(info: os.stat_result) -> bool:
    return info.st_dev > 0 and info.st_ino > 0 and info.st_nlink > 0


def _validate_directory(fd: int, policy: ProtectedFilePolicy) -> None:
    info = os.fstat(fd)
    if (
        not stat.S_ISDIR(info.st_mode)
        or not _stable_identity(info)
        or info.st_uid not in policy.trusted_directory_uids
        or stat.S_IMODE(info.st_mode) & 0o022
        or os.get_inheritable(fd)
    ):
        raise _file_error()


def _validate_file(
    fd: int, kind: FileKind, policy: ProtectedFilePolicy
) -> os.stat_result:
    info = os.fstat(fd)
    mode = stat.S_IMODE(info.st_mode)
    if (
        not stat.S_ISREG(info.st_mode)
        or not _stable_identity(info)
        or info.st_uid != policy.owner_uid
        or not 0 <= info.st_size <= _FILE_CAPS[kind]
        or os.get_inheritable(fd)
    ):
        raise _file_error()
    if kind in _PUBLIC_KINDS:
        # Only ordinary owner read/write and group/other read bits.
        if not mode & 0o400 or mode & ~0o644:
            raise _file_error()
    elif policy.owner_uid != _effective_uid() or mode not in (0o400, 0o600):
        raise _file_error()
    return info


def _file_snapshot(info: os.stat_result) -> tuple[int, ...]:
    # Access time may change as a natural consequence of reading. ctime and
    # mtime, plus identity, link count, size, owner and mode must be stable.
    return (
        info.st_dev, info.st_ino, info.st_nlink, info.st_size, info.st_uid,
        info.st_gid, info.st_mode, info.st_ctime_ns, info.st_mtime_ns,
    )


def _open_parent(components: tuple[str, ...], directory_flags: int,
                 policy: ProtectedFilePolicy) -> int:
    # Walk from an already opened trusted directory; never resolve a parent
    # component via an unchecked external absolute or relative path.
    fd = os.open("/", directory_flags)
    try:
        _validate_directory(fd, policy)
        for component in components:
            child = os.open(component, directory_flags, dir_fd=fd)
            previous, fd = fd, child
            os.close(previous)
            _validate_directory(fd, policy)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read_bounded(fd: int, cap: int) -> bytes:
    data = bytearray()
    while len(data) <= cap:
        chunk = os.read(fd, min(65536, cap + 1 - len(data)))
        if not chunk:
            break
        data.extend(chunk)
    if len(data) > cap:
        raise _file_error()
    return bytes(data)


@dataclass(frozen=True, slots=True)
class _HeldFile:
    opened: OpenedFile = field(repr=False)
    fd: int = field(repr=False)
    snapshot: tuple[int, ...] = field(repr=False)
    kind: FileKind
    policy: ProtectedFilePolicy = field(repr=False)

    def verified_proc_path(self) -> str:
        """Validate the held TLS file and its Linux descriptor reference."""
        path = f"/proc/self/fd/{self.fd}"
        info = _validate_file(self.fd, self.kind, self.policy)
        if (
            _file_snapshot(info) != self.snapshot
            or _file_snapshot(os.stat(path)) != self.snapshot
        ):
            raise _file_error()
        return path


@contextmanager
def _hold_protected_file(
    path: str, kind: FileKind, policy: ProtectedFilePolicy
) -> Iterator[_HeldFile]:
    """Read and validate as before; keep the descriptor open until context exit."""
    components = _components(path)
    if type(kind) is not FileKind or type(policy) is not ProtectedFilePolicy:
        raise _file_error()
    flags, directory_flags = _linux_flags()
    try:
        parent = _open_parent(components[:-1], directory_flags, policy)
        try:
            fd = os.open(components[-1], flags, dir_fd=parent)
            try:
                before = _validate_file(fd, kind, policy)
                data = _read_bounded(fd, _FILE_CAPS[kind])
                after = _validate_file(fd, kind, policy)
                if len(data) != before.st_size or _file_snapshot(before) != _file_snapshot(after):
                    raise _file_error()
                opened = OpenedFile(data, FileIdentity(before.st_dev, before.st_ino))
                yield _HeldFile(opened, fd, _file_snapshot(before), kind, policy)
            finally:
                os.close(fd)
        finally:
            os.close(parent)
        return
    except (OSError, ValueError, OverflowError):
        pass
    # Do not retain the originating path-containing OS error as context.
    raise _file_error()


def load_protected_file(
    path: str, kind: FileKind, policy: ProtectedFilePolicy
) -> OpenedFile:
    """Load one bounded regular file from a checked Linux descriptor.

    Every directory from root to the containing directory must be owned
    by a declared trusted owner and not group/world-writable (including
    sticky shared directories). No symlink, path normalization, or fallback
    reopen is permitted. File identity and metadata are checked on the
    actual descriptor before and after reading.
    """
    with _hold_protected_file(path, kind, policy) as held:
        return held.opened


def _credential_token(data: bytes) -> bytes:
    token = data[:-1] if len(data) == 65 and data.endswith(b"\n") else data
    if _HEX.fullmatch(token) is None:
        raise _identity_error()
    return token


def load_credential(path: str, policy: ProtectedFilePolicy) -> bytes:
    """Return canonical lowercase hex token, without a permitted final LF."""
    return _credential_token(load_protected_file(path, FileKind.CREDENTIAL, policy).data)


def _valid_id(value: object) -> bool:
    return type(value) is str and _ID.fullmatch(value) is not None


@dataclass(frozen=True, slots=True)
class Principal:
    """Authenticated identity binding; never constructed from request labels."""

    principal_id: str
    project_id: str | None = None
    slot_id: str | None = None

    def __post_init__(self) -> None:
        if not _valid_id(self.principal_id):
            raise _identity_error()
        if self.project_id is None and self.slot_id is None:
            return
        if (
            not _valid_id(self.project_id)
            or not _valid_id(self.slot_id)
            or self.slot_id != self.principal_id
        ):
            raise _identity_error()

    @property
    def is_admin(self) -> bool:
        return self.slot_id is None


@dataclass(frozen=True, slots=True)
class CredentialEnrollment:
    principal: Principal
    credential_file: str = field(repr=False)

    def __post_init__(self) -> None:
        if type(self.principal) is not Principal:
            raise _identity_error()
        _components(self.credential_file)


@dataclass(frozen=True, slots=True)
class PrincipalRegistry:
    """Fixed enrollment map; no secret or secret-derived data in repr."""

    _entries: tuple[tuple[Principal, bytes], ...] = field(repr=False)

    def authenticate(self, authorization: bytes) -> Principal | None:
        """Resolve an exact Bearer header using a full constant-time scan.

        Syntax is public. For a syntactically valid header, compare with
        every configured credential without stopping at the matched slot.
        Only the independently provisioned identity is returned.
        """
        if (
            type(authorization) is not bytes
            or len(authorization) != len(_BEARER) + 64
            or not authorization.startswith(_BEARER)
        ):
            return None
        token = authorization[len(_BEARER):]
        if _HEX.fullmatch(token) is None:
            return None
        match = None
        for principal, expected in self._entries:
            if hmac.compare_digest(token, expected):
                match = principal
        return match


def load_principal_registry(
    enrollments: tuple[CredentialEnrollment, ...], policy: ProtectedFilePolicy
) -> PrincipalRegistry:
    """Load one admin plus bounded, distinct, project-scoped slot bindings."""

    if type(enrollments) is not tuple or not 2 <= len(enrollments) <= 257:
        raise _identity_error()
    ids: set[str] = set()
    projects: dict[str, int] = {}
    admins = 0
    for enrollment in enrollments:
        if type(enrollment) is not CredentialEnrollment:
            raise _identity_error()
        principal = enrollment.principal
        if principal.principal_id in ids:
            raise _identity_error()
        ids.add(principal.principal_id)
        if principal.project_id is None:
            admins += 1
        else:
            projects[principal.project_id] = projects.get(principal.project_id, 0) + 1
            if len(projects) > 16 or projects[principal.project_id] > 16:
                raise _identity_error()
    if admins != 1:
        raise _identity_error()

    entries: list[tuple[Principal, bytes]] = []
    identities: set[FileIdentity] = set()
    tokens: set[bytes] = set()
    for enrollment in enrollments:
        loaded = load_protected_file(enrollment.credential_file, FileKind.CREDENTIAL, policy)
        token = _credential_token(loaded.data)
        if loaded.identity in identities or token in tokens:
            raise _identity_error()
        identities.add(loaded.identity)
        tokens.add(token)
        entries.append((enrollment.principal, token))
    return PrincipalRegistry(tuple(entries))
