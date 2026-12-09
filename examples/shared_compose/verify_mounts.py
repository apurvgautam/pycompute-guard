"""Fail closed on incorrect identity, modes, mount visibility or mount access."""
from __future__ import annotations

import os
from pathlib import Path
import stat
import sys

FILES = {
    "coordinator": {"config.json", "admin.token", "slot-a.token", "slot-b.token", "server.pem", "server.key"},
    "app": {"slot.token", "ca.pem", "shared.json"},
    "operator": {"admin.token", "ca.pem", "observe.json"},
}


def verify() -> None:
    uid = os.geteuid()
    role = sys.argv[1]
    if uid == 0 or not sys.argv[2:]:
        raise ValueError("non-root receiving identity and command required")
    enrollment = Path("/enrollment")
    info = enrollment.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != uid
            or stat.S_IMODE(info.st_mode) != 0o700
            or not os.statvfs(enrollment).f_flag & os.ST_RDONLY):
        raise ValueError("enrollment directory ownership/mode/read-only mismatch")
    if {p.name for p in enrollment.iterdir()} != FILES[role]:
        raise ValueError("unexpected enrollment file set")
    for path in enrollment.iterdir():
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != uid
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
            raise ValueError("enrollment file ownership/mode/type mismatch")
    ledger = Path("/ledger")
    if role == "coordinator":
        info = ledger.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_uid != uid
                or stat.S_IMODE(info.st_mode) != 0o700
                or os.statvfs(ledger).f_flag & os.ST_RDONLY):
            raise ValueError("ledger directory ownership/mode/read-write mismatch")
    elif ledger.exists():
        raise ValueError("unexpected ledger mount")
    if Path("/var/run/docker.sock").exists():
        raise ValueError("unexpected Docker socket")


if __name__ == "__main__":
    try:
        verify()
    except (KeyError, ValueError, OSError, IndexError) as exc:
        sys.exit(f"Fixture mount/UID preflight failed: {exc}")
    os.execvp(sys.argv[2], sys.argv[2:])
