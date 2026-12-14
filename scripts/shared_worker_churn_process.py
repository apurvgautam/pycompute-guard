"""Pinned cgroup and Linux process evidence for the native churn fixture."""
from __future__ import annotations

from contextlib import AbstractContextManager
import ctypes
from dataclasses import dataclass
import errno
import os
from pathlib import Path, PurePosixPath
import select
import signal
import subprocess
import sys
import time

if __package__:
    from .shared_deployment_smoke import require
else:
    from shared_deployment_smoke import require


CGROUP_ROOT = Path('/sys/fs/cgroup')
# The interpreter waits without loading site or app code. exec preserves PID,
# process-start ticks and the listener descriptor, but closes the gate.
GATE = """\
import os
import sys
gate = int(sys.argv[1])
admitted = os.read(gate, 1)
os.close(gate)
if admitted != b'1':
    sys.exit(75)
os.execv(sys.argv[2], sys.argv[2:])
"""


def process_group(pid: int | str) -> str:
    entry = Path(f'/proc/{pid}/cgroup').read_text().splitlines()
    require(len(entry) == 1 and entry[0].startswith('0::/'), 'Native cgroup v2 membership required')
    return entry[0][3:]


def group_path(name: str) -> Path:
    logical = PurePosixPath(name)
    require(logical.is_absolute() and str(logical) == name and '..' not in logical.parts and
            not name.startswith('//'), 'Use a canonical logical cgroup-v2 path')
    return CGROUP_ROOT.joinpath(*logical.parts[1:])


def mounted_v2_root() -> None:
    matches = []
    for line in Path('/proc/self/mountinfo').read_text().splitlines():
        local, sep, remote = line.partition(' - ')
        fields = local.split()
        if sep and fields[4] == str(CGROUP_ROOT):
            matches.append((fields[3], remote.split()[0]))
    require(matches == [('/', 'cgroup2')], 'The full cgroup v2 mount is required at /sys/fs/cgroup')


def subreaper() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    require(libc.prctl(36, 1, 0, 0, 0) == 0, 'The fixture process must become a child subreaper')


class Group(AbstractContextManager):
    def __init__(self, name: str, *, exclusive: bool = True):
        self.name = name
        self.path = group_path(name)
        self.fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        self.exclusive = exclusive
        self.owner = None
        try:
            info = os.fstat(self.fd)
            self.identity = (info.st_dev, info.st_ino)
            if exclusive:
                import fcntl

                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.check()
            require(self.read('cgroup.type') == 'domain', 'Dedicated domain cgroups are required')
            if exclusive:
                require(not self.population() and not self.members(), 'Fixture cgroup must start empty')
        except BaseException:
            os.close(self.fd)
            raise

    def __exit__(self, *exc):
        os.close(self.fd)

    def check(self) -> None:
        info = self.path.stat(follow_symlinks=False)
        require(self.path.resolve() == self.path and (info.st_dev, info.st_ino) == self.identity,
                'Pinned cgroup path or identity changed')
        if self.exclusive:
            require(not PurePosixPath(process_group('self')).is_relative_to(PurePosixPath(self.name)),
                    'Supervisor must stay outside the exclusive cgroups')
            with os.scandir(self.fd) as members:
                require(not any(entry.is_dir(follow_symlinks=False) for entry in members),
                        'Fixture cgroup acquired an unexpected descendant cgroup')

    def read(self, entry: str) -> str:
        with os.fdopen(os.open(entry, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.fd)) as source:
            return source.read().strip()

    def population(self) -> bool:
        self.check()
        values = [line for line in self.read('cgroup.events').splitlines() if line.startswith('populated ')]
        require(values in (['populated 0'], ['populated 1']), 'Missing or ambiguous recursive population')
        return values == ['populated 1']

    def members(self) -> set[int]:
        return {int(pid) for pid in self.read('cgroup.procs').splitlines()}

    def budget(self) -> dict:
        self.check()
        maximum = self.read('memory.max')
        require(maximum.isdecimal() and int(maximum) > 0, 'A finite cgroup memory.max is required')
        return {'max': int(maximum), 'current': int(self.read('memory.current'))}

    def launch(self, command: tuple[str, ...], log: Path, *, pass_fds: tuple[int, ...] = (),
               launcher: Path | None = None) -> subprocess.Popen:
        require(self.exclusive and self.owner is None and not self.population() and not self.members(),
                'A previous owner or process prevents launch')
        read_gate, write_gate = os.pipe()
        proc = None
        admitted = False
        executable = (sys.executable, *command)
        if launcher is not None:
            executable = (str(launcher), *executable)
        try:
            with log.open('xb') as output:
                proc = subprocess.Popen(
                    (sys.executable, '-I', '-S', '-c', GATE, str(read_gate), *executable),
                    stdin=subprocess.DEVNULL, stdout=output, stderr=output,
                    pass_fds=(*pass_fds, read_gate), start_new_session=True,
                )
            with os.fdopen(os.open('cgroup.procs', os.O_WRONLY | os.O_NOFOLLOW, dir_fd=self.fd), 'w') as target:
                target.write(f'{proc.pid}\n')
            require(self.population() and self.members() == {proc.pid} and process_group(proc.pid) == self.name,
                    'Child did not enter the pinned cgroup before executable import')
            self.owner = proc
            os.write(write_gate, b'1')
            admitted = True
            return proc
        finally:
            os.close(read_gate)
            os.close(write_gate)
            if proc is not None and not admitted:
                self.owner = None
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)

    def retire(self, owner: subprocess.Popen) -> dict:
        import fcntl

        require(self.exclusive and self.owner is owner and owner.poll() is not None,
                'Supervisor no longer owns the retired process and its cgroup')
        self.check()
        competing_fd = os.open(self.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
        try:
            info = os.fstat(competing_fd)
            require((info.st_dev, info.st_ino) == self.identity, 'Pinned cgroup identity changed during retirement')
            try:
                fcntl.flock(competing_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                raise RuntimeError('The exclusive fixture cgroup lock was lost before retirement')
        finally:
            os.close(competing_fd)
        fd = os.open('cgroup.procs', os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=self.fd)
        os.close(fd)
        require(self.read('cgroup.type') == 'domain' and not self.population() and not self.members(),
                'Owner or its pinned recursive cgroup has not retired')
        return {'name': self.name, 'device': self.identity[0], 'inode': self.identity[1],
                'populated': 0, 'advisory_lock': 'held', 'supervisor_membership_open': 'writable',
                'time_ns': time.monotonic_ns()}

    def release(self, owner: subprocess.Popen) -> None:
        self.retire(owner)
        self.owner = None


@dataclass(frozen=True)
class ProcessStat:
    state: str
    parent: int
    session: int
    start: int


def stat(pid: int) -> ProcessStat:
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return ProcessStat(fields[0], int(fields[1]), int(fields[3]), int(fields[19]))


def require_retired_session(session: int, known_children: dict[int, int]) -> None:
    """Account for the old session and children adopted by this fixture supervisor."""
    supervisor = os.getpid()
    for entry in Path('/proc').iterdir():
        if not entry.name.isdecimal():
            continue
        pid = int(entry.name)
        try:
            current = stat(pid)
        except (FileNotFoundError, ProcessLookupError):
            continue
        require(current.session != session, 'A process remains in the retired fixture session')
        require(current.parent != supervisor or known_children.get(pid) == current.start,
                'The fixture supervisor has an unaccounted child')


def cgroup_access(name: str) -> dict:
    """Sample the app's own cgroup view without changing membership or limits."""
    leaf = group_path(name)
    maximum = (leaf / 'memory.max').read_text().strip()
    require(maximum.isdecimal() or maximum == 'max', 'Invalid memory.max in the app cgroup view')
    current = int((leaf / 'memory.current').read_text())
    membership_files = {}
    for group in (leaf, *leaf.parents):
        if group != CGROUP_ROOT and CGROUP_ROOT not in group.parents:
            break
        for entry in ('cgroup.procs', 'cgroup.threads'):
            try:
                fd = os.open(group / entry, os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
            except OSError as exc:
                state = 'denied' if exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS) else 'unavailable'
            else:
                os.close(fd)
                state = 'writable'
            membership_files[str((group / entry).relative_to(CGROUP_ROOT))] = state
    return {'memory_max': maximum, 'memory_current': current, 'membership_files': membership_files,
            'mount_read_only': bool(os.statvfs(leaf).f_flag & os.ST_RDONLY)}


class Identity(AbstractContextManager):
    def __init__(self, pid: int, session: int, group: Group, *, parent: int | None = None):
        initial = stat(pid)
        self.pid = pid
        self.fd = os.pidfd_open(pid)
        self.start = initial.start
        self.session = session
        self.group = group
        try:
            current = self.live()
            require(current is not None and (parent is None or current.parent == parent),
                    'Unrelated process cannot become a fixture identity')
        except BaseException:
            os.close(self.fd)
            raise

    def __exit__(self, *exc):
        os.close(self.fd)

    def evidence(self) -> dict:
        return {'pid': self.pid, 'start_ticks': self.start, 'session': self.session, 'cgroup': self.group.name}

    def exited(self) -> bool:
        poll = select.poll()
        poll.register(self.fd, select.POLLIN)
        return any(event & select.POLLIN for _, event in poll.poll(0))

    def live(self) -> ProcessStat | None:
        if self.exited():
            return None
        try:
            current = stat(self.pid)
            require(current.start == self.start and current.session == self.session
                    and process_group(self.pid) == self.group.name
                    and os.readlink(f'/proc/{self.pid}/ns/cgroup') == os.readlink('/proc/self/ns/cgroup'),
                    'Fixture PID start, session or cgroup identity diverged')
            return current
        except FileNotFoundError:
            require(self.exited(), 'Fixture process vanished without its pidfd recording exit')
            return None

    def send(self, signum: int) -> None:
        if self.live() is not None:
            signal.pidfd_send_signal(self.fd, signum)
