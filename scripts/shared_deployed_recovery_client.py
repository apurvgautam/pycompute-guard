"""Spawn-importable workload and Linux retirement observer for a synthetic fixture."""
from __future__ import annotations

import asyncio
from contextlib import ExitStack
import ctypes
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time

from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, RunOptions, SharedConfig


def require(predicate, message):
    if not predicate:
        raise RuntimeError(message)


def emit(event, **fields):
    print(json.dumps({'event': event, **fields}), flush=True)


def publish(path, fields):
    temporary = path.with_suffix('.pending')
    temporary.write_text(json.dumps(fields))
    temporary.replace(path)


def wait_for(predicate, seconds=25):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.02)
    raise RuntimeError('Fixture barrier did not arrive')


async def until(predicate, seconds=40):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(.02)


def work(directory, parent, value, *, orphan_test=False):
    root = Path(directory)
    pid = os.getpid()
    require(os.getppid() == parent, 'Work started outside the expected pool')
    publish(root / 'entered.json', {'pid': pid, 'parent': parent})
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        adopted = os.getppid()
        if orphan_test and adopted != parent:
            if not (root / 'adopted.json').exists():
                publish(root / 'adopted.json', {'pid': pid, 'parent': adopted})
            if (root / 'probe.json').exists() and not (root / 'answer.json').exists():
                nonce = json.loads((root / 'probe.json').read_text())
                publish(root / 'answer.json', {'pid': pid, 'parent': adopted, 'nonce': nonce})
        if (root / 'release').exists():
            if orphan_test and adopted != parent:
                os._exit(0)  # Only the isolated orphan exits itself; no pool-owner replay.
            return {'pid': pid, 'value': value * value}
        time.sleep(.02)
    if orphan_test and os.getppid() != parent:
        os._exit(74)  # Bounded failure cleanup, excluded by the proof's wait status.
    raise RuntimeError('Fixture work deadline expired')


def members(session):
    found = {}
    for entry in Path('/proc').iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            if os.getsid(int(entry.name)) != session:
                continue
            fields = (entry / 'stat').read_text().rsplit(')', 1)[1].split()
            if int(fields[3]) == session:
                found[int(entry.name)] = (fields[0], int(fields[19]))
        except (FileNotFoundError, ProcessLookupError):
            continue
    return found


def reaped_children(deadline):
    # This observer's only children belong to the spawned synthetic fixture.
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return True
        if not pid:
            time.sleep(.02)
    return False


def kill_session_members(session, *, preserve_tracker=False):
    for pid, (state, ticks) in members(session).items():
        if state == 'Z':
            continue
        try:
            handle = os.pidfd_open(pid)
        except ProcessLookupError:
            continue
        try:
            if members(session).get(pid, (None, None))[1] != ticks:
                continue
            proc = Path(f'/proc/{pid}')
            stat = (proc / 'stat').read_text().rsplit(')', 1)[1].split()
            if (int(stat[1]), int(stat[3]), int(stat[19])) != (os.getpid(), session, ticks):
                continue
            if preserve_tracker:
                command = (proc / 'cmdline').read_bytes()
                if b'multiprocessing.resource_tracker' in command:
                    continue
            signal.pidfd_send_signal(handle, signal.SIGKILL)
        except (FileNotFoundError, ProcessLookupError):
            continue
        finally:
            os.close(handle)


def cleanup_old_session(parent, root, semaphores):
    if parent.poll() is None:
        (root / 'crash').touch()
        try:
            parent.wait(timeout=4)
        except subprocess.TimeoutExpired:
            parent.kill()
            parent.wait(timeout=3)
    (root / 'release').touch()
    if not reaped_children(3):
        # Let the real tracker process pipe EOF and clean its own resources
        # before considering escalation against that exact process.
        kill_session_members(parent.pid, preserve_tracker=True)
        if not reaped_children(3):
            kill_session_members(parent.pid)
            require(reaped_children(3), 'Owned fixture children did not exit')
    require(not members(parent.pid), 'Owned application session was not empty after cleanup')
    require(all(not (Path('/dev/shm') / name).exists() for name in semaphores),
            'A positively identified old semaphore survived failure cleanup')
    emit('cleanup', session=parent.pid)


def mapped_semaphores(pid):
    """Identify named fixture semaphores by the application's mapped device/inode."""
    mapped = set()
    for row in Path(f'/proc/{pid}/maps').read_text().splitlines():
        _, _, _, device, inode, *path = row.split(maxsplit=5)
        if path and path[0].startswith('/dev/shm/sem.'):
            mapped.add((*[int(value, 16) for value in device.split(':')], int(inode)))
    semaphores = {}
    for path in Path('/dev/shm').glob('sem.*'):
        try:
            info = path.stat()
        except FileNotFoundError:
            continue
        if (os.major(info.st_dev), os.minor(info.st_dev), info.st_ino) in mapped:
            semaphores[path.name] = info.st_ino
    require(bool(semaphores), 'No mapped fixture semaphore was identified')
    return semaphores


def exited(handle):
    poll = select.poll()
    poll.register(handle, select.POLLIN)
    return any(events & select.POLLIN for _, events in poll.poll(0))


def supervise(config_file, root):
    # The observer is outside the dedicated application session and adopts
    # its orphaned children. Reaping is independent of the worker's markers.
    libc = ctypes.CDLL(None, use_errno=True)
    require(libc.prctl(36, 1, 0, 0, 0) == 0, 'Cannot become the fixture child subreaper')
    parent = subprocess.Popen([sys.executable, __file__, str(config_file), str(root), 'old-app'],
                              stdin=subprocess.DEVNULL, start_new_session=True)
    semaphores = {}

    def barrier(predicate, *, seconds=25):
        def checked():
            require(not (root / 'abort').exists(), 'Old-generation fixture aborted')
            return predicate()
        return wait_for(checked, seconds)

    try:
        with ExitStack() as lifetime:
            marker = root / 'entered.json'
            barrier(marker.exists)
            started = json.loads(marker.read_text())
            worker = started['pid']
            require(started['parent'] == parent.pid and worker not in {parent.pid, os.getpid()},
                    'Unexpected old worker ancestry')
            original = members(parent.pid)
            require(len(original) == 3 and {parent.pid, worker} <= original.keys(),
                    'Expected only the application, worker and tracker in its closed session')
            (tracker,) = original.keys() - {parent.pid, worker}
            require(b'multiprocessing.resource_tracker' in Path(f'/proc/{tracker}/cmdline').read_bytes(),
                    'Third session member was not the Python resource tracker')
            handles = {}
            for pid in original:
                handle = os.pidfd_open(pid)
                handles[pid] = handle
                lifetime.callback(os.close, handle)
            require({pid: ticks for pid, (_, ticks) in members(parent.pid).items()} ==
                    {pid: ticks for pid, (_, ticks) in original.items()} and not any(map(exited, handles.values())),
                    'Fixture identities changed during lifetime capture')
            named = dict(parent=parent.pid, worker=worker, tracker=tracker)
            semaphores = mapped_semaphores(parent.pid)
            emit('old-entered', project=read_config(config_file).project_id,
                 observer=os.getpid(), start_ticks={name: original[pid][1] for name, pid in named.items()},
                 mapped_semaphores=semaphores,
                 **named)
            barrier((root / 'crash').exists)
            require(parent.wait(timeout=6) == 73 and exited(handles[parent.pid]), 'Parent did not abruptly exit 73')
            marker = root / 'adopted.json'
            barrier(marker.exists)
            require(json.loads(marker.read_text()) == {'pid': worker, 'parent': os.getpid()}
                    and not exited(handles[worker]), 'Original worker did not survive observable reparenting')
            emit('survived', worker=worker, adopted_parent=os.getpid(), parent_exit_code=73)
            marker = root / 'answer.json'
            barrier(marker.exists)
            proof = json.loads(marker.read_text())
            require(proof == {'pid': worker, 'parent': os.getpid(),
                              'nonce': json.loads((root / 'probe.json').read_text())}
                    and not exited(handles[worker]), 'Survivor failed the fresh challenge')
            emit('challenged', **proof)
            barrier((root / 'release').exists)
            barrier(lambda: all(map(exited, handles.values())), seconds=12)
            remaining = members(parent.pid)
            require(all(pid in original and original[pid][1] == ticks and state == 'Z'
                        for pid, (state, ticks) in remaining.items()), 'Unexpected live or additional session member')
            for pid in (worker, tracker):
                require(os.waitpid(pid, os.WNOHANG) == (pid, 0), 'A remaining fixture member did not exit normally')
            require(not members(parent.pid) and all(map(exited, handles.values())),
                    'The old session did not retire completely')
            require(all(not (Path('/dev/shm') / name).exists() for name in semaphores),
                    'A positively identified old semaphore survived retirement')
            emit('retired', session=parent.pid, exited_and_reaped=named, tracker_cleaned=sorted(semaphores))
    finally:
        cleanup_old_session(parent, root, semaphores)


def read_config(config_file):
    return SharedConfig(**json.loads(config_file.read_text()))


async def run(config_file, root, role):
    config = read_config(config_file)
    guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=1, queue_timeout=None,
                                     response_timeout=100), shared=config)
    async with guard:
        if role == 'old-app':
            job = asyncio.create_task(guard.run(work, str(root), os.getpid(), 2, orphan_test=True))
            await until(lambda: job.done() or (root / 'crash').exists(), seconds=90)
            if not job.done():
                os._exit(73)  # Abrupt application loss, bypassing COMPLETE and CLOSE.
            await job
            raise RuntimeError('Old fixture worker unexpectedly returned to its parent')
        require(role in {'contender', 'replacement'}, 'Unknown fixture role')
        emit('ready', project=config.project_id, parent=os.getpid())
        await until((root / 'go').exists)
        if role == 'contender':
            try:
                await guard.run_with(RunOptions(queue_timeout=0), work, str(root), os.getpid(), -1)
            except OverloadedError:
                require(not (root / 'entered.json').exists(), 'Refused worker executed')
            else:
                raise RuntimeError('Old charge did not deny admission')
            emit('rejected', no_worker=True)
            await until((root / 'queue').exists)
        job = asyncio.create_task(guard.run(work, str(root), os.getpid(), 7 if role == 'contender' else 9))
        try:
            marker = root / 'entered.json'
            await until(lambda: marker.exists() or job.done())
            require(marker.exists(), 'A real worker did not start')
            started = json.loads(marker.read_text())
            require(started['parent'] == os.getpid() and started['pid'] != os.getpid(), 'Unrelated worker')
            emit('entered', **started)
            with ExitStack() as lifetime:
                handle = os.pidfd_open(started['pid'])
                lifetime.callback(os.close, handle)
                require(not exited(handle), 'Worker exited prematurely')
                result = await job
                require(result == {'pid': started['pid'], 'value': 49 if role == 'contender' else 81},
                        'Unexpected worker result')
                await until(lambda: not guard._active and not guard._waiting)
                emit('result', **result)
                await guard.close()
                require(exited(handle) and not Path(f"/proc/{started['pid']}").exists(), 'Worker was not reaped')
        finally:
            if not job.done():
                (root / 'release').touch()
                job.cancel()
                await asyncio.gather(job, return_exceptions=True)
    emit('closed', reaped=True)


if __name__ == '__main__':
    os.umask(0o077)
    config, scratch, mode = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
    if mode == 'supervise':
        supervise(config, scratch)
    else:
        asyncio.run(run(config, scratch, mode))
