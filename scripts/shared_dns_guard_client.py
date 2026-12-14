"""Spawn-importable public guard client for the owned deployment witness.

Instrumentation delegates all real attempts, resolver, TCP, TLS and HTTP calls.
Files in a private scratch directory coordinate *only* synthetic workers.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict
import json
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import threading
import time
from unittest.mock import patch

from pycompute_guard import ComputeGuard, GuardConfig, SharedConfig
from pycompute_guard._coordinator_client import AttemptKind, RpcAttempt
from pycompute_guard._coordinator_protocol import Listener, Operation, Result, ROUTES

if __package__:
    from .shared_dns_witness import embedded_dns_preflight, require, resources
else:
    from shared_dns_witness import embedded_dns_preflight, require, resources

PORTS = dict(zip((Listener.ACQUIRE, Listener.OBSERVE, Listener.SETTLEMENT), (8743, 8744, 8745)))


def write_marker(path: Path, value: dict):
    temporary = path.with_suffix('.pending')
    temporary.write_text(json.dumps(value))
    temporary.replace(path)


def work(directory: str, name: str, value: int) -> dict:
    """Real spawn worker: no networking and no synthetic ledger mutation."""
    root = Path(directory)
    start = {'pid': os.getpid(), 'ppid': os.getppid(), 'resources': asdict(resources())}
    write_marker(root / (name + '.started'), start)
    end = time.monotonic() + 65
    while not (root / (name + '.release')).is_file():
        require(time.monotonic() < end, 'Worker fixture expired')
        time.sleep(.02)
    return {'pid': os.getpid(), 'value': value, 'resources': asdict(resources())}


PIPE_TARGET = re.compile(r'pipe:\[\d+\]')
MAPPED_SEMAPHORE = re.compile(r'/dev/shm/pym-[^/ ]+ \(deleted\)')
TRACKER_ENTRY = re.compile(rb'from multiprocessing\.resource_tracker import main;main\((\d+)\)')


def fd_targets(proc: Path) -> dict[int, str]:
    targets = {}
    for fd in (proc / 'fd').iterdir():
        try:
            targets[int(fd.name)] = os.readlink(fd)
        except FileNotFoundError:
            # The directory iterator's own FD has already been closed.
            pass
    return targets


def fd_categories(targets: dict[int, str]) -> dict[str, int]:
    counts: Counter[str] = Counter()
    for fd, target in targets.items():
        if fd < 3:
            kind = 'stdio'
        elif PIPE_TARGET.fullmatch(target):
            kind = 'pipe'
        elif target.startswith('socket:['):
            kind = 'socket'
        elif target == 'anon_inode:[eventpoll]':
            kind = 'eventpoll'
        elif MAPPED_SEMAPHORE.fullmatch(target):
            kind = 'unlinked_shm'
        else:
            kind = 'other'
        counts[kind] += 1
    return dict(counts)


def access_mode(proc: Path, fd: int) -> int:
    flags = next(line.split()[1] for line in (proc / 'fdinfo' / str(fd)).read_text().splitlines()
                 if line.startswith('flags:'))
    # fdinfo encodes Linux open flags, including in synthetic fixtures run
    # on hosts whose os module does not expose O_ACCMODE.
    return int(flags, 8) & 0o3


def tracker_pipe_matches(proc: Path, fd: int, target: str) -> bool:
    # The close checkpoint already proved that only the owner's thread remains.
    owner = int(proc.name)
    children = (proc / 'task' / str(owner) / 'children').read_text().split()
    if len(children) != 1:
        return False
    tracker = proc.parent / children[0]
    args = (tracker / 'cmdline').read_bytes().split(b'\0')
    if len(args) < 4 or args[-3] != b'-c':
        return False
    entry = TRACKER_ENTRY.fullmatch(args[-2])
    if entry is None:
        return False
    peer = int(entry[1])
    return (os.readlink(tracker / 'fd' / str(peer)) == target
            and access_mode(tracker, peer) == os.O_RDONLY
            and access_mode(proc, fd) == os.O_WRONLY)


def closed_fd_evidence(proc: Path, baseline: dict[int, str], ready: dict[int, str],
                       closed: dict[int, str]) -> dict[str, int]:
    """Validate discrete close samples without exporting descriptor targets."""
    require(all(closed.get(fd) == target for fd, target in baseline.items()),
            'Pre-guard descriptor disappeared or changed at close')
    residual = {fd: target for fd, target in closed.items() if fd not in baseline}
    require(all(ready.get(fd) == target for fd, target in residual.items()),
            'Close added or replaced a descriptor after guard ready')

    counts = {'resource_tracker_pipe': 0, 'mapped_unlinked_shm': 0}
    memory = {fd: target for fd, target in residual.items() if MAPPED_SEMAPHORE.fullmatch(target)}
    if memory:
        require(len(memory) <= 2 and len(set(memory.values())) == 1,
                'Unexpected closed shared-memory descriptor cardinality')
        target = next(iter(memory.values()))
        identity = set()
        for fd in memory:
            info = (proc / 'fd' / str(fd)).stat()
            identity.add((os.major(info.st_dev), os.minor(info.st_dev), info.st_ino))
        require(len(identity) == 1, 'Closed shared-memory descriptors refer to different inodes')
        (major, minor, inode), = identity
        for line in (proc / 'maps').read_text().splitlines():
            fields = line.split(None, 5)
            if len(fields) == 6 and fields[1] == 'rw-s' and fields[5] == target:
                device = tuple(int(part, 16) for part in fields[3].split(':'))
                if device == (major, minor) and int(fields[4]) == inode:
                    break
        else:
            raise RuntimeError('Closed shared-memory descriptor lacks a live shared mapping')
        counts['mapped_unlinked_shm'] = len(memory)

    pipes = {fd: target for fd, target in residual.items() if fd not in memory}
    if pipes:
        require(len(pipes) == 1, 'Unexpected closed descriptor cardinality')
        fd, target = next(iter(pipes.items()))
        require(PIPE_TARGET.fullmatch(target) and tracker_pipe_matches(proc, fd, target),
                'Closed descriptor lacks a verified resource-tracker pipe peer')
        counts['resource_tracker_pipe'] = 1
    return counts


class Observe:
    """Correlate concurrent attempts via task context and actual Thread identity.

    Keep only allowlisted metadata: never requests, credentials or nonces.
    Each client is finite and permits at most two simultaneous reservations.
    """
    def __init__(self, host: str, ip: str):
        self.host, self.ip = host, ip
        self.dns = host == 'coordinator'
        self.current: ContextVar[int | None] = ContextVar('attempt', default=None)
        self.records: list[dict] = []
        self.threads: dict[threading.Thread, int] = {}
        self.errors: list[str] = []
        self.samples: list[dict] = []
        self.active = 0
        self.peak_active = 0

    def check(self, condition, message):
        if not condition:
            self.errors.append(message)
            raise RuntimeError(message)

    def sample(self):
        value = asdict(resources())
        self.samples.append(value)
        return value

    @contextmanager
    def installed(self):
        import httpx
        original_run = RpcAttempt.run
        start, join = threading.Thread.start, threading.Thread.join
        lookup, connect, connect_ex = socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex
        wrap, send = ssl.SSLContext.wrap_bio, httpx.AsyncClient.send

        def row():
            index = self.current.get()
            self.check(index is not None, 'Missing attempt context')
            return self.records[index]

        async def run(attempt):
            request = attempt._request
            index = len(self.records)
            record = {'attempt': index, 'operation': request.operation.value,
                      'port': PORTS[ROUTES[request.operation].listener],
                      'seq': request.fields.get('seq'), 'events': []}
            self.records.append(record)
            token = self.current.set(index)
            self.active += 1
            self.peak_active = max(self.peak_active, self.active)
            self.sample()
            try:
                return await original_run(attempt)
            finally:
                self.active -= 1
                outcome = attempt.outcome
                record['outcome'] = outcome.kind.value if outcome else None
                record['cleanup_joined'] = attempt.cleanup_joined
                if outcome and isinstance(outcome.reply, Result):
                    record['receipt'] = {key: outcome.reply.fields[key] for key in ('state', 'status', 'reason', 'origin')
                                         if key in outcome.reply.fields}
                self.current.reset(token)
                self.sample()

        def started(thread, *args, **kwargs):
            if thread.name == 'pcg-coordinator-resolver':
                index = self.current.get()
                self.check(self.dns and index is not None and not thread.daemon
                           and thread not in self.threads, 'Unexpected resolver start')
                self.threads[thread] = index
                row()['events'].append('start')
            return start(thread, *args, **kwargs)

        def looked(host, port, family, kind, protocol, flags):
            thread = threading.current_thread()
            self.check(thread in self.threads, 'Unexpected resolver API/thread')
            record = self.records[self.threads[thread]]
            self.check((host, port, family, kind, protocol, flags) ==
                       (self.host, record['port'], socket.AF_INET, socket.SOCK_STREAM,
                        socket.IPPROTO_TCP, socket.AI_NUMERICSERV), 'Unexpected resolver arguments')
            self.sample()
            rows = lookup(host, port, family, kind, protocol, flags)
            self.check(1 <= len(rows) <= 32 and all(r[4] == (self.ip, port) for r in rows),
                       'Unexpected embedded DNS results')
            record['events'].append('lookup')
            record['rows'] = len(rows)
            self.sample()
            return rows

        def joined(thread, *args, **kwargs):
            result = join(thread, *args, **kwargs)
            if thread.name == 'pcg-coordinator-resolver':
                self.check(thread in self.threads and self.threads[thread] == self.current.get()
                           and not thread.is_alive(), 'Missing physical resolver join')
                row()['events'].append('join')
            return result

        def recorded(method):
            def connected(sock, address):
                if sock.family not in (socket.AF_INET, socket.AF_INET6):
                    return method(sock, address)
                record = row()
                self.check(sock.family == socket.AF_INET and address == (self.ip, record['port']),
                           'Unexpected numeric TCP destination')
                self.check(not self.dns or 'join' in record['events'], 'Connect before physical join')
                record['events'].append('connect')
                self.sample()
                try:
                    return method(sock, address)
                finally:
                    self.sample()
            return connected

        def wrapped(ctx, *args, **kwargs):
            self.check(kwargs.get('server_hostname') in (self.host, self.host.encode())
                       and ctx.check_hostname and not ctx.hostname_checks_common_name
                       and ctx.verify_mode == ssl.CERT_REQUIRED, 'Unexpected verified TLS authority')
            row()['events'].append('tls')
            return wrap(ctx, *args, **kwargs)

        async def sent(client, request, *args, **kwargs):
            record = row()
            self.check(request.headers.get('Host') == f'{self.host}:{record["port"]}'
                       and request.url.host == self.ip and request.url.port == record['port']
                       and request.url.path == record['operation'], 'Unexpected HTTP authority/path')
            record['events'].append('send')
            return await send(client, request, *args, **kwargs)

        def unexpected(*args, **kwargs):
            self.check(False, 'Unexpected secondary DNS API')

        with (patch.object(RpcAttempt, 'run', run), patch.object(threading.Thread, 'start', started),
              patch.object(threading.Thread, 'join', joined), patch('socket.getaddrinfo', looked),
              patch('socket.gethostbyname', unexpected), patch('socket.gethostbyname_ex', unexpected),
              patch.object(asyncio.get_running_loop(), 'getaddrinfo', unexpected),
              patch.object(socket.socket, 'connect', recorded(connect)),
              patch.object(socket.socket, 'connect_ex', recorded(connect_ex)),
              patch.object(ssl.SSLContext, 'wrap_bio', wrapped), patch.object(httpx.AsyncClient, 'send', sent)):
            yield

    def summary(self, ready):
        require(not self.errors, f'Observation errors: {self.errors}')
        require(self.active == 0 and 1 <= self.peak_active <= 2, 'Unexpected attempt occupancy')
        require(all(not thread.is_alive() for thread in self.threads), 'Resolver still alive')
        prefix = ['start', 'lookup', 'join'] if self.dns else []
        complete = prefix + ['send', 'connect', 'tls']
        for record in self.records:
            events = record['events']
            require(record['cleanup_joined'] and record['outcome'] in
                    {AttemptKind.REPLY.value, AttemptKind.CANCELLED.value}, 'Attempt not positively joined')
            require(events == complete or (record['outcome'] == AttemptKind.CANCELLED.value
                    and events in ([], prefix)), f'Unexpected attempt stages: {record}')
        replies = {record['operation'] for record in self.records if record['outcome'] == AttemptKind.REPLY.value
                   and 'receipt' in record}
        require({op.value for op in (Operation.REGISTER, Operation.ACQUIRE, Operation.CANCEL,
                                     Operation.COMPLETE, Operation.CLOSE)} <= replies,
                'Missing lifecycle/work attempt replies')
        peak = {key: max(s[key] for s in self.samples) for key in self.samples[0]}
        # Discrete finite regression allowances, not certified native resource caps.
        for key, allowance in (('threads', 2 if self.dns else 0), ('fds', 10), ('sockets', 10),
                               ('rss_kib', 16 * 1024), ('hwm_kib', 16 * 1024)):
            require(peak[key] <= ready[key] + allowance, f'Unexpected sampled peak: {key}')
        require(peak['threads'] >= ready['threads'] + int(self.dns), 'Missing sampled resolver occupancy')
        return {'host': self.host, 'ip': self.ip, 'peak_attempts': self.peak_active,
                'attempts': self.records, 'physical_joins': sum(r['events'].count('join') for r in self.records),
                'sampled_peaks': peak,
                'samples': len(self.samples), 'last': self.sample()}


async def until(predicate, seconds=60):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(.025)


async def client(config_file: Path, root: Path, host: str, ip: str, first_role: str):
    if host == 'coordinator':
        embedded_dns_preflight()
        require('LOCALDOMAIN' not in os.environ, 'Unexpected DNS search override')
    else:
        require(host == ip == '127.0.0.1', 'Expected numeric loopback')
    config = SharedConfig(**json.loads(config_file.read_text()))
    require((config.acquire_url, config.observe_url, config.settlement_url) ==
            tuple(f'https://{host}:{port}' for port in PORTS.values()), 'Unexpected origins')
    guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=1, queue_timeout=None, response_timeout=90), shared=config)
    observer = Observe(host, ip)
    proc = Path('/proc') / str(os.getpid())

    def checkpoint(counts):
        targets = fd_targets(proc)
        require(len(targets) == counts['fds'], 'FD census did not match resource sample')
        return targets

    baseline = observer.sample()
    baseline_fds = checkpoint(baseline)
    workers = set()
    idle_checks = 0

    def idle():
        nonlocal idle_checks
        value = observer.sample()
        require(all(value[key] == ready[key] for key in ('threads', 'fds', 'sockets')),
                'Parent idle resource counts did not return to ready baseline')
        fds = checkpoint(value)
        require(fds == ready_fds, 'Parent idle descriptor table did not return to ready baseline')
        idle_checks += 1
        return dict(value, fd_categories=fd_categories(fds))

    def emit(event, **data):
        print(json.dumps({'event': event, 'project': config.project_id, 'parent_pid': os.getpid(), **data}), flush=True)

    async def signal(name):
        await until(lambda: (root / name).is_file())

    async def job(name, value, cancel=False):
        task = asyncio.create_task(guard.run(work, str(root), name, value))
        marker = root / (name + '.started')
        try:
            if cancel:
                await signal(name + '.cancel')
                require(not marker.exists(), 'Queued cancelled job started')
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                else:
                    raise RuntimeError('Caller did not cancel')
                await until(lambda: not guard._active and not guard._waiting)
                require(not marker.exists(), 'Cancelled work was submitted')
                emit('cancelled', job=name, no_worker=True, parent_resources=idle())
            else:
                await until(lambda: marker.exists() or task.done())
                require(marker.is_file(), 'Worker did not start')
                started = json.loads(marker.read_text())
                require(started['pid'] != os.getpid() and started['ppid'] == os.getpid(), 'No independent spawned worker')
                workers.add(started['pid'])
                require(started['resources']['sockets'] == 0, 'Unexpected worker socket')
                emit('started', job=name, worker=started, parent_resources=observer.sample())
                result = await task
                require(result['pid'] == started['pid'] and result['value'] == value, 'Wrong worker result')
                await until(lambda: not guard._active and not guard._waiting)
                require(all(result['resources'][key] == started['resources'][key]
                            for key in ('threads', 'fds', 'sockets')), 'Worker resource counts changed')
                emit('result', job=name, result=result, parent_resources=idle())
        finally:
            if not task.done():
                (root / (name + '.release')).touch()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    with observer.installed():
        async with guard:
            require(guard._slots == guard._queue_capacity == 1, 'Unexpected local capacity')
            ready = observer.sample()
            ready_fds = checkpoint(ready)
            emit('ready', resources=ready, fd_categories=fd_categories(ready_fds))
            for index in (1, 2):
                holder = (first_role == 'holder') == (index == 1)
                if holder:
                    name = f'hold-{index}'
                    await signal(name + '.go')
                    await job(name, index * 10)
                else:
                    name = f'cancel-{index}'
                    await signal(name + '.go')
                    await job(name, -1, cancel=True)
                    replacement = f'replacement-{index}'
                    await signal(replacement + '.go')
                    await job(replacement, index * 100)
                    require(not (root / (name + '.started')).exists(), 'Cancelled worker marker appeared later')
            await signal('close')
        require(guard.state == 'closed', 'Guard not closed')
    require(len(workers) == 1 and all(not Path(f'/proc/{pid}').exists() for pid in workers),
            'Expected one retained worker physically reaped at close')
    # This witness owns its loop. Guard.close uses asyncio.to_thread for its
    # control executor shutdown; retire the loop's default executor too before
    # comparing process threads (not a guard-owned resolver or worker leak).
    await asyncio.get_running_loop().shutdown_default_executor()
    observation = observer.summary(ready)
    require(observation['last']['threads'] == baseline['threads'] and observation['last']['sockets'] == baseline['sockets'],
            'Parent threads/sockets not restored at close')
    closed_fds = checkpoint(observation['last'])
    residual = closed_fd_evidence(proc, baseline_fds, ready_fds, closed_fds)
    emit('closed', baseline=baseline, ready=ready, reaped_workers=sorted(workers), observation=observation,
         descriptors={'pre_guard': fd_categories(baseline_fds), 'ready': fd_categories(ready_fds),
                      'closed': fd_categories(closed_fds), 'closed_residual': residual,
                      'idle_ready_matches': idle_checks})


if __name__ == '__main__':
    asyncio.run(client(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:]))
