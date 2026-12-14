"""Synthetic backend and real protected Guard observations on an owned bridge."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import asdict
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import socket
import ssl
import struct
import sys
import threading
import time
from unittest.mock import patch

if __package__:
    from .shared_dns_witness import embedded_dns_preflight, require, resources
else:
    from shared_dns_witness import embedded_dns_preflight, require, resources


HOST = 'guard-backend.invalid'
QUESTION = b'\x0dguard-backend\x07invalid\0\0\x01\0\x01'
PORTS = {'acquire': 8743, 'observe': 8744, 'settlement': 8745}
CONTROL = Path('/controls')
PLAN = CONTROL / 'plan.json'
PLACEHOLDERS = [f'198.18.0.{index}' for index in range(1, 33)]


def publish(path, content):
    temporary = path.with_suffix('.tmp')
    with temporary.open('x') as stream:
        json.dump(content, stream, sort_keys=True)
    temporary.replace(path)


def snapshot(proc=Path('/proc/self')):
    return asdict(resources(proc))


def isolated():
    require(sys.platform == 'linux' and platform.libc_ver()[0] == 'glibc' and os.geteuid() != 0,
            'Expected non-root Linux/glibc')
    routes = Path('/proc/net/route').read_text().splitlines()[1:]
    require(routes and all(row.split()[1] != '00000000' for row in routes),
            'Unexpected default IPv4 route')
    require(not Path('/var/run/docker.sock').exists(), 'Unexpected Docker socket')


def backend(ip, *, preflight=isolated, plans=None, allowed_peer=None, decoys=PLACEHOLDERS,
            max_pending=1, current_ip=None):
    preflight()
    if plans is None:
        plans = {'accepted32': (32, False), 'refused33': (33, False),
                 'hold1': (1, True), 'hold2': (1, True)}
    require(not Path('/enrollment').exists() and not Path('/ledger').exists(),
            'Backend must receive no coordinator data')
    require(max_pending in (1, 2), 'Invalid delayed-answer fixture bound')
    pending = {}
    seen = set()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
        udp.bind(('0.0.0.0', 53))
        udp.settimeout(.02)
        with (CONTROL / 'queries.jsonl').open('x', buffering=1) as log:
            baseline = snapshot()
            peaks = dict(baseline)
            samples = 0
            observations = []
            publish(CONTROL / 'backend-ready.json', baseline)
            deadline = time.monotonic() + 90

            def observe(stage, plan, rows, peer, when, target):
                row = {'stage': stage, 'plan': plan, 'rows': rows, 'peer': peer[0], 'peer_port': peer[1],
                       'when': when, 'first_address': target if rows else None}
                observations.append(row)
                log.write(json.dumps(row) + '\n')

            while not (CONTROL / 'backend-stop').exists():
                require(time.monotonic() < deadline and len(observations) < 256,
                        'Bounded backend trial exceeded its limits')
                sample = snapshot()
                samples += 1
                for name, value in sample.items():
                    peaks[name] = max(peaks[name], value)
                for plan_id, (response, peer, until, target) in tuple(pending.items()):
                    require(time.monotonic() < until, 'Bounded delayed answer expired')
                    if (CONTROL / f'{plan_id}.release').exists():
                        sending = time.monotonic()
                        udp.sendto(response, peer)
                        observe('sent', plan_id, 1, peer, sending, target)
                        publish(CONTROL / f'{plan_id}.sent.json', {'when': sending})
                        del pending[plan_id]
                try:
                    wire, peer = udp.recvfrom(1232)
                except TimeoutError:
                    continue
                require(allowed_peer is None or peer[0] == allowed_peer, 'Unexpected DNS packet source')
                arrived = time.monotonic()
                ident, flags, questions, answers, authority, extra = struct.unpack_from('!6H', wire)
                end = 12 + len(QUESTION)
                require((flags, questions, answers, authority, extra) == (0x0100, 1, 0, 0, 1)
                        and wire[12:end] == QUESTION and wire[end:end + 3] == b'\0\0\x29'
                        and len(wire) == end + 11 and wire[-2:] == b'\0\0',
                        'Backend received an unexpected DNS datagram')
                if PLAN.exists():
                    plan_id, count, held = json.loads(PLAN.read_text())
                    require(plan_id not in seen and plans.get(plan_id) == (count, held),
                            'Invalid backend plan')
                    PLAN.unlink()
                    seen.add(plan_id)
                else:
                    plan_id, count, held = None, 1, False
                target = ip if current_ip is None else current_ip()
                observe('received', plan_id, count, peer, arrived, target)
                addresses = [target, *decoys][:count]
                require(len(addresses) == count and len(set(addresses)) == count,
                        'Synthetic answer did not contain the planned cardinality')
                records = b''.join(struct.pack('!HHHIH', 0xc00c, 1, 1, 0, 4) + socket.inet_aton(item)
                                   for item in addresses)
                opt = struct.pack('!BHHIH', 0, 41, 1232, 0, 0)
                flags = 0x8180 if count else 0x8183
                response = struct.pack('!6H', ident, flags, 1, count, 0, 1) + QUESTION + records + opt
                if held:
                    require(len(pending) < max_pending and count == 1,
                            'Backend pending query bound exceeded')
                    pending[plan_id] = (response, peer, time.monotonic() + 4.5, target)
                    publish(CONTROL / f'{plan_id}.pending.json', {'when': time.monotonic()})
                else:
                    sending = time.monotonic()
                    udp.sendto(response, peer)
                    observe('sent', plan_id, count, peer, sending, target)
            require(not pending and seen == plans.keys(),
                    'Backend did not finish the exact scenario')
            recovered = snapshot()
            require(all(recovered[key] == peaks[key] == baseline[key] for key in ('threads', 'fds', 'sockets')),
                    'Unexpected backend helper or descriptor accumulation')
    closed = snapshot()
    require(closed['fds'] == recovered['fds'] - 2 and closed['sockets'] == recovered['sockets'] - 1,
            'The backend UDP socket did not close')
    publish(CONTROL / 'backend-report.json', {'baseline': baseline, 'peaks': peaks,
            'before_close': recovered, 'after_close': closed, 'sample_count': samples, 'queries': observations})


class AttemptTrace:
    def __init__(self, ip, *, decoys=PLACEHOLDERS, max_active=3):
        self.ip = ip
        self.decoys = tuple(decoys)
        self.records = []
        self.worker = {}
        self.current = ContextVar('attempt', default=None)
        self.samples = []
        self.active = 0
        self.peak_active = 0
        self.max_active = max_active

    def sample(self):
        self.samples.append(snapshot())

    async def sample_until_cancelled(self):
        while True:
            self.sample()
            await asyncio.sleep(.02)

    @contextmanager
    def observe(self):
        import httpx
        from pycompute_guard._coordinator_client import RpcAttempt
        from pycompute_guard._coordinator_protocol import ROUTES, Result

        run, start, join = RpcAttempt.run, threading.Thread.start, threading.Thread.join
        lookup, connect, connect_ex = socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex
        wrap, send = ssl.SSLContext.wrap_bio, httpx.AsyncClient.send

        def row():
            return self.records[self.current.get()]

        def event(record, label):
            record['events'].append([label, time.monotonic()])

        async def attempted(attempt):
            request = attempt._request
            record = {'attempt': len(self.records), 'operation': request.operation.value,
                      'lane': request.fields.get('lane'), 'seq': request.fields.get('seq'),
                      'port': PORTS[ROUTES[request.operation].listener.value], 'events': []}
            token = self.current.set(len(self.records))
            self.records.append(record)
            self.active += 1
            self.peak_active = max(self.peak_active, self.active)
            require(len(self.records) <= 128 and self.active <= self.max_active, 'RPC observation exceeded bound')
            try:
                return await run(attempt)
            finally:
                self.active -= 1
                outcome = attempt.outcome
                record['outcome'] = outcome.kind.value if outcome else None
                record['cleanup_joined'] = attempt.cleanup_joined
                if outcome and isinstance(outcome.reply, Result):
                    record['receipt'] = {key: outcome.reply.fields[key]
                                         for key in ('state', 'reason', 'origin', 'status', 'lanes')
                                         if key in outcome.reply.fields}
                self.current.reset(token)

        def started(thread, *args, **kwargs):
            if thread.name == 'pcg-coordinator-resolver':
                require(not thread.daemon and thread not in self.worker, 'Unexpected resolver thread')
                self.worker[thread] = self.current.get()
                event(row(), 'start')
            return start(thread, *args, **kwargs)

        def looked(host, port, family, kind, protocol, flags):
            thread = threading.current_thread()
            record = self.records[self.worker[thread]]
            require((host, port, family, kind, protocol, flags) ==
                    (HOST, record['port'], socket.AF_INET, socket.SOCK_STREAM,
                     socket.IPPROTO_TCP, socket.AI_NUMERICSERV), 'Unexpected getaddrinfo call')
            event(record, 'lookup-enter')
            try:
                rows = lookup(host, port, family, kind, protocol, flags)
            except socket.gaierror as error:
                event(record, 'lookup-return')
                record['resolver_error'] = error.errno
                raise
            event(record, 'lookup-return')
            count = len(rows)
            require(count in (1, 32, 33) and all(item[:3] == (family, kind, protocol)
                    and item[4][1] == port for item in rows), 'Unexpected resolved rows')
            require({item[4][0] for item in rows} == {self.ip, *self.decoys[:count - 1]},
                    'Address set did not match the synthetic answer')
            record['rows'] = count
            record['first_is_coordinator'] = rows[0][4][0] == self.ip
            return rows

        def joined(thread, *args, **kwargs):
            result = join(thread, *args, **kwargs)
            if thread.name == 'pcg-coordinator-resolver':
                require(self.worker[thread] == self.current.get() and not thread.is_alive(),
                        'Unconfirmed physical resolver join')
                event(row(), 'join')
            return result

        def connected(method):
            def call(sock, address):
                if sock.family not in (socket.AF_INET, socket.AF_INET6):
                    return method(sock, address)
                record = row()
                require(sock.family == socket.AF_INET and address == (self.ip, record['port'])
                        and 'join' in stages(record), 'Unexpected TCP target before physical join')
                record['tcp_target'] = list(address)
                event(record, 'connect')
                return method(sock, address)
            return call

        def wrapped(ctx, *args, **kwargs):
            require(kwargs.get('server_hostname') in (HOST, HOST.encode()) and ctx.check_hostname
                    and not ctx.hostname_checks_common_name and ctx.verify_mode == ssl.CERT_REQUIRED,
                    'Expected trusted hostname TLS verification')
            record = row()
            record['tls_hostname'] = HOST
            event(record, 'tls')
            return wrap(ctx, *args, **kwargs)

        async def sent(client, request, *args, **kwargs):
            record = row()
            require(request.headers.get('Host') == f'{HOST}:{record["port"]}'
                    and request.url.host == self.ip and request.url.port == record['port']
                    and request.url.path == record['operation'], 'Wrong HTTPS destination or authority')
            record['http_authority'] = request.headers['Host']
            event(record, 'send')
            return await send(client, request, *args, **kwargs)

        def unexpected(*args, **kwargs):
            raise RuntimeError('Unexpected secondary DNS lookup')

        with (patch.object(RpcAttempt, 'run', attempted), patch.object(threading.Thread, 'start', started),
              patch.object(threading.Thread, 'join', joined), patch('socket.getaddrinfo', looked),
              patch('socket.gethostbyname', unexpected), patch('socket.gethostbyname_ex', unexpected),
              patch.object(asyncio.get_running_loop(), 'getaddrinfo', unexpected),
              patch.object(socket.socket, 'connect', connected(connect)),
              patch.object(socket.socket, 'connect_ex', connected(connect_ex)),
              patch.object(ssl.SSLContext, 'wrap_bio', wrapped), patch.object(httpx.AsyncClient, 'send', sent)):
            yield

    def one(self, offset, operation, lane):
        rows = [row for row in self.records[offset:] if row['operation'] == operation and row['lane'] == lane]
        require(len(rows) == 1, f'Expected exactly one lane {lane} {operation} attempt')
        return rows[0]


def stages(row):
    return [name for name, _ in row['events']]


async def guard_trial(ip, upstream):
    from shared_docker_dns_accounting import NamespaceCensus

    census = NamespaceCensus(upstream)
    from pycompute_guard import ComputeGuard, GuardConfig, SharedConfig, UnavailableError
    from pycompute_guard._coordinator_protocol import Operation

    if __package__:
        from .shared_dns_guard_client import closed_fd_evidence, fd_targets, until, work
    else:
        from shared_dns_guard_client import closed_fd_evidence, fd_targets, until, work

    isolated()
    embedded_dns_preflight()
    hosts = Path('/etc/hosts').read_text().split()
    options = [line.split()[1:] for line in Path('/etc/resolv.conf').read_text().splitlines()
               if line.startswith('options ')]
    require(HOST not in hosts and len(options) == 1
            and set(options[0]) == {'ndots:0', 'timeout:5', 'attempts:1', 'edns0'},
            'Unexpected actual NSS resolver authority configuration')
    config = SharedConfig(**json.loads(Path('/enrollment/shared.json').read_text()))
    require((config.project_id, config.slot_id) == ('project-a', 'slot-a')
            and (config.acquire_url, config.observe_url, config.settlement_url)
            == tuple(f'https://{HOST}:{port}' for port in PORTS.values()),
            'Unexpected protected Guard enrollment')
    guard = ComputeGuard(GuardConfig(max_workers=2, max_queue=1, queue_timeout=None), shared=config)
    trace = AttemptTrace(ip)
    proc = Path(f'/proc/{os.getpid()}')
    pre_start = fd_targets(proc)
    root = Path('/tmp/guard-work')
    root.mkdir(mode=0o700)
    tasks = {}
    work_started = {}
    waves = []

    def launch(name, value):
        tasks[name] = asyncio.create_task(guard.run(work, str(root), name, value))
        return tasks[name]

    async def worker(name):
        marker = root / f'{name}.started'
        await until(lambda: marker.exists() or tasks[name].done())
        require(marker.is_file(), f'Expected real worker for {name}')
        marker = json.loads(marker.read_text())
        require(marker['ppid'] == os.getpid() and marker['pid'] in guard._workers,
                'Worker must be physically owned')
        work_started[name] = marker['pid']
        return marker['pid']

    def release(name):
        (root / f'{name}.release').touch()

    async def completed(name, value):
        release(name)
        result = await tasks[name]
        require((result['pid'], result['value']) == (work_started[name], value),
                'Wrong real worker result')

    async def drained():
        await until(lambda: session.gate and not session.claims and not transport._active)
        sample = snapshot()
        trace.samples.append(sample)
        require(fd_targets(proc) == ready_fds and all(sample[key] == ready[key]
                for key in ('threads', 'fds', 'sockets')), 'Warm Guard resources did not recover')
        return sample

    def prepare(name, count, hold=False):
        publish(PLAN, [name, count, hold])

    acquire = Operation.ACQUIRE.value
    complete = Operation.COMPLETE.value
    prefix = ['start', 'lookup-enter', 'lookup-return', 'join']
    full = prefix + ['send', 'connect', 'tls']
    sampler = None
    async with asyncio.timeout(45):
        with trace.observe():
            try:
                await guard.start()
                session = guard._shared
                transport = session.rpc._client
                require(session.capacity == session._limit == 2 and guard._queue_capacity == 1,
                        'Expected S=L=2 and Q=1')
                await until(lambda: session.gate and not session.claims and not transport._active)
                pids = set(guard._workers)
                require(len(pids) == 2, 'Expected two real worker processes')
                ready = snapshot()
                trace.samples.append(ready)
                ready_fds = fd_targets(proc)
                census.sample('idle')
                workers_ready = {pid: snapshot(Path(f'/proc/{pid}')) for pid in pids}
                sampler = asyncio.create_task(trace.sample_until_cancelled())

                offset = len(trace.records)
                prepare('accepted32', 32)
                launch('accepted32', 32)
                await worker('accepted32')
                await completed('accepted32', 32)
                await drained()
                accepted = trace.one(offset, acquire, 1)
                require(accepted['rows'] == 32 and stages(accepted) == full
                        and accepted['receipt']['state'] == 'GRANTED',
                        'The real 32-row answer did not produce exactly one verified numeric exchange')

                offset = len(trace.records)
                prepare('refused33', 33)
                try:
                    await launch('refused33', -33)
                except UnavailableError:
                    pass
                else:
                    raise RuntimeError('The over-limit DNS result was not refused')
                await drained()
                refused = trace.one(offset, acquire, 1)
                require(refused['rows'] == 33 and stages(refused) == prefix
                        and refused['outcome'] == 'UNAVAILABLE' and refused['cleanup_joined']
                        and not (root / 'refused33.started').exists(),
                        'The 33-row result reached TCP or work')

                for index in (1, 2):
                    hold = f'hold{index}'
                    good = f'healthy{index}'
                    launch(good, index)
                    await worker(good)
                    await until(lambda: not transport._active)
                    offset = len(trace.records)
                    prepare(hold, 1, hold=True)
                    blocked = launch(hold, -index)
                    await until(lambda: (CONTROL / f'{hold}.pending.json').exists())
                    attempt = transport._active[2]
                    record = trace.one(offset, acquire, 2)
                    require(stages(record) == prefix[:2] and len(session.claims) == 2,
                            'The backend did not hold an admitted independent lane')
                    pending = snapshot()
                    census.sample(f'pending-{hold}')
                    trace.samples.append(pending)
                    require(pending['threads'] == ready['threads'] + 1
                            and pending['sockets'] >= ready['sockets'] + 1,
                            'No physical libc helper and backend socket were observed')
                    if index == 1:
                        with suppress(UnavailableError):
                            await blocked
                        require(type(blocked.exception()) is UnavailableError, 'Expected real caller timeout')
                    else:
                        blocked.cancel()
                        with suppress(asyncio.CancelledError):
                            await blocked
                        require(blocked.cancelled(), 'Expected observed caller cancellation')
                    await until(lambda: attempt.outcome is not None)
                    require(attempt.outcome.kind.value in {'TIMEOUT', 'CANCELLED'} and not attempt.cleanup_joined
                            and transport._active.get(2) is attempt and len(session.claims) == 2,
                            'Logical end released a physical lookup reservation')
                    logical_at = time.monotonic()
                    await completed(good, index)
                    await until(lambda: session.lanes[0].record is None)
                    settlement = trace.one(offset, complete, 1)
                    require(settlement['receipt'] == {'state': 'SETTLED', 'reason': 'RETIRED', 'origin': 'CLIENT'}
                            and stages(settlement) == full and settlement['cleanup_joined']
                            and not attempt.cleanup_joined and (CONTROL / f'{hold}.pending.json').exists()
                            and not (CONTROL / f'{hold}.sent.json').exists(),
                            'Sibling did not settle independently while libc was physically held')
                    release_at = time.monotonic()
                    (CONTROL / f'{hold}.release').touch(exist_ok=False)
                    await until(lambda: attempt.cleanup_joined)
                    drained_sample = await drained()
                    census.sample(f'drained-{hold}')
                    require(record['rows'] == 1 and stages(record) == prefix
                            and record['events'][2][1] >= release_at
                            and session.lanes[1].history.prior.state == 'CANCELLED'
                            and not (root / f'{hold}.started').exists(),
                            'Late resolver sent a request, executed work or lost cancellation')
                    waves.append({'name': hold, 'attempt': record['attempt'], 'sibling': settlement['attempt'],
                                  'pending': pending, 'drained': drained_sample,
                                  'logical_at': logical_at, 'release_at': release_at})

                # Reuse lane 2 only after both attempts have physically drained.
                launch('fresh1', 81)
                await worker('fresh1')
                launch('fresh2', 82)
                await worker('fresh2')
                require(len(session.claims) == 2 and work_started['fresh1'] != work_started['fresh2'],
                        'Expected two actual simultaneous workers after recovery')
                await completed('fresh1', 81)
                await completed('fresh2', 82)
                await drained()
                workers_drained = {pid: snapshot(Path(f'/proc/{pid}')) for pid in pids}
                require(all(workers_ready[pid][key] == workers_drained[pid][key]
                            for pid in pids for key in ('threads', 'fds', 'sockets')),
                        'Guard worker resources did not recover')
            finally:
                if sampler is not None:
                    sampler.cancel()
                    with suppress(asyncio.CancelledError):
                        await sampler
                for hold in ('hold1', 'hold2'):
                    (CONTROL / f'{hold}.release').touch()
                for name, task in tasks.items():
                    if not task.done():
                        release(name)
                        task.cancel()
                await asyncio.gather(*tasks.values(), return_exceptions=True)
                await guard.close()
    require(guard.state == 'closed' and all(not Path(f'/proc/{pid}').exists() for pid in pids),
            'Physical Guard workers were not reaped')
    require(trace.active == 0 and all(not thread.is_alive() for thread in trace.worker)
            and all(row['cleanup_joined'] for row in trace.records), 'RPC helpers were not physically joined')
    require(all(stages(row) in (prefix, full, []) for row in trace.records), 'Unexpected RPC lifecycle')
    peak = {name: max(sample[name] for sample in trace.samples) for name in ready}
    require(ready['rss_kib'] + 32768 >= peak['rss_kib'] and ready['hwm_kib'] + 32768 >= peak['hwm_kib']
            and peak['threads'] <= ready['threads'] + 3 and peak['fds'] <= ready['fds'] + 12
            and peak['sockets'] <= ready['sockets'] + 12,
            'Unexpected sampled Guard memory or descriptor peak')
    residual = closed_fd_evidence(proc, pre_start, ready_fds, fd_targets(proc))
    publish(CONTROL / 'guard-report.json', {'ready': ready, 'peaks': peak, 'samples': trace.samples,
            'peak_active_rpc_attempts': trace.peak_active, 'waves': waves,
            'records': trace.records, 'physical_joins': sum('join' in stages(row) for row in trace.records),
            'tcp_connects': sum('connect' in stages(row) for row in trace.records),
            'workers_reaped': sorted(pids), 'workers_ready': workers_ready, 'workers_drained': workers_drained,
            'known_close_residual': residual, 'namespace_resolver': census.report(), 'platform': platform.platform(), 'libc': platform.libc_ver(),
            'python': platform.python_version(), 'openssl': ssl.OPENSSL_VERSION,
            'dependencies': {name: version(name) for name in ('httpx', 'httpcore', 'anyio', 'h11')}})


if __name__ == '__main__':
    role, address, *extra = sys.argv[1:]
    if role == 'backend':
        backend(address)
    else:
        require(role == 'guard', 'Unexpected fixture role')
        asyncio.run(guard_trial(address, *extra))
