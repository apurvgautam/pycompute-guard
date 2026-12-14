"""Finite real backend-stall witness on the approved mixed hybrid bridge.

The protected container uses the sole owned DNS upstream through Docker
embedded DNS. The native Guard settles over numeric loopback during the stall.
This covers one lane per participant, without maximum-lane or egress claims.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import suppress
from dataclasses import replace
import ipaddress
from importlib.metadata import version
from itertools import islice
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import time

if __package__:
    from .shared_embedded_dns_backend_client import (CONTROL, HOST, PLAN, PORTS, AttemptTrace,
                                                     backend, publish, snapshot, stages)
    from .shared_dns_witness import embedded_dns_preflight, require
else:
    from shared_embedded_dns_backend_client import (CONTROL, HOST, PLAN, PORTS, AttemptTrace,
                                                    backend, publish, snapshot, stages)
    from shared_dns_witness import embedded_dns_preflight, require


WAVES = {'hold1': 'deadline', 'hold2': 'cancel', 'hold3': 'cancel'}
PLANS = {'refused': (0, False), 'accepted32': (32, False), 'refused33': (33, False),
         'lifecycle': (1, True), 'relocated': (1, False), **dict.fromkeys(WAVES, (1, True))}
PREFIX = ['start', 'lookup-enter', 'lookup-return', 'join']
EXCHANGE = ['send', 'connect', 'tls']
PROFILE_ENGINE_VERSION = '28.0.4'
PROFILE_BASE_DIGEST = 'sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016'


def ordinary_bridge(address, network, gateway):
    require(sys.platform == 'linux' and platform.libc_ver()[0] == 'glibc' and os.geteuid() != 0,
            'Expected non-root Linux/glibc')
    subnet = ipaddress.IPv4Network(network)
    require(ipaddress.IPv4Address(address) in subnet and ipaddress.IPv4Address(gateway) in subnet,
            'Expected coordinator and gateway on the owned bridge')
    require(not Path('/var/run/docker.sock').exists() and not Path('/ledger').exists(),
            'Unexpected participant Docker socket or ledger')
    routes = [line.split() for line in Path('/proc/net/route').read_text().splitlines()[1:]]

    def ip(field):
        return str(ipaddress.IPv4Address(bytes.fromhex(field)[::-1]))

    require(len({row[0] for row in routes}) == 1
            and {(ip(row[1]), ip(row[2]), ip(row[7])) for row in routes} == {
                ('0.0.0.0', gateway, '0.0.0.0'), (str(subnet.network_address), '0.0.0.0', str(subnet.netmask)),
            }, 'Unexpected routes for the single approved ordinary bridge')


def wait_for_marker(path, *, healthy=None, seconds=15):
    deadline = time.monotonic() + seconds
    while not path.is_file():
        require(time.monotonic() < deadline and (healthy is None or healthy()),
                'Fixture network gate deadline')
        time.sleep(.05)


def bridge_decoys(network, address, peer, occupied):
    subnet = ipaddress.IPv4Network(network)
    coordinator, guard = map(ipaddress.IPv4Address, (address, peer))
    reserved = {ipaddress.IPv4Address(ip) for ip in occupied} | {coordinator, guard}
    require(all(ip in subnet and ip not in (subnet.network_address, subnet.broadcast_address)
                for ip in reserved) and subnet.num_addresses >= 128,
            'The owned bridge cannot provide 32 unused answer addresses')
    first, second = subnet.subnets()
    near, far = (first, second) if coordinator in first else (second, first)
    require(guard in near, 'Coordinator and Guard are not in the same owned bridge half')
    decoys = tuple(str(ip) for ip in islice((ip for ip in far.hosts() if ip not in reserved), 32))
    require(len(decoys) == 32 and not any(ipaddress.IPv4Address(ip) in reserved for ip in decoys),
            'Could not provide 32 distinct unused answer addresses')
    return decoys


def replacement_address(address, network, enrolled):
    transition = json.loads((CONTROL / 'coordinator-replacement.json').read_text())
    new = transition['replacement']
    require(transition['original'] == transition['holder'] == address and new != address
            and new not in {*enrolled['occupied'], enrolled['address']}
            and str(ipaddress.IPv4Address(new)) == new
            and ipaddress.IPv4Address(new) in ipaddress.IPv4Network(network),
            'Invalid inspected coordinator address transition')
    return new


def serve_owned_peer(address, network, gateway):
    ordinary_bridge(address, network, gateway)
    peer_file = CONTROL / 'backend-peer.json'
    wait_for_marker(peer_file)
    enrolled = json.loads(peer_file.read_text())
    peer = enrolled['address']
    require(ipaddress.IPv4Address(peer) in ipaddress.IPv4Network(network) and peer not in (address, gateway),
            'Expected the prevalidated Guard source address on the owned bridge')
    decoys = bridge_decoys(network, address, peer, enrolled['occupied'])
    transition = CONTROL / 'coordinator-replacement.json'

    def current_ip():
        return replacement_address(address, network, enrolled) if transition.exists() else address

    backend(address, preflight=lambda: None, plans=PLANS, allowed_peer=peer, decoys=decoys,
            max_pending=2, current_ip=current_ip)


def guard_for(file, slot, host):
    from pycompute_guard import ComputeGuard, GuardConfig, SharedConfig

    config = SharedConfig(**json.loads(file.read_text()))
    require((config.project_id, config.slot_id) == (f'project-{slot}', f'slot-{slot}')
            and (config.acquire_url, config.observe_url, config.settlement_url)
            == tuple(f'https://{host}:{port}' for port in PORTS.values()), 'Unexpected participant enrollment')
    return ComputeGuard(GuardConfig(max_workers=1, max_queue=1, queue_timeout=None), shared=config)


def bounded(peak, ready):
    for key, allowance in {'threads': 2, 'fds': 12, 'sockets': 12, 'rss_kib': 32768, 'hwm_kib': 32768}.items():
        require(peak[key] <= ready[key] + allowance, 'Unexpected sampled Guard resource peak')


async def native_guard(config_file, control, *, require_daemon_fds=False, read_dockerd_fds_with_sudo=False):
    from .shared_dns_guard_client import Observe, closed_fd_evidence, fd_targets, until, work
    from .shared_docker_dns_accounting import DockerDaemonCensus

    guard = guard_for(config_file, 'a', '127.0.0.1')
    census = DockerDaemonCensus(require_fds=require_daemon_fds, read_fds_with_sudo=read_dockerd_fds_with_sudo)
    trace = Observe('127.0.0.1', '127.0.0.1')
    proc = Path(f'/proc/{os.getpid()}')
    baseline = fd_targets(proc)
    work_dir = control.parent / 'native-work'
    work_dir.mkdir(mode=0o700)
    async with asyncio.timeout(55):
        with trace.installed():
            await guard.start()
            session = guard._shared
            ready = trace.sample()
            ready_fds = fd_targets(proc)
            pids = set(guard._workers)
            require(len(pids) == 1, 'Expected one owned native worker')
            settlements = {}
            try:
                await until(lambda: (control / 'dns-idle.json').is_file(), seconds=15)
                census.sample('idle')
                publish(control / 'daemon-idle.json', {})
                for wave in WAVES:
                    await until(lambda: (control / f'{wave}.start.json').is_file(), seconds=15)
                    offset = len(trace.records)
                    task = asyncio.create_task(guard.run(work, str(work_dir), wave, 21))
                    try:
                        await until(lambda: (work_dir / f'{wave}.started').is_file(), seconds=10)
                        marker = json.loads((work_dir / f'{wave}.started').read_text())
                        pid = marker['pid']
                        require(marker['ppid'] == os.getpid() and pid in pids, 'Unowned native worker')
                        publish(control / f'{wave}.native-active.json', {'when': time.monotonic()})
                        await until(lambda: (control / f'{wave}.logical.json').is_file(), seconds=10)
                        require(not (control / f'{wave}.sent.json').exists(), 'Premature backend release')
                        census.sample(f'pending-{wave}')
                        (work_dir / f'{wave}.release').touch(exist_ok=False)
                        result = await task
                        require((result['pid'], result['value']) == (pid, 21), 'Incorrect native work result')
                        await until(lambda: not session.claims and not trace.active, seconds=5)
                        complete, = [row for row in trace.records[offset:] if row['operation'] == '/v1/complete']
                        require(complete['receipt'] == {'state': 'SETTLED', 'reason': 'RETIRED', 'origin': 'CLIENT'}
                                and complete['events'] == EXCHANGE and complete['cleanup_joined']
                                and not (control / f'{wave}.sent.json').exists(),
                                'Native settlement was not independently joined')
                        require(fd_targets(proc) == ready_fds, 'Native warm descriptor identities changed')
                        settled = {'when': time.monotonic(), 'attempt': complete['attempt']}
                        settlements[wave] = settled
                        publish(control / f'{wave}.native-settled.json', settled)
                    finally:
                        (work_dir / f'{wave}.release').touch()
                        if not task.done():
                            task.cancel()
                            with suppress(asyncio.CancelledError):
                                await task
                    await until(lambda: (control / f'{wave}.drained.json').is_file(), seconds=10)
                    census.sample(f'drained-{wave}')
            finally:
                await guard.close()
    require(guard.state == 'closed' and all(not Path(f'/proc/{pid}').exists() for pid in pids),
            'Native worker was not reaped')
    require(not trace.errors and not trace.threads and trace.active == 0
            and all(row['cleanup_joined'] and row['events'] == EXCHANGE for row in trace.records),
            'Unexpected native resolver or RPC lifecycle')
    peak = {key: max(sample[key] for sample in trace.samples) for key in ready}
    bounded(peak, ready)
    publish(control / 'native-report.json', {'ready': ready, 'peak': peak, 'samples': trace.samples,
            'records': trace.records, 'worker': pid, 'settlements': settlements,
            'docker_daemon': census.report(), 'httpx': version('httpx'),
            'known_close_residual': closed_fd_evidence(proc, baseline, ready_fds, fd_targets(proc))})


async def dns_guard(address, network, enrolled, decoys):
    from pycompute_guard import ComputeGuard, ConfigurationError, GuardConfig, UnavailableError
    from pycompute_guard._coordinator_protocol import Operation
    from shared_dns_guard_client import closed_fd_evidence, fd_targets, until, work
    from shared_docker_dns_accounting import NamespaceCensus

    embedded_dns_preflight()
    options = [line.split()[1:] for line in Path('/etc/resolv.conf').read_text().splitlines()
               if line.startswith('options ')]
    require(HOST not in Path('/etc/hosts').read_text().split() and len(options) == 1
            and set(options[0]) == {'ndots:0', 'timeout:5', 'attempts:1', 'edns0'},
            'Unexpected actual NSS resolver authority configuration')
    guard = guard_for(Path('/enrollment/shared.json'), 'b', HOST)
    work_dir = Path('/tmp/guard-work')
    work_dir.mkdir(mode=0o700)
    trace = AttemptTrace(address, decoys=decoys, max_active=2)
    proc = Path(f'/proc/{os.getpid()}')
    baseline = fd_targets(proc)
    tasks = {}
    census = NamespaceCensus(enrolled['upstream'])
    cardinality = {}
    waves = []
    drained_threads = set()
    profile_refusals = []

    async def refuse_profile(name, candidate):
        offset = len(trace.records)
        try:
            await candidate.start()
        except ConfigurationError:
            require(candidate.state == 'closed' and len(trace.records) == offset,
                    'Profile refusal was not finalized before resolver work')
        else:
            await candidate.close()
            raise RuntimeError('Out-of-profile Guard passed startup')
        profile_refusals.append(name)

    def kernel_tasks():
        return {entry.name for entry in (proc / 'task').iterdir()}

    def joined_threads():
        threads = set(trace.worker) - drained_threads
        require(all(not thread.is_alive() and thread.native_id is not None for thread in threads),
                'Expected only positively joined resolver workers at drain')
        return threads

    def task_ids(threads):
        return {str(thread.native_id) for thread in threads}

    def launch(name, value):
        tasks[name] = asyncio.create_task(guard.run(work, str(work_dir), name, value))
        return tasks[name]

    async def unavailable(task):
        with suppress(UnavailableError):
            await task
        require(type(task.exception()) is UnavailableError, 'Expected real DNS unavailability')

    async def drained():
        await until(lambda: session.gate and not session.claims and not transport._active, seconds=10)
        threads = joined_threads()
        joined_ids = task_ids(threads)

        def kernel_drained():
            current = kernel_tasks()
            require(ready_tasks <= current and current - ready_tasks <= joined_ids,
                    'Unexpected DNS Guard kernel task identities at drain')
            return current == ready_tasks

        await until(kernel_drained, seconds=1)
        drained_threads.update(threads)
        sample = snapshot()
        require(fd_targets(proc) == ready_fds and all(sample[key] == ready[key]
                for key in ('threads', 'fds', 'sockets')), 'DNS Guard warm resources changed')
        trace.samples.append(sample)
        return sample

    async def successful(name, value):
        task = launch(name, value)
        marker_file = work_dir / f'{name}.started'
        await until(lambda: marker_file.exists() or task.done(), seconds=10)
        require(marker_file.is_file(), f'Expected real worker for {name}')
        marker = json.loads(marker_file.read_text())
        require(marker['ppid'] == os.getpid() and marker['pid'] in pids, 'Unowned DNS worker')
        (work_dir / f'{name}.release').touch(exist_ok=False)
        result = await task
        require((result['pid'], result['value']) == (marker['pid'], value), 'Incorrect DNS work result')
        await drained()

    async with asyncio.timeout(85):
        with trace.observe():
            config = guard._shared_config
            require(config is not None, 'Expected the real provisioned DNS Guard')
            await refuse_profile('missing-profile', ComputeGuard(
                GuardConfig(max_workers=1), shared=replace(config, dns_profile_file=None)))
            await refuse_profile('excess-workers', ComputeGuard(GuardConfig(max_workers=2), shared=config))
            await guard.start()
            await refuse_profile('duplicate-profile', ComputeGuard(GuardConfig(max_workers=1), shared=config))
            session = guard._shared
            transport = session.rpc._client
            await until(lambda: session.gate and not session.claims and not transport._active, seconds=10)
            startup_threads = joined_threads()
            startup_ids = task_ids(startup_threads)
            await until(lambda: not kernel_tasks().intersection(startup_ids), seconds=1)
            drained_threads.update(startup_threads)
            ready_tasks = kernel_tasks()
            pids = set(guard._workers)
            require(len(pids) == session.capacity == session._limit == 1, 'Expected one real DNS lane and worker')
            ready = snapshot()
            ready_fds = fd_targets(proc)
            trace.samples.append(ready)
            census.sample('idle')
            publish(CONTROL / 'dns-idle.json', {})
            await until(lambda: (CONTROL / 'daemon-idle.json').is_file(), seconds=10)
            sampler = asyncio.create_task(trace.sample_until_cancelled())
            try:
                for name in ('refused', 'accepted32', 'refused33'):
                    offset = len(trace.records)
                    publish(PLAN, [name, *PLANS[name]])
                    if name == 'accepted32':
                        await successful(name, 32)
                    else:
                        await unavailable(launch(name, -1))
                        await drained()
                    observed = trace.one(offset, Operation.ACQUIRE.value, 1)
                    if name == 'accepted32':
                        require(observed['rows'] == 32 and observed['first_is_coordinator']
                                and stages(observed) == PREFIX + EXCHANGE and observed['cleanup_joined']
                                and observed['receipt']['state'] == 'GRANTED',
                                'Real 32-row answer did not grant after exactly one verified TLS connection')
                    else:
                        require(stages(observed) == PREFIX and observed['cleanup_joined']
                                and observed['outcome'] == 'UNAVAILABLE'
                                and not (work_dir / f'{name}.started').exists(),
                                'Refused answer reached TCP or work')
                        require(observed.get('rows') == 33 if name == 'refused33'
                                else observed['resolver_error'] == socket.EAI_NONAME,
                                'Unexpected real NSS refusal')
                    cardinality[name] = observed['attempt']

                for wave, mode in WAVES.items():
                    publish(CONTROL / f'{wave}.start.json', {})
                    await until(lambda: (CONTROL / f'{wave}.native-active.json').is_file(), seconds=10)
                    offset = len(trace.records)
                    publish(PLAN, [wave, *PLANS[wave]])
                    blocked_task = launch(wave, -2)
                    await until(lambda: (CONTROL / f'{wave}.pending.json').is_file(), seconds=5)
                    attempt = transport._active[1]
                    blocked = trace.one(offset, Operation.ACQUIRE.value, 1)
                    pending = snapshot()
                    trace.samples.append(pending)
                    census.sample(f'pending-{wave}')
                    require(stages(blocked) == PREFIX[:2] and len(session.claims) == 1
                            and pending['threads'] > ready['threads'] and pending['sockets'] > ready['sockets'],
                            'Actual reservation, libc helper or backend socket missing')
                    if wave == 'hold1':
                        # The owner's real reconciliation STATUS starts when this
                        # acquisition expires, while its physical reservation lives.
                        publish(PLAN, ['lifecycle', *PLANS['lifecycle']])
                    cancellations = []
                    if mode == 'deadline':
                        await unavailable(blocked_task)
                    else:
                        cancelled_at = time.monotonic()
                        require(blocked_task.cancel(), 'Caller cancellation was not accepted')
                        cancellations.append({'when': cancelled_at, 'accepted': True})
                        with suppress(asyncio.CancelledError):
                            await blocked_task
                        require(blocked_task.cancelled() and not attempt.cleanup_joined
                                and transport._active.get(1) is attempt and len(session.claims) == 1,
                                'Caller cancellation released its physical reservation')
                        duplicate_at = time.monotonic()
                        require(not blocked_task.cancel() and not attempt.cleanup_joined
                                and transport._active.get(1) is attempt,
                                'A repeated cancellation changed physical ownership')
                        cancellations.append({'when': duplicate_at, 'accepted': False})
                    await until(lambda: attempt.outcome is not None, seconds=5)
                    require(attempt.outcome.kind.value in {'TIMEOUT', 'CANCELLED'}
                            and not attempt.cleanup_joined and transport._active.get(1) is attempt
                            and len(session.claims) == 1, 'Logical end released its physical reservation')
                    logical_at = time.monotonic()
                    if wave == 'hold1':
                        await until(lambda: (CONTROL / 'lifecycle.pending.json').is_file(), seconds=2)
                        lifecycle = trace.one(offset, Operation.REGISTRATION_STATUS.value, None)
                        lifecycle_attempt = transport._active[None]
                        require(set(transport._active) == {1, None}
                                and lifecycle_attempt is not attempt and not lifecycle_attempt.cleanup_joined
                                and not attempt.cleanup_joined and stages(lifecycle) == PREFIX[:2],
                                'The owner did not hold independent lane and lifecycle reservations')
                        census.sample('overlap-hold1')
                        peak_overlap = snapshot()
                        require(peak_overlap['threads'] == ready['threads'] + 2
                                and peak_overlap['sockets'] == ready['sockets'] + 2,
                                'Expected two physical resolver helpers and two Guard DNS sockets')
                        trace.samples.append(peak_overlap)
                    publish(CONTROL / f'{wave}.logical.json', {'when': logical_at})
                    await until(lambda: (CONTROL / f'{wave}.native-settled.json').is_file(), seconds=2)
                    require(not attempt.cleanup_joined and transport._active.get(1) is attempt
                            and not (CONTROL / f'{wave}.sent.json').exists(),
                            'DNS hold ended before native settlement')
                    release_at = time.monotonic()
                    if wave == 'hold1':
                        require(transport._active.get(None) is lifecycle_attempt
                                and not lifecycle_attempt.cleanup_joined
                                and not (CONTROL / 'lifecycle.sent.json').exists(),
                                'Lifecycle ownership ended before native settlement')
                        (CONTROL / 'lifecycle.release').touch(exist_ok=False)
                    (CONTROL / f'{wave}.release').touch(exist_ok=False)
                    drained_sample = await drained()
                    census.sample(f'drained-{wave}')
                    if wave == 'hold1':
                        require(lifecycle_attempt.cleanup_joined and lifecycle['outcome'] == 'REPLY'
                                and stages(lifecycle) == PREFIX + EXCHANGE
                                and lifecycle['receipt'] == {'status': 'ACTIVE', 'lanes': 1},
                                'Current-incarnation STATUS did not join with verified ACTIVE enrollment')
                        overlap = {'attempt': lifecycle['attempt'], 'release_at': release_at,
                                   'resources': peak_overlap}
                    predecessor = session.lanes[0].history.prior
                    require(attempt.cleanup_joined and blocked['rows'] == 1 and stages(blocked) == PREFIX
                            and blocked['events'][2][1] >= release_at
                            and (predecessor.seq, predecessor.state, predecessor.reason,
                                 predecessor.origin, predecessor.uncertain)
                            == (blocked['seq'], 'CANCELLED', 'SEALED_UNSEEN', None, False)
                            and not (work_dir / f'{wave}.started').exists(), 'Late answer reached TCP or work')
                    waves.append({'wave': wave, 'caller_outcome': mode, 'cancellations': cancellations,
                                  'attempt': blocked['attempt'], 'logical_at': logical_at,
                                  'release_at': release_at, 'pending': pending, 'drained': drained_sample,
                                  'terminal_predecessor': predecessor.state, 'terminal_sequence': predecessor.seq,
                                  'terminal_reason': predecessor.reason, 'terminal_origin': predecessor.origin})
                    publish(CONTROL / f'{wave}.drained.json', {})

                fresh_offset = len(trace.records)
                await successful('fresh', 22)
                fresh = trace.one(fresh_offset, Operation.ACQUIRE.value, 1)
                require(fresh['receipt']['state'] == 'GRANTED' and stages(fresh) == PREFIX + EXCHANGE,
                        'Fresh recovery did not grant after an independent verified lookup')
                publish(CONTROL / 'dns-ready-for-relocation.json',
                        {'pid': os.getpid(), 'when': time.monotonic()})
                await until(lambda: (CONTROL / 'coordinator-replacement.json').is_file(), seconds=35)
                require(not trace.active and not transport._active and not session.claims,
                        'Unexpected in-flight request across the controlled service restart')
                trace.ip = replacement_address(address, network, enrolled)
                relocated_offset = len(trace.records)
                publish(PLAN, ['relocated', *PLANS['relocated']])
                await successful('relocated', 23)
                relocated = trace.one(relocated_offset, Operation.ACQUIRE.value, 1)
                relocated_complete = trace.one(relocated_offset, Operation.COMPLETE.value, 1)
                require(relocated['seq'] == fresh['seq'] + 1
                        and relocated['receipt']['state'] == 'GRANTED'
                        and relocated_complete['receipt'] == {'state': 'SETTLED', 'reason': 'RETIRED', 'origin': 'CLIENT'}
                        and all(rpc['tcp_target'] == [trace.ip, rpc['port']] and rpc['cleanup_joined']
                                and stages(rpc) == PREFIX + EXCHANGE for rpc in (relocated, relocated_complete)),
                        'Retained DNS Guard did not execute and settle on the replacement address')
            finally:
                sampler.cancel()
                with suppress(asyncio.CancelledError):
                    await sampler
                for wave in WAVES:
                    (CONTROL / f'{wave}.release').touch()
                (CONTROL / 'lifecycle.release').touch()
                for name, task in tasks.items():
                    if not task.done():
                        (work_dir / (name + '.release')).touch()
                        task.cancel()
                await asyncio.gather(*tasks.values(), return_exceptions=True)
                await guard.close()
    require(guard.state == 'closed' and all(not Path(f'/proc/{pid}').exists() for pid in pids),
            'DNS worker was not reaped')
    require(not trace.active and all(not thread.is_alive() for thread in trace.worker)
            and all(row['cleanup_joined'] and stages(row) in (PREFIX, PREFIX + EXCHANGE, [])
                    for row in trace.records), 'DNS attempt did not positively drain')
    peak = {key: max(sample[key] for sample in trace.samples) for key in ready}
    bounded(peak, ready)
    publish(CONTROL / 'dns-report.json', {'ready': ready, 'peak': peak, 'samples': trace.samples,
            'records': trace.records, 'cardinality': cardinality, 'waves': waves, 'fresh_attempt': fresh['attempt'],
            'relocated_attempt': relocated['attempt'], 'relocated_complete': relocated_complete['attempt'],
            'guard_pid': os.getpid(),
            'lifecycle_overlap': overlap, 'peak_active_rpc_attempts': trace.peak_active,
            'profile_refusals_before_resolver': profile_refusals,
            'workers_reaped': sorted(pids), 'namespace_resolver': census.report(),
            'httpx': version('httpx'),
            'known_close_residual': closed_fd_evidence(proc, baseline, ready_fds, fd_targets(proc))})


def container_source():
    directory = Path(__file__).parent
    names = ('shared_mixed_dns_backend.py', 'shared_embedded_dns_backend_client.py',
             'shared_dns_guard_client.py', 'shared_dns_witness.py', 'shared_docker_dns_accounting.py')
    files = {name: (directory / name).read_text() for name in names}
    return ('import os,sys; from pathlib import Path; '
            'os.umask(0o077); root=Path("/tmp/witness"); root.mkdir(mode=0o700); '
            f'files={files!r}; [(root / name).write_text(body) for name, body in files.items()]; '
            'os.execv(sys.executable, [sys.executable, "-u", str(root / "shared_mixed_dns_backend.py"), '
            '*sys.argv[1:]])')


def reconcile(control, peer):
    def load(name):
        return json.loads((control / (name + '.json')).read_text())

    native, dns, upstream = map(load, ('native-report', 'dns-report', 'backend-report'))
    requests = [row for row in upstream['queries'] if row['stage'] == 'received']
    responses = [row for row in upstream['queries'] if row['stage'] == 'sent']
    lookups = [record for record in dns['records'] if 'lookup-return' in stages(record)]
    require(len(requests) == len(responses) == len(lookups)
            and {row['peer'] for row in (*requests, *responses)} == {peer}
            and sorted(row['rows'] for row in requests) == sorted(row.get('rows', 0) for row in lookups),
            'Sidecar request, answer and real libc results did not match')
    require(native['httpx'] == dns['httpx'], 'Native and DNS Guard HTTPX versions differ')

    def backend_exchange(plan, attempt):
        query, answer = [row for row in upstream['queries'] if row['plan'] == plan]
        require(query['stage'] == 'received' and answer['stage'] == 'sent'
                and query['rows'] == answer['rows'] == attempt.get('rows', 0)
                and query['peer_port'] == answer['peer_port']
                and attempt['events'][1][1] < query['when'] < answer['when'] < attempt['events'][2][1],
                'Observed lookup and actual backend packet times did not agree')
        return query, answer

    for plan, index in dns['cardinality'].items():
        backend_exchange(plan, dns['records'][index])
    overlap = dns['lifecycle_overlap']
    lifecycle = dns['records'][overlap['attempt']]
    lifecycle_query, lifecycle_answer = backend_exchange('lifecycle', lifecycle)
    require(dns['peak_active_rpc_attempts'] == 2 and lifecycle['lane'] is None,
            'Expected the lifecycle and work-lane reservations to reach their exact joint bound')
    for wave in dns['waves']:
        name = wave['wave']
        held = dns['records'][wave['attempt']]
        query, answer = backend_exchange(name, held)
        settled = native['settlements'][name]
        active = load(f'{name}.native-active')['when']
        namespaces = dns['namespace_resolver']['samples']
        namespace = namespaces[f'pending-{name}']
        forwarder, = namespace['forwarded']
        require(forwarder['local'] == [query['peer'], query['peer_port']],
                'Held Docker forwarder socket did not match the backend packet')
        daemon = native['docker_daemon'].get('samples', {})
        idle_daemon = daemon.get('idle', {})
        pending_daemon = daemon.get(f'pending-{name}', {})
        drained_daemon = daemon.get(f'drained-{name}', {})
        owned_forwarders = [forwarder]
        if name == 'hold1':
            combined = namespaces['overlap-hold1']
            require(query['when'] < lifecycle_query['when'] <= combined['when']
                    < settled['when'] < overlap['release_at'] < lifecycle_answer['when'] < lifecycle['events'][3][1]
                    and lifecycle_query['when'] < answer['when'],
                    'Work and lifecycle were not physically held before independent settlement')
            require({tuple(item['local']) for item in combined['forwarded']} ==
                    {(query['peer'], query['peer_port']), (lifecycle_query['peer'], lifecycle_query['peer_port'])},
                    'Joint resolver forwarders did not match the two actual upstream peers')
            owned_forwarders = combined['forwarded']
        listener_inodes = {socket['inode'] for socket in namespace['listeners']}
        forwarding_inodes = {socket['inode'] for socket in owned_forwarders}
        for sample, held_inodes in ((idle_daemon, set()), (pending_daemon, forwarding_inodes),
                                    (drained_daemon, set())):
            if sample.get('fd_access') == 'read':
                sockets = set(sample['socket_inodes'])
                require(listener_inodes <= sockets and forwarding_inodes & sockets == held_inodes,
                        'Dockerd descriptor inventory differs from the resolver namespace')
        require(stages(held) == PREFIX and active < query['when'] < wave['logical_at']
                < settled['when'] < wave['release_at'] < answer['when'] < held['events'][2][1]
                < held['events'][3][1], 'Real backend did not physically enclose the native settlement')
        for cancellation in wave['cancellations']:
            require(query['when'] < cancellation['when'] < wave['logical_at'],
                    'Caller cancellation was not observed before transport expiry and join')
        wave.update(native_settled_at=settled['when'], backend_received_at=query['when'],
                    backend_sent_at=answer['when'], physical_join_at=held['events'][3][1])
    final, = [wave for wave in dns['waves'] if wave['wave'] == next(reversed(WAVES))]
    fresh = dns['records'][dns['fresh_attempt']]
    require(fresh['events'][0][1] > final['physical_join_at'] and fresh['seq'] == final['terminal_sequence'] + 1,
            'Fresh work was attempted before physical cleanup')
    relocated = dns['records'][dns['relocated_attempt']]
    settled = dns['records'][dns['relocated_complete']]
    transition = load('coordinator-replacement')
    paused = load('dns-ready-for-relocation')
    received, sent = backend_exchange('relocated', relocated)
    require(transition['original'] == transition['holder'] != transition['replacement']
            and paused['pid'] == dns['guard_pid'] and transition['generation'] == 1
            and fresh['tcp_target'] == [transition['original'], fresh['port']]
            and received['first_address'] == sent['first_address'] == transition['replacement']
            and fresh['events'][-1][1] < paused['when'] < transition['stopped_after'] < transition['ready_at']
            < relocated['events'][0][1] < received['when'] < sent['when'] < relocated['events'][2][1]
            and relocated['events'][-1][1] < settled['events'][0][1]
            and relocated['seq'] == settled['seq'] == fresh['seq'] + 1
            and all(row['tcp_target'] == [transition['replacement'], row['port']]
                    and row['tls_hostname'] == HOST and row['http_authority'] == f'{HOST}:{row["port"]}'
                    for row in (relocated, settled)), 'Missing verified fresh resolution after service relocation')
    return {'native': native, 'dns': dns, 'backend': upstream, 'coordinator_relocation': transition}


def run_host(wheelhouse, report, mark, *, require_daemon_fds=False, read_dockerd_fds_with_sudo=False):
    from .shared_deployment_smoke import BASE_IMAGE, EXAMPLE, SLOT_STATUS, run
    from .shared_dns_compose import address_of, check_change
    from .shared_dns_guard_deployment import GuardHybridSmoke
    from .shared_dns_hybrid import (check_compose_topology, check_dns_search, check_membership,
                                    check_ports, cleanup_on_signal, preflight)
    from .shared_embedded_dns_backend import issue_leaf

    mark('preflight')
    preflight()
    engine = run('docker', 'version', '--format', '{{.Server.Version}}', capture=True).stdout.strip()
    require(engine == PROFILE_ENGINE_VERSION, 'Docker server is outside the verified mixed profile')
    manifest = json.loads(run('docker', 'image', 'inspect', BASE_IMAGE, '--format', '{{json .RepoDigests}}',
                              capture=True).stdout)
    require(any(item.partition('@')[2] == PROFILE_BASE_DIGEST for item in (manifest or [])),
            'Docker base image manifest is outside the verified mixed profile')
    print(f'Mixed DNS host profile Docker {engine}, base manifest {PROFILE_BASE_DIGEST}', flush=True)
    require(wheelhouse.is_dir(), 'An existing offline wheelhouse is required')

    class Smoke(GuardHybridSmoke):
        def __init__(self, parent):
            super().__init__(parent)
            self.parent = parent
            self.control = parent / 'control'
            self.control.mkdir(mode=0o700)
            self.children = {}
            self.network_name = f'{self.project}_budget'

        def check_app(self, container, service, dns=None):
            value = self.inspect(container)
            host = value['HostConfig']
            endpoint = value['Id']
            check_membership(value, endpoint, self.net())
            check_ports(value, False)
            require(value['Config']['User'] == f'{os.geteuid()}:{os.getegid()}' and host['ReadonlyRootfs']
                    and host['CapDrop'] == ['ALL'] and not host.get('CapAdd') and not host['Privileged']
                    and not host.get('Devices') and not host.get('DeviceRequests') and not host.get('PidMode')
                    and host['IpcMode'] == 'private' and not host.get('UTSMode')
                    and host['Tmpfs'] == {'/tmp': 'rw,nosuid,nodev,noexec,size=16m'}
                    and any(option in {'no-new-privileges:true', 'no-new-privileges=true'}
                            for option in host['SecurityOpt']), 'Unexpected participant runtime restrictions')
            expected = {'/controls': (str(self.control), True, 'bind')}
            if service == 'app-b':
                expected['/enrollment'] = (str(self.root / service), False, 'bind')
                check_dns_search(host)
                require(host['Dns'] == [dns], 'Expected sole on-bridge upstream')
            actual = {mount['Destination']: (mount['Source'], mount['RW'], mount['Type'])
                      for mount in value['Mounts'] if mount['Type'] != 'tmpfs'}
            require(actual == expected, 'Unexpected fixture receiving mounts')
            return endpoint, address_of(value, self.network_name, coordinator=False)

        def status(self, *extra, check=True):
            files = self.root / 'operator'
            config = json.loads((files / 'observe.json').read_text())
            args = [sys.executable, '-m', 'pycompute_guard', 'coordinator', 'status',
                    '--observe-url', config['observe_url'], '--domain-id', config['domain_id'],
                    '--ca-file', str(files / 'ca.pem'), '--credential-file', str(files / 'admin.token'), '--json']
            if extra:
                require(len(extra) == 4 and extra[:3] == ('python', '-c', SLOT_STATUS)
                        and extra[3] in {'slot-a', 'slot-b'}, 'Unexpected mixed fixture status arguments')
                args.extend(('--slot-id', extra[3]))
            result = run(*args, timeout=30, capture=True, check=check)
            if result.returncode:
                return None
            envelope = json.loads(result.stdout)
            require(envelope['status'] == 'ok', 'Unexpected mixed fixture status response')
            return envelope['result']

        def cleanup(self):
            try:
                for child, role in self.children.items():
                    self.inspect(child)
                    (self.parent / f'{role}.log').write_text(run('docker', 'logs', child,
                                                                  capture=True, check=False).stdout)
                    run('docker', 'rm', '-f', child, capture=True)
            finally:
                super().cleanup()
            project_label = f'label=com.docker.compose.project={self.project}'
            require(not run('docker', 'ps', '-aq', '--filter', project_label, capture=True).stdout.strip()
                    and not run('docker', 'network', 'ls', '-q', '--filter', project_label,
                                capture=True).stdout.strip()
                    and not run('docker', 'image', 'ls', '-q', '--filter', f'reference={self.image}',
                                capture=True).stdout.strip(), 'Owned fixture resource persisted after teardown')

    def exercise(smoke):
        mark('provision')
        run(sys.executable, str(EXAMPLE / 'provision.py'), str(smoke.root))
        issue_leaf(smoke.root, (f'DNS:{HOST}', 'IP:127.0.0.1'))
        config_file = smoke.root / 'coordinator/config.json'
        config = json.loads(config_file.read_text())
        config['dns_slot_id'] = 'slot-b'
        for service, host in (('app-a', '127.0.0.1'), ('app-b', HOST)):
            app_file = smoke.root / service / 'shared.json'
            app = json.loads(app_file.read_text())
            for listener, port in PORTS.items():
                config['transport'][listener + '_authorities'] = [f'127.0.0.1:{port}', f'{HOST}:{port}']
                app[listener + '_url'] = f'https://{host}:{port}'
            if service == 'app-a':
                app.update(ca_file=str(app_file.parent / 'ca.pem'),
                           credential_file=str(app_file.parent / 'slot.token'))
            else:
                app['dns_profile_file'] = '/enrollment/dns-profile.json'
            app_file.write_text(json.dumps(app) + '\n')
        config_file.write_text(json.dumps(config) + '\n')
        observe_file = smoke.root / 'operator' / 'observe.json'
        observe = json.loads(observe_file.read_text())
        observe['observe_url'] = f"https://127.0.0.1:{PORTS['observe']}"
        observe_file.write_text(json.dumps(observe) + '\n')
        model = json.loads(smoke.override.read_text())
        control_mount = {'type': 'bind', 'source': str(smoke.control), 'target': '/controls',
                         'bind': {'create_host_path': False}}
        model['services']['holder'].update(entrypoint=['python'], volumes=[control_mount])
        model['services']['app-b'].update(volumes=[control_mount],
                                          dns_opt=['ndots:0', 'timeout:5', 'attempts:1', 'edns0'])
        smoke.override.write_text(json.dumps(model))
        check_compose_topology(json.loads(smoke.compose('--profile', '*', 'config', '--format',
                                                       'json', capture=True).stdout), smoke.project)
        require(not list((smoke.root / 'state').iterdir()), 'Expected fresh fixture ledger')
        require(smoke.network_name not in run('docker', 'network', 'ls', '--format', '{{.Name}}',
                                              capture=True).stdout.splitlines(), 'Expected a fresh bridge')
        mark('bootstrap')
        smoke.compose_started = True
        bootstrap = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-bootstrap', 'bootstrap')
        smoke.children[bootstrap] = 'bootstrap'
        require(smoke.inspect(bootstrap)['HostConfig']['NetworkMode'] == 'none', 'Bootstrap was not offline')
        smoke.wait_exit(bootstrap, 'offline bootstrap')
        mark('coordinator')
        smoke.compose('up', '-d', '--no-deps', 'coordinator')
        coordinator = smoke.container('coordinator')
        address = smoke.coordinator_address(coordinator)
        bridge = smoke.net()
        require(set(bridge['Containers']) == {coordinator}, 'Unexpected original bridge membership')
        subnet, = bridge['IPAM']['Config']
        smoke.drained(startup=True)
        args = (address, subnet['Subnet'], subnet['Gateway'])
        mark('backend')
        upstream = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-backend',
                                'holder', '-u', '-c', container_source(), '--backend', *args)
        smoke.children[upstream] = 'backend'
        backend_id, upstream_ip = smoke.check_app(upstream, 'holder')
        model['services']['app-b']['dns'] = [upstream_ip]
        smoke.override.write_text(json.dumps(model))
        mark('clients')
        native_flags = []
        if require_daemon_fds:
            native_flags.append('--require-daemon-fds')
        if read_dockerd_fds_with_sudo:
            native_flags.append('--read-dockerd-fds-with-sudo')
        with smoke.native_log.open('x') as native_log:
            smoke.native = subprocess.Popen([sys.executable, '-m', 'scripts.shared_mixed_dns_backend',
                '--native', str(smoke.root / 'app-a/shared.json'), str(smoke.control), *native_flags],
                stdin=subprocess.DEVNULL, stdout=native_log, stderr=subprocess.STDOUT, start_new_session=True)
        participant = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-guard',
                                   'app-b', 'python', '-u', '-c', container_source(), '--dns', *args)
        smoke.children[participant] = 'dns'
        participant_id, peer = smoke.check_app(participant, 'app-b', upstream_ip)
        require(set(smoke.net()['Containers']) == {coordinator, backend_id, participant_id},
                'Unexpected active bridge peers')
        require(peer not in (upstream_ip, address, subnet['Gateway']), 'Unexpected DNS participant identity')
        wait_for_marker(smoke.control / 'dns-profile-waiting.json',
                        healthy=lambda: smoke.state(participant)['Running'])
        profile_file = smoke.root / 'app-b' / 'dns-profile.json'
        publish(profile_file, {'schema_version': 1, 'profile': 'mixed-docker-nss-v1',
                               'domain_id': config['domain_id'], 'project_id': 'project-b',
                               'slot_id': 'slot-b', 'hostname': HOST, 'bridge_subnet': subnet['Subnet'],
                               'bridge_gateway': subnet['Gateway']})
        enrolled = {'address': peer, 'occupied': [address, upstream_ip, subnet['Gateway']],
                    'upstream': upstream_ip}
        bridge_decoys(subnet['Subnet'], address, peer, enrolled['occupied'])
        publish(smoke.control / 'backend-peer.json', enrolled)
        wait_for_marker(smoke.control / 'backend-ready.json',
                        healthy=lambda: smoke.state(upstream)['Running'] and smoke.state(participant)['Running'])
        publish(smoke.control / 'dns-ready.json', enrolled)
        try:
            mark('address-change')
            wait_for_marker(smoke.control / 'dns-ready-for-relocation.json',
                            healthy=lambda: smoke.state(participant)['Running'], seconds=40)
            require(smoke.native.wait(timeout=10) == 0, 'Native numeric protected Guard did not exit cleanly')
            smoke.drained()
            before = smoke.status('python', '-c', SLOT_STATUS, 'slot-b')
            require((before['generation'], before['registration_status']) == (1, 'ACTIVE'),
                    'Expected the protected DNS session to remain enrolled before restart')
            enrolled_at = time.monotonic()
            smoke.compose('stop', 'coordinator', timeout=50)
            smoke.wait_exit(coordinator, 'original coordinator')
            smoke.compose('rm', '-f', 'coordinator')
            model['services']['holder'].update(entrypoint=['python', '-c'])
            del model['services']['holder']['volumes']
            smoke.override.write_text(json.dumps(model))
            holder = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-address-holder', 'holder')
            smoke.children[holder] = 'address-holder'
            smoke.settings(holder, 'holder')
            holder_ip = address_of(smoke.inspect(holder), smoke.network_name, coordinator=False)
            smoke.compose('up', '-d', '--no-deps', 'coordinator')
            replacement = smoke.container('coordinator')
            new_address = smoke.coordinator_address(replacement)
            check_change(address, holder_ip, new_address)
            require(replacement != coordinator and holder_ip == address
                    and set(smoke.net()['Containers']) == {replacement, backend_id, participant_id, holder}
                    and smoke.state(holder)['Running'] and smoke.state(participant)['Running'],
                    'Coordinator relocation did not preserve the approved bridge and reserve the old address')
            smoke.drained(startup=True)
            after = smoke.status('python', '-c', SLOT_STATUS, 'slot-b')
            require((after['generation'], after['registration_status'])
                    == (before['generation'], before['registration_status']),
                    'Original DNS registration was not retained by the reopened ledger')
            transition = {'original': address, 'holder': holder_ip, 'replacement': new_address,
                          'generation': after['generation'], 'stopped_after': enrolled_at,
                          'ready_at': time.monotonic()}
            publish(smoke.control / 'coordinator-replacement.json', transition)
            smoke.wait_exit(participant, 'embedded-DNS protected Guard')
        finally:
            (smoke.control / 'backend-stop').touch()
        smoke.wait_exit(upstream, 'synthetic DNS backend')
        mark('evidence')
        result = reconcile(smoke.control, peer)
        smoke.drained()
        smoke.closed_slots()
        expected = {'a': len(WAVES), 'b': len(WAVES) + 5}
        for label, seq in expected.items():
            slot = smoke.status('python', '-c', SLOT_STATUS, f'slot-{label}')
            lane, = slot['items']
            require((lane['lane'], lane['seq'], lane['state'], lane['reason'], lane['origin']) ==
                    (1, seq, 'SETTLED', 'RETIRED', 'CLIENT'), 'Unexpected final durable lane')
        smoke.compose('stop', 'coordinator', timeout=50)
        smoke.wait_exit(replacement, 'replacement coordinator')
        return {**result, 'closed_slots': expected, 'network_internal': False}

    with report.open('x') as stream:
        parent = Path(tempfile.mkdtemp(prefix='.pcg-mixed-dns-backend-', dir=Path.home())).resolve()
        smoke = Smoke(parent)
        with cleanup_on_signal(smoke, parent):
            mark('build')
            smoke.build('x86_64', wheelhouse)
            result = exercise(smoke)
            mark('cleanup')
        json.dump({**result, 'fixture_cleanup': True, 'engine_version': engine,
                   'base_manifest': PROFILE_BASE_DIGEST}, stream, indent=2)
        stream.write('\n')
    mark('pass')
    print('Native numeric settlement during a real hybrid embedded-DNS backend stall PASS')


def main():
    if len(sys.argv) == 5 and sys.argv[1] in ('--backend', '--dns'):
        role, address, network, gateway = sys.argv[1:]
        if role == '--backend':
            serve_owned_peer(address, network, gateway)
        else:
            ordinary_bridge(address, network, gateway)
            require(not Path('/enrollment/dns-profile.json').exists(), 'Expected fresh profile issuance')
            publish(CONTROL / 'dns-profile-waiting.json', {})
            wait_for_marker(CONTROL / 'dns-ready.json')
            enrolled = json.loads((CONTROL / 'dns-ready.json').read_text())
            decoys = bridge_decoys(network, address, enrolled['address'], enrolled['occupied'])
            asyncio.run(dns_guard(address, network, enrolled, decoys))
        return
    if len(sys.argv) >= 4 and sys.argv[1] == '--native':
        parser = argparse.ArgumentParser(description='Private native participant for the DNS witness')
        parser.add_argument('config', type=Path)
        parser.add_argument('control', type=Path)
        parser.add_argument('--require-daemon-fds', action='store_true')
        parser.add_argument('--read-dockerd-fds-with-sudo', action='store_true')
        args = parser.parse_args(sys.argv[2:])
        asyncio.run(native_guard(args.config, args.control, require_daemon_fds=args.require_daemon_fds,
                                 read_dockerd_fds_with_sudo=args.read_dockerd_fds_with_sudo))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wheelhouse', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--diagnostics', type=Path)
    parser.add_argument('--require-daemon-fds', action='store_true')
    parser.add_argument('--read-dockerd-fds-with-sudo', action='store_true')
    args = parser.parse_args()
    if args.read_dockerd_fds_with_sudo and not args.require_daemon_fds:
        parser.error('--read-dockerd-fds-with-sudo requires --require-daemon-fds')
    os.umask(0o077)
    options = {'require_daemon_fds': args.require_daemon_fds,
               'read_dockerd_fds_with_sudo': args.read_dockerd_fds_with_sudo}
    if args.diagnostics:
        with args.diagnostics.open('x') as log:
            run_host(args.wheelhouse, args.report, lambda stage: print(stage, file=log, flush=True), **options)
    else:
        run_host(args.wheelhouse, args.report, lambda stage: None, **options)


if __name__ == '__main__':
    main()
