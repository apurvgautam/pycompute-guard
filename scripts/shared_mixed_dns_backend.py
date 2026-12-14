"""Finite real backend-stall witness on the approved mixed hybrid bridge.

The protected container uses the sole owned DNS upstream through Docker
embedded DNS. The native Guard settles over numeric loopback during the stall.
This covers one lane per participant, without maximum-lane or egress claims.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import suppress
import ipaddress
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


PLANS = {'refused': (0, False), 'hold1': (1, True)}
PREFIX = ['start', 'lookup-enter', 'lookup-return', 'join']
EXCHANGE = ['send', 'connect', 'tls']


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


def wait_for_marker(path, *, healthy=None):
    deadline = time.monotonic() + 15
    while not path.is_file():
        require(time.monotonic() < deadline and (healthy is None or healthy()),
                'Fixture network gate deadline')
        time.sleep(.05)


def serve_owned_peer(address, network, gateway):
    ordinary_bridge(address, network, gateway)
    peer_file = CONTROL / 'backend-peer.json'
    wait_for_marker(peer_file)
    peer = json.loads(peer_file.read_text())['address']
    require(ipaddress.IPv4Address(peer) in ipaddress.IPv4Network(network) and peer not in (address, gateway),
            'Expected the prevalidated Guard source address on the owned bridge')
    backend(address, preflight=lambda: None, plans=PLANS, allowed_peer=peer)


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


async def native_guard(config_file, control):
    from .shared_dns_guard_client import Observe, closed_fd_evidence, fd_targets, until, work

    guard = guard_for(config_file, 'a', '127.0.0.1')
    trace = Observe('127.0.0.1', '127.0.0.1')
    proc = Path(f'/proc/{os.getpid()}')
    baseline = fd_targets(proc)
    work_dir = control.parent / 'native-work'
    work_dir.mkdir(mode=0o700)
    async with asyncio.timeout(35):
        with trace.installed():
            await guard.start()
            session = guard._shared
            ready = trace.sample()
            ready_fds = fd_targets(proc)
            task = asyncio.create_task(guard.run(work, str(work_dir), 'native', 21))
            try:
                await until(lambda: (work_dir / 'native.started').exists(), seconds=10)
                marker = json.loads((work_dir / 'native.started').read_text())
                pid = marker['pid']
                require(marker['ppid'] == os.getpid() and pid in guard._workers, 'Unowned native worker')
                publish(control / 'native-active.json', {'when': time.monotonic()})
                await until(lambda: (control / 'hold-logical.json').exists(), seconds=15)
                require(not (control / 'hold1.sent.json').exists(), 'Premature backend release')
                (work_dir / 'native.release').touch(exist_ok=False)
                result = await task
                require((result['pid'], result['value']) == (pid, 21), 'Incorrect native work result')
                await until(lambda: not session.claims and not trace.active, seconds=5)
                complete, = [row for row in trace.records if row['operation'] == '/v1/complete']
                require(complete['receipt'] == {'state': 'SETTLED', 'reason': 'RETIRED', 'origin': 'CLIENT'}
                        and complete['events'] == EXCHANGE and complete['cleanup_joined']
                        and not (control / 'hold1.sent.json').exists(), 'Native settlement was not independently joined')
                publish(control / 'native-settled.json', {'when': time.monotonic()})
                require(fd_targets(proc) == ready_fds, 'Native warm descriptor identities changed')
            finally:
                (work_dir / 'native.release').touch()
                if not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                await guard.close()
    require(guard.state == 'closed' and not Path(f'/proc/{pid}').exists(), 'Native worker was not reaped')
    require(not trace.errors and not trace.threads and trace.active == 0
            and all(row['cleanup_joined'] and row['events'] == EXCHANGE for row in trace.records),
            'Unexpected native resolver or RPC lifecycle')
    peak = {key: max(sample[key] for sample in trace.samples) for key in ready}
    bounded(peak, ready)
    publish(control / 'native-report.json', {'ready': ready, 'peak': peak, 'samples': trace.samples,
            'records': trace.records, 'worker': pid,
            'known_close_residual': closed_fd_evidence(proc, baseline, ready_fds, fd_targets(proc))})


async def dns_guard(address):
    from pycompute_guard import UnavailableError
    from pycompute_guard._coordinator_protocol import Operation
    from shared_dns_guard_client import closed_fd_evidence, fd_targets, until, work

    embedded_dns_preflight()
    options = [line.split()[1:] for line in Path('/etc/resolv.conf').read_text().splitlines()
               if line.startswith('options ')]
    require(HOST not in Path('/etc/hosts').read_text().split() and len(options) == 1
            and set(options[0]) == {'ndots:0', 'timeout:5', 'attempts:1', 'edns0'},
            'Unexpected actual NSS resolver authority configuration')
    guard = guard_for(Path('/enrollment/shared.json'), 'b', HOST)
    work_dir = Path('/tmp/guard-work')
    work_dir.mkdir(mode=0o700)
    trace = AttemptTrace(address)
    proc = Path(f'/proc/{os.getpid()}')
    baseline = fd_targets(proc)
    tasks = {}

    def launch(name, value):
        tasks[name] = asyncio.create_task(guard.run(work, str(work_dir), name, value))
        return tasks[name]

    async def unavailable(task):
        with suppress(UnavailableError):
            await task
        require(type(task.exception()) is UnavailableError, 'Expected real DNS unavailability')

    async def drained():
        await until(lambda: session.gate and not session.claims and not transport._active, seconds=10)
        require(fd_targets(proc) == ready_fds, 'DNS Guard warm descriptor identities changed')

    async with asyncio.timeout(35):
        with trace.observe():
            await guard.start()
            session = guard._shared
            transport = session.rpc._client
            await until(lambda: session.gate and not session.claims and not transport._active, seconds=10)
            ready = snapshot()
            ready_fds = fd_targets(proc)
            trace.samples.append(ready)
            sampler = asyncio.create_task(trace.sample_until_cancelled())
            try:
                await until(lambda: (CONTROL / 'native-active.json').exists(), seconds=10)
                offset = len(trace.records)
                publish(PLAN, ['refused', *PLANS['refused']])
                await unavailable(launch('refused', -1))
                await drained()
                refused = trace.one(offset, Operation.ACQUIRE.value, 1)
                require(refused['resolver_error'] == socket.EAI_NONAME and stages(refused) == PREFIX
                        and refused['cleanup_joined'] and not (work_dir / 'refused.started').exists(),
                        'Negative DNS answer reached TCP or work')

                offset = len(trace.records)
                publish(PLAN, ['hold1', *PLANS['hold1']])
                blocked_task = launch('hold1', -2)
                await until(lambda: (CONTROL / 'hold1.pending.json').exists(), seconds=5)
                attempt = transport._active[1]
                blocked = trace.one(offset, Operation.ACQUIRE.value, 1)
                pending = snapshot()
                trace.samples.append(pending)
                require(stages(blocked) == PREFIX[:2] and len(session.claims) == 1
                        and pending['threads'] > ready['threads'] and pending['sockets'] > ready['sockets'],
                        'Actual reservation, libc helper or backend socket missing')
                await unavailable(blocked_task)
                await until(lambda: attempt.outcome is not None, seconds=5)
                require(attempt.outcome.kind.value == 'TIMEOUT' and not attempt.cleanup_joined
                        and transport._active.get(1) is attempt and len(session.claims) == 1,
                        'Logical expiry released its physical reservation')
                publish(CONTROL / 'hold-logical.json', {'when': time.monotonic()})
                await until(lambda: (CONTROL / 'native-settled.json').exists(), seconds=2)
                require(not attempt.cleanup_joined and transport._active.get(1) is attempt
                        and not (CONTROL / 'hold1.sent.json').exists(), 'DNS hold ended before native settlement')
                release_at = time.monotonic()
                (CONTROL / 'hold1.release').touch(exist_ok=False)
                await drained()
                require(attempt.cleanup_joined and blocked['rows'] == 1 and stages(blocked) == PREFIX
                        and blocked['events'][2][1] >= release_at
                        and not (work_dir / 'hold1.started').exists(), 'Late answer reached TCP or work')

                fresh = launch('fresh', 22)
                await until(lambda: (work_dir / 'fresh.started').exists(), seconds=10)
                marker = json.loads((work_dir / 'fresh.started').read_text())
                pid = marker['pid']
                require(marker['ppid'] == os.getpid() and pid in guard._workers, 'Unowned DNS worker')
                (work_dir / 'fresh.release').touch(exist_ok=False)
                result = await fresh
                await drained()
                require((result['pid'], result['value']) == (pid, 22), 'Incorrect post-timeout result')
            finally:
                sampler.cancel()
                with suppress(asyncio.CancelledError):
                    await sampler
                (CONTROL / 'hold1.release').touch()
                for name, task in tasks.items():
                    if not task.done():
                        (work_dir / (name + '.release')).touch()
                        task.cancel()
                await asyncio.gather(*tasks.values(), return_exceptions=True)
                await guard.close()
    require(guard.state == 'closed' and not Path(f'/proc/{pid}').exists(), 'DNS worker was not reaped')
    require(not trace.active and all(not thread.is_alive() for thread in trace.worker)
            and all(row['cleanup_joined'] and stages(row) in (PREFIX, PREFIX + EXCHANGE, [])
                    for row in trace.records), 'DNS attempt did not positively drain')
    peak = {key: max(sample[key] for sample in trace.samples) for key in ready}
    bounded(peak, ready)
    publish(CONTROL / 'dns-report.json', {'ready': ready, 'peak': peak, 'samples': trace.samples,
            'records': trace.records, 'blocked_attempt': blocked['attempt'], 'refused_attempt': refused['attempt'],
            'release_at': release_at, 'worker': pid, 'pending': pending,
            'known_close_residual': closed_fd_evidence(proc, baseline, ready_fds, fd_targets(proc))})


def container_source():
    directory = Path(__file__).parent
    names = ('shared_mixed_dns_backend.py', 'shared_embedded_dns_backend_client.py',
             'shared_dns_guard_client.py', 'shared_dns_witness.py')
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
    request, response = (row['when'] for row in upstream['queries'] if row['plan'] == 'hold1')
    refused = dns['records'][dns['refused_attempt']]
    held = dns['records'][dns['blocked_attempt']]
    require(refused['resolver_error'] == socket.EAI_NONAME and stages(refused) == PREFIX
            and stages(held) == PREFIX and request < load('hold-logical')['when']
            < load('native-settled')['when'] < dns['release_at'] < response < held['events'][2][1],
            'Real backend did not physically enclose the independent native settlement')
    return {'native': native, 'dns': dns, 'backend': upstream,
            'native_active_at': load('native-active')['when'],
            'logical_end_at': load('hold-logical')['when'], 'native_settled_at': load('native-settled')['when']}


def run_host(wheelhouse, report, mark):
    from .shared_deployment_smoke import EXAMPLE, SLOT_STATUS, run
    from .shared_dns_compose import address_of
    from .shared_dns_guard_deployment import GuardHybridSmoke
    from .shared_dns_hybrid import (check_compose_topology, check_dns_search, check_membership,
                                    check_ports, cleanup_on_signal, preflight)
    from .shared_embedded_dns_backend import issue_leaf

    mark('preflight')
    preflight()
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
        issue_leaf(smoke.root, ('DNS:coordinator', f'DNS:{HOST}', 'IP:127.0.0.1'))
        config_file = smoke.root / 'coordinator/config.json'
        config = json.loads(config_file.read_text())
        for service, host in (('app-a', '127.0.0.1'), ('app-b', HOST)):
            app_file = smoke.root / service / 'shared.json'
            app = json.loads(app_file.read_text())
            for listener, port in PORTS.items():
                config['transport'][listener + '_authorities'].append(f'{host}:{port}')
                app[listener + '_url'] = f'https://{host}:{port}'
            if service == 'app-a':
                app.update(ca_file=str(app_file.parent / 'ca.pem'),
                           credential_file=str(app_file.parent / 'slot.token'))
            app_file.write_text(json.dumps(app) + '\n')
        config_file.write_text(json.dumps(config) + '\n')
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
        with smoke.native_log.open('x') as native_log:
            smoke.native = subprocess.Popen([sys.executable, '-m', 'scripts.shared_mixed_dns_backend',
                '--native', str(smoke.root / 'app-a/shared.json'), str(smoke.control)],
                stdin=subprocess.DEVNULL, stdout=native_log, stderr=subprocess.STDOUT, start_new_session=True)
        participant = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-guard',
                                   'app-b', 'python', '-u', '-c', container_source(), '--dns', *args)
        smoke.children[participant] = 'dns'
        participant_id, peer = smoke.check_app(participant, 'app-b', upstream_ip)
        require(set(smoke.net()['Containers']) == {coordinator, backend_id, participant_id},
                'Unexpected active bridge peers')
        require(peer not in (upstream_ip, address, subnet['Gateway']), 'Unexpected DNS participant identity')
        publish(smoke.control / 'backend-peer.json', {'address': peer})
        wait_for_marker(smoke.control / 'backend-ready.json',
                        healthy=lambda: smoke.state(upstream)['Running'] and smoke.state(participant)['Running'])
        publish(smoke.control / 'dns-ready.json', {})
        try:
            smoke.wait_exit(participant, 'embedded-DNS protected Guard')
            require(smoke.native.wait(timeout=10) == 0, 'Native numeric protected Guard did not exit cleanly')
        finally:
            (smoke.control / 'backend-stop').touch()
        smoke.wait_exit(upstream, 'synthetic DNS backend')
        mark('evidence')
        result = reconcile(smoke.control, peer)
        smoke.drained()
        smoke.closed_slots()
        expected = {'a': 1, 'b': 3}
        for label, seq in expected.items():
            slot = smoke.status('python', '-c', SLOT_STATUS, f'slot-{label}')
            lane, = slot['items']
            require((lane['lane'], lane['seq'], lane['state'], lane['reason'], lane['origin']) ==
                    (1, seq, 'SETTLED', 'RETIRED', 'CLIENT'), 'Unexpected final durable lane')
        smoke.compose('stop', 'coordinator', timeout=50)
        smoke.wait_exit(coordinator, 'coordinator')
        return {**result, 'closed_slots': expected, 'network_internal': False}

    with report.open('x') as stream:
        parent = Path(tempfile.mkdtemp(prefix='.pcg-mixed-dns-backend-', dir=Path.home())).resolve()
        smoke = Smoke(parent)
        with cleanup_on_signal(smoke, parent):
            mark('build')
            smoke.build('x86_64', wheelhouse)
            result = exercise(smoke)
            mark('cleanup')
        json.dump({**result, 'fixture_cleanup': True}, stream, indent=2)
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
            wait_for_marker(CONTROL / 'dns-ready.json')
            asyncio.run(dns_guard(address))
        return
    if len(sys.argv) == 4 and sys.argv[1] == '--native':
        asyncio.run(native_guard(Path(sys.argv[2]), Path(sys.argv[3])))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wheelhouse', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path)
    parser.add_argument('--diagnostics', type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if args.diagnostics:
        with args.diagnostics.open('x') as log:
            run_host(args.wheelhouse, args.report, lambda stage: print(stage, file=log, flush=True))
    else:
        run_host(args.wheelhouse, args.report, lambda stage: None)


if __name__ == '__main__':
    main()
