"""Finite public-guard contention/cancel/settlement deployment witness.

Compose: owned internal bridge; DNS/DNS. Hybrid: actual native x86_64 Linux
loopback + DNS on an owned ordinary bridge, not egress-isolated. Both directions
use G=1 and two S=Q=L=1 projects. Only fresh fixture resources, no host edits,
external targets, pulls, recovery or production changes. Discrete /proc
samples include descriptor categories and known parent close residuals.
Normal DNS only, with no backend stall, maximum-lane or reference coverage.
"""
from __future__ import annotations

import argparse
from contextlib import nullcontext
from enum import StrEnum
import json
import os
import platform
import stat
from pathlib import Path
import subprocess
import sys
import tempfile
import time

if __package__:
    from .shared_deployment_smoke import ComposeSmoke, EXAMPLE, SLOT_STATUS, environment, require, run
    from .shared_dns_compose import address_of
    from .shared_dns_hybrid import (HybridSmoke, check_compose_topology, cleanup_on_signal, preflight, provision)
else:
    from shared_deployment_smoke import ComposeSmoke, EXAMPLE, SLOT_STATUS, environment, require, run
    from shared_dns_compose import address_of
    from shared_dns_hybrid import (HybridSmoke, check_compose_topology, cleanup_on_signal, preflight, provision)


class Stage(StrEnum):
    PREFLIGHT = 'preflight'
    BUILD = 'build'
    PROVISION = 'provision'
    BOOTSTRAP = 'bootstrap'
    COORDINATOR_READY = 'coordinator-ready'
    CLIENT_A_READY = 'client-a-ready'
    CLIENT_B_READY = 'client-b-ready'
    FIRST_ROLES = 'first-roles'
    SECOND_ROLES = 'second-roles'
    CLIENT_A_CLOSE = 'client-a-close'
    CLIENT_B_CLOSE = 'client-b-close'
    DRAIN = 'drain'
    CLEANUP = 'cleanup'
    PASS = 'pass'


class DnsComposeSmoke(ComposeSmoke):
    def __init__(self, parent: Path):
        super().__init__(parent)
        self.override = parent / 'dns.json'
        self.override.write_text(json.dumps({'services': {name: {'dns_search': ['.']} for name in ('app-a', 'app-b', 'operator')}}))
        self.network_id = None

    def compose(self, *args, **kwargs):
        return run('docker', 'compose', '--project-name', self.project, '-f', str(EXAMPLE / 'compose.yaml'),
                   '-f', str(self.override), *args, env=self.env, **kwargs)

    def net(self):
        network = json.loads(run('docker', 'network', 'inspect', f'{self.project}_budget', capture=True).stdout)[0]
        require(network['Internal'] and network['Driver'] == 'bridge' and network['Scope'] == 'local'
                and network['Labels']['com.docker.compose.project'] == self.project,
                'Expected owned internal bridge')
        if self.network_id is None:
            self.network_id = network['Id']
        require(network['Id'] == self.network_id, 'Unexpected network replacement')
        return network

    def settings(self, container, service):
        super().settings(container, service)
        if service.startswith('app-'):
            require(self.inspect(container)['HostConfig']['DnsSearch'] == ['.'], 'Unexpected DNS search')


class GuardHybridSmoke(HybridSmoke):
    def __init__(self, parent: Path):
        super().__init__(parent)
        model = json.loads(self.override.read_text())
        model['services']['operator'] = {'dns_search': ['.']}
        self.override.write_text(json.dumps(model))


def compose_preflight():
    # Pin the existing local Unix-socket context; never adopt an inherited
    # remote engine, remote builder, TLS or alternate platform configuration.
    context = run('docker', 'context', 'show', capture=True).stdout.strip()
    endpoint = run('docker', 'context', 'inspect', context, '--format', '{{.Endpoints.docker.Host}}',
                   capture=True).stdout.strip()
    require(endpoint.startswith('unix://') and stat.S_ISSOCK(Path(endpoint.removeprefix('unix://')).stat().st_mode),
            'Expected local Docker Unix socket')
    for key in ('DOCKER_HOST', 'DOCKER_TLS_VERIFY', 'DOCKER_CERT_PATH', 'BUILDKIT_HOST', 'DOCKER_DEFAULT_PLATFORM'):
        os.environ.pop(key, None)
    os.environ['DOCKER_CONTEXT'] = context
    os.environ['BUILDX_BUILDER'] = context
    builder = run('docker', 'buildx', 'inspect', context, capture=True).stdout.splitlines()
    require([line.split(':', 1)[1].strip() for line in builder if line.startswith('Driver:')] == ['docker']
            and [line.split(':', 1)[1].strip() for line in builder if line.startswith('Endpoint:')] == [context],
            'Expected builder attached to local Docker context')


def source_command() -> str:
    # Files on owned tmpfs allow multiprocessing spawn to import the actual
    # callable; in-memory exec or python -c worker definitions would not work.
    directory = Path(__file__).parent
    files = {name: (directory / name).read_text() for name in ('shared_dns_guard_client.py', 'shared_dns_witness.py')}
    return ('import os, sys; from pathlib import Path; '
            'os.umask(0o077); root=Path("/tmp/guard-witness"); root.mkdir(mode=0o700); '
            f'files={files!r}; [(root / name).write_text(body) for name,body in files.items()]; '
            'os.execv(sys.executable, [sys.executable, "-u", str(root / "shared_dns_guard_client.py"), '
            '"/enrollment/shared.json", str(root), *sys.argv[1:]])')


class Client:
    def __init__(self, smoke, label, parent, ip, *, native=False, first_role):
        self.smoke, self.label, self.native = smoke, label, native
        self.service = f'app-{label}'
        self.root = parent / f'client-{label}'
        self.root.mkdir(mode=0o700)
        self.log = self.root / 'events.jsonl'
        self.index = 0
        self.events = []
        if native:
            helper = Path(__file__).with_name('shared_dns_guard_client.py')
            with self.log.open('xb') as log:
                smoke.native = subprocess.Popen([sys.executable, '-u', str(helper),
                    str(smoke.root / self.service / 'shared.json'), str(self.root),
                    '127.0.0.1', '127.0.0.1', first_role], stdin=subprocess.DEVNULL,
                    stdout=log, start_new_session=True)
            self.container = None
        else:
            self.container = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-guard-{label}',
                self.service, 'python', '-u', '-c', source_command(), 'coordinator', ip, first_role)
            smoke.settings(self.container, self.service)
            address_of(smoke.inspect(self.container), f'{smoke.project}_budget', coordinator=False)

    def rows(self):
        if self.native:
            return self.log.read_text().splitlines(keepends=True)
        return run('docker', 'logs', self.container, capture=True).stdout.splitlines(keepends=True)

    def alive(self):
        return self.smoke.native.poll() is None if self.native else self.smoke.state(self.container)['Running']

    def expect(self, event, job=None):
        end = time.monotonic() + 30
        while time.monotonic() < end:
            rows = self.rows()
            if not self.alive():
                rows = self.rows()
                require(len(rows) > self.index, 'Client exited before expected event')
            if len(rows) > self.index and rows[self.index].endswith('\n'):
                row = json.loads(rows[self.index])
                require(row['project'] == f'project-{self.label}' and row['event'] == event
                        and (job is None or row['job'] == job), f'Unexpected client event: {event}/{job}')
                self.index += 1
                if self.events:
                    require(row['parent_pid'] == self.events[0]['parent_pid'], 'Parent process changed')
                self.events.append(row)
                if not self.native:
                    with self.log.open('a') as log:
                        log.write(rows[self.index - 1])
                return row
            time.sleep(.1)
        raise RuntimeError(f'Client event deadline: {event}/{job}')

    def signal(self, name):
        if self.native:
            (self.root / name).touch(exist_ok=False)
        else:
            run('docker', 'exec', self.container, 'python', '-c',
                'from pathlib import Path; import sys; (Path("/tmp/guard-witness") / sys.argv[1]).touch(exist_ok=False)', name)

    def finish(self):
        if self.native:
            require(self.smoke.native.wait(timeout=15) == 0, 'Native client exit failure')
        else:
            self.smoke.wait_exit(self.container, self.service)
            require(self.log.read_text() == ''.join(self.rows()), 'Container event log mismatch')
        require(len(self.rows()) == self.index, 'Unexpected extra events')


class History(list):
    def __init__(self, path):
        super().__init__()
        self.path = path

    def append(self, row):
        with self.path.open('a') as stream:
            stream.write(json.dumps(row) + '\n')
        super().append(row)


def accounting(smoke, history, active, queued):
    fields = smoke.status()
    smoke.check_snapshot(fields)
    require((fields['active'], fields['queued'], fields['uncertain']) == (active, queued, 0),
            'Unexpected committed aggregate accounting')
    history.append({key: fields[key] for key in ('global_limit', 'active', 'queued', 'uncertain')})


def lane(smoke, history, client, seq, state, reason=None, origin=None):
    end = time.monotonic() + 20
    while time.monotonic() < end:
        fields = smoke.status('python', '-c', SLOT_STATUS, f'slot-{client.label}')
        require(fields['slot_id'] == f'slot-{client.label}' and fields['generation'] == 1
                and fields['registration_status'] == 'ACTIVE' and fields['uncertain'] == 0,
                'Unexpected slot identity/accounting')
        row = next(item for item in fields['items'] if item['lane'] == 1)
        if (row['seq'], row['state']) == (seq, state):
            require((reason is None or row['reason'] == reason) and (origin is None or row['origin'] == origin),
                    'Unexpected terminal reason/origin')
            history.append({'slot': f'slot-{client.label}', 'generation': 1,
                            **{key: row[key] for key in ('lane', 'seq', 'state', 'reason', 'origin')}})
            return
        time.sleep(.1)
    raise RuntimeError(f'Lane did not reach {state} sequence {seq}')


def exercise(smoke, parent, *, hybrid, mark):
    mark(Stage.PROVISION)
    if hybrid:
        provision(smoke.root)
        check_compose_topology(json.loads(smoke.compose('--profile', '*', 'config', '--format', 'json', capture=True).stdout), smoke.project)
    else:
        run(sys.executable, str(EXAMPLE / 'provision.py'), str(smoke.root))
        smoke.compose('config', '--quiet')
        san = run('openssl', 'x509', '-in', str(smoke.root / 'coordinator/server.pem'),
                  '-noout', '-ext', 'subjectAltName', capture=True).stdout.splitlines()
        require(len(san) == 2 and san[1].strip() == 'DNS:coordinator', 'Expected DNS-only certificate')
    model = json.loads(smoke.compose('--profile', '*', 'config', '--format', 'json', capture=True).stdout)
    require(model['services']['operator'].get('dns_search') == ['.'], 'Expected root-only observer DNS search')
    require(not list((smoke.root / 'state').iterdir()), 'Expected fresh ledger')
    existing = run('docker', 'network', 'ls', '--format', '{{.Name}}', capture=True).stdout.splitlines()
    require(f'{smoke.project}_budget' not in existing, 'Expected fresh bridge name')
    mark(Stage.BOOTSTRAP)
    smoke.compose_started = True
    bootstrap = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-bootstrap', 'bootstrap')
    require(smoke.inspect(bootstrap)['HostConfig']['NetworkMode'] == 'none', 'Bootstrap not offline')
    smoke.wait_exit(bootstrap, 'bootstrap')
    run('docker', 'rm', bootstrap)
    mark(Stage.COORDINATOR_READY)
    smoke.compose('up', '-d', '--no-deps', 'coordinator')
    coordinator = smoke.container('coordinator')
    smoke.settings(coordinator, 'coordinator')
    ip = address_of(smoke.inspect(coordinator), f'{smoke.project}_budget', coordinator=True)
    smoke.drained(startup=True)
    require(set(smoke.net()['Containers']) == {coordinator}, 'Unexpected initial network membership')
    mark(Stage.CLIENT_A_READY)
    a = Client(smoke, 'a', parent, ip, native=hybrid, first_role='holder')
    a.expect('ready')
    mark(Stage.CLIENT_B_READY)
    b = Client(smoke, 'b', parent, ip, first_role='waiter')
    b.expect('ready')
    endpoints = {coordinator, b.container} | (set() if hybrid else {a.container})
    # compose run returns a name or ID depending on Compose version; inspect
    # is authoritative for the exact attached IDs.
    require(set(smoke.net()['Containers']) == {smoke.inspect(c)['Id'] for c in endpoints}, 'Unexpected client network membership')
    history = History(parent / 'committed.jsonl')
    accounting(smoke, history, 0, 0)
    for index, (holder, waiter, hseq, wseq) in enumerate(((a, b, 1, 1), (b, a, 3, 2)), 1):
        mark(Stage.FIRST_ROLES if index == 1 else Stage.SECOND_ROLES)
        hold, cancel, replacement = f'hold-{index}', f'cancel-{index}', f'replacement-{index}'
        holder.signal(hold + '.go')
        holder.expect('started', hold)
        lane(smoke, history, holder, hseq, 'GRANTED')
        waiter.signal(cancel + '.go')
        lane(smoke, history, waiter, wseq, 'QUEUED')
        accounting(smoke, history, 1, 1)
        waiter.signal(cancel + '.cancel')
        require(waiter.expect('cancelled', cancel)['no_worker'], 'Cancelled job unexpectedly ran')
        lane(smoke, history, waiter, wseq, 'CANCELLED', 'CLIENT_CANCELLED')
        accounting(smoke, history, 1, 0)
        waiter.signal(replacement + '.go')
        lane(smoke, history, waiter, wseq + 1, 'QUEUED')
        accounting(smoke, history, 1, 1)
        holder.signal(hold + '.release')
        holder.expect('result', hold)
        lane(smoke, history, holder, hseq, 'SETTLED', 'RETIRED', 'CLIENT')
        waiter.expect('started', replacement)
        lane(smoke, history, waiter, wseq + 1, 'GRANTED')
        accounting(smoke, history, 1, 0)
        waiter.signal(replacement + '.release')
        waiter.expect('result', replacement)
        lane(smoke, history, waiter, wseq + 1, 'SETTLED', 'RETIRED', 'CLIENT')
        accounting(smoke, history, 0, 0)
    for client, stage in ((a, Stage.CLIENT_A_CLOSE), (b, Stage.CLIENT_B_CLOSE)):
        mark(stage)
        client.signal('close')
        client.expect('closed')
        client.finish()
    mark(Stage.DRAIN)
    smoke.drained()
    smoke.closed_slots()
    smoke.compose('stop', 'coordinator', timeout=50)
    smoke.wait_exit(coordinator, 'coordinator')
    report = {'scope': __doc__, 'hybrid': hybrid, 'network_internal': not hybrid,
              'coordinator_ip': ip, 'committed': history, 'clients': {'a': a.events, 'b': b.events},
              'host': platform.platform(), 'machine': platform.machine(),
              'engine': run('docker', 'info', '--format', '{{.OSType}} {{.Architecture}} {{.OperatingSystem}}', capture=True).stdout.strip(),
              'image_id': json.loads(run('docker', 'image', 'inspect', smoke.image, capture=True).stdout)[0]['Id']}
    (parent / 'report.json').write_text(json.dumps(report, indent=2))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('compose', 'hybrid'))
    parser.add_argument('--machine', required=True, choices=('x86_64', 'arm64'))
    parser.add_argument('--report', required=True, type=Path, help='New caller-owned private evidence file')
    parser.add_argument('--wheelhouse', required=True, type=Path)
    parser.add_argument('--diagnostics', type=Path, help='New file for fixed stage names only')
    args = parser.parse_args()
    os.umask(0o077)
    destination = args.diagnostics.open('x') if args.diagnostics else nullcontext()
    with destination as diagnostics:
        def mark(stage: Stage) -> None:
            if diagnostics is not None:
                diagnostics.write(stage.value + '\n')
                diagnostics.flush()

        mark(Stage.PREFLIGHT)
        hybrid = args.mode == 'hybrid'
        if hybrid:
            require(args.machine == 'x86_64', 'Hybrid requires native x86_64 Linux')
            preflight()
        else:
            environment(args.machine)
            compose_preflight()
        parent = Path(tempfile.mkdtemp(prefix='.pcg-dns-guard-', dir=Path.home())).resolve()
        smoke = GuardHybridSmoke(parent) if hybrid else DnsComposeSmoke(parent)
        # Exclusive creation avoids overwriting user files or following a symlink.
        with cleanup_on_signal(smoke, parent):
            with args.report.open('x') as evidence:
                mark(Stage.BUILD)
                smoke.build(args.machine, args.wheelhouse)
                report = exercise(smoke, parent, hybrid=hybrid, mark=mark)
                json.dump(report, evidence, indent=2)
                evidence.write('\n')
            print(f'Private evidence written to {args.report}', flush=True)
            mark(Stage.CLEANUP)
        mark(Stage.PASS)
    print('Public guard deployment contention/cancel/settlement witness PASS (noncertifying).', flush=True)


if __name__ == '__main__':
    main()
