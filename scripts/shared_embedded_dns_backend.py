"""Finite embedded-DNS backend witness for a two-lane protected Compose Guard.

The ordinary protected Compose coordinator serves an additional finite fixture
authority. The app uses actual glibc and Docker's embedded DNS on an internal
bridge with one owned, non-forwarding upstream. No host network changes,
external targets, dependency downloads, recovery or maximum-lane claims.
"""
from __future__ import annotations

import argparse
from hashlib import sha256
import ipaddress
import json
import os
from pathlib import Path
import sys
import tempfile
import time

if __package__:
    from .shared_deployment_smoke import EXAMPLE, SLOT_STATUS, environment, require, run
    from .shared_dns_compose import address_of
    from .shared_dns_guard_deployment import DnsComposeSmoke, compose_preflight
    from .shared_dns_hybrid import cleanup_on_signal
    from .shared_embedded_dns_backend_client import HOST, PORTS
else:
    from shared_deployment_smoke import EXAMPLE, SLOT_STATUS, environment, require, run
    from shared_dns_compose import address_of
    from shared_dns_guard_deployment import DnsComposeSmoke, compose_preflight
    from shared_dns_hybrid import cleanup_on_signal
    from shared_embedded_dns_backend_client import HOST, PORTS


def issue_leaf(root: Path, identities: tuple[str, ...]):
    """Reissue the leaf and trust files of a freshly provisioned witness."""
    certs = root / 'offline-ca'
    ca, key, request, leaf, server = (certs / name for name in
                                      ('ca.pem', 'ca.key', 'renew.csr', 'leaf.ext', 'server.pem'))
    leaf.write_text('basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n'
                    f'extendedKeyUsage=serverAuth\nsubjectAltName={",".join(identities)}\n')
    run('openssl', 'req', '-new', '-x509', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', str(key), '-out', str(ca), '-subj', '/CN=Synthetic embedded-DNS operator CA',
        '-days', '7', '-addext', 'basicConstraints=critical,CA:TRUE',
        '-addext', 'keyUsage=critical,keyCertSign,cRLSign', '-config', str(certs / 'req.cnf'),
        capture=True, timeout=30)
    run('openssl', 'req', '-new', '-key', str(root / 'coordinator/server.key'), '-out', str(request),
        '-subj', '/CN=Synthetic embedded-DNS coordinator', '-config', str(certs / 'req.cnf'),
        capture=True, timeout=30)
    run('openssl', 'x509', '-req', '-in', str(request), '-CA', str(ca), '-CAkey', str(key),
        '-set_serial', '1', '-days', '7', '-extfile', str(leaf), '-out', str(server),
        capture=True, timeout=30)
    key.unlink()
    san = run('openssl', 'x509', '-in', str(server), '-noout', '-ext', 'subjectAltName',
              capture=True).stdout.splitlines()
    displayed = [identity.replace('IP:', 'IP Address:', 1) if identity.startswith('IP:')
                 else identity for identity in identities]
    require(san[1].strip().split(', ') == displayed, 'Expected exact fixture server identity')
    (root / 'coordinator/server.pem').write_bytes(server.read_bytes())
    for role in ('app-a', 'app-b', 'operator'):
        (root / role / 'ca.pem').write_bytes(ca.read_bytes())


def configure(root: Path):
    """Extend only the freshly provisioned two-lane Compose domain."""
    issue_leaf(root, ('DNS:coordinator', f'DNS:{HOST}'))
    file = root / 'coordinator/config.json'
    config = json.loads(file.read_text())
    config['global_limit'] = 2
    project = config['projects'][0]
    require(project['id'] == 'project-a' and len(project['slots']) == 1, 'Unexpected fresh domain schema')
    project['cap'] = 2
    project['slots'][0]['lanes'] = 2
    for role, port in PORTS.items():
        config['transport'][f'{role}_authorities'].append(f'{HOST}:{port}')
    file.write_text(json.dumps(config) + '\n')
    file = root / 'app-a/shared.json'
    app = json.loads(file.read_text())
    app.update({f'{role}_url': f'https://{HOST}:{port}' for role, port in PORTS.items()})
    file.write_text(json.dumps(app) + '\n')


def source_command():
    files = {name: Path(__file__).with_name(name).read_text() for name in
             ('shared_embedded_dns_backend_client.py', 'shared_dns_guard_client.py', 'shared_dns_witness.py', 'shared_docker_dns_accounting.py')}
    return ('import os,sys; from pathlib import Path; '
            'os.umask(0o077); root=Path("/tmp/embedded-witness"); root.mkdir(mode=0o700); '
            f'files={files!r}; [(root / name).write_text(body) for name, body in files.items()]; '
            'os.execv(sys.executable, [sys.executable, "-u", str(root / "shared_embedded_dns_backend_client.py"), '
            '*sys.argv[1:]])')


class Smoke(DnsComposeSmoke):
    def __init__(self, parent):
        super().__init__(parent)
        self.parent = parent
        self.control = parent / 'control'
        self.control.mkdir(mode=0o700)
        self.children = {}
        self.backend = None

    def backend_inspect(self):
        data = json.loads(run('docker', 'container', 'inspect', self.backend, capture=True).stdout)[0]
        require(data['Config']['Labels']['org.pycompute-guard.witness'] == self.project,
                'Unexpected fixture backend identity')
        return data

    def start_backend(self, address):
        image = run('docker', 'image', 'inspect', self.image, '--format', '{{.Id}}', capture=True).stdout.strip()
        self.backend = run('docker', 'create', '--name', f'{self.project}-dns-backend', '--pull', 'never',
                           '--label', f'org.pycompute-guard.witness={self.project}',
                           '--network', f'{self.project}_budget',
                           '--user', f'{os.geteuid()}:{os.getegid()}', '--read-only', '--cap-drop', 'ALL',
                           '--security-opt', 'no-new-privileges', '--init',
                           '--tmpfs', '/tmp:rw,nosuid,nodev,noexec,size=16m',
                           '--mount', f'type=bind,source={self.control},target=/controls',
                           image, 'python', '-u', '-c', source_command(), 'backend', address,
                           capture=True).stdout.strip()
        run('docker', 'start', self.backend, capture=True)
        data = self.backend_inspect()
        self.containment(data, {'/controls': (str(self.control), True, 'bind')})
        require(data['Image'] == image, 'Unexpected backend image')
        address = address_of(data, f'{self.project}_budget', coordinator=False)
        require(ipaddress.IPv4Address(address).is_private, 'Expected on-bridge synthetic nameserver')
        deadline = time.monotonic() + 15
        while not (self.control / 'backend-ready.json').exists() and time.monotonic() < deadline:
            require(self.backend_inspect()['State']['Running'], 'Backend exited before readiness')
            time.sleep(.1)
        require((self.control / 'backend-ready.json').is_file(), 'Backend readiness deadline')
        return address

    def containment(self, value, expected_mounts):
        config, host = value['Config'], value['HostConfig']
        require(config['User'] == f'{os.geteuid()}:{os.getegid()}' and host['ReadonlyRootfs']
                and host['CapDrop'] == ['ALL'] and not host['CapAdd'] and not host['Privileged']
                and not host['PortBindings'] and not host['PublishAllPorts']
                and any(option in {'no-new-privileges', 'no-new-privileges:true', 'no-new-privileges=true'}
                        for option in host['SecurityOpt']), 'Unexpected fixture receiving identity or restrictions')
        actual_mounts = {mount['Destination']: (mount['Source'], mount['RW'], mount['Type'])
                         for mount in value['Mounts']}
        require(actual_mounts == expected_mounts, 'Unexpected fixture mount visibility')

    def start_guard(self, address, dns):
        model = json.loads(self.override.read_text())
        model['services']['app-a'].update(dns=[dns], dns_opt=['ndots:0', 'timeout:5', 'attempts:1', 'edns0'],
                                          volumes=[{'type': 'bind', 'source': str(self.control),
                                                    'target': '/controls', 'bind': {'create_host_path': False}}])
        self.override.write_text(json.dumps(model))
        guard = self.output('run', '-d', '--no-deps', '--name', f'{self.project}-backend-guard',
                            'app-a', 'python', '-u', '-c', source_command(), 'guard', address, dns)
        self.children[guard] = 'guard'
        data = self.inspect(guard)
        expected = {'/enrollment': (str(self.root / 'app-a'), False, 'bind'),
                    '/controls': (str(self.control), True, 'bind')}
        self.containment(data, expected)
        require(data['HostConfig']['Dns'] == [dns] and data['HostConfig']['DnsSearch'] == ['.'],
                'Expected the sole on-network backend and root-only search path')
        return guard, address_of(data, f'{self.project}_budget', coordinator=False)

    def cleanup(self):
        try:
            for child, role in self.children.items():
                self.inspect(child)
                with (self.parent / f'{role}.log').open('x') as log:
                    log.write(run('docker', 'logs', child, capture=True, check=False).stdout)
                run('docker', 'rm', '-f', child, capture=True)
        finally:
            try:
                if self.backend:
                    self.backend_inspect()
                    with (self.parent / 'backend.log').open('x') as log:
                        log.write(run('docker', 'logs', self.backend, capture=True, check=False).stdout)
                    run('docker', 'rm', '-f', self.backend, capture=True)
            finally:
                super().cleanup()
        for child in (*self.children, self.backend):
            if child:
                require(run('docker', 'container', 'inspect', child, capture=True, check=False).returncode != 0,
                        'Owned fixture container persisted after teardown')
        require(run('docker', 'network', 'inspect', f'{self.project}_budget', capture=True,
                    check=False).returncode != 0, 'Owned fixture bridge persisted after teardown')
        require(run('docker', 'image', 'inspect', self.image, capture=True, check=False).returncode != 0,
                'Owned fixture image persisted after teardown')


def reconcile(guard, backend, guard_ip):
    queries = backend['queries']
    require(queries and {row['peer'] for row in queries} == {guard_ip},
            'Unexpected actual source of the embedded DNS forwarding')
    recorded = [row for row in guard['records'] if row.get('rows')]
    requests = [row for row in queries if row['stage'] == 'received']
    responses = [row for row in queries if row['stage'] == 'sent']
    require(len(requests) == len(responses) == len(recorded) == guard['physical_joins'],
            'Missing or additional real backend query, response, or libc result')
    require(sorted(row['rows'] for row in requests) == sorted(row['rows'] for row in recorded),
            'Backend answer counts did not match real libc results')
    for wave in guard['waves']:
        held = guard['records'][wave['attempt']]
        upstream_query, = [row for row in requests if row['plan'] == wave['name']]
        forwarded, = guard['namespace_resolver']['samples'][f"pending-{wave['name']}"]['forwarded']
        require(list(forwarded['local']) == [upstream_query['peer'], upstream_query['peer_port']],
                'Observed forwarder did not match exact delivered UDP source')
        sibling = guard['records'][wave['sibling']]
        start, finished = (row['when'] for row in queries if row['plan'] == wave['name'])
        require(start < wave['logical_at'] < sibling['events'][-1][1]
                < wave['release_at'] < finished < held['events'][2][1],
                'Independent backend time did not enclose the sibling verified exchange')


def exercise(fixture):
    run(sys.executable, str(EXAMPLE / 'provision.py'), str(fixture.root))
    configure(fixture.root)
    fixture.compose('config', '--quiet')
    require(not list((fixture.root / 'state').iterdir()), 'Expected fresh fixture ledger')
    fixture.compose_started = True
    bootstrap = fixture.output('run', '-d', '--no-deps', '--name', f'{fixture.project}-bootstrap', 'bootstrap')
    fixture.children[bootstrap] = 'bootstrap'
    require(fixture.inspect(bootstrap)['HostConfig']['NetworkMode'] == 'none', 'Bootstrap was not offline')
    fixture.wait_exit(bootstrap, 'offline bootstrap')
    fixture.compose('up', '-d', '--no-deps', 'coordinator')
    coordinator = fixture.container('coordinator')
    fixture.settings(coordinator, 'coordinator')
    network = f'{fixture.project}_budget'
    address = address_of(fixture.inspect(coordinator), network, coordinator=True)
    initial = fixture.net()
    require(set(initial['Containers']) == {coordinator} and not initial['EnableIPv6'],
            'Unexpected initial bridge peer or IPv6 configuration')
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        status = fixture.status(check=False)
        if status and status['readiness'] == 'READY':
            break
        time.sleep(.1)
    else:
        raise RuntimeError('Coordinator readiness deadline')
    require((status['global_limit'], status['active'], status['queued'], status['uncertain']) == (2, 0, 0, 0),
            'Expected fresh two-lane coordinator')
    dns = fixture.start_backend(address)
    guard, guard_ip = fixture.start_guard(address, dns)
    require(set(fixture.net()['Containers']) == {coordinator, guard, fixture.backend},
            'Unexpected active bridge peer')
    try:
        fixture.wait_exit(guard, 'embedded-DNS protected Guard')
    finally:
        (fixture.control / 'backend-stop').touch()
    code = run('docker', 'wait', fixture.backend, capture=True, timeout=20).stdout.strip()
    require(code == '0' and not fixture.backend_inspect()['State']['OOMKilled'], 'Backend exit was not clean')
    client = json.loads((fixture.control / 'guard-report.json').read_text())
    backend = json.loads((fixture.control / 'backend-report.json').read_text())
    reconcile(client, backend, guard_ip)
    status = fixture.status()
    require((status['global_limit'], status['active'], status['queued'], status['uncertain']) == (2, 0, 0, 0),
            'Expected authenticated drained aggregate')
    slot = fixture.status('python', '-c', SLOT_STATUS, 'slot-a')
    require((slot['slot_id'], slot['generation'], slot['registration_status'], slot['uncertain']) ==
            ('slot-a', 1, 'CLOSED', 0), 'Expected authenticated closed registration')
    lanes = [(row['lane'], row['seq'], row['state'], row['reason'], row['origin']) for row in slot['items']]
    require(lanes == [(1, 5, 'SETTLED', 'RETIRED', 'CLIENT'), (2, 3, 'SETTLED', 'RETIRED', 'CLIENT')],
            'Unexpected exact durable sequence after blocked lookups and fresh settlement')
    fixture.compose('stop', 'coordinator', timeout=50)
    fixture.wait_exit(coordinator, 'coordinator')
    return {'scope': 'finite actual embedded-DNS upstream on internal Compose bridge, S=L=2 and Q=1',
            'guard': client, 'backend': backend, 'closed_registration': True, 'durable_lanes': lanes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--machine', required=True, choices=('x86_64', 'arm64'))
    parser.add_argument('--wheelhouse', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path, help='New caller-owned private evidence file')
    args = parser.parse_args()
    os.umask(0o077)
    environment(args.machine)
    compose_preflight()
    require(args.wheelhouse.is_dir(), 'An existing offline wheelhouse is required')
    with args.report.open('x') as stream:
        parent = Path(tempfile.mkdtemp(prefix='.pcg-dns-embedded-backend-', dir=Path.home())).resolve()
        fixture = Smoke(parent)
        with cleanup_on_signal(fixture, parent):
            fixture.build(args.machine, args.wheelhouse)
            result = exercise(fixture)
        json.dump({**result, 'fixture_cleanup': True}, stream, indent=2)
        stream.write('\n')
    digest = sha256(args.report.read_bytes()).hexdigest()
    print(f'Embedded DNS backend protected-Guard witness PASS. Private report SHA-256 {digest}', flush=True)


if __name__ == '__main__':
    main()
