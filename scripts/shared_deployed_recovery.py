"""Exercise fixture-scoped operator recovery in native, Compose, or documented hybrid Linux."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time

if __package__:
    from .shared_deployment_smoke import EXAMPLE, ROOT, environment, require, run
    from .shared_dns_guard_deployment import DnsComposeSmoke, compose_preflight
else:
    from shared_deployment_smoke import EXAMPLE, ROOT, environment, require, run
    from shared_dns_guard_deployment import DnsComposeSmoke, compose_preflight


CLIENT = Path(__file__).with_name('shared_deployed_recovery_client.py')
CLI = (sys.executable, '-m', 'pycompute_guard', 'coordinator')
CONTAINER_CLI = ('pycompute-guard', 'coordinator')
CONTAINER_SCRATCH = '/tmp/pcg-recovery'


def wait_for(predicate, deadline=20):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(.10)
    raise RuntimeError('Missing expected deployment observation')


def container_command(role):
    return ('python', '-u', '-c',
            'import os,sys; from pathlib import Path; '
            f'os.umask(0o077); root=Path({CONTAINER_SCRATCH!r}); root.mkdir(); '
            f'helper=root / {CLIENT.name!r}; helper.write_text({CLIENT.read_text()!r}); '
            'os.execv(sys.executable, [sys.executable, "-u", str(helper), "/enrollment/shared.json", '
            'str(root), sys.argv[1]])', role)


def write_new(path, fields):
    data = json.dumps(fields, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('ascii')
    with path.open('xb') as stream:
        stream.write(data)
    return data


def confirm_group_gone(group):
    def absent():
        try:
            os.killpg(group, 0)
        except ProcessLookupError:
            return True
        return False
    wait_for(absent, deadline=3)


class App:
    def __init__(self, parent, enrollment, role, launch_container=None):
        self.role = role
        self.scratch = parent / role
        self.scratch.mkdir(mode=0o700)
        self.log = parent / f'{role}.log'
        self.events = []
        self.container = None
        self.process = None
        if launch_container is None:
            with self.log.open('xb') as stream:
                self.process = subprocess.Popen([sys.executable, '-u', str(CLIENT),
                    str(enrollment / 'shared.json'), str(self.scratch), role], stdin=subprocess.DEVNULL,
                    stdout=stream, start_new_session=True)
        else:
            self.container = launch_container(container_command(role), self.log.name)

    def output(self):
        if self.process is not None:
            return self.log.read_text()
        output = run('docker', 'logs', self.container, capture=True).stdout
        self.log.write_text(output)
        return output

    def expect(self, name):
        def next_event():
            items = self.output().splitlines(keepends=True)
            index = len(self.events)
            if len(items) <= index or not items[index].endswith('\n'):
                return None
            event = json.loads(items[index])
            require(event['event'] == name, f'Unexpected application event, wanted {name}')
            return event
        result = wait_for(next_event)
        self.events.append(result)
        return result

    def signal(self, name, value=None):
        if self.process is not None:
            path = self.scratch / name
            if value is None:
                path.touch(exist_ok=False)
            else:
                # Publish challenge atomically to avoid reading a partial JSON file.
                temp = path.with_suffix('.tmp')
                write_new(temp, value)
                temp.rename(path)
        else:
            run('docker', 'exec', self.container, 'python', '-c',
                'import sys; from pathlib import Path; '
                f'path=Path({CONTAINER_SCRATCH!r})/sys.argv[1]; '
                'temp=path.with_suffix(".tmp"); temp.write_text(sys.argv[2]); temp.rename(path)',
                name, json.dumps(value), timeout=8)

    def finish(self):
        if self.process is not None:
            require(self.process.wait(timeout=12) == 0, 'Native application exit failed')
        else:
            require(run('docker', 'wait', self.container, capture=True, timeout=12).stdout.strip() == '0',
                    'Container application exit failed')
            state = json.loads(run('docker', 'inspect', '--format', '{{json .State}}', self.container,
                                   capture=True).stdout)
            require(state['Status'] == 'exited' and not state['OOMKilled'] and state['ExitCode'] == 0,
                    'Unexpected container exit state')
        output = self.output().splitlines()
        supervising = self.role == 'supervise'
        if supervising:
            self.confirm_supervisor_cleanup(output)
        require(len(output) == len(self.events) + int(supervising), 'Unaccounted application events')

    def confirm_supervisor_cleanup(self, output):
        require(bool(output), 'Old-session cleanup was not confirmed')
        record = json.loads(output[-1])
        require(set(record) == {'event', 'session'} and record['event'] == 'cleanup',
                'Old-session cleanup was not confirmed')
        session = record['session']
        require(type(session) is int and session > 1, 'Invalid cleanup session identity')
        if self.events:
            require(session == self.events[0]['parent'], 'Cleanup acknowledged the wrong old session')
        if self.process is not None:
            confirm_group_gone(self.process.pid)
            confirm_group_gone(session)

    def cleanup_supervisor(self):
        if self.process is not None:
            if self.process.poll() is None:
                (self.scratch / 'abort').touch()
                self.process.wait(timeout=25)
        else:
            running = run('docker', 'inspect', '--format', '{{.State.Running}}',
                          self.container, capture=True, timeout=8).stdout.strip()
            if running == 'true':
                # The observer can exit between inspect and exec. The bounded
                # wait and subsequent cleanup acknowledgment resolve that race.
                run('docker', 'exec', self.container, 'python', '-c',
                    f'from pathlib import Path; Path({CONTAINER_SCRATCH!r}, "abort").touch()',
                    check=False, capture=True, timeout=8)
                run('docker', 'wait', self.container, capture=True, timeout=25)
        self.confirm_supervisor_cleanup(self.output().splitlines())

    def cleanup(self):
        if self.role == 'supervise':
            self.cleanup_supervisor()
            return
        if self.process is None:
            return
        if self.process.poll() is None:
            for name in ('go', 'queue', 'release'):
                (self.scratch / name).touch()
            try:
                self.process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                # The unreaped leader still reserves this private group ID.
                try:
                    os.killpg(self.process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(self.process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    self.process.wait(timeout=5)
        confirm_group_gone(self.process.pid)


class Deployment:
    def __init__(self, parent, labels, root, config, ledger, credential, compose=None, hybrid=None):
        self.parent, self.labels, self.root = parent, labels, root
        self.config, self.ledger, self.credential = config, ledger, credential
        self.compose, self.hybrid = compose, hybrid
        self.apps = []
        self.coordinator = None
        self.operator = None
        self.native_server = None
        self.config_info = None

    def setup(self):
        if self.compose:
            smoke = self.compose
            run(sys.executable, str(EXAMPLE / 'provision.py'), str(self.root))
            smoke.compose('config', '--quiet')
            require(not list(self.ledger.parent.iterdir()), 'Expected fresh Compose state')
            smoke.compose_started = True
            bootstrap = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-bootstrap', 'bootstrap')
            require(smoke.inspect(bootstrap)['HostConfig']['NetworkMode'] == 'none', 'Bootstrap was not offline')
            smoke.wait_exit(bootstrap, 'bootstrap')
            run('docker', 'rm', bootstrap)
            smoke.compose('up', '-d', '--no-deps', 'coordinator')
            self.coordinator = smoke.container('coordinator')
            smoke.settings(self.coordinator, 'coordinator')
            self.operator = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-operator',
                                         'operator', 'python', '-c', 'import time; time.sleep(240)')
            smoke.settings(self.operator, 'operator')
            self.check_peers()
        elif self.hybrid:
            self.hybrid.setup()
        else:
            with ExitStack() as close:
                sockets = [close.enter_context(socket.socket()) for _ in range(3)]
                for listener in sockets:
                    listener.bind(('127.0.0.1', 0))
                ports = [str(listener.getsockname()[1]) for listener in sockets]
            run(sys.executable, str(ROOT / 'examples/shared_native/provision.py'), '--directory', str(self.root),
                '--global-slots', '1', '--ports', *ports)
            require(not list(self.ledger.parent.iterdir()), 'Expected fresh native state')
            run(*CLI, 'bootstrap', '--config', str(self.config))
            with (self.parent / 'coordinator.log').open('xb') as stream:
                self.native_server = subprocess.Popen([*CLI, 'serve', '--config', str(self.config)],
                    stdin=subprocess.DEVNULL, stdout=stream, stderr=stream, start_new_session=True)
        self.config_info = json.loads(self.config.read_text())
        ready = wait_for(lambda: self.remote('status', startup=True), deadline=35)
        require(ready['scope'] == 'aggregate' and ready['readiness'] == 'READY'
                and ready['domain_id'] == self.config_info['domain_id'] and ready['global_limit'] == 1
                and (ready['active'], ready['queued'], ready['uncertain']) == (0, 0, 0), 'Invalid initial readiness')
        if self.native_server is not None:
            ports = {f'{int(port):04X}' for port in ports}
            listeners = {row.split()[1] for row in Path('/proc/net/tcp').read_text().splitlines()[1:]
                         if row.split()[3] == '0A' and row.split()[1].split(':')[1] in ports}
            require(listeners == {f'0100007F:{port}' for port in ports}, 'Unexpected native listener reachability')

    def check_peers(self):
        if self.compose:
            actual = set(self.compose.net()['Containers'])
            ids = {self.compose.inspect(c)['Id'] for c in (self.coordinator, self.operator)}
            for app in self.apps:
                inspected = self.compose.inspect(app.container)
                if inspected['State']['Running']:
                    ids.add(inspected['Id'])
            require(actual == ids, 'Unexpected live Compose bridge peers')

    def remote(self, command, *, slot=None, generation=None, request=None, expected_error=None, startup=False):
        operator = self.root / 'operator'
        config = json.loads((self.root / self.labels[0][1] / 'shared.json').read_text())
        surface = 'observe' if command == 'status' else 'settlement'
        if self.compose:
            prefix = ('docker', 'exec', self.operator, *CONTAINER_CLI)
            # The operator is already running with a verified read-only
            # enrollment mount. The host writes only the synthetic request
            # after proof, then the CLI reads the protected receiving path.
            receiving = Path('/enrollment')
        else:
            prefix, receiving = CLI, operator
        args = [*prefix, command, f'--{surface}-url', config[f'{surface}_url'], '--domain-id',
                config['domain_id'], '--ca-file', str(receiving / 'ca.pem'), '--credential-file',
                str(receiving / self.credential), '--json']
        if slot is not None:
            args.extend(('--slot-id', slot))
        if generation is not None:
            args.extend(('--generation', str(generation)))
        if request is not None:
            args.extend(('--request-file', str(receiving / request)))
        result = run(*args, timeout=12, capture=True, check=False)
        if startup and result.returncode:
            return None
        envelope = json.loads(result.stdout)
        require(envelope['command'] == command and envelope['schema_version'] == 1, 'Wrong CLI response envelope')
        if expected_error is not None:
            require(result.returncode == 1 and envelope['error'] == {'code': expected_error}
                    and envelope['result'] is None, f'Wrong scoped {command} refusal')
            return envelope['error']
        require(result.returncode == 0 and envelope['status'] == 'ok', f'Authenticated {command} failed')
        require(envelope['result']['domain_id'] == config['domain_id'], 'Wrong authenticated CLI domain')
        return envelope['result']

    def start_app(self, side, role):
        _, enrollment = self.labels[side]
        launch = None
        if self.compose:
            def launch(args, _):
                return self.compose.output('run', '-d', '--no-deps', '--name',
                                           f'{self.compose.project}-{role}', enrollment, *args)
        elif self.hybrid and enrollment == 'container':
            def launch(args, filename):
                return self.hybrid.start_container_command(list(args), filename)
        app = App(self.parent, self.root / enrollment, role, launch)
        self.apps.append(app)
        if self.compose:
            self.compose.settings(app.container, enrollment)
            self.check_peers()
        return app

    def stop(self):
        if self.compose:
            self.compose.compose('stop', 'coordinator', timeout=45)
            self.compose.wait_exit(self.coordinator, 'coordinator')
        else:
            server = self.hybrid.server if self.hybrid else self.native_server
            require(server is not None and server.poll() is None, 'Coordinator unexpectedly stopped')
            server.terminate()
            require(server.wait(timeout=15) == 0, 'Coordinator did not stop normally')

    def cleanup(self):
        try:
            with ExitStack() as pending:
                for app in reversed(self.apps):
                    pending.callback(app.cleanup)
        finally:
            if self.compose:
                if self.compose.compose_started:
                    # Compose down may leave one-off services on some Compose
                    # versions. First remove only one-offs in this unique project.
                    oneoffs = run('docker', 'container', 'ls', '-aq', '--filter',
                                  f'label=com.docker.compose.project={self.compose.project}', '--filter',
                                  'label=com.docker.compose.oneoff=True', capture=True).stdout.splitlines()
                    for identity in oneoffs:
                        owned = self.compose.inspect(identity)
                        require(owned['Config']['Labels']['com.docker.compose.oneoff'] == 'True',
                                'Unexpected Compose cleanup target')
                        run('docker', 'rm', '-f', owned['Id'])
                self.compose.cleanup()
                remnants = [run('docker', kind, 'ls', '--filter',
                                f'label=com.docker.compose.project={self.compose.project}', '--format', '{{.ID}}',
                                *(['-a'] if kind == 'container' else []), capture=True).stdout.strip()
                            for kind in ('container', 'network')]
                image = run('docker', 'image', 'inspect', self.compose.image, check=False, capture=True)
                require(not any(remnants) and image.returncode != 0, 'Compose cleanup left owned Docker resources')
            elif self.hybrid:
                require(self.hybrid.cleanup(False), 'Hybrid fixture cleanup failed')
                require(all(run('docker', 'inspect', c, check=False, capture=True).returncode != 0
                            for c in self.hybrid.containers)
                        and run('docker', 'network', 'inspect', self.hybrid.network,
                                check=False, capture=True).returncode != 0,
                        'Hybrid cleanup left owned Docker resources')
            elif self.native_server is not None and self.native_server.poll() is None:
                self.native_server.terminate()
                self.native_server.wait(timeout=15)


def exercise(deploy, *, mark):
    mark('setup')
    deploy.setup()
    victim, contender = (label[0] for label in deploy.labels)
    observations = []

    def aggregate(stage, active, queued, uncertain):
        status = deploy.remote('status')
        require(status['scope'] == 'aggregate' and status['global_limit'] == 1 and status['readiness'] == 'READY'
                and (status['active'], status['queued'], status['uncertain']) == (active, queued, uncertain),
                f'Wrong committed aggregate at {stage}')
        observations.append({'stage': stage, 'active': active, 'queued': queued, 'uncertain': uncertain})

    def lane(stage, slot, generation, registration, seq, state, uncertain=False, reason=None, origin=None,
             *, poll=False):
        def observe():
            status = deploy.remote('status', slot=slot)
            require(status['scope'] == 'slot' and status['slot_id'] == slot and status['generation'] == generation
                    and status['registration_status'] == registration and status['lanes'] == 1
                    and len(status['items']) == 1 and status['next_after'] is None,
                    f'Wrong exact slot or full lane scope at {stage}')
            (row,) = status['items']
            expected = 1, seq, state, uncertain, reason, origin
            actual = tuple(row[key] for key in ('lane', 'seq', 'state', 'uncertain', 'reason', 'origin'))
            if poll and actual != expected:
                return None
            require(actual == expected, f'Wrong durable lane at {stage}: {actual}')
            return status
        snapshot = wait_for(observe) if poll else observe()
        observations.append({'stage': stage, 'slot': slot, 'generation': generation,
                             'registration': registration, 'row': snapshot['items'][0]})
        return snapshot

    mark('old-grant')
    old = deploy.start_app(0, 'supervise')
    entered = old.expect('old-entered')
    require(entered['project'] == victim.replace('slot-', 'project-'), 'Wrong old application identity')
    lane('old execution', victim, 1, 'ACTIVE', 1, 'GRANTED')
    aggregate('old execution', 1, 0, 0)
    mark('parent-loss')
    old.signal('crash')
    survived = old.expect('survived')
    require(survived['worker'] == entered['worker'] and survived['adopted_parent'] == entered['observer']
            and survived['parent_exit_code'] == 73, 'The tracked worker did not survive parent failure')
    mark('contender')
    b = deploy.start_app(1, 'contender')
    require(b.expect('ready')['project'] == contender.replace('slot-', 'project-'), 'Wrong contender identity')
    b.signal('go')
    require(b.expect('rejected')['no_worker'], 'Old charge did not refuse contender execution')
    lane('capacity refusal', contender, 1, 'ACTIVE', 1, 'REJECTED', reason='CAPACITY')
    aggregate('old parent lost, charge retained', 1, 0, 0)
    challenge = secrets.token_hex(16)
    old.signal('probe.json', challenge)
    response = old.expect('challenged')
    require(response == {'event': 'challenged', 'pid': entered['worker'], 'parent': entered['observer'],
                         'nonce': challenge}, 'Live worker did not answer exact challenge')
    b.signal('queue')
    lane('ordinary demand backed', contender, 1, 'ACTIVE', 2, 'QUEUED', poll=True)
    aggregate('live survivor and waiting contender', 1, 1, 0)
    mark('retirement')
    old.signal('release')
    retired = old.expect('retired')
    require(retired['session'] == entered['parent'] and retired['exited_and_reaped'] == {
        name: entered[name] for name in ('parent', 'worker', 'tracker')}
        and retired['tracker_cleaned'] == sorted(entered['mapped_semaphores'])
        and bool(retired['tracker_cleaned']), 'Retirement scope changed')
    old.finish()
    aggregate('positive proof collected, charge retained', 1, 1, 0)

    mark('operator')
    fence = deploy.remote('fence', slot=victim, generation=1)
    require((fence['slot_id'], fence['generation'], fence['status']) == (victim, 1, 'FENCED'), 'Wrong fence receipt')
    fenced = lane('fence retains grant', victim, 1, 'FENCED', 1, 'GRANTED', uncertain=True)
    aggregate('fence retains charge before recovery', 1, 1, 1)
    charged = [{key: row[key] for key in ('lane', 'seq')} for row in fenced['items'] if row['state'] == 'GRANTED']
    require(charged == [{'lane': 1, 'seq': 1}], 'Wrong observed charged scope')
    scope = {'slot_id': victim, 'generation': 1, 'charged': charged}
    domain = deploy.config_info['domain_id']
    proof = {'domain_id': domain, **scope, 'events': old.events}
    proof_bytes = write_new(deploy.parent / 'retirement.json', proof)
    reference = 'fixture-session:' + hashlib.sha256(proof_bytes).hexdigest()
    recovery = {**scope, 'evidence_ref': reference}
    request, wrong = 'exact-recovery.json', 'wrong-charged-set.json'
    write_new(deploy.root / 'operator' / wrong, {**recovery, 'charged': []})
    write_new(deploy.root / 'operator' / request, recovery)
    deploy.remote('recover', request=wrong, expected_error='CONFLICT')
    aggregate('different charged set refused', 1, 1, 1)
    receipt = deploy.remote('recover', request=request)
    require((receipt['slot_id'], receipt['generation'], receipt['status'], receipt['settled_count']) ==
            (victim, 1, 'CLOSED', 1), 'Wrong exact recovery receipt')
    require(deploy.remote('recover', request=request) == receipt, 'Exact recovery did not replay idempotently')
    lane('single admin settlement', victim, 1, 'CLOSED', 1, 'SETTLED', reason='GENERATION_TERMINATED', origin='ADMIN')
    mark('promotion')
    b.expect('entered')
    lane('ordinary queue promoted', contender, 1, 'ACTIVE', 2, 'GRANTED')
    aggregate('recovery promoted only the eligible contender', 1, 0, 0)
    b.signal('release')
    require(b.expect('result')['value'] == 49 and b.expect('closed')['reaped'], 'Contender failed to settle and reap')
    b.finish()
    lane('promoted worker settles normally', contender, 1, 'CLOSED', 2, 'SETTLED', reason='RETIRED', origin='CLIENT')

    mark('replacement')
    next_incarnation = deploy.start_app(0, 'replacement')
    next_incarnation.expect('ready')
    next_incarnation.signal('go')
    next_incarnation.expect('entered')
    lane('fresh generation worker', victim, 2, 'ACTIVE', 1, 'GRANTED')
    deploy.remote('fence', slot=victim, generation=1, expected_error='STALE')
    deploy.remote('recover', request=request, expected_error='STALE')
    aggregate('stale operator replay cannot touch new grant', 1, 0, 0)
    lane('new grant retained', victim, 2, 'ACTIVE', 1, 'GRANTED')
    next_incarnation.signal('release')
    require(next_incarnation.expect('result')['value'] == 81 and next_incarnation.expect('closed')['reaped'],
            'Replacement failed to settle and reap')
    next_incarnation.finish()
    lane('replacement normal settlement', victim, 2, 'CLOSED', 1, 'SETTLED', reason='RETIRED', origin='CLIENT')
    aggregate('final drain', 0, 0, 0)
    deploy.stop()

    # Independently read the stopped fixture's own ledger, without invoking
    # the package's snapshot loader. A lost receipt or changed scope fails.
    mark('ledger')
    fingerprint = hashlib.sha256(json.dumps({'domain_id': domain, **recovery, 'operator_id': 'operator'},
                                            sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    with ExitStack() as close:
        store = sqlite3.connect(deploy.ledger.as_uri() + '?mode=ro', uri=True)
        close.callback(store.close)
        durable = store.execute('SELECT slot_id, generation, fingerprint, operator_id, evidence_ref, '
                                'settled_count, outcome FROM latest_admin_recovery').fetchall()
        require(durable == [(victim, 1, fingerprint, 'operator', reference, 1, 'CLOSED')], 'Wrong persisted audit')
        slots = store.execute('SELECT slot_id, generation, status FROM slot ORDER BY slot_id').fetchall()
        require(slots == sorted([(victim, 2, 'CLOSED'), (contender, 1, 'CLOSED')]), 'Wrong persisted registration state')
        lanes = store.execute('SELECT slot_id, generation, seq, state, completion_origin, uncertain '
                              'FROM lane ORDER BY slot_id').fetchall()
        require(lanes == sorted([(victim, 2, 1, 'SETTLED', 'CLIENT', 0),
                                 (contender, 1, 2, 'SETTLED', 'CLIENT', 0)]), 'Wrong persisted lane state')
    return {'domain': domain, 'victim': victim, 'contender': contender, 'observations': observations,
            'applications': [app.events for app in deploy.apps], 'retirement_record': proof,
            'exact_recovery_receipt': receipt, 'durable_audit': durable, 'durable_slots': slots, 'durable_lanes': lanes}


@contextmanager
def fixture_parent():
    parent = Path(tempfile.mkdtemp(prefix='.pcg-deployed-recovery-', dir=Path.home())).resolve()
    success = False
    try:
        yield parent
        success = True
    finally:
        if success:
            shutil.rmtree(parent)
        else:
            print(f'Failed synthetic recovery fixture retained at {parent}; keep enrollment and ledger private.', flush=True)


def scenario(args, *, victim, mark):
    with fixture_parent() as parent:
        root = parent / 'enrollment'
        if args.mode == 'native':
            deployment = Deployment(parent, (('slot-a', 'app-a'), ('slot-b', 'app-b')), root,
                                    root / 'server/config.json', root / 'server/state/ledger.db', 'credential')
        elif args.mode == 'compose':
            smoke = DnsComposeSmoke(parent)
            deployment = Deployment(parent, (('slot-a', 'app-a'), ('slot-b', 'app-b')), root,
                                    root / 'coordinator/config.json', root / 'state/ledger.db', 'admin.token', compose=smoke)
        else:
            # Import the exact documented hybrid preflight and local-engine
            # fixture only for a real hybrid run.
            sys.path.insert(0, str(ROOT / 'examples/shared_hybrid'))
            from smoke import Fixture, bridge_values
            subnet, gateway = bridge_values(args.subnet, args.gateway)
            fixture = Fixture(root, args.image, subnet, gateway, tuple(args.ports))
            other = 'native' if victim == 'container' else 'container'
            deployment = Deployment(parent, ((f'slot-{victim}', victim), (f'slot-{other}', other)), root,
                                    root / 'coordinator/config.json', root / 'state/ledger.db', 'admin.token', hybrid=fixture)
        try:
            if deployment.compose:
                mark('build')
                smoke.build(args.machine, args.wheelhouse)
            report = exercise(deployment, mark=mark)
        finally:
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, signal.SIG_IGN)
            try:
                deployment.cleanup()
            except BaseException:
                mark('cleanup')
                raise
            finally:
                for sig in (signal.SIGINT, signal.SIGTERM):
                    signal.signal(sig, interrupted)
        return {**report, 'fixture_cleanup': True}


def interrupted(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=('native', 'compose', 'hybrid'))
    parser.add_argument('--machine', required=True, choices=('x86_64', 'arm64'))
    parser.add_argument('--report', required=True, type=Path, help='New caller-owned private evidence file')
    parser.add_argument('--diagnostics', type=Path, help='Optional new file of fixed stage labels')
    parser.add_argument('--wheelhouse', type=Path)
    parser.add_argument('--image')
    parser.add_argument('--subnet')
    parser.add_argument('--gateway')
    parser.add_argument('--ports', type=int, nargs=3, default=(8743, 8744, 8745))
    args = parser.parse_args()
    os.umask(0o077)
    with ExitStack() as close:
        diagnostic = close.enter_context(args.diagnostics.open('x')) if args.diagnostics else None
        topology = args.mode

        def mark(stage):
            if diagnostic:
                print(f'{topology}:{stage}', file=diagnostic, flush=True)

        mark('preflight')
        if args.mode == 'compose':
            require(args.wheelhouse is not None, 'Expected an existing offline wheelhouse')
            compose_preflight()
        else:
            require(sys.platform == 'linux' and hasattr(os, 'pidfd_open'), 'Native Linux with pidfd is required')
            import pycompute_guard
            require(not Path(pycompute_guard.__file__).resolve().is_relative_to(ROOT), 'Use the installed candidate')
        if args.mode == 'hybrid':
            require(args.image and args.subnet and args.gateway, 'Expected a local hybrid image and private bridge parameters')
            for key in ('DOCKER_CONTEXT', 'DOCKER_TLS_VERIFY', 'DOCKER_CERT_PATH'):
                os.environ.pop(key, None)
            os.environ['DOCKER_HOST'] = 'unix:///var/run/docker.sock'
        environment(args.machine)
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, interrupted)
        victims = ('native', 'container') if args.mode == 'hybrid' else (None,)
        stream = close.enter_context(args.report.open('x'))
        # Write each completed direction before starting the next fixture.
        for victim in victims:
            topology = f'hybrid-{victim}' if victim else args.mode
            report = {'mode': args.mode, 'machine': args.machine, **scenario(args, victim=victim, mark=mark)}
            stream.write(json.dumps(report, sort_keys=True) + '\n')
            stream.flush()
            mark('pass')
    print(f'Deployed operator recovery {args.mode} PASS (synthetic fixture containment).', flush=True)


if __name__ == '__main__':
    main()
