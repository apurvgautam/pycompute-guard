"""Occupied coordinator reopen with independent non-root Linux processes.

The fixture uses disposable enrollment, private loopback listeners, and the
native example's trusted single UID. A graceful coordinator restart must retain
an occupied charge, deny the competing app, and allow exact client settlement
before the same worker can run new work.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack

if __package__:
    from .shared_compose_reopen import verify_reopen
    from .shared_deployment_smoke import ROOT, SLOT_STATUS, environment, require
    from .shared_dns_guard_deployment import Client
    from .shared_dns_hybrid import cleanup_on_signal
else:
    from shared_compose_reopen import verify_reopen
    from shared_deployment_smoke import ROOT, SLOT_STATUS, environment, require
    from shared_dns_guard_deployment import Client
    from shared_dns_hybrid import cleanup_on_signal


EXAMPLE = ROOT / 'examples/shared_native'
CLI = (sys.executable, '-m', 'pycompute_guard', 'coordinator')


def loopback_ports() -> tuple[int, ...]:
    with ExitStack() as listeners:
        sockets = [listeners.enter_context(socket.socket()) for _ in range(3)]
        for listener in sockets:
            listener.bind(('127.0.0.1', 0))
        return tuple(listener.getsockname()[1] for listener in sockets)


class NativeReopenClient(Client):
    def __init__(self, smoke, label: str, *, role: str):
        self.smoke, self.label, self.native = smoke, label, True
        self.root = smoke.root.parent / f'client-{label}'
        self.root.mkdir(mode=0o700)
        self.log = self.root / 'events.jsonl'
        self.index = 0
        self.events = []
        with self.log.open('xb') as log:
            self.process = smoke.start(sys.executable, '-u', str(Path(__file__).resolve()),
                                       '--client', role, '--label', label,
                                       '--config', str(smoke.root / f'app-{label}' / 'shared.json'),
                                       '--scratch', str(self.root), '--ports', *map(str, smoke.ports),
                                       stdout=log)

    def alive(self):
        return self.process.poll() is None

    def finish(self):
        require(self.process.wait(timeout=15) == 0, 'Native client exit failure')
        require(len(self.rows()) == self.index, 'Unexpected extra client events')


class NativeReopen:
    def __init__(self, parent: Path, diagnostics: Path):
        self.root = parent / 'enrollment'
        self.ports = loopback_ports()
        self.config = self.root / 'server' / 'config.json'
        self.state = self.root / 'server' / 'state'
        self.logs = diagnostics
        self.processes = []
        self.service = None
        self.clients = []

    def start(self, *args, stdout=None):
        with self.logs.open('ab') as diagnostics:
            process = subprocess.Popen(args, cwd=ROOT, stdin=subprocess.DEVNULL,
                                       stdout=stdout if stdout is not None else diagnostics,
                                       stderr=diagnostics, start_new_session=True)
        self.processes.append(process)
        return process

    def command(self, *args, code=0):
        result = subprocess.run(args, cwd=ROOT, stdin=subprocess.DEVNULL, capture_output=True,
                                text=True, timeout=15, check=False)
        with self.logs.open('a') as diagnostics:
            diagnostics.write(result.stderr)
        if code is not None:
            require(result.returncode == code, 'Unexpected native CLI exit status')
        return result

    def status(self, *extra, check=True, principal='operator', deny=False):
        if extra:
            require(len(extra) == 4 and extra[:3] == ('python', '-c', SLOT_STATUS),
                    'Unexpected scoped observation request')
        enrollment = self.root / principal
        options = ('--slot-id', extra[-1]) if extra else ()
        result = self.command(*CLI, 'status', '--observe-url', f'https://127.0.0.1:{self.ports[1]}',
                              '--domain-id', self.domain, '--credential-file', str(enrollment / 'credential'),
                              '--ca-file', str(enrollment / 'ca.pem'), '--json', *options,
                              code=1 if deny else 0 if check else None)
        if deny:
            require(json.loads(result.stdout)['error']['code'] == 'DENIED',
                    'Wrong project did not receive a scoped denial')
        elif result.returncode == 0:
            response = json.loads(result.stdout)
            require(response['status'] == 'ok', 'Unexpected status response')
            return response['result']
        return None

    def start_service(self):
        self.service = self.start(*CLI, 'serve', '--config', str(self.config))

    def stop_service(self):
        require(self.service is not None and self.service.poll() is None, 'Coordinator did not stay live')
        self.service.terminate()
        require(self.service.wait(timeout=15) == 0, 'Coordinator did not stop cleanly')

    def ready(self):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            require(self.service is not None and self.service.poll() is None, 'Coordinator exited during startup')
            fields = self.status(check=False)
            if fields is not None:
                require(fields['readiness'] == 'READY' and fields['domain_id'] == self.domain
                        and fields['scope'] == 'aggregate' and fields['global_limit'] == 1,
                        'Unexpected authenticated readiness or identity')
                self.check_listeners()
                return fields
            time.sleep(.1)
        raise RuntimeError('Coordinator readiness deadline')

    def check_listeners(self):
        ports = {f'{port:04X}' for port in self.ports}
        addresses = set()
        for table in ('tcp', 'tcp6'):
            for line in Path(f'/proc/net/{table}').read_text().splitlines()[1:]:
                columns = line.split()
                if columns[3] == '0A' and columns[1].split(':')[1] in ports:
                    addresses.add((table, columns[1]))
        require(addresses == {('tcp', f'0100007F:{port}') for port in ports},
                'Unexpected actual coordinator listener addresses')

    def check_exclusivity(self):
        import fcntl

        with (self.state / 'owner.lock').open('rb') as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                raise RuntimeError('The active coordinator did not hold its exclusive ledger lock')
        result = self.command(*CLI, 'serve', '--config', str(self.config), code=1)
        require('RPC_UNAVAILABLE' in result.stderr, 'Expected the competing coordinator to refuse ownership')

    def exercise(self):
        self.command(sys.executable, str(EXAMPLE / 'provision.py'), '--directory', str(self.root),
                     '--global-slots', '1', '--ports', *map(str, self.ports))
        require(not list(self.state.iterdir()), 'Expected fresh protected coordinator state')
        self.domain = (self.root / 'operator' / 'domain-id').read_text().strip()
        self.command(*CLI, 'bootstrap', '--config', str(self.config))
        self.start_service()
        initial = self.ready()
        require((initial['active'], initial['queued'], initial['uncertain']) == (0, 0, 0),
                'Expected an initially drained domain')
        self.check_exclusivity()
        holder = NativeReopenClient(self, 'a', role='holder')
        self.clients.append(holder)
        contender = NativeReopenClient(self, 'b', role='contender')
        self.clients.append(contender)
        for client in self.clients:
            require(client.expect('ready')['parent_pid'] == client.process.pid,
                    'Unexpected native application PID')

        def restart():
            before = self.service.pid
            identity = [(path.stat().st_dev, path.stat().st_ino)
                        for path in (self.state / 'ledger.db', self.state / 'owner.lock')]
            self.stop_service()
            self.start_service()
            self.ready()
            require(before != self.service.pid, 'Coordinator did not acquire a distinct PID')
            require(identity == [(path.stat().st_dev, path.stat().st_ino)
                                 for path in (self.state / 'ledger.db', self.state / 'owner.lock')],
                    'Protected ledger or owner lock changed across reopen')
            self.check_exclusivity()
            return {'before_pid': before, 'after_pid': self.service.pid,
                    'same_ledger_and_lock_inodes': True, 'exclusive_owner_twice': True}

        report = verify_reopen(self.status, holder, contender, restart, domain=self.domain)
        final = self.status()
        require((final['active'], final['queued'], final['uncertain']) == (0, 0, 0),
                'Expected a drained domain')
        for app in self.clients:
            slot = f'slot-{app.label}'
            fields = self.status('python', '-c', SLOT_STATUS, slot)
            require((fields['slot_id'], fields['generation'], fields['registration_status'],
                     fields['active'], fields['queued'], fields['uncertain']) == (slot, 1, 'CLOSED', 0, 0, 0),
                    'Expected the exact closed generation after graceful drain')
        own = self.status(principal='app-a')
        require(own['slot_id'] == 'slot-a', 'Application observed the wrong scope')
        self.status('python', '-c', SLOT_STATUS, 'slot-b', principal='app-a', deny=True)
        self.stop_service()
        return {**report, 'scope': __doc__, 'native_loopback_listener_checks': 2,
                'both_generations_closed': True, 'cross_project_observation_denied': True}

    def cleanup(self):
        for client in self.clients:
            for name in ('original.release', 'fresh.release', 'reject.release', 'close'):
                (client.root / name).touch()
        # Keep the coordinator available while clients attempt to join and
        # settle cooperatively.
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if all(client.process.poll() is not None for client in self.clients):
                break
            time.sleep(.05)
        for process in reversed(self.processes):
            if process.returncode is None:
                # Our unreaped child still reserves this process group ID.
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait(timeout=5)
        deadline = time.monotonic() + 5
        remaining = {process.pid for process in self.processes}
        while remaining and time.monotonic() < deadline:
            for group in tuple(remaining):
                try:
                    os.killpg(group, 0)
                except ProcessLookupError:
                    remaining.remove(group)
            if remaining:
                time.sleep(.05)
        require(not remaining, 'Native fixture process group exit was not confirmed')


def run_client(args):
    from pycompute_guard import SharedConfig

    if __package__:
        from .shared_compose_reopen_client import reopen
    else:
        from shared_compose_reopen_client import reopen

    config = SharedConfig(**json.loads(args.config.read_text()))
    require((config.project_id, config.slot_id) == (f'project-{args.label}', f'slot-{args.label}'),
            'Unexpected native fixture enrollment')
    urls = (config.acquire_url, config.observe_url, config.settlement_url)
    require(urls == tuple(f'https://127.0.0.1:{port}' for port in args.ports),
            'Unexpected native loopback origins')
    asyncio.run(reopen(config, args.scratch, args.client))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--machine', choices=('x86_64', 'arm64'))
    parser.add_argument('--report', type=Path, help='New caller-owned private evidence file')
    parser.add_argument('--diagnostics', type=Path,
                        help='New caller-owned private process log (defaults to the report path with .log)')
    parser.add_argument('--client', choices=('holder', 'contender'), help=argparse.SUPPRESS)
    parser.add_argument('--label', choices=('a', 'b'), help=argparse.SUPPRESS)
    parser.add_argument('--config', type=Path, help=argparse.SUPPRESS)
    parser.add_argument('--scratch', type=Path, help=argparse.SUPPRESS)
    parser.add_argument('--ports', type=int, nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    os.umask(0o077)
    if args.client:
        run_client(args)
        return
    if args.machine is None or args.report is None:
        parser.error('the --machine and --report options are required')
    require(sys.platform == 'linux', 'Native restart requires Linux')
    environment(args.machine)

    import pycompute_guard

    require(not Path(pycompute_guard.__file__).resolve().is_relative_to(ROOT),
            'Native restart must exercise the non-editably installed candidate')
    diagnostic_file = args.diagnostics or args.report.with_suffix('.log')
    with diagnostic_file.open('x'):
        pass
    with args.report.open('x') as file:
        parent = Path(tempfile.mkdtemp(prefix='.pcg-native-reopen-', dir=Path.home())).resolve()
        smoke = NativeReopen(parent, diagnostic_file)
        with cleanup_on_signal(smoke, parent):
            evidence = smoke.exercise()
        json.dump(evidence, file, indent=2)
        file.write('\n')
    print('Occupied public guard native reopen witness PASS (noncertifying).', flush=True)


if __name__ == '__main__':
    main()
