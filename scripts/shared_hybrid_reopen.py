"""Occupied coordinator restart with native and container guards in both roles.

Run as scripts.shared_hybrid_reopen on non-root native Linux with the local
rootful Docker engine and an existing shared_hybrid image built from the same
candidate. Use only fresh internal bridges, synthetic enrollments and a native
owner on the exact private bridge address. The worker stays live across a
graceful owner restart. Neither operator recovery nor DNS is exercised here.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from examples.shared_hybrid.provision import bridge_values, require_native_linux
from examples.shared_hybrid.smoke import Fixture, LABEL, docker, inspect, preflight, require

from .shared_compose_reopen import verify_reopen
from .shared_deployment_smoke import ROOT, environment
from .shared_dns_guard_deployment import Client
from .shared_dns_hybrid import cleanup_on_signal


PORTS = (8743, 8744, 8745)
CONTAINER_SCRATCH = '/tmp/guard-witness'


def client_source() -> str:
    names = ('shared_hybrid_reopen_client.py', 'shared_compose_reopen_client.py',
             'shared_dns_guard_client.py', 'shared_dns_witness.py')
    files = {name: Path(__file__).with_name(name).read_text() for name in names}
    return ('import os, sys; from pathlib import Path; '
            f'os.umask(0o077); root=Path({CONTAINER_SCRATCH!r}); root.mkdir(mode=0o700); '
            f'files={files!r}; [(root / name).write_text(body) for name, body in files.items()]; '
            'os.execv(sys.executable, [sys.executable, "-u", str(root / "shared_hybrid_reopen_client.py"), '
            '"/enrollment/shared.json", str(root), *sys.argv[1:]])')


class ReopenClient(Client):
    def __init__(self, fixture: Fixture, label: str, parent: Path, role: str):
        self.fixture, self.label, self.native = fixture, label, label == 'native'
        self.root = parent / f'client-{label}'
        self.root.mkdir(mode=0o700)
        self.log = self.root / 'events.jsonl'
        self.index = 0
        self.events = []
        args = [label, role, fixture.gateway, *map(str, fixture.ports)]
        if self.native:
            helper = Path(__file__).with_name('shared_hybrid_reopen_client.py')
            with self.log.open('xb') as log:
                process = subprocess.Popen([sys.executable, '-u', str(helper),
                    str(fixture.root / 'native/shared.json'), str(self.root), *args],
                    stdin=subprocess.DEVNULL, stdout=log, start_new_session=True)
            fixture.native.append(process)
            self.process = process
        else:
            self.process = fixture.start_container_command(
                ['python', '-u', '-c', client_source(), *args], 'container-raw.log')

    def rows(self):
        if self.native:
            return self.log.read_text().splitlines(keepends=True)
        return docker('logs', self.process).splitlines(keepends=True)

    def alive(self):
        return self.fixture.poll_app(self.process) is None

    def signal(self, name):
        if self.native:
            (self.root / name).touch(exist_ok=False)
        else:
            docker('exec', self.process, 'python', '-c',
                   'from pathlib import Path; import sys; Path(sys.argv[1]).touch(exist_ok=False)',
                   CONTAINER_SCRATCH + '/' + name)

    def finish(self):
        if self.native:
            require(self.process.wait(timeout=15) == 0, 'Native client exit failure')
        else:
            require(docker('wait', self.process, timeout=20).strip() == '0', 'Container client exit failure')
            state = inspect('container', self.process)['State']
            require(state['ExitCode'] == 0 and not state['OOMKilled'] and not state['Running'],
                    'Container client did not exit normally')
            require(self.log.read_text() == ''.join(self.rows()), 'Container event log mismatch')
        require(len(self.rows()) == self.index, 'Unexpected extra events')


class HybridReopenFixture(Fixture):
    def reopen_status(self, *extra: str, check: bool = True) -> dict | None:
        self.check_server()
        slot = extra[-1].removeprefix('slot-') if extra else None
        try:
            fields = self.status(slot, allow_uncertain=True)
        except subprocess.CalledProcessError:
            if check:
                raise
            return None
        expect_ledger_lock(self.root / 'state/owner.lock', held=True)
        return fields

    def cleanup(self) -> None:
        require(super().cleanup(False), 'Incomplete hybrid fixture cleanup')
        selector = f'label={LABEL}={self.nonce}'
        require(not docker('ps', '-aq', '--filter', selector).strip()
                and not docker('network', 'ls', '-q', '--filter', selector).strip(),
                'Owned hybrid artifacts remain after cleanup')


def expect_ledger_lock(path: Path, *, held: bool) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            require(held, 'Unexpected locked ledger without coordinator')
        else:
            require(not held, 'Running coordinator did not hold exclusive ledger lock')
    finally:
        os.close(fd)


def file_identity(path: Path) -> tuple[int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino


def exercise(fixture: HybridReopenFixture, parent: Path, lead: str) -> dict:
    fixture.setup()
    old = fixture.server
    ledger = fixture.root / 'state/ledger.db'
    lock = fixture.root / 'state/owner.lock'
    identities = (file_identity(ledger), file_identity(lock))
    expect_ledger_lock(lock, held=True)
    native = ReopenClient(fixture, 'native', parent, 'holder' if lead == 'native' else 'contender')
    container = ReopenClient(fixture, 'container', parent, 'holder' if lead == 'container' else 'contender')
    native.expect('ready')
    container.expect('ready')
    require(set(inspect('network', fixture.network)['Containers']) == {container.process},
            'Unexpected bridge peers')

    def restart():
        require(old.poll() is None, 'Original coordinator exited before controlled stop')
        old.terminate()
        require(old.wait(timeout=15) == 0, 'Coordinator did not stop normally')
        expect_ledger_lock(lock, held=False)
        require(native.alive() and container.alive(), 'Hybrid applications did not survive coordinator stop')
        new = fixture.start_coordinator('coordinator-reopened.log')
        require(new.pid != old.pid, 'Coordinator process did not change')
        require(set(inspect('network', fixture.network)['Containers']) == {container.process},
                'Unexpected reopened bridge peers')
        return {'old_pid': old.pid, 'reopened_pid': new.pid,
                'unlocked_between_owners': True}

    holder, contender = (native, container) if lead == 'native' else (container, native)
    report = verify_reopen(fixture.reopen_status, holder, contender, restart,
                           domain=fixture.observe['domain_id'])
    fixture.check_listeners()
    expect_ledger_lock(lock, held=True)
    require((file_identity(ledger), file_identity(lock)) == identities, 'Ledger or lock inode changed')
    fixture.drained(fixture.status())
    for label in ('native', 'container'):
        closed = fixture.status(label)
        fixture.drained(closed)
        require(closed['generation'] == 1 and closed['registration_status'] == 'CLOSED',
                'Expected both registrations closed and drained')
    fixture.server.terminate()
    require(fixture.server.wait(timeout=15) == 0, 'Reopened coordinator did not stop normally')
    expect_ledger_lock(lock, held=False)
    return {**report, 'leader': lead, 'same_ledger_and_lock_files': True,
            'both_generations_closed': True, 'exclusive_owners': True,
            'internal_bridge': True, 'container_mounts_verified': True}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--image', required=True, help='Existing example image built from the same candidate')
    parser.add_argument('--subnet', required=True, help='Unused small RFC1918 IPv4 subnet')
    parser.add_argument('--gateway', required=True, help='Exact private bridge gateway inside that subnet')
    parser.add_argument('--report', required=True, type=Path, help='New caller-owned private evidence file')
    args = parser.parse_args()
    require_native_linux()
    environment('x86_64')
    require(not Path('/.dockerenv').exists() and not Path('/run/.containerenv').exists(),
            'Require a native host process outside a container')
    import pycompute_guard
    require(not Path(pycompute_guard.__file__).resolve().is_relative_to(ROOT),
            'Require the installed same-candidate package')
    subnet, gateway = bridge_values(args.subnet, args.gateway)
    preflight(subnet)
    os.umask(0o077)
    image = inspect('image', args.image)
    require(image['Os'] == 'linux' and image['Architecture'] == 'amd64', 'Unexpected image OS/architecture')
    reports = []
    with args.report.open('x') as evidence:
        for lead in ('native', 'container'):
            parent = Path(tempfile.mkdtemp(prefix='.pcg-hybrid-reopen-', dir=Path.home())).resolve()
            fixture = HybridReopenFixture(parent / 'fixture', image['Id'], subnet, gateway, PORTS)
            with cleanup_on_signal(fixture, parent):
                report = exercise(fixture, parent, lead)
            reports.append({**report, 'owned_resources_absent': True})
        json.dump({'scope': __doc__, 'image_id': image['Id'], 'directions': reports}, evidence, indent=2)
        evidence.write('\n')
    print('Occupied hybrid coordinator reopen witness PASS in both directions (noncertifying).', flush=True)


if __name__ == '__main__':
    main()
