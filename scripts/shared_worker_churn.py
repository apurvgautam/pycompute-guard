"""Run bounded native, same-project, two-application worker-churn trials."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import hashlib
import http.client
from importlib.metadata import version
import json
import os
from pathlib import Path, PurePosixPath
import platform
import secrets
import signal
import socket
import sqlite3
import subprocess
import sys
import sysconfig
import time

if __package__:
    from .shared_deployed_recovery import CLI, ROOT, Deployment, fixture_parent, interrupted, wait_for, write_new
    from .shared_deployed_recovery_client import publish, reaped_children
    from .shared_deployment_smoke import architecture, require, run
    from .shared_worker_churn_client import new_control_token
    from .shared_worker_churn_process import (
        Group, Identity, group_path, mounted_v2_root, process_group, require_retired_session, stat, subreaper,
    )
else:
    from shared_deployed_recovery import CLI, ROOT, Deployment, fixture_parent, interrupted, wait_for, write_new
    from shared_deployed_recovery_client import publish, reaped_children
    from shared_deployment_smoke import architecture, require, run
    from shared_worker_churn_client import new_control_token
    from shared_worker_churn_process import (
        Group, Identity, group_path, mounted_v2_root, process_group, require_retired_session, stat, subreaper,
    )


CLIENT = Path(__file__).with_name('shared_worker_churn_client.py')
LABELS = (('slot-a', 'app-a'), ('slot-b', 'app-b'))
CASES = (('loss-a', (0,)), ('loss-b', (1,)), ('loss-both', (0, 1)))
LIMIT = 2
EVIDENCE_SCOPE = {'workload': 'trusted-synthetic', 'native_d05_qualifying': False}


def evidence_line(stream, value: dict) -> None:
    if stream is not None:
        print(json.dumps(value, sort_keys=True), file=stream, flush=True)


def read_json(path: Path) -> dict:
    return json.loads(path.read_text())


def new_listener() -> socket.socket:
    listener = socket.socket()
    try:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        return listener
    except BaseException:
        listener.close()
        raise


def request(port: int, token: str, method: str, path: str, *, timeout: float = 3) -> tuple[int, dict]:
    with closing(http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)) as conn:
        conn.request(method, path, headers={'Authorization': f'Bearer {token}'})
        response = conn.getresponse()
        return response.status, json.loads(response.read())


def stopped_snapshot(ledger: Path) -> dict:
    """Read the stopped database without a reader lock on the live service."""
    with closing(sqlite3.connect(ledger.as_uri() + '?mode=ro', uri=True, timeout=3)) as db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        domain = dict(db.execute('SELECT domain_id, global_limit FROM domain').fetchone())
        projects = [dict(row) for row in db.execute('SELECT project_id, cap FROM project')]
        slots = [dict(row) for row in db.execute(
            'SELECT slot_id, project_id, lanes, generation, boot_nonce, status FROM slot ORDER BY slot_id'
        )]
        lanes = [dict(row) for row in db.execute(
            'SELECT slot_id, lane, project_id, generation, seq, state, uncertain, reason, completion_origin '
            'FROM lane ORDER BY slot_id, lane'
        )]
        audits = [dict(row) for row in db.execute(
            'SELECT slot_id, generation, fingerprint, operator_id, evidence_ref, outcome, settled_count '
            'FROM latest_admin_recovery ORDER BY slot_id'
        )]
    require(domain['global_limit'] == LIMIT and projects == [{'project_id': 'project-a', 'cap': LIMIT}],
            'Expected one project and one shared hard cap')
    require([(row['slot_id'], row['lanes']) for row in slots] == [(slot, 1) for slot, _ in LABELS]
            and [(row['slot_id'], row['lane']) for row in lanes] == [(slot, 1) for slot, _ in LABELS],
            'Expected two one-lane enrollments')
    grants = [row for row in lanes if row['state'] == 'GRANTED']
    require(len(grants) <= LIMIT and all(s['project_id'] == 'project-a' == lane['project_id']
            and s['generation'] == lane['generation'] for s, lane in zip(slots, lanes, strict=True)),
            'Committed grants exceeded the project or global budget, or had invalid identity')
    for row in slots:
        nonce = row.pop('boot_nonce')
        row['nonce_sha256'] = hashlib.sha256(nonce.encode()).hexdigest() if nonce else None
    return {'domain_id': domain['domain_id'], 'hard_limit': LIMIT, 'slots': slots, 'lanes': lanes,
            'active': len(grants), 'audits': audits}


def check_budgets(envelope: Group, slots: tuple[Group, Group], allocations: tuple[int, int],
                  headroom: tuple[int, int, int]) -> dict:
    shared, *local = headroom
    max_total = envelope.budget()
    slot_limits = [group.budget() for group in slots]
    require(max_total['current'] + shared + sum(allocations) <= max_total['max']
            and all(limit['current'] + spare + amount <= limit['max']
                    for limit, spare, amount in zip(slot_limits, local, allocations, strict=True)),
            'Allocations and reserved headroom exceed a cgroup memory budget at launch')
    ancestor_limits = []
    for ancestor in PurePosixPath(envelope.name).parents:
        if str(ancestor) == '/':
            break  # The full host v2 root has no memory controller limit file.
        path = group_path(str(ancestor))
        maximum = (path / 'memory.max').read_text().strip()
        require(maximum == 'max' or maximum.isdecimal(), 'Invalid ancestor memory.max')
        if maximum != 'max':
            current = int((path / 'memory.current').read_text())
            require(current + shared + sum(allocations) <= int(maximum),
                    'Allocations and headroom exceed an overlapping ancestor budget')
            ancestor_limits.append({'group': str(ancestor), 'max': int(maximum), 'current': current})
    return {'envelope': max_total, 'slots': slot_limits, 'headroom_bytes': headroom,
            'allocation_bytes': allocations, 'bounded_ancestors': ancestor_limits}


class Application:
    def __init__(self, group: Group, root: Path, shared: Path, memory: int | None, pool: ThreadPoolExecutor,
                 identities: set[tuple[int, int]], *, launcher: Path | None = None):
        self.group, self.root, self.memory, self.pool = group, root, memory, pool
        self.scope = ExitStack()
        self.jobs = []
        self.roles = {}
        self.identities = identities
        self.orphan_observed_ns = None
        root.mkdir(mode=0o700)
        self.token = new_control_token(root)
        settings = root / 'settings.json'
        write_new(settings, {'root': str(root), 'shared': str(shared), 'cgroup': group.name,
                             'memory_budget_bytes': memory})
        with new_listener() as listener:
            self.port = listener.getsockname()[1]
            descriptor = listener.fileno()
            self.proc = group.launch((str(CLIENT), str(settings), str(descriptor)), root / 'uvicorn.log',
                                     pass_fds=(descriptor,), launcher=launcher)
        try:
            self.roles['parent'] = self.identify(self.proc.pid, os.getpid())
            self.ready = self.state_with_claim(False)
        except BaseException:
            self.cleanup()
            raise

    def identify(self, pid: int, parent: int) -> Identity:
        identity = self.scope.enter_context(Identity(pid, self.proc.pid, self.group, parent=parent))
        key = (pid, identity.start)
        require(key not in self.identities, 'A process-start identity was reused by two incarnations or roles')
        self.identities.add(key)
        return identity

    def state_with_claim(self, expected: bool) -> dict:
        def observe():
            try:
                status, state = request(self.port, self.token, 'GET', '/state', timeout=.5)
            except (OSError, http.client.HTTPException):
                return None
            require(status == 200 and state['pid'] == self.proc.pid and state['workers'] == 1,
                    'Wrong Uvicorn worker or local worker budget')
            claims = [{'phase': 'SUBMITTED', 'estimated_bytes': self.memory}] if expected else []
            return state if state['claims'] == claims and state['held_bytes'] == ((self.memory or 0) if expected else 0) else None

        return wait_for(observe, deadline=15)

    def start_work(self, name: str):
        directory = self.root / name
        directory.mkdir(mode=0o700)
        future = self.pool.submit(request, self.port, self.token, 'POST', f'/work/{name}', timeout=82)
        self.jobs.append(directory)

        def observe_entry():
            marker = directory / 'entered.json'
            if marker.exists():
                return read_json(marker)
            if future.done():
                status, _ = future.result()
                raise RuntimeError(f'HTTP work returned {status} before its worker entered')
            return None

        entered = wait_for(observe_entry)
        require(entered['parent'] == self.proc.pid, 'Synthetic work entered under a different parent process')
        if 'worker' not in self.roles:
            self.roles['worker'] = self.identify(entered['pid'], self.proc.pid)
            (tracker_pid,) = self.group.members() - {self.proc.pid, entered['pid']}
            require(b'multiprocessing.resource_tracker' in Path(f'/proc/{tracker_pid}/cmdline').read_bytes(),
                    'Unexpected process in the app cgroup')
            self.roles['tracker'] = self.identify(tracker_pid, self.proc.pid)
        require(self.roles['worker'].pid == entered['pid'], 'One-slot executor unexpectedly changed worker')
        self.processes()
        return directory, future, entered

    def processes(self) -> dict:
        live = {}
        for role, identity in self.roles.items():
            current = identity.live()
            if current is not None:
                live[role] = {**identity.evidence(), 'parent': current.parent}
        require(self.group.members() == {item['pid'] for item in live.values()} and
                self.group.population() == bool(live), 'Fixture cgroup membership changed unexpectedly')
        return live

    def deny_extra_work(self, suffix: str):
        name = f'over-cap-{suffix}'
        directory = self.root / name
        directory.mkdir(mode=0o700)
        self.jobs.append(directory)
        status, _ = request(self.port, self.token, 'POST', f'/work/{name}?immediate=true')
        require(status == 429 and not (directory / 'entered.json').exists(), 'A second local worker entered')

    def finish_work(self, work) -> dict:
        directory, future, entered = work
        (directory / 'release').touch()
        status, result = future.result(timeout=15)
        finished = read_json(directory / 'finished.json')
        require(status == 200 and result == {'pid': entered['pid'], 'value': 49}
                and entered['entered_ns'] < finished['finished_ns'] and
                finished['parent'] == entered['parent'] and finished['pid'] == entered['pid'],
                'Healthy HTTP work did not finish inside its independent worker interval')
        return {'entered': entered, 'finished': finished, 'retired_reservation': self.state_with_claim(False)}

    def crash(self) -> None:
        self.roles['parent'].send(signal.SIGKILL)

    def orphan(self, directory: Path) -> dict:
        require(self.proc.wait(timeout=8) == -signal.SIGKILL, 'Expected abrupt termination of the app')
        survivor = self.processes()
        require(set(survivor) == {'worker', 'tracker'} and
                all(role['parent'] == os.getpid() for role in survivor.values()), 'App children failed to survive and reparent')
        challenge = secrets.token_hex(16)
        publish(directory / 'challenge.json', {'nonce': challenge})
        answer = wait_for(lambda: read_json(directory / 'answered.json')
                          if (directory / 'answered.json').exists() else None)
        require(answer == {'pid': survivor['worker']['pid'], 'parent': os.getpid(), 'nonce': challenge},
                'The identical live worker did not answer after loss of its parent')
        require(self.processes() == survivor, 'Orphan identities changed while answering the challenge')
        self.orphan_observed_ns = time.monotonic_ns()
        return {'survivors': survivor, 'challenge': {key: answer[key] for key in ('pid', 'parent')},
                'observed_ns': self.orphan_observed_ns}

    def retire(self, *, abrupt_work=None) -> dict:
        if abrupt_work is None:
            (self.root / 'close').touch()
            require(self.proc.wait(timeout=18) == 0 and read_json(self.root / 'closed.json')['held_bytes'] == 0,
                    'Graceful Uvicorn shutdown did not confirm Guard closure')
        else:
            directory, _future, _entered = abrupt_work
            survivors = self.processes()
            require(self.orphan_observed_ns is not None and set(survivors) == {'worker', 'tracker'}
                    and all(item['parent'] == os.getpid() for item in survivors.values()),
                    'The challenged worker and tracker must both survive until the retirement barrier')
            release_ns = time.monotonic_ns()
            (directory / 'release').touch()

        def empty():
            return all(identity.exited() for identity in self.roles.values()) and not self.group.population()

        wait_for(empty, deadline=10)
        reaps = {}
        for role, identity in self.roles.items():
            if role == 'parent':
                continue
            try:
                pid, status = os.waitpid(identity.pid, os.WNOHANG)
                require(pid == identity.pid and os.WIFEXITED(status), 'Adopted fixture child did not exit cleanly')
                reaps[role] = os.WEXITSTATUS(status)
            except ChildProcessError:
                require(abrupt_work is None, 'The adopted process was not independently reaped')
        proof = {'cgroup': self.group.retire(self.proc), 'reaped': reaps,
                 'exited': {role: item.evidence() for role, item in self.roles.items()}}
        if abrupt_work is not None:
            finished = read_json(directory / 'finished.json')
            require(reaps == {'worker': 0, 'tracker': 0} and finished['pid'] == self.roles['worker'].pid
                    and finished['parent'] == os.getpid()
                    and _entered['entered_ns'] < self.orphan_observed_ns <= release_ns < finished['finished_ns'],
                    'The held worker or its resource tracker did not retire positively')
            proof['finished'] = finished
        return proof

    def confirm_retired(self, known_children: dict[int, int]) -> None:
        require(set(self.roles) == {'parent', 'worker', 'tracker'} and not self.processes(),
                'A known generation process still lives or was never witnessed')
        require_retired_session(self.proc.pid, known_children)
        self.group.retire(self.proc)

    def cleanup(self) -> None:
        try:
            for directory in self.jobs:
                (directory / 'release').touch()
            (self.root / 'close').touch()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()  # Popen owns this unreaped process.
                self.proc.wait(timeout=3)
            try:
                wait_for(lambda: not self.group.population(), deadline=3)
            except RuntimeError:
                # A failed check may precede role discovery. Only signal
                # members of this exact owned session after the supervisor
                # adopted them. Any unknown member prevents a cleanup pass.
                for pid in self.group.members():
                    current = stat(pid)
                    if current.session == self.proc.pid and current.parent == os.getpid():
                        with Identity(pid, self.proc.pid, self.group, parent=os.getpid()) as item:
                            item.send(signal.SIGKILL)
                wait_for(lambda: not self.group.population(), deadline=4)
            require(not self.group.members(), 'Unexpected remaining fixture cgroup members')
        finally:
            self.scope.close()


class ChurnDeployment(Deployment):
    def __init__(self, parent: Path, group: Group | None, policy: dict):
        root = parent / 'enrollment'
        super().__init__(parent, LABELS, root, root / 'server/config.json',
                         root / 'server/state/ledger.db', 'credential')
        self.group, self.policy = group, policy
        self.launch_number = 0
        self.nonces = {}

    def setup(self):
        with ExitStack() as held:
            ports = [str(held.enter_context(new_listener()).getsockname()[1]) for _ in range(3)]
        run(sys.executable, str(ROOT / 'examples/shared_native/provision.py'),
            '--directory', str(self.root), '--global-slots', str(LIMIT), '--ports', *ports)
        self.config_info = read_json(self.config)
        project, other = self.config_info['projects']
        project['slots'].extend(other['slots'])
        project['cap'] = LIMIT
        project['queue_limit'] = 2
        self.config_info['projects'] = [project]
        for _, label in LABELS:
            path = self.root / label / 'shared.json'
            app = read_json(path)
            app['project_id'] = project['id']
            path.write_text(json.dumps(app))
        self.config_info.update({key: value for key, value in self.policy.items() if key != 'weight'})
        if 'weight' in self.policy:
            project['weight'] = self.policy['weight']
        self.config.write_text(json.dumps(self.config_info))
        run(*CLI, 'bootstrap', '--config', str(self.config))
        return self.start_server()

    def start_server(self):
        self.launch_number += 1
        log = self.parent / f'coordinator-{self.launch_number}.log'
        command = ('-m', 'pycompute_guard', 'coordinator', 'serve', '--config', str(self.config))
        if self.group is not None:
            self.native_server = self.group.launch(command, log)
        else:
            with log.open('xb') as output:
                self.native_server = subprocess.Popen((sys.executable, *command), stdin=subprocess.DEVNULL,
                                                      stdout=output, stderr=output, start_new_session=True)
        participants = {self.native_server.pid}
        require(self.group is None or self.group.members() == participants, 'Coordinator scope has unexpected processes')
        return wait_for(lambda: self.remote('status', startup=True), deadline=25)

    def stop(self):
        super().stop()
        if self.group is not None:
            self.group.release(self.native_server)

    def observe_slot(self, index):
        slot_id = LABELS[index][0]
        view = self.remote('status', slot=slot_id)
        require((view['scope'], view['slot_id'], view['project_id'], view['lanes'], view['next_after'])
                == ('slot', slot_id, 'project-a', 1, None), 'Authenticated slot scope differed')
        (item,) = view['items']
        scope = {key: view[key] for key in ('slot_id', 'project_id', 'generation')}
        reg = {**scope, 'status': view['registration_status'], 'lanes': view['lanes'],
               'nonce_sha256': self.nonces.get(slot_id)}
        row = {**scope, **{key: item[key] for key in ('lane', 'seq', 'state', 'reason')},
               'completion_origin': item['origin'], 'uncertain': int(item['uncertain'])}
        return reg, row

    def observe(self):
        aggregate = self.remote('status')
        require((aggregate['scope'], aggregate['global_limit'], aggregate['readiness'])
                == ('aggregate', LIMIT, 'READY'), 'Wrong live shared budget or coordinator readiness')
        slots, lanes = zip(*(self.observe_slot(index) for index in range(2)), strict=True)
        active = sum(row['state'] == 'GRANTED' for row in lanes)
        require(active == aggregate['active'] <= LIMIT and
                sum(row['state'] == 'QUEUED' for row in lanes) == aggregate['queued'] and
                sum(row['uncertain'] for row in lanes) == aggregate['uncertain'],
                'Aggregate and slot observations disagreed on shared occupancy')
        return {'domain_id': aggregate['domain_id'], 'hard_limit': LIMIT,
                'slots': list(slots), 'lanes': list(lanes), 'active': active}

    def read_stopped(self):
        # The coordinator uses a rollback journal and busy_timeout=0.
        # A concurrent raw reader can fail the writer closed at commit.
        require(self.native_server.poll() == 0, 'The coordinator must be stopped before raw ledger reads')
        return stopped_snapshot(self.ledger)

    def cleanup(self):
        if self.native_server is not None:
            if self.native_server.poll() is None:
                self.native_server.terminate()
                try:
                    self.native_server.wait(timeout=7)
                except subprocess.TimeoutExpired:
                    self.native_server.kill()
                    self.native_server.wait(timeout=3)
            if self.group is not None and self.group.owner is self.native_server:
                self.group.release(self.native_server)


def expect_row(observation: dict, index: int, generation: int, registration: str,
               state: str, sequence: int, *, uncertain: int = 0, origin: str | None = None,
               reason: str | None = None) -> dict:
    slot, lane = observation['slots'][index], observation['lanes'][index]
    require((slot['generation'], slot['status']) == (generation, registration)
            and (lane['state'], lane['seq'], lane['uncertain'], lane['completion_origin'], lane['reason'])
            == (state, sequence, uncertain, origin, reason),
            f'Unexpected durable registration or lane for {slot["slot_id"]}')
    return lane


def stale_fence(deployment, index, generation):
    slot = LABELS[index][0]
    deployment.remote('fence', slot=slot, generation=generation, expected_error='STALE')


def recover(deployment, index, charged, retirement, event, confirm_retired):
    slot = LABELS[index][0]
    domain = deployment.config_info['domain_id']
    old = {'slot_id': slot, 'generation': 1, 'charged': charged}
    proof = {'domain_id': domain, **old, **EVIDENCE_SCOPE, 'retirement': retirement}
    digest = hashlib.sha256(write_new(deployment.parent / f'{slot}-retirement.json', proof)).hexdigest()
    recovery = {**old, 'evidence_ref': f'trusted-synthetic:{digest}'}
    request_file = f'{slot}-recover.json'
    wrong_file = f'{slot}-wrong.json'
    write_new(deployment.root / 'operator' / wrong_file, {**recovery, 'charged': []})
    confirm_retired()
    refusal = deployment.remote('recover', request=wrong_file, expected_error='CONFLICT')
    event('inexact-recovery-refused', slot=slot, error=refusal)
    confirm_retired()
    write_new(deployment.root / 'operator' / request_file, recovery)
    receipt = deployment.remote('recover', request=request_file)
    require((receipt['slot_id'], receipt['generation'], receipt['status'], receipt['settled_count'])
            == (slot, 1, 'CLOSED', len(charged)), 'Incorrect exact recovery receipt')
    confirm_retired()
    require(deployment.remote('recover', request=request_file) == receipt, 'Exact recovery replay differed')
    return request_file, recovery, receipt


def confirm_audits(final: dict, recovered: dict):
    expected = []
    for index, (_, request, _) in sorted(recovered.items()):
        fingerprint = hashlib.sha256(json.dumps(
            {'domain_id': final['domain_id'], **request, 'operator_id': 'operator'},
            sort_keys=True, separators=(',', ':'),
        ).encode()).hexdigest()
        expected.append({'slot_id': LABELS[index][0], 'generation': 1, 'operator_id': 'operator',
                         'evidence_ref': request['evidence_ref'], 'fingerprint': fingerprint,
                         'outcome': 'CLOSED', 'settled_count': 1})
    require(final['audits'] == expected, 'Durable operator reconciliation audit differed')


def trial(deployment, groups, memory, victims, seen, event, barrier, *, launcher=None):
    with ExitStack() as cleanup:
        pool = cleanup.enter_context(ThreadPoolExecutor(max_workers=4))
        cleanup.callback(deployment.cleanup)
        ready = deployment.setup()

        def ledger(stage):
            committed = deployment.observe()
            event(stage, ledger=committed)
            return committed

        start = ledger('initial')
        require(ready['domain_id'] == start['domain_id'] and start['active'] == 0,
                'Expected fresh fixture ownership')
        nonce_set = set()

        def launch(index, generation):
            label, folder = LABELS[index]
            slot, _ = deployment.observe_slot(index)
            previous = 'NEVER' if generation == 1 else 'CLOSED'
            require(slot['status'] == previous and slot['generation'] == generation - 1,
                    'Ledger has not confirmed retirement of the previous incarnation')
            app = Application(groups[index], deployment.parent / f'{label}-{generation}',
                              deployment.root / folder / 'shared.json', memory[index], pool, seen, launcher=launcher)
            cleanup.callback(app.cleanup)
            next_slot, _ = deployment.observe_slot(index)
            registration = app.ready['registration']
            nonce = registration['nonce_sha256']
            require(next_slot['status'] == 'ACTIVE' and next_slot['generation'] == generation
                    and nonce and nonce not in nonce_set
                    and all(registration[key] == next_slot[key] for key in ('slot_id', 'project_id', 'lanes', 'generation')),
                    'Coordinator and application enrollment identities diverged or collided')
            nonce_set.add(nonce)
            deployment.nonces[label] = nonce
            return app

        apps = [launch(i, 1) for i in range(2)]
        work = [app.start_work('original') for app in apps]
        reservations = [app.state_with_claim(True) for app in apps]
        for app in apps:
            app.deny_extra_work('old')
        first = ledger('both-granted')
        require(first['active'] == LIMIT, 'Concurrent worker execution did not fill the shared budget')
        for index in range(2):
            expect_row(first, index, 1, 'ACTIVE', 'GRANTED', 1)
        event('original-intervals', entries=[item[2] for item in work], reservations=reservations,
              processes=[app.processes() for app in apps])
        barrier('both-granted')

        # Schedule both losses before waiting for either when the chosen case
        # kills both API parents. Their descendants stay live behind barriers.
        for index in victims:
            apps[index].crash()
        for index in victims:
            directory, client, _ = work[index]
            event('positive-orphan', slot=LABELS[index][0], **apps[index].orphan(directory))
            require(groups[index].owner is apps[index].proc and groups[index].population(),
                    'Unproven old generation was made available for relaunch')
            try:
                client.result(timeout=4)
            except (ConnectionError, http.client.RemoteDisconnected):
                pass
            else:
                raise RuntimeError('The killed API returned a successful or rejected HTTP result')
        lost = ledger('retained-after-loss')
        require(lost['slots'] == first['slots'] and lost['lanes'] == first['lanes'],
                'Lost parent released or changed a durable charge')

        charged = {}
        for index in victims:
            slot = LABELS[index][0]
            fence = deployment.remote('fence', slot=slot, generation=1)
            require((fence['slot_id'], fence['generation'], fence['status']) == (slot, 1, 'FENCED'),
                    'Wrong operator fence receipt')
            event('fence-receipt', slot=slot, receipt=fence)
            current = ledger('fenced')
            row = expect_row(current, index, 1, 'FENCED', 'GRANTED', 1, uncertain=1)
            charged[index] = [{key: row[key] for key in ('lane', 'seq')}]
            require(current['active'] == LIMIT and groups[index].population(), 'Fencing released a live charge')

        peers = sorted(set(range(2)) - set(victims))
        for index in peers:
            event('healthy-settled-during-loss', slot=LABELS[index][0], **apps[index].finish_work(work[index]))
            after_peer = ledger('healthy-peer-settled')
            expect_row(after_peer, index, 1, 'ACTIVE', 'SETTLED', 1, origin='CLIENT', reason='RETIRED')
            for victim in victims:
                expect_row(after_peer, victim, 1, 'FENCED', 'GRANTED', 1, uncertain=1)
            barrier('healthy-peer-settled')
            work[index] = apps[index].start_work('peer-reused')
            event('healthy-peer-reentered', slot=LABELS[index][0], entered=work[index][2],
                  reservation=apps[index].state_with_claim(True))
            active = ledger('peer-reentered-with-old-charge')
            require(active['active'] == LIMIT, 'Peer reentry changed the unresolved charge')
            expect_row(active, index, 1, 'ACTIVE', 'GRANTED', 2)

        fenced = deployment.observe()
        deployment.stop()
        durable = deployment.read_stopped()
        require(not durable['audits'] and {key: durable[key] for key in fenced} == fenced,
                'Stopped ledger differed from live charged and registration identities')
        event('stopped-ledger-before-reopen', ledger=durable)
        deployment.start_server()
        reopened = ledger('coordinator-reopened')
        expected_reopen = {**fenced, 'lanes': [{**row, 'uncertain': 1} for row in fenced['lanes']]}
        require(reopened == expected_reopen, 'Coordinator reopen changed the retained grant identities or charges')
        barrier('coordinator-reopened')
        for index in peers:
            event('healthy-settled-after-reopen', slot=LABELS[index][0], **apps[index].finish_work(work[index]))
            after_peer = ledger('healthy-peer-settled-after-reopen')
            expect_row(after_peer, index, 1, 'ACTIVE', 'SETTLED', 2, origin='CLIENT', reason='RETIRED')
            for victim in victims:
                expect_row(after_peer, victim, 1, 'FENCED', 'GRANTED', 1, uncertain=1)

        recovered = {}
        for index in victims:
            app = apps[index]

            def confirm_retired():
                coordinator = deployment.native_server
                require(coordinator.poll() is None, 'Coordinator quit before the retirement check')
                known_children = {coordinator.pid: stat(coordinator.pid).start}
                for other in apps:
                    if other is not app:
                        known_children.update({item['pid']: item['start_ticks'] for item in other.processes().values()})
                app.confirm_retired(known_children)

            retirement = app.retire(abrupt_work=work[index])
            confirm_retired()
            event('synthetic-retirement', slot=LABELS[index][0], **EVIDENCE_SCOPE, **retirement)
            before_recover = ledger('still-charged-after-proof')
            expect_row(before_recover, index, 1, 'FENCED', 'GRANTED', 1, uncertain=1)
            recovered[index] = recover(deployment, index, charged[index], retirement, event, confirm_retired)
            _, recovery_request, receipt = recovered[index]
            event('recovery-receipt', slot=LABELS[index][0], request=recovery_request, receipt=receipt)
            closed = ledger('admin-closed')
            expect_row(closed, index, 1, 'CLOSED', 'SETTLED', 1, origin='ADMIN', reason='GENERATION_TERMINATED')
            groups[index].release(app.proc)

        for index in peers:
            app = apps[index]
            event('graceful-retirement', slot=LABELS[index][0], **app.retire())
            closed = ledger('graceful-closed')
            expect_row(closed, index, 1, 'CLOSED', 'SETTLED', 2, origin='CLIENT', reason='RETIRED')
            groups[index].release(app.proc)

        replacements = [launch(i, 2) for i in range(2)]
        second_work = [app.start_work('replacement') for app in replacements]
        event('replacement-intervals', entries=[item[2] for item in second_work],
              reservations=[app.state_with_claim(True) for app in replacements],
              processes=[app.processes() for app in replacements])
        before_stale = ledger('fresh-grants')
        for index in range(2):
            expect_row(before_stale, index, 2, 'ACTIVE', 'GRANTED', 1)
        for index, (request_file, _, _) in recovered.items():
            stale_fence(deployment, index, 1)
            deployment.remote('recover', request=request_file, expected_error='STALE')
        require(ledger('stale-replay-refused') == before_stale, 'Old operator commands changed a replacement charge')
        for index, app in enumerate(replacements):
            event('replacement-settled', slot=LABELS[index][0], **app.finish_work(second_work[index]))
            event('replacement-retired', slot=LABELS[index][0], **app.retire())
            groups[index].release(app.proc)
        drained = deployment.observe()
        deployment.stop()
        final = deployment.read_stopped()
        require({key: final[key] for key in drained} == drained,
                'Stopped ledger differed from the final live observations')
        event('final', ledger=final)
        for index in range(2):
            expect_row(final, index, 2, 'CLOSED', 'SETTLED', 1, origin='CLIENT', reason='RETIRED')
        confirm_audits(final, recovered)
    return final


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--envelope', required=True, help='Logical cgroup-v2 path of the bounded common envelope')
    parser.add_argument('--slots', nargs=2, required=True, metavar=('SLOT_A', 'SLOT_B'),
                        help='Two empty, preprovisioned leaf cgroups inside the envelope')
    parser.add_argument('--coordinator-cgroup', help='A separate preprovisioned leaf in the envelope')
    parser.add_argument('--budgets-mib', nargs=2, type=int, required=True, metavar=('A', 'B'),
                        help='Fixed per-slot allocation before Guard admission')
    parser.add_argument('--headroom-mib', nargs=3, type=int, required=True, metavar=('SHARED', 'A', 'B'),
                        help='Headroom for baseline memory and other activity at each scope')
    parser.add_argument('--memory-policy-off', action='store_true',
                        help='Run the one-project control with estimated admission disabled')
    parser.add_argument('--coordinator-policy', type=Path,
                        help='Optional fixture JSON containing weighted_policy, weight and pressure')
    parser.add_argument('--gate-directory', type=Path,
                        help='Optional private directory for an external pressure driver to release trial barriers')
    parser.add_argument('--app-launcher', type=Path,
                        help='Optional operator executable that execs the supplied Python application command')
    parser.add_argument('--report', required=True, type=Path, help='New private JSONL evidence file')
    parser.add_argument('--trials', type=int, choices=range(10, 31), default=10)
    parser.add_argument('--machine', choices=('x86_64', 'arm64'), default='x86_64',
                        help='arm64 is exploratory')
    args = parser.parse_args()
    require(all(0 < item < 2**33 for item in (*args.budgets_mib, *args.headroom_mib)),
            'Supply positive representable allocation and headroom')
    return args


def validate_groups(args, policy):
    envelope = PurePosixPath(args.envelope)
    participants = (*args.slots, *((args.coordinator_cgroup,) if args.coordinator_cgroup else ()))
    names = [PurePosixPath(name) for name in participants]
    require(len(set(names)) == len(names) and all(name.parent == envelope for name in names),
            'Fixture cgroups must be disjoint sibling leaves within the common envelope')
    if 'pressure' in policy:
        configured = policy['pressure']
        require(args.coordinator_cgroup is not None and configured['envelope'] == args.envelope
                and set(participants) <= set(configured['participant_groups']),
                'Pressure configuration must enumerate the actual coordinator and app cgroups')


def main():
    args = arguments()
    require(sys.platform == 'linux' and os.geteuid() != 0 and hasattr(os, 'pidfd_open') and
            hasattr(signal, 'pidfd_send_signal'), 'Native unprivileged Linux with pidfds is required')
    require(sys.implementation.name == 'cpython' and sys.version_info[:2] == (3, 12)
            and not sysconfig.get_config_var('Py_GIL_DISABLED')
            and architecture(platform.machine()) == args.machine, 'Unexpected Python, GIL or machine profile')
    os.umask(0o077)
    mounted_v2_root()
    subreaper()
    policy = read_json(args.coordinator_policy) if args.coordinator_policy else {}
    require(type(policy) is dict and set(policy) <= {'weighted_policy', 'weight', 'pressure'},
            'Unexpected native fixture policy field')
    validate_groups(args, policy)
    launcher = args.app_launcher
    if launcher is not None:
        require(launcher.is_absolute() and launcher.is_file() and os.access(launcher, os.X_OK),
                'Use an absolute path to an executable app launcher')
    control = args.gate_directory
    if control is not None:
        info = control.stat(follow_symlinks=False)
        require(control.is_absolute() and control.resolve() == control and control.is_dir() and
                info.st_uid == os.geteuid() and info.st_mode & 0o077 == 0 and not any(control.iterdir()),
                'Use a new private gate directory for this fixture')

    allocations = tuple(item * 2**20 for item in args.budgets_mib)
    headroom = tuple(item * 2**20 for item in args.headroom_mib)
    memory = (None, None) if args.memory_policy_off else allocations
    seen = set()
    signal.signal(signal.SIGINT, interrupted)
    signal.signal(signal.SIGTERM, interrupted)
    with ExitStack() as stack:
        envelope = stack.enter_context(Group(args.envelope, exclusive=False))
        groups = tuple(stack.enter_context(Group(name)) for name in args.slots)
        coordinator_group = stack.enter_context(Group(args.coordinator_cgroup)) if args.coordinator_cgroup else None
        report = stack.enter_context(args.report.open('x'))
        evidence_line(report, {
            'event': 'fixture', **EVIDENCE_SCOPE, 'machine': args.machine,
            'exploratory_architecture': args.machine != 'x86_64', 'custom_app_launcher': launcher is not None,
            'kernel': platform.release(), 'python': sys.version, 'uid': os.geteuid(),
            'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
            'dependencies': {name: version(name) for name in ('pycompute-guard', 'fastapi', 'uvicorn', 'httpx')},
            'supervisor_cgroup': process_group('self'),
            'trials': args.trials, 'memory_policy': not args.memory_policy_off,
            'coordinator_policy': policy, 'slot_groups': args.slots, 'coordinator_group': args.coordinator_cgroup,
        })
        for index in range(1, args.trials + 1):
            case, victims = CASES[(index - 1) % len(CASES)]

            def event(stage, **fields):
                evidence_line(report, {'event': stage, 'trial': index, 'case': case,
                                       'time_ns': time.monotonic_ns(), **fields})

            def barrier(stage):
                if control is not None:
                    marker = control / f'trial-{index:02d}-{stage}.continue'
                    event('external-barrier', stage=stage, continue_file=marker.name)
                    wait_for(marker.is_file, deadline=18)

            event('preflight', budgets=check_budgets(envelope, groups, allocations, headroom))
            with fixture_parent() as parent:
                try:
                    trial(ChurnDeployment(parent, coordinator_group, policy), groups, memory,
                          victims, seen, event, barrier, launcher=launcher)
                finally:
                    require(reaped_children(5), 'The supervisor still owns unreaped fixture children')
            event('synthetic-pass', **EVIDENCE_SCOPE, unique_process_starts=len(seen))
    print(f'{args.trials} trusted synthetic worker churn trials passed on {args.machine}. '
          'Native D-05 qualification requires independent containment evidence.', flush=True)


if __name__ == '__main__':
    main()
