"""Check occupied grant retention across a real coordinator restart in owned Compose.

Only a disposable internal bridge and synthetic enrollment are used. The holder
remains running across a graceful coordinator stop and same-container start.
This measures charge retention, an actual contender denial, exact client
settlement, and same-incarnation progress. It does not invoke operator recovery
or represent a crash, failed containment, resource-bound or reference trial.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import tempfile
import time

if __package__:
    from .shared_deployment_smoke import ComposeSmoke, SLOT_STATUS, environment, require, run
    from .shared_dns_guard_deployment import Client, compose_preflight
    from .shared_dns_hybrid import cleanup_on_signal
else:
    from shared_deployment_smoke import ComposeSmoke, SLOT_STATUS, environment, require, run
    from shared_dns_guard_deployment import Client, compose_preflight
    from shared_dns_hybrid import cleanup_on_signal


def source_command() -> str:
    directory = Path(__file__).parent
    modules = ('shared_compose_reopen_client.py', 'shared_dns_guard_client.py', 'shared_dns_witness.py')
    files = {name: (directory / name).read_text() for name in modules}
    return ('import os, sys; from pathlib import Path; '
            'os.umask(0o077); root=Path("/tmp/guard-witness"); root.mkdir(mode=0o700); '
            f'files={files!r}; [(root / name).write_text(body) for name,body in files.items()]; '
            'os.execv(sys.executable, [sys.executable, "-u", str(root / "shared_compose_reopen_client.py"), '
            '"/enrollment/shared.json", str(root), *sys.argv[1:]])')


class ReopenClient(Client):
    def __init__(self, smoke: ComposeSmoke, label: str, parent: Path, *, role: str):
        self.smoke, self.label, self.native = smoke, label, False
        self.service = f'app-{label}'
        self.root = parent / f'client-{label}'
        self.root.mkdir(mode=0o700)
        self.log = self.root / 'events.jsonl'
        self.index = 0
        self.events = []
        require(smoke.numeric_address is not None, 'Numeric coordinator must be provisioned first')
        self.container = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-reopen-{label}',
                                      self.service, 'python', '-u', '-c', source_command(), role,
                                      smoke.numeric_address, *(['bounded'] if smoke.resource_limits else []))
        smoke.settings(self.container, self.service)


def verify_reopen(status, holder, contender, restart, *, domain: str, readback=None) -> dict:
    """Apply the occupied-restart checks to real guards in a provisioned topology."""
    committed = []

    def snapshot(stage, active, uncertain, *, queued=0, startup=False):
        deadline = time.monotonic() + 20
        fields = status(check=not startup)
        while startup and fields is None and time.monotonic() < deadline:
            time.sleep(.1)
            fields = status(check=False)
        require(fields is not None, 'Missing authenticated aggregate status')
        require(fields['readiness'] == 'READY' and fields['domain_id'] == domain
                and fields['scope'] == 'aggregate' and fields['global_limit'] == 1,
                'Unexpected readiness, domain, scope or budget')
        require((fields['active'], fields['queued'], fields['uncertain']) == (active, queued, uncertain),
                f'Unexpected committed counts at {stage}')
        committed.append({'stage': stage, **{key: fields[key] for key in
                          ('global_limit', 'active', 'queued', 'uncertain')}})

    def lane(label, seq, state, uncertain, reason=None, origin=None):
        fields = status('python', '-c', SLOT_STATUS, f'slot-{label}')
        require(fields is not None and fields['slot_id'] == f'slot-{label}' and fields['generation'] == 1
                and fields['registration_status'] == 'ACTIVE' and fields['uncertain'] == int(uncertain),
                'Unexpected authenticated slot identity or uncertain scope')
        rows = fields['items']
        actual = (rows[0]['lane'], rows[0]['seq'], rows[0]['state'], rows[0]['uncertain'],
                  rows[0]['reason'], rows[0]['origin'])
        require(len(rows) == 1 and actual == (1, seq, state, uncertain, reason, origin),
                f'Unexpected committed lane state for {label}/{seq}: {actual}')
        committed.append({'slot': f'slot-{label}', 'generation': fields['generation'],
                          **{key: rows[0][key] for key in
                             ('lane', 'seq', 'state', 'uncertain', 'reason', 'origin')}})

    holder.signal('original.go')
    original = holder.expect('started', 'original')
    lane(holder.label, 1, 'GRANTED', False)
    snapshot('before_stop', 1, 0)
    if readback:
        readback('before_stop', holder, original)
    restart_evidence = restart()
    require(holder.alive() and contender.alive(), 'App processes did not survive coordinator reopen')
    snapshot('after_reopen', 1, 1, startup=True)
    lane(holder.label, 1, 'GRANTED', True)
    if readback:
        readback('after_reopen', holder, original)

    contender.signal('reject.go')
    require(contender.expect('rejected', 'reject')['no_worker'], 'Uncertain charge allowed contender work')
    lane(contender.label, 1, 'REJECTED', False, 'CAPACITY')
    snapshot('after_contender', 1, 1)
    holder.signal('original.release')
    settled = holder.expect('result', 'original')
    require(settled['exact_ack'] and settled['worker_pid'] == original['worker_pid'],
            'Missing exact original terminal acknowledgement or original worker result')
    lane(holder.label, 1, 'SETTLED', False, 'RETIRED', 'CLIENT')
    snapshot('after_settlement', 0, 0)

    holder.signal('fresh.go')
    fresh = holder.expect('started', 'fresh')
    require(all(fresh[key] == original[key] for key in ('worker_pid', 'worker_start_ticks')),
            'Expected same worker after restart and settlement')
    lane(holder.label, 2, 'GRANTED', False)
    holder.signal('fresh.release')
    holder.expect('result', 'fresh')
    lane(holder.label, 2, 'SETTLED', False, 'RETIRED', 'CLIENT')
    snapshot('after_fresh', 0, 0)
    reaped = {holder.label: [original['worker_pid']], contender.label: []}
    if readback:
        holder.signal('cancelled.go')
        cancelled = holder.expect('started', 'cancelled')
        require(all(cancelled[key] == original[key] for key in ('worker_pid', 'worker_start_ticks')),
                'Cancellation witness did not reuse the enrolled worker')
        contender.signal('contend.go')
        contender.expect('submitted', 'contend')
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            fields = status()
            if fields['queued'] == 1:
                break
            time.sleep(.1)
        else:
            raise RuntimeError('No committed queued contender')
        lane(holder.label, 3, 'GRANTED', False)
        lane(contender.label, 2, 'QUEUED', False)
        snapshot('before_caller_cancel', 1, 0, queued=1)
        holder.signal('cancelled.cancel')
        holder.expect('caller_cancelled', 'cancelled')
        readback('after_caller_cancel', holder, cancelled)
        run('docker', 'exec', contender.container, 'test', '!', '-e', '/tmp/guard-witness/contend.started')
        lane(holder.label, 3, 'GRANTED', False)
        lane(contender.label, 2, 'QUEUED', False)
        snapshot('after_caller_cancel', 1, 0, queued=1)
        holder.signal('cancelled.release')
        holder.expect('retired', 'cancelled')
        competing = contender.expect('started', 'contend')
        lane(holder.label, 3, 'SETTLED', False, 'RETIRED', 'CLIENT')
        lane(contender.label, 2, 'GRANTED', False)
        snapshot('after_contender_grant', 1, 0)
        readback('contender_granted', contender, competing)
        contender.signal('contend.release')
        contender.expect('result', 'contend')
        lane(contender.label, 2, 'SETTLED', False, 'RETIRED', 'CLIENT')
        snapshot('after_both_drained', 0, 0)
        reaped[contender.label] = [competing['worker_pid']]
    for client in (holder, contender):
        client.signal('close')
        closed = client.expect('closed')
        require(closed['reaped_workers'] == reaped[client.label],
                'Unexpected physical worker retirement record')
        client.finish()
    return {'committed': committed, 'clients': {holder.label: holder.events, contender.label: contender.events},
            'restart': restart_evidence}


def exercise(smoke: ComposeSmoke, parent: Path, *, runtime=None) -> dict:
    smoke.provision_numeric()
    smoke.compose('config', '--quiet')
    readback = None
    if runtime is not None:
        from examples.shared_compose.read_limits import check_renderings, engine_limits, inspect_worker

        args = ('--profile', '*', 'config', '--format', 'json')
        default = json.loads(run(*smoke.command(bounded=False), *args, env=smoke.env, capture=True).stdout)
        bounded = json.loads(smoke.output(*args))
        check_renderings(default, bounded)
        readbacks = {}

        def readback(stage, client, started):
            readbacks[stage] = inspect_worker(client.container, started, runtime)

    require(not list((smoke.root / 'state').iterdir()), 'Expected a new empty protected state directory')
    smoke.compose_started = True
    bootstrap = smoke.output('run', '-d', '--no-deps', '--name', f'{smoke.project}-bootstrap', 'bootstrap')
    require(smoke.inspect(bootstrap)['HostConfig']['NetworkMode'] == 'none', 'Bootstrap network must be absent')
    smoke.wait_exit(bootstrap, 'bootstrap')
    run('docker', 'rm', bootstrap)
    smoke.compose('up', '-d', '--no-deps', 'coordinator')
    coordinator = smoke.container('coordinator')
    smoke.settings(coordinator, 'coordinator')
    coordinator_limits = engine_limits(smoke.inspect(coordinator)) if readback else None
    smoke.drained(startup=True)
    require(set(smoke.net()['Containers']) == {coordinator}, 'Unexpected initial network peers')
    old_started_at = smoke.state(coordinator)['StartedAt']
    ledger = smoke.root / 'state' / 'ledger.db'
    old_file = ledger.stat()
    a = ReopenClient(smoke, 'a', parent, role='holder')
    b = ReopenClient(smoke, 'b', parent, role='contender')
    a.expect('ready')
    b.expect('ready')
    container_ids = {smoke.inspect(c)['Id'] for c in (coordinator, a.container, b.container)}
    require(set(smoke.net()['Containers']) == container_ids, 'Unexpected app network peers')

    def restart():
        smoke.compose('stop', 'coordinator', timeout=50)
        smoke.wait_exit(coordinator, 'coordinator before reopen')
        require(a.alive() and b.alive(), 'App containers did not survive coordinator stop')
        smoke.compose('start', 'coordinator')
        require(smoke.container('coordinator') == coordinator, 'Coordinator container unexpectedly replaced')
        smoke.settings(coordinator, 'coordinator')
        if readback:
            require(engine_limits(smoke.inspect(coordinator)) == coordinator_limits,
                    'Coordinator limits changed across restart')
        require(smoke.state(coordinator)['StartedAt'] != old_started_at, 'No distinct coordinator start')
        require(ledger.stat().st_dev == old_file.st_dev and ledger.stat().st_ino == old_file.st_ino,
                'The protected ledger file changed across reopen')
        require(set(smoke.net()['Containers']) == container_ids, 'Unexpected reopened network peers')

    domain = json.loads((smoke.root / 'operator' / 'observe.json').read_text())['domain_id']
    report = verify_reopen(smoke.status, a, b, restart, domain=domain, readback=readback)
    smoke.drained()
    smoke.closed_slots()
    if readback:
        run('docker', 'rm', a.container, b.container)
    smoke.compose('stop', 'coordinator', timeout=50)
    smoke.wait_exit(coordinator, 'coordinator after normal drain')
    result = {'scope': __doc__, 'committed': report['committed'], 'clients': report['clients'],
              'owner_stopped_and_restarted': True, 'same_ledger_file': True,
              'internal_network': True, 'both_generations_closed': True}
    if readback:
        result.update(scope='Static bounded Compose functional witness', runtime=runtime,
                      default_and_opt_in_renderings_verified=True,
                      coordinator_limits=coordinator_limits, live_readbacks=readbacks)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--machine', required=True, choices=('x86_64', 'arm64'))
    parser.add_argument('--wheelhouse', required=True, type=Path)
    parser.add_argument('--report', required=True, type=Path, help='New caller-owned private evidence file')
    args = parser.parse_args()
    os.umask(0o077)
    environment(args.machine)
    compose_preflight()
    parent = Path(tempfile.mkdtemp(prefix='.pcg-compose-reopen-', dir=Path.home())).resolve()
    smoke = ComposeSmoke(parent)
    with cleanup_on_signal(smoke, parent):
        with args.report.open('x') as evidence:
            smoke.build(args.machine, args.wheelhouse)
            json.dump(exercise(smoke, parent), evidence, indent=2)
            evidence.write('\n')
    print('Occupied public guard Compose reopen witness PASS (noncertifying).', flush=True)


if __name__ == '__main__':
    main()
