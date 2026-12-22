"""Offline D-07 rehearsal. Run with --example or one private synthetic .json path.

The example defines one closed trace, including a fixed process census,
one queue schedule, one attempt per client settlement and a single normal cleanup.
Only the increasing millisecond clock and anonymous integer identifiers
can vary. Each identity has one alias throughout, distinct even across
categories. No arbitrary strings, raw IDs, logs or credential fields.

This checks internal consistency. Observation completeness, source,
authentication, physical containment, authority and custody are supplied
assumptions. No live inputs, polling, recovery or disposal operations.
A rejected trace leaves retirement and disposition unresolved.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat
import sys


MAX_BYTES = 128 * 1024
SCHEMA = 'pcg-kubernetes-synthetic-v1'


class Rejected(ValueError):
    """Static reason codes only. Never echo input in a review report."""


@dataclass(frozen=True)
class Alias:
    name: str


def _pod(name):
    return {field: Alias(f'{name}/{field}') for field in (
        'pod_uid', 'sandbox', 'container', 'pid_namespace', 'cgroup_path', 'cgroup_inode',
    )}


def _process(name):
    return {field: Alias(f'{name}/{field}') for field in ('pid', 'ns_pid', 'start_ticks', 'pidfd')}


def _lane(slot, generation, seq, state='GRANTED', *, registration='ACTIVE',
          uncertain=False, reason=None, origin=None, wait_ms=0):
    return dict(domain=Alias('domain'), slot=slot, generation=generation,
                boot_nonce=Alias(f'{slot}{generation}/nonce'), lane=1, seq=seq,
                registration=registration, state=state, uncertain=uncertain,
                reason=reason, origin=origin, wait_ms=wait_ms)


def _lane_identity(row):
    return {key: row[key] for key in ('domain', 'slot', 'generation', 'boot_nonce', 'lane', 'seq')}


def _scenario():
    """Order and equality constraints for a fresh domain with G=1."""
    events, deadlines = [], []
    run = Alias('run')
    storage = {key: Alias(key) for key in (
        'volume', 'file', 'loop', 'device', 'filesystem', 'mount', 'export', 'pv', 'pvc',
    )}
    ledger = dict(**storage, domain=Alias('domain'), seal=Alias('seal'),
                  database=Alias('database'), lock_inode=Alias('lock_inode'))
    node = dict(boot=Alias('boot'), node=Alias('node'), restart_count=0)
    service = dict(service=Alias('service'), cluster_ip=Alias('ip'), tls='verified')
    resources = dict(cpu_m=1000, memory_bytes=402653184, request_m=250, request_bytes=201326592)

    def emit(event, **fields):
        events.append(dict(event=event, run=run, **fields))
        return len(events) - 1

    def within(start, milliseconds):
        deadlines.append((start, len(events) - 1, milliseconds))

    def census(name):
        # No other processes in this particular workload subtree.
        roles = ['main'] if name.startswith('server') else ['parent', 'tracker', 'worker']
        if name == 'a2':
            roles = ['supervisor', *roles]
        return {role: _process(name + '/' + role) for role in roles}

    def retire(name):
        pod, processes = _pod(name), census(name)
        emit('watch_armed', pod=pod, recursive=True, populated=1, node=node)
        start = emit('terminate', pod=pod, grace_ms=40000)
        emit('processes_exited', pod=pod, pidfd_exits=processes, complete_census=True,
             migrations=0, restarts=0, escapes=0, unexpected_exec=0,
             supervisor_reaped=['parent', 'tracker', 'worker'] if name == 'a2' else [])
        emit('recursive_empty', pod=pod, populated=0, observer='node', before_removal=True)
        emit('sandbox_retired', pod=pod, cgroup_removed=True, history='continuous')
        within(start, 40000)

    def owner(name):
        pod = _pod(name)
        emit('serve_existing', pod=pod, node=node, ledger=ledger, consumers=[pod],
             owner=census(name), lock='contended', second_consumer='denied',
             endpoints=[pod], origin=service, declared=resources, admitted=resources,
             quota_us=100000, period_us=100000, memory_max=402653184)

    def unmount(name):
        emit('unmounted', pod=_pod(name), node=node, ledger=ledger, consumers=[],
             endpoints=[], users=0, lock='acquired_then_released')

    def registered(slot, generation):
        initial = _lane(slot, generation, 0, 'INITIAL', wait_ms=None)
        emit('registered', pod=_pod(f'{slot.lower()}{generation}'), authenticated=True, committed=initial)

    def status(a=None, *, queued=None):
        emit('status', authenticated=True, domain=Alias('domain'), readiness='READY',
             global_limit=1, active=int(a is not None), queued=int(queued is not None),
             uncertain=int(a is not None and a['uncertain']), holder=a, peer=queued)

    def worker(name, job, challenge, *, orphan=False):
        processes = census(name)
        limits = dict(affinity=[0, 1], quota_us=100000, period_us=100000, memory_max=402653184)
        sample = dict(process=processes['worker'], parent=processes['supervisor' if orphan else 'parent'],
                      pod=_pod(name), job=Alias(job), challenge=Alias(challenge), **limits)
        emit('worker', node=node, declared=resources, admitted=resources,
             issued=Alias(challenge), expected_checksum=Alias(job + '/checksum'),
             observer=dict(**sample, pidfd_live=True, cpuset=[0, 1], oom=0, pressure=False,
                           visible_ancestors='no_tighter_limit', outer_ancestors='unknown'),
             report=dict(**sample, checksum=Alias(job + '/checksum'), quota_applicability='unknown'))

    def acquire(name, job, row):
        request = dict(_lane_identity(row), wait_ms=row['wait_ms'])
        return emit('acquire', pod=_pod(name), job=job, request=request)

    def refusal(a, seq):
        generation = a['generation']
        name = f'b{generation}'
        rejected = _lane('B', generation, seq, 'REJECTED', reason='CAPACITY')
        marker = Alias(f'{name}/refusal-{seq}')
        status(a)
        acquire(name, marker, rejected)
        emit('refused', pod=_pod(name), job=marker, authenticated=True, reply=rejected,
             committed=rejected, error='OverloadedError', job_entries=0)
        status(a)
        return marker

    def settled(slot, generation, seq, job, wait_ms=0):
        row = _lane(slot, generation, seq, 'SETTLED', reason='RETIRED', origin='CLIENT', wait_ms=wait_ms)
        request = dict(_lane_identity(row), operation='COMPLETE', reason=row['reason'])
        emit('client_retired', worker=census(f'{slot.lower()}{generation}')['worker'],
             job=Alias(job), checksum=Alias(job + '/checksum'), results=1, joined=True,
             attempts=1, replies=1, authenticated=True, request=request, ack=row, committed=row)

    def close(name, refusals):
        emit('closed', pod=_pod(name), slot=name[0].upper(), generation=int(name[1:]),
             boot_nonce=Alias(name.upper() + '/nonce'), registration='CLOSED', census=census(name),
             rejected_jobs=refusals, rejected_entries_through_close=0)
        retire(name)

    setup = emit('baseline', node=node, inventory=Alias('baseline'), storage=storage,
                 export_empty=True, usable_mib=256, audit='continuous')
    boot = _pod('bootstrap')
    emit('bootstrap', node=node, pod=boot, consumers=[boot], ledger=ledger, lock='held')
    emit('bootstrap_exited', pod=boot, exit_code=0, sandbox_retired=True)
    unmount('bootstrap')

    # Contention and cancellation. An idle worker may outlive its task.
    trial = len(events)
    owner('server1')
    within(setup, 900000)
    status()
    registered('A', 1)
    registered('B', 1)
    a = _lane('A', 1, 1)
    b = _lane('B', 1, 1, 'QUEUED', wait_ms=30000)
    promoted_job = 'promoted'
    held = emit('hold', pod=_pod('a1'), charge=a, job=Alias('cancel'))
    worker('a1', 'cancel', 'before_cancel')
    waiting = acquire('b1', Alias(promoted_job), b)
    emit('queued', pod=_pod('b1'), job=Alias(promoted_job), committed=b, job_entries=0)
    status(a, queued=b)
    emit('caller_cancelled', charge=a, task='blocked', peer_entries=0)
    worker('a1', 'cancel', 'after_cancel')
    status(a, queued=b)
    emit('work_released', pod=_pod('a1'), charge=a, job=Alias('cancel'))
    settled('A', 1, 1, 'cancel')
    within(held, 90000)
    status(dict(b, state='GRANTED'))
    within(waiting, b['wait_ms'])
    worker('b1', promoted_job, 'promotion')
    settled('B', 1, 1, promoted_job, wait_ms=b['wait_ms'])
    status()

    # Replacement cannot start until unmount and independent lock release.
    a = _lane('A', 1, 2)
    held = emit('hold', pod=_pod('a1'), charge=a, job=Alias('reopen'))
    status(a)
    worker('a1', 'reopen', 'before_reopen')
    retire('server1')
    unmount('server1')
    owner('server2')
    uncertain = dict(a, uncertain=True)
    status(uncertain)
    worker('a1', 'reopen', 'after_reopen')
    first = refusal(uncertain, 2)
    emit('work_released', pod=_pod('a1'), charge=uncertain, job=Alias('reopen'))
    settled('A', 1, 2, 'reopen')
    within(held, 90000)
    status()
    status(_lane('A', 1, 3))
    worker('a1', 'fresh', 'after_settlement')
    settled('A', 1, 3, 'fresh')
    status()
    close('a1', [])
    close('b1', [first])

    # New registrations reset both sequences. Entry remains closed through
    # retirement, the final denial and the independent operator observation.
    registered('A', 2)
    registered('B', 2)
    a = _lane('A', 2, 1)
    held = emit('hold', pod=_pod('a2'), charge=a, job=Alias('loss'), processes=census('a2'))
    status(a)
    worker('a2', 'loss', 'before_exit')
    closed = dict(create='denied', exec_get='denied', exec_post='denied', other_entry='denied',
                  streams=0, inflight_creates=0, audit='continuous', recovery_requests=0)
    emit('entry_closed', **closed)
    emit('parent_exited', pod=_pod('a2'), process=census('a2')['parent'], completions=0)
    worker('a2', 'loss', 'orphan', orphan=True)
    orphan = refusal(a, 1)
    fenced = dict(a, registration='FENCED', uncertain=True)
    emit('fenced', authenticated=True, prior=a, committed=fenced, **closed)
    status(fenced)
    emit('retirement_withheld', charge=fenced, **closed)
    worker('a2', 'loss', 'before_termination', orphan=True)
    before = refusal(fenced, 2)
    emit('entry_rechecked', **closed)
    retire('a2')
    within(held, 90000)
    after = refusal(fenced, 3)
    emit('retirement_archived', pod=_pod('a2'), evidence=Alias('retirement'), charge=fenced, **closed)
    emit('independent_review', authorization='observed', evidence=Alias('retirement'),
         authenticated=True, all_pages=[fenced], charged=[dict(lane=1, seq=1)], **closed)
    terminal = dict(fenced, registration='CLOSED', state='SETTLED', uncertain=False,
                    origin='ADMIN', reason='GENERATION_TERMINATED')
    emit('recovery_observed', evidence=Alias('retirement'), settled_count=1, committed=terminal,
         authenticated=True, entry='closed', recovery_requests=1)
    status()
    status(_lane('B', 2, 4))
    worker('b2', 'progress', 'b_progress')
    settled('B', 2, 4, 'progress')
    status()
    emit('new_incarnation_permitted', pod=_pod('a3'), slot='A', generation=3)
    registered('A', 3)
    status(_lane('A', 3, 1))
    worker('a3', 'resumed', 'a_progress')
    settled('A', 3, 1, 'resumed')
    status()
    close('a3', [])
    close('b2', [orphan, before, after])

    cleanup = emit('quiescent', active=0, queued=0, uncertain=0, registrations=['CLOSED', 'CLOSED'])
    within(trial, 1200000)
    retire('server2')
    unmount('server2')
    emit('released', node=node, storage=storage, retained_pv='handled', volume_users=0,
         participants_reaped=True, owned_only=True)
    emit('filesystem_unmounted', storage=storage, node=node)
    emit('loop_detached', storage=storage, node=node)
    emit('backing_removed', file=storage['file'], node=node)
    emit('reconciled', inventory=Alias('baseline'), clusters=0, volumes=0, networks=0,
         images=0, processes=0, devices=0, credentials=0, audit='continuous',
         evidence='operator_custody', unexpected_changes=0)
    within(cleanup, 300000)
    return dict(schema=SCHEMA, run=run, events=events), deadlines


def example() -> dict:
    pattern, _ = _scenario()
    aliases = {}
    for index, event in enumerate(pattern['events']):
        event['at_ms'] = index * 100

    def assign(alias):
        return aliases.setdefault(alias, len(aliases) + 1)

    return json.loads(json.dumps(pattern, default=assign))


def check(document: dict) -> None:
    pattern, deadlines = _scenario()
    aliases = {}

    def compare(expected, actual):
        if actual == 'unreadable':
            raise Rejected('unreadable')
        if isinstance(expected, Alias):
            if type(actual) is not int or not 1 <= actual <= 2**31 - 1:
                raise Rejected('identity')
            if aliases.setdefault(expected, actual) != actual:
                raise Rejected('identity')
        elif type(expected) is not type(actual):
            raise Rejected('type')
        elif isinstance(expected, dict):
            if expected.keys() - actual.keys():
                raise Rejected('missing')
            if actual.keys() - expected.keys():
                raise Rejected('unexpected')
            for key, value in expected.items():
                compare(value, actual[key])
        elif isinstance(expected, list):
            if len(actual) != len(expected):
                raise Rejected('length')
            for left, right in zip(expected, actual):
                compare(left, right)
        elif expected != actual:
            raise Rejected('contradiction')

    if type(document) is not dict or type(document.get('events')) is not list:
        raise Rejected('missing')
    events = document['events']
    if len(events) != len(pattern['events']):
        raise Rejected('length')
    previous = -1
    for expected, event in zip(pattern['events'], events):
        if type(event) is not dict or event.get('event') != expected['event']:
            raise Rejected('order')
        at = event.get('at_ms')
        if type(at) is not int or not previous < at <= 2**31 - 1:
            raise Rejected('clock')
        previous = expected['at_ms'] = at
    compare(pattern, document)
    if len(set(aliases.values())) != len(aliases):
        raise Rejected('reused_identity')
    for first, last, budget in deadlines:
        if events[last]['at_ms'] - events[first]['at_ms'] >= budget:
            raise Rejected('deadline')


def _unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise Rejected('duplicate_key')
    return obj


def read(path: Path) -> dict:
    """The operator supplies a trusted private parent. Pin the file itself."""
    if path.suffix != '.json' or not hasattr(os, 'O_NOFOLLOW') or not hasattr(os, 'O_NONBLOCK'):
        raise Rejected('file')
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or not 0 < before.st_size <= MAX_BYTES:
        raise Rejected('file')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        if not os.path.samestat(before, os.fstat(fd)):
            raise Rejected('file')
        raw = stream.read(MAX_BYTES + 1)
        after = os.fstat(fd)
        if (len(raw) != before.st_size or after.st_size != before.st_size
                or after.st_ctime_ns != before.st_ctime_ns or not os.path.samestat(after, path.lstat())):
            raise Rejected('file')
    return json.loads(raw.decode('utf-8'), object_pairs_hook=_unique_object)


def main(argv: list[str]) -> int:
    if argv == ['--example']:
        print(json.dumps(example(), separators=(',', ':')))
        return 0
    report = dict(scope='synthetic-only', result='rejected')
    try:
        if len(argv) != 1 or argv[0].startswith('-'):
            raise Rejected('usage')
        check(read(Path(argv[0])))
    except Rejected as error:
        report['reason'] = str(error)
    except (OSError, ValueError, RecursionError):
        report['reason'] = 'unreadable'
    else:
        report['result'] = 'consistent'
    print(json.dumps(report))
    return int(report['result'] != 'consistent')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
