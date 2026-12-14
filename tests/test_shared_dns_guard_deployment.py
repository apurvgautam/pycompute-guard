"""Offline witness checks: no Docker, DNS, external targets or worker claims."""
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.shared_dns_guard_client import Observe
from scripts.shared_dns_guard_deployment import DnsComposeSmoke, GuardHybridSmoke, lane, source_command


@pytest.mark.parametrize('cls', [DnsComposeSmoke, GuardHybridSmoke])
def test_root_only_search_for_all_used_dns_roles(tmp_path, monkeypatch, cls):
    import os
    for name in ('geteuid', 'getegid'):
        if not hasattr(os, name):
            monkeypatch.setattr(os, name, lambda: 1000, raising=False)
    smoke = cls(tmp_path)
    services = json.loads(smoke.override.read_text())['services']
    assert services['operator'] == {'dns_search': ['.']}
    assert services['app-b'] == {'dns_search': ['.']}
    if cls is DnsComposeSmoke:
        assert services['app-a'] == {'dns_search': ['.']}


def test_source_is_spawn_importable_disk_entrypoint():
    source = source_command()
    compile(source, '<container launch>', 'exec')
    assert 'shared_dns_guard_client.py' in source and 'shared_dns_witness.py' in source
    assert 'os.execv(sys.executable' in source
    assert 'root.mkdir(mode=0o700)' in source
    assert 'asyncio.run(client(' in source


@pytest.fixture(params=['coordinator', '127.0.0.1'])
def evidence(request, monkeypatch):
    host = request.param
    dns = host == 'coordinator'
    observer = Observe(host, '192.0.2.10' if dns else host)
    ready = {'threads': 4, 'fds': 17, 'sockets': 2, 'rss_kib': 42000, 'hwm_kib': 42000}
    observer.samples = [ready, dict(ready, threads=4 + int(dns), fds=18, sockets=3)]
    observer.peak_active = 1
    for index, op in enumerate(('register', 'acquire', 'cancel', 'complete', 'close')):
        observer.records.append({'attempt': index, 'operation': '/v1/' + op, 'cleanup_joined': True,
                                 'outcome': 'REPLY', 'receipt': {},
                                 'events': (['start', 'lookup', 'join'] if dns else []) + ['send', 'connect', 'tls']})
    monkeypatch.setattr(observer, 'sample', lambda: ready)
    return observer, ready


def test_attempt_correlated_stage_validation(evidence):
    observer, ready = evidence
    report = observer.summary(ready)
    assert report['physical_joins'] == (5 if observer.dns else 0)
    row = observer.records[0]
    row['events'].remove('connect')
    with pytest.raises(RuntimeError, match='Unexpected attempt stages'):
        observer.summary(ready)


def test_attempt_join_must_be_positive_and_resource_peaks_bounded(evidence):
    observer, ready = evidence
    observer.records[0]['cleanup_joined'] = False
    with pytest.raises(RuntimeError, match='not positively joined'):
        observer.summary(ready)
    observer.records[0]['cleanup_joined'] = True
    observer.samples.append(dict(ready, threads=100))
    with pytest.raises(RuntimeError, match='Unexpected sampled peak'):
        observer.summary(ready)


def test_no_success_from_transport_without_validated_result(evidence):
    observer, ready = evidence
    observer.records[2].pop('receipt')
    with pytest.raises(RuntimeError, match='Missing lifecycle/work attempt replies'):
        observer.summary(ready)


def test_terminal_slot_reason_rejected_even_when_state_matches():
    value = {'slot_id': 'slot-a', 'generation': 1, 'registration_status': 'ACTIVE', 'uncertain': 0,
             'items': [{'lane': 1, 'seq': 1, 'state': 'CANCELLED', 'reason': 'CLIENT_CANCELLED', 'origin': None}]}
    smoke = SimpleNamespace(status=lambda *args: deepcopy(value))
    client = SimpleNamespace(label='a')
    history = []
    lane(smoke, history, client, 1, 'CANCELLED', 'CLIENT_CANCELLED')
    assert history[0]['seq'] == 1 and history[0]['reason'] == 'CLIENT_CANCELLED'
    value['items'][0]['reason'] = 'FENCED'
    with pytest.raises(RuntimeError, match='Unexpected terminal reason'):
        lane(smoke, history, client, 1, 'CANCELLED', 'CLIENT_CANCELLED')


@pytest.fixture
def descriptor_census(tmp_path, monkeypatch):
    from scripts import shared_dns_guard_client as witness
    proc = tmp_path / '101'
    proc.mkdir()
    baseline = {0: 'pipe:[3]', 3: 'anon_inode:[eventpoll]', 4: 'socket:[4]'}
    shared = '/dev/shm/pym-fixture (deleted)'
    tracker = 'pipe:[11]'
    closed = dict(baseline) | {6: shared, 7: tracker, 8: shared}
    ready = dict(closed) | {9: 'pipe:[12]'}
    (proc / 'maps').write_text(f'7f00-7f10 rw-s 00000000 00:2f 100 {shared}\n')
    children = proc / 'task' / '101' / 'children'
    children.parent.mkdir(parents=True)
    children.write_text('102 ')
    peer = tmp_path / '102'
    peer.mkdir()
    (peer / 'cmdline').write_bytes(b'python\0-c\0from multiprocessing.resource_tracker import main;main(5)\0')
    for process, fd, flags in ((proc, 7, '02000001'), (peer, 5, '01')):
        info = process / 'fdinfo'
        info.mkdir()
        (info / str(fd)).write_text(f'flags:\t{flags}\n')
    (peer / 'fdinfo' / '5').write_text('flags:\t00\n')
    stat = Path.stat
    def descriptor_stat(path, *args, **kwargs):
        if path in {proc / 'fd' / '6', proc / 'fd' / '8'}:
            return SimpleNamespace(st_dev=47, st_ino=100)
        return stat(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'stat', descriptor_stat)
    monkeypatch.setattr(witness.os, 'major', lambda _dev: 0, raising=False)
    monkeypatch.setattr(witness.os, 'minor', lambda dev: dev, raising=False)
    monkeypatch.setattr(witness.os, 'readlink', lambda path: tracker if path == peer / 'fd' / '5' else '')
    return proc, baseline, ready, closed


def test_closed_descriptors_require_kernel_mapping_and_tracker_peer(descriptor_census):
    from scripts.shared_dns_guard_client import closed_fd_evidence, fd_categories
    proc, baseline, ready, closed = descriptor_census
    assert closed_fd_evidence(proc, baseline, ready, closed) == {
        'mapped_unlinked_shm': 2, 'resource_tracker_pipe': 1,
    }
    assert fd_categories(closed) == {
        'stdio': 1, 'eventpoll': 1, 'socket': 1, 'unlinked_shm': 2, 'pipe': 1,
    }


@pytest.mark.parametrize(('failure', 'message'), [
    ('baseline', 'Pre-guard descriptor'),
    ('ready', 'Close added or replaced'),
    ('mapping', 'lacks a live shared mapping'),
    ('peer_mode', 'lacks a verified resource-tracker pipe peer'),
    ('peer_command', 'lacks a verified resource-tracker pipe peer'),
    ('extra_pipe', 'Unexpected closed descriptor cardinality'),
])
def test_unknown_or_unproven_closed_descriptor_fails(descriptor_census, failure, message):
    from scripts.shared_dns_guard_client import closed_fd_evidence
    proc, baseline, ready, closed = descriptor_census
    if failure == 'baseline':
        closed[4] = 'socket:[999]'
    elif failure == 'ready':
        ready.pop(7)
    elif failure == 'mapping':
        maps = proc / 'maps'
        maps.write_text(maps.read_text().replace('00:2f 100', '00:2f 999'))
    elif failure == 'peer_mode':
        (proc.parent / '102/fdinfo/5').write_text('flags:\t01\n')
    elif failure == 'peer_command':
        (proc.parent / '102/cmdline').write_bytes(b'python\0-c\0main(5)\0')
    else:
        closed[9] = ready[9]
    with pytest.raises(RuntimeError, match=message):
        closed_fd_evidence(proc, baseline, ready, closed)


def test_diagnostics_are_exclusive_and_exclude_exception_text(tmp_path, monkeypatch):
    import sys
    from scripts import shared_dns_guard_deployment as witness
    diagnostics = tmp_path / 'stage'
    monkeypatch.setattr(sys, 'argv', [
        'witness', 'hybrid', '--machine', 'x86_64', '--diagnostics', str(diagnostics),
        '--report', str(tmp_path / 'report.json'), '--wheelhouse', str(tmp_path),
    ])
    def fail():
        raise RuntimeError('synthetic private diagnostic')
    monkeypatch.setattr(witness, 'preflight', fail)
    # Restore pytest's process umask after calling a CLI entry point.
    monkeypatch.setattr(witness.os, 'umask', lambda _mode: 0)
    with pytest.raises(RuntimeError, match='synthetic private diagnostic'):
        witness.main()
    assert diagnostics.read_text() == 'preflight\n'
    with pytest.raises(FileExistsError):
        witness.main()
    assert diagnostics.read_text() == 'preflight\n'
