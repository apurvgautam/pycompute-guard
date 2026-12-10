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
