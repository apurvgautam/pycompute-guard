"""Synthetic substitutions only. No live platform, cluster or executor."""
from copy import deepcopy
import json
import os

import pytest

from scripts import shared_kubernetes_evidence as evidence


@pytest.fixture
def trace():
    return evidence.example()


def select(trace, name):
    return [row for row in trace['events'] if row['event'] == name]


def test_example_and_independent_timeline(trace):
    evidence.check(trace)
    trace['run'] = 9191
    for index, row in enumerate(trace['events']):
        row.update(run=9191, at_ms=37 + 5 * index ** 2)
    evidence.check(trace)


def test_observed_order_and_sequences(trace):
    names = [row['event'] for row in trace['events']]
    loss = names[names.index('entry_closed'):names.index('recovery_observed') + 1]
    assert loss == [
        'entry_closed', 'parent_exited', 'worker',
        'status', 'acquire', 'refused', 'status', 'fenced', 'status', 'retirement_withheld',
        'worker', 'status', 'acquire', 'refused', 'status', 'entry_rechecked',
        'watch_armed', 'terminate', 'processes_exited', 'recursive_empty', 'sandbox_retired',
        'status', 'acquire', 'refused', 'status', 'retirement_archived',
        'independent_review', 'recovery_observed',
    ]
    replies = select(trace, 'refused')
    assert [(row['reply']['generation'], row['reply']['seq']) for row in replies] == [
        (1, 2), (2, 1), (2, 2), (2, 3),
    ]
    assert len({row['job'] for row in replies}) == 4
    for row in replies[-2:]:
        i = trace['events'].index(row)
        for status in (trace['events'][i - 2], trace['events'][i + 1]):
            assert status['holder'] == select(trace, 'fenced')[0]['committed']
            assert (status['active'], status['queued'], status['uncertain']) == (1, 0, 1)


def test_queued_acquisition_and_promotion_share_identity(trace):
    request = select(trace, 'acquire')[0]
    queued = select(trace, 'queued')[0]
    worker = select(trace, 'worker')[2]
    retired = select(trace, 'client_retired')[1]
    identity = {key: queued['committed'][key] for key in
                ('domain', 'slot', 'generation', 'boot_nonce', 'lane', 'seq')}
    assert (identity['slot'], identity['generation'], identity['lane'], identity['seq']) == ('B', 1, 1, 1)
    assert request['request'] == dict(identity, wait_ms=30000)
    assert request['pod'] == queued['pod'] == worker['observer']['pod']
    assert request['job'] == queued['job'] == worker['report']['job'] == retired['job']
    assert request['job'] not in {row['job'] for row in select(trace, 'refused')}


def test_complete_requests_match_both_terminal_rows(trace):
    fields = ('domain', 'slot', 'generation', 'boot_nonce', 'lane', 'seq')
    for row in select(trace, 'client_retired'):
        assert row['ack'] == row['committed']
        expected = {key: row['ack'][key] for key in fields}
        assert row['ack']['reason'] == 'RETIRED'
        assert row['request'] == dict(expected, operation='COMPLETE', reason='RETIRED')


@pytest.mark.parametrize(('event', 'index', 'path', 'value'), [
    ('bootstrap', 0, 'consumers', []),
    ('bootstrap_exited', 0, 'exit_code', 1),
    ('unmounted', 1, 'lock', 'missing'),
    ('unmounted', 1, 'users', 1),
    ('serve_existing', 1, 'ledger.mount', 99991),
    ('serve_existing', 1, 'ledger.database', 99991),
    ('serve_existing', 1, 'ledger.seal', 99991),
    ('serve_existing', 1, 'node.boot', 99991),
    ('serve_existing', 1, 'origin.cluster_ip', 99991),
    ('serve_existing', 1, 'lock', 'absent'),
    ('serve_existing', 1, 'second_consumer', 'allowed'),
    ('serve_existing', 1, 'quota_us', 0),
    ('worker', 0, 'admitted.request_bytes', 0),
    ('worker', 2, 'observer.quota_us', 'unreadable'),
    ('worker', 2, 'observer.memory_max', 0),
    ('worker', 2, 'observer.job', 99991),
    ('worker', 2, 'report.job', 99991),
    ('worker', 2, 'report.affinity', [2]),
    ('worker', 2, 'report.quota_applicability', 'known'),
    ('worker', 4, 'report.checksum', 99991),
    ('worker', 4, 'report.process.pid', 99991),
    ('worker', 4, 'observer.process.start_ticks', 99991),
    ('worker', 4, 'observer.process.pidfd', 99991),
    ('worker', 4, 'observer.pidfd_live', False),
    ('worker', 4, 'observer.pod.cgroup_inode', 99991),
    ('worker', 7, 'observer.parent.pid', 99991),
    ('registered', 2, 'committed.generation', 1),
    ('registered', 3, 'committed.seq', 1),
    ('caller_cancelled', 0, 'peer_entries', 1),
    ('acquire', 0, 'request.domain', 99991),
    ('acquire', 0, 'request.slot', 'A'),
    ('acquire', 0, 'request.generation', 2),
    ('acquire', 0, 'request.boot_nonce', 99991),
    ('acquire', 0, 'request.lane', 2),
    ('acquire', 0, 'request.seq', 2),
    ('acquire', 0, 'request.wait_ms', 0),
    ('queued', 0, 'job', 99991),
    ('queued', 0, 'committed.seq', 2),
    ('work_released', 0, 'job', 99991),
    ('work_released', 1, 'charge.uncertain', False),
    ('client_retired', 0, 'request.domain', 99991),
    ('client_retired', 0, 'request.slot', 'B'),
    ('client_retired', 0, 'request.generation', 2),
    ('client_retired', 0, 'request.boot_nonce', 99991),
    ('client_retired', 0, 'request.lane', 2),
    ('client_retired', 2, 'request.seq', 1),
    ('client_retired', 2, 'request.operation', 'CANCEL'),
    ('client_retired', 2, 'request.reason', 'NOT_SUBMITTED'),
    ('client_retired', 2, 'ack.boot_nonce', 99991),
    ('client_retired', 2, 'committed.reason', 'GENERATION_TERMINATED'),
    ('client_retired', 2, 'results', True),
    ('acquire', -1, 'request.wait_ms', 1),
    ('refused', 0, 'reply.seq', 1),
    ('refused', 1, 'authenticated', False),
    ('refused', 2, 'committed.registration', 'CLOSED'),
    ('refused', 3, 'committed.reason', 'QUEUE_FULL'),
    ('refused', 3, 'job_entries', 1),
    ('closed', -1, 'rejected_entries_through_close', 1),
    ('entry_closed', 0, 'exec_get', 'allowed'),
    ('entry_closed', 0, 'streams', 1),
    ('entry_rechecked', 0, 'audit', 'gap'),
    ('fenced', 0, 'committed.uncertain', False),
    ('retirement_withheld', 0, 'recovery_requests', 1),
    ('watch_armed', 3, 'recursive', False),
    ('processes_exited', 3, 'pidfd_exits.tracker.pidfd', 99991),
    ('processes_exited', 3, 'supervisor_reaped', ['worker']),
    ('processes_exited', 3, 'migrations', 1),
    ('recursive_empty', 3, 'populated', 1),
    ('recursive_empty', 3, 'before_removal', False),
    ('recursive_empty', 3, 'pod.cgroup_inode', 99991),
    ('sandbox_retired', 3, 'history', 'gap'),
    ('retirement_archived', 0, 'charge.seq', 2),
    ('independent_review', 0, 'authorization', 'absent'),
    ('independent_review', 0, 'charged', []),
    ('recovery_observed', 0, 'committed.origin', 'CLIENT'),
    ('recovery_observed', 0, 'settled_count', 0),
    ('recovery_observed', 0, 'evidence', 99991),
    ('released', 0, 'owned_only', False),
    ('loop_detached', 0, 'storage.file', 99991),
    ('reconciled', 0, 'devices', 1),
    ('reconciled', 0, 'evidence', 'lost'),
])
def test_disagreement(trace, event, index, path, value):
    obj = select(trace, event)[index]
    *parents, key = path.split('.')
    for item in parents:
        obj = obj[item]
    obj[key] = value
    with pytest.raises(evidence.Rejected):
        evidence.check(trace)


def test_keep_same_charge_through_both_denials(trace):
    refusal = select(trace, 'refused')[-1]
    after = trace['events'][trace['events'].index(refusal) + 1]
    after['holder']['generation'] -= 1
    with pytest.raises(evidence.Rejected, match='contradiction'):
        evidence.check(trace)


@pytest.mark.parametrize(('first', 'second'), [
    ('unmounted', 'serve_existing'), ('entry_closed', 'parent_exited'),
    ('recursive_empty', 'sandbox_retired'), ('independent_review', 'recovery_observed'),
    ('loop_detached', 'backing_removed'),
])
def test_early_action_even_with_increasing_times(trace, first, second):
    left, right = select(trace, first)[0], select(trace, second)[0]
    events = trace['events']
    i, j = events.index(left), events.index(right)
    events[i], events[j] = right, left
    left['at_ms'], right['at_ms'] = right['at_ms'], left['at_ms']
    with pytest.raises(evidence.Rejected, match='order'):
        evidence.check(trace)


@pytest.mark.parametrize(('release_index', 'prior_event', 'prior_index'), [
    (0, 'worker', 1), (1, 'refused', 0),
])
def test_work_release_requires_challenge_or_refusal(trace, release_index, prior_event, prior_index):
    release = select(trace, 'work_released')[release_index]
    prior = select(trace, prior_event)[prior_index]
    events = trace['events']
    i, j = events.index(release), events.index(prior)
    events[i], events[j] = prior, release
    release['at_ms'], prior['at_ms'] = prior['at_ms'], release['at_ms']
    with pytest.raises(evidence.Rejected, match='order'):
        evidence.check(trace)


@pytest.mark.parametrize('retirement_index', [0, 2])
def test_missing_complete_request(trace, retirement_index):
    del select(trace, 'client_retired')[retirement_index]['request']
    with pytest.raises(evidence.Rejected, match='missing'):
        evidence.check(trace)


def test_stale_replay_and_duplicate_identity(trace):
    stale = deepcopy(trace)
    left, right = select(stale, 'refused')[-2:]
    right['reply'] = left['reply']
    with pytest.raises(evidence.Rejected):
        evidence.check(stale)
    before, after = select(trace, 'worker')[3:5]
    after['issued'] = after['observer']['challenge'] = after['report']['challenge'] = before['issued']
    with pytest.raises(evidence.Rejected, match='reused_identity'):
        evidence.check(trace)


@pytest.mark.parametrize(('event', 'delay'), [
    ('bootstrap', 900000), ('acquire', 30000), ('terminate', 40000),
    ('hold', 90000), ('independent_review', 1200000), ('released', 300000),
])
def test_elapsed_deadlines(trace, event, delay):
    i = trace['events'].index(select(trace, event)[0])
    for row in trace['events'][i + 1:]:
        row['at_ms'] += delay
    with pytest.raises(evidence.Rejected, match='deadline'):
        evidence.check(trace)


@pytest.mark.parametrize('elapsed', [29999, 30000, 30001])
def test_promotion_deadline_starts_before_delayed_queue_observation(trace, elapsed):
    request = select(trace, 'acquire')[0]
    queued = select(trace, 'queued')[0]
    promoted = next(row for row in select(trace, 'status')
                    if row['holder'] == dict(queued['committed'], state='GRANTED'))
    events = trace['events']
    for row in events[events.index(queued):]:
        row['at_ms'] += 29000
    offset = request['at_ms'] + elapsed - promoted['at_ms']
    for row in events[events.index(promoted):]:
        row['at_ms'] += offset

    assert promoted['at_ms'] - request['at_ms'] == elapsed
    assert 0 < promoted['at_ms'] - queued['at_ms'] < 30000
    if elapsed < 30000:
        evidence.check(trace)
    else:
        with pytest.raises(evidence.Rejected, match='deadline'):
            evidence.check(trace)


def test_missing_evidence_and_clock(trace):
    row = select(trace, 'recursive_empty')[3]
    del row['populated']
    with pytest.raises(evidence.Rejected, match='missing'):
        evidence.check(trace)
    row['populated'] = 'unreadable'
    with pytest.raises(evidence.Rejected, match='unreadable'):
        evidence.check(trace)
    row['at_ms'] = 0
    with pytest.raises(evidence.Rejected, match='clock'):
        evidence.check(trace)
    trace['events'].remove(row)
    with pytest.raises(evidence.Rejected, match='length'):
        evidence.check(trace)


requires_file_guards = pytest.mark.skipif(
    not hasattr(os, 'O_NOFOLLOW') or not hasattr(os, 'O_NONBLOCK'),
    reason='The D-07 offline file reader requires POSIX open flags',
)


@requires_file_guards
def test_cli_output_is_closed_and_redacted(tmp_path, capsys):
    path = tmp_path / 'private.json'
    assert evidence.main(['--example']) == 0
    path.write_text(capsys.readouterr().out)
    assert evidence.main([str(path)]) == 0
    assert json.loads(capsys.readouterr().out) == {'scope': 'synthetic-only', 'result': 'consistent'}
    trace = json.loads(path.read_bytes())
    select(trace, 'worker')[0]['report']['token'] = 'private'
    path.write_text(json.dumps(trace))
    assert evidence.main([str(path)]) == 1
    assert json.loads(capsys.readouterr().out) == {
        'scope': 'synthetic-only', 'result': 'rejected', 'reason': 'unexpected',
    }


@requires_file_guards
def test_invalid_input_and_paths(tmp_path, capsys):
    path = tmp_path / 'private.json'
    for data in (b'\xff', b'{"k":0,"k":1}', b'[' * 4000, b'x' * (evidence.MAX_BYTES + 1)):
        path.write_bytes(data)
        assert evidence.main([str(path)]) == 1
    path.write_text(json.dumps(evidence.example()))
    link = tmp_path / 'symlink.json'
    link.symlink_to(path)
    assert evidence.main([str(link)]) == 1
    os.link(path, tmp_path / 'alias.json')
    assert evidence.main([str(path)]) == 1
    assert evidence.main([str(tmp_path / 'missing.json')]) == 1
    assert evidence.main(['--private']) == 1
    assert 'private' not in capsys.readouterr().out
