"""Fail-closed checks for the native churn supervisor's local prerequisites."""
from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from scripts import shared_worker_churn as churn
from scripts import shared_worker_churn_client as client
from scripts import shared_worker_churn_process as processes


@pytest.mark.parametrize('name', ['relative', '/a/../b', '/a//b', '/a/', '//a'])
def test_group_path_rejects_ambiguous_cgroup_paths(name):
    with pytest.raises(RuntimeError, match='canonical'):
        processes.group_path(name)


def test_pressure_scope_requires_all_of_the_actual_participants():
    args = SimpleNamespace(envelope='/fixture', slots=('/fixture/a', '/fixture/b'),
                           coordinator_cgroup='/fixture/coordinator')
    policy = {'pressure': {
        'envelope': args.envelope, 'participant_groups': [*args.slots, args.coordinator_cgroup],
    }}
    churn.validate_groups(args, policy)
    policy['pressure']['participant_groups'].pop()
    with pytest.raises(RuntimeError, match='enumerate'):
        churn.validate_groups(args, policy)
    args.slots = ('/fixture/a', '/fixture/a/child')
    with pytest.raises(RuntimeError, match='disjoint'):
        churn.validate_groups(args, {})


def test_retired_process_does_not_admit_launch_until_owner_released(tmp_path):
    group = processes.Group.__new__(processes.Group)
    group.exclusive = True
    group.owner = object()
    with pytest.raises(RuntimeError, match='previous owner'):
        group.launch(('-c', 'raise AssertionError'), tmp_path / 'log')
    assert not (tmp_path / 'log').exists()


@pytest.mark.skipif(os.name != 'posix', reason='The fixture needs a POSIX advisory lock')
def test_cgroup_retirement_requires_the_advisory_lock(monkeypatch, tmp_path):
    import fcntl

    leaf = tmp_path / 'leaf'
    leaf.mkdir()
    (leaf / 'cgroup.type').write_text('domain\n')
    (leaf / 'cgroup.events').write_text('populated 0\n')
    (leaf / 'cgroup.procs').touch()
    monkeypatch.setattr(processes, 'CGROUP_ROOT', tmp_path.resolve())
    monkeypatch.setattr(processes, 'process_group', lambda _pid: '/supervisor')
    with processes.Group('/leaf') as group:
        group.owner = SimpleNamespace(poll=lambda: 0)
        assert group.retire(group.owner)['advisory_lock'] == 'held'
        fcntl.flock(group.fd, fcntl.LOCK_UN)
        with pytest.raises(RuntimeError, match='lock was lost'):
            group.retire(group.owner)


@pytest.mark.skipif(os.name != 'posix', reason='The fixture uses POSIX file permissions and descriptors')
@pytest.mark.asyncio
async def test_control_routes_require_the_current_app_token(monkeypatch, tmp_path):
    pytest.importorskip('fastapi')
    httpx = pytest.importorskip('httpx')

    other = tmp_path / 'other'
    other.mkdir(mode=0o700)
    token = client.new_control_token(tmp_path)
    other_token = client.new_control_token(other)
    assert token != other_token
    assert stat.S_IMODE((tmp_path / client.CONTROL_TOKEN).stat().st_mode) == 0o600
    monkeypatch.setattr(client, 'held', lambda _guard: {'pid': 42})
    app = client.create_app(tmp_path, None, None, {'memory_max': '1'}, lambda: None)
    submit = AsyncMock(return_value={'pid': 23, 'value': 49})
    app.state.guard = SimpleNamespace(run_with=submit)
    (tmp_path / 'job').mkdir()
    valid = {'Authorization': f'Bearer {token}'}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://127.0.0.1') as http:
        for headers in ({}, {'Authorization': 'Bearer invalid'}, {'Authorization': f'Bearer {other_token}'},
                        [('Authorization', f'Bearer {token}'), ('Authorization', 'Bearer invalid')]):
            assert (await http.get('/state', headers=headers)).status_code == 401
            assert (await http.post('/work/job', headers=headers)).status_code == 401
        submit.assert_not_awaited()
        assert (await http.get('/state', headers=valid)).json() == {'pid': 42, 'cgroup_access': {'memory_max': '1'}}
        assert (await http.post('/work/job', headers=valid)).json() == {'pid': 23, 'value': 49}
    submit.assert_awaited_once()


def test_orphan_challenge_appears_only_after_complete_write(monkeypatch, tmp_path):
    linux_signal = SimpleNamespace(SIGKILL=9)
    monkeypatch.setattr(churn, 'signal', linux_signal)
    app = churn.Application.__new__(churn.Application)
    app.proc = SimpleNamespace(wait=lambda timeout: -linux_signal.SIGKILL)
    pid, parent = 10, os.getpid()
    app.processes = lambda: {'worker': {'pid': pid, 'parent': parent}, 'tracker': {'pid': 11, 'parent': parent}}
    original_write = Path.write_text
    observed = []

    def write_pending(path, data):
        assert path == tmp_path / 'challenge.pending' and not (tmp_path / 'challenge.json').exists()
        observed.append(json.loads(data))
        return original_write(path, data)

    def answer(predicate):
        challenge = json.loads((tmp_path / 'challenge.json').read_text())
        assert challenge == observed[0]
        original_write(tmp_path / 'answered.json', json.dumps({'pid': pid, 'parent': parent, **challenge}))
        return predicate()

    monkeypatch.setattr(Path, 'write_text', write_pending)
    monkeypatch.setattr(churn, 'wait_for', answer)
    assert app.orphan(tmp_path)['challenge'] == {'pid': pid, 'parent': parent}


def test_exact_recovery_is_not_sent_if_retirement_check_changes(tmp_path):
    (tmp_path / 'operator').mkdir()
    requests = []

    def remote(operation, **kwargs):
        requests.append((operation, kwargs))
        return 'CONFLICT'

    def confirm_retired():
        if requests:
            raise RuntimeError('Unexpected member entered the pinned cgroup')

    deployment = SimpleNamespace(parent=tmp_path, root=tmp_path, config_info={'domain_id': 'test'}, remote=remote)
    with pytest.raises(RuntimeError, match='Unexpected member'):
        churn.recover(deployment, 0, [{'lane': 1, 'seq': 1}], {}, lambda *_args, **_kwargs: None, confirm_retired)
    assert requests == [('recover', {'request': 'slot-a-wrong.json', 'expected_error': 'CONFLICT'})]
    assert not (tmp_path / 'operator' / 'slot-a-recover.json').exists()
    proof = json.loads((tmp_path / 'slot-a-retirement.json').read_text())
    assert proof['native_d05_qualifying'] is False


@pytest.mark.parametrize(('child', 'error'), [
    (processes.ProcessStat('S', 1, 9, 20), 'retired fixture session'),
    (processes.ProcessStat('Z', os.getpid(), 8, 20), 'unaccounted child'),
])
def test_retirement_rejects_residual_processes(monkeypatch, tmp_path, child, error):
    (tmp_path / '10').mkdir()
    monkeypatch.setattr(processes, 'Path', lambda _path: tmp_path)
    monkeypatch.setattr(processes, 'stat', lambda _pid: child)
    with pytest.raises(RuntimeError, match=error):
        processes.require_retired_session(9, {10: 15})


def test_raw_ledger_observer_refuses_running_coordinator():
    deployment = churn.ChurnDeployment.__new__(churn.ChurnDeployment)
    deployment.native_server = SimpleNamespace(poll=lambda: None)
    with pytest.raises(RuntimeError, match='must be stopped'):
        deployment.read_stopped()


def test_combined_allocations_fail_when_an_overlapping_budget_cannot_cover_them(monkeypatch, tmp_path):
    parent = tmp_path / 'budget'
    parent.mkdir()
    (parent / 'memory.current').write_text('10')
    (parent / 'memory.max').write_text('100')
    monkeypatch.setattr(processes, 'CGROUP_ROOT', tmp_path)

    def budget(name, maximum):
        return SimpleNamespace(name=name, budget=lambda: {'current': 10, 'max': maximum})

    env = budget('/budget/fixture', 200)
    leaves = (budget('/budget/fixture/a', 100), budget('/budget/fixture/b', 100))
    measured = churn.check_budgets(env, leaves, (25, 25), (30, 5, 5))
    assert measured['bounded_ancestors'] == [{'group': '/budget', 'max': 100, 'current': 10}]
    with pytest.raises(RuntimeError, match='overlapping ancestor'):
        churn.check_budgets(env, leaves, (35, 35), (30, 5, 5))
    with pytest.raises(RuntimeError, match='at launch'):
        churn.check_budgets(env, leaves, (25, 95), (30, 5, 5))


@pytest.mark.skipif(os.name != 'posix', reason='The process binding gate uses POSIX descriptors')
@pytest.mark.parametrize('admit', [False, True])
@pytest.mark.parametrize('use_launcher', [False, True])
def test_exec_gate_requires_the_exact_supervisor_release(admit, use_launcher, tmp_path):
    marker = tmp_path / 'imported'
    command = (sys.executable, '-c',
               'from pathlib import Path; import os, sys; Path(sys.argv[1]).write_text(str(os.getpid()))',
               str(marker))
    if use_launcher:
        launcher = tmp_path / 'launcher'
        launcher.write_text('#!/bin/sh\nexec "$@"\n')
        launcher.chmod(0o700)
        command = (str(launcher), *command)
    read_end, write_end = os.pipe()
    proc = subprocess.Popen(
        (sys.executable, '-I', '-S', '-c', processes.GATE, str(read_end), *command),
        pass_fds=(read_end,),
    )
    os.close(read_end)
    try:
        assert proc.poll() is None and not marker.exists()
        if admit:
            os.write(write_end, b'1')
    finally:
        os.close(write_end)
    assert proc.wait(timeout=3) == (0 if admit else 75)
    assert marker.exists() == admit
    if admit:
        assert marker.read_text() == str(proc.pid)
