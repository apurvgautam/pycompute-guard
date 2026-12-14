"""Fail-closed checks for the native churn supervisor's local prerequisites."""
from __future__ import annotations

import os
import subprocess
import sys
from types import SimpleNamespace

import pytest

from scripts import shared_worker_churn as churn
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
def test_exec_gate_requires_the_exact_supervisor_release(admit, tmp_path):
    marker = tmp_path / 'imported'
    read_end, write_end = os.pipe()
    proc = subprocess.Popen(
        (sys.executable, '-I', '-S', '-c', processes.GATE, str(read_end), '-c',
         'from pathlib import Path; import sys; Path(sys.argv[1]).touch()', str(marker)),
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
