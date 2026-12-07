"""Independent oracle contracts for local-only soak tooling (no sustained run)."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import asdict
import hashlib

import pytest

from benchmarks import mvp_reliability as soak
from pycompute_guard._trace import _TraceEvent


def test_fixed_plan_distinguishes_smoke_and_sustained():
    for mode, queue in [('healthy', 2), ('churn', 2), ('q0', 0)]:
        plan = soak.fixed_plan(mode, False)
        assert plan['slots'] == 1 and plan['queue'] == queue
        assert plan['reference_certified'] is False
        assert plan['max_callers_per_wave'] == 5
        assert plan['duration'] == (None if mode == 'q0' else 1800)
        assert plan['wave_limit'] == (3 if mode == 'q0' else 1500)
        assert soak.fixed_plan(mode, True)['trend_windows'] is None
    assert soak.fixed_plan('churn', False)['trend_windows'] == [[60, 360], [1500, 1800]]
    for mode, smoke in [('remote', False), ('healthy', 1)]:
        with pytest.raises(ValueError):
            soak.fixed_plan(mode, smoke)


def test_memory_trend_requires_comparable_complete_samples_and_limit():
    mib = 1024**2
    windows = [[60, 360], [1500, 1800]]
    samples = [dict(elapsed=t, pids=[1, 2, 3], rss_bytes=(100 if t < 360 else 132)*mib)
               for lo, hi in windows for t in range(lo, hi, 5)]
    assert soak.memory_trend(samples, windows)['status'] == 'pass'
    for sample in samples[60:]:
        sample['rss_bytes'] += 1
    assert soak.memory_trend(samples, windows)['status'] == 'fail'
    samples[-1]['pids'] = [1, 2, 4]
    assert soak.memory_trend(samples, windows)['status'] == 'blocked'
    assert soak.memory_trend(samples[:60], windows)['status'] == 'blocked'
    assert soak.memory_trend(samples[:2], None)['status'] == 'not_applicable_short_trial'


def happy_trace():
    # One caller's owner observations; generated independently of guard internals.
    events = [('admit_reserved', None, 1, 1, None, None),
              ('dispatch', None, 1, 0, None, None),
              ('handoff', None, 1, 0, 2.5, None),
              ('submit_ack', 'accepted', 1, 0, 2.5, 3.5),
              ('backend_observed', 'success', 1, 0, None, 4.5),
              ('retire', 'backend_completion', 0, 0, None, None),
              ('deliver', 'success', 0, 0, None, None)]
    return [asdict(_TraceEvent(i, float(i), 1, 11, event, reason, 'ready', 0, active, pending,
                               None, None if event == 'handoff' else 9., taken, observed))
            for i, (event, reason, active, pending, taken, observed) in enumerate(events, 1)]


def test_replay_rejects_unproved_retirement_mutation_and_bad_occupancy():
    rows = happy_trace()
    seq, peaks = soak.replay_wave(rows, {11: 'success'}, 0, 0)
    assert seq == 7 and peaks['active'] == 1 and peaks['waiting'] == 0
    for index, field, value in [(4, 'reason', 'worker_error'), (5, 'reason', 'generation_retirement'),
                                (6, 'response_deadline', 7.), (1, 'active', 0),
                                (2, 'request_id', 99), (4, 'sequence', 6)]:
        altered = deepcopy(rows)
        altered[index][field] = value
        with pytest.raises(ValueError):
            soak.replay_wave(altered, {11: 'success'}, 0, 0)
    with pytest.raises(ValueError):
        soak.replay_wave(rows[:-1], {11: 'success'}, 0, 0)


def test_worker_and_backend_lifetimes_are_independent_of_caller_completion():
    payload_sha = hashlib.sha256(soak.PAYLOAD).hexdigest()
    worker = [dict(event='started', id='11', pid=9, monotonic_ns=20, iterations=soak.ITERATIONS,
                   operand=soak.OPERAND, payload_size=len(soak.PAYLOAD), payload_sha256=payload_sha),
              dict(event='finished', id='11', pid=9, monotonic_ns=40, checksum=soak.CHECKSUM, workload_cpu_ns=19)]
    backend = [dict(event='submit', id=11, ns=15, live=[11], serialized_bytes=5000, payload_sha256=payload_sha),
               dict(event='done', id=11, ns=45, live=[], pid=9, kind='success', checksum=soak.CHECKSUM)]
    callers = {11:dict(sent_ns=10, cancel_ns=25, terminal_ns=30, outcome='cancelled')}
    soak.validate_lifetimes(worker, backend, callers, [11], 11, 9)
    for field, value in [('terminal_ns', 41), ('cancel_ns', 19)]:
        altered = deepcopy(callers)
        altered[11][field] = value
        with pytest.raises(ValueError):
            soak.validate_lifetimes(worker, backend, altered, [11], 11, 9)
    with pytest.raises(ValueError):
        soak.validate_lifetimes(worker, backend, callers, [], None, 9)
    backend[1]['checksum'] = -1
    with pytest.raises(ValueError):
        soak.validate_lifetimes(worker, backend, callers, [11], 11, 9)


def test_read_delta_rejects_unbounded_rows_and_retries_partial_line(tmp_path):
    path = tmp_path/'raw'
    path.write_bytes(b'{"event": "one"}\n{"event":')
    rows, offset = soak.read_delta(path, 0)
    assert rows == [{'event': 'one'}]
    with path.open('ab') as stream:
        stream.write(b'"two"}\n')
    rows, offset2 = soak.read_delta(path, offset)
    assert rows == [{'event': 'two'}] and offset2 == path.stat().st_size
    path.write_bytes(b'{}\n'*129)
    with pytest.raises(ValueError):
        soak.read_delta(path, 0)


def test_memory_sample_requires_whole_ps_interval_within_same_actual_invocation():
    sample = dict(wave=2, request_id=11, worker_pid=9, ps_before_ns=20, ps_after_ns=40)
    start = dict(event='started', id='11', pid=9, monotonic_ns=20)
    finish = dict(event='finished', id='11', pid=9, monotonic_ns=40)
    assert soak.sample_assessment(sample, start, finish)['comparable'] is True
    for field, value in [('ps_before_ns', 19), ('ps_after_ns', 41), ('ps_after_ns', 19),
                         ('request_id', 12), ('worker_pid', 8)]:
        assessment = soak.sample_assessment({**sample, field:value}, start, finish)
        assert assessment['comparable'] is False
        assert assessment['reason'] is not None
        assert assessment['invocation_start_ns'] == 20 and assessment['invocation_finish_ns'] == 40


def test_overflow_preserves_retained_rows_and_cumulative_drop_counter(tmp_path):
    import json
    from pycompute_guard._trace import _GuardTrace
    trace = _GuardTrace(1)
    for time in (1., 2., 3.):
        trace._append(time, None, 'state', None, 'ready', 0, 0, 0, None, None, None, None)
    with pytest.raises(ValueError, match='trace overflow'):
        soak.drain_trace(trace, tmp_path)
    rows = [json.loads(line) for line in (tmp_path/'trace.jsonl').read_text().splitlines()]
    drains = [json.loads(line) for line in (tmp_path/'trace-drains.jsonl').read_text().splitlines()]
    assert [row['sequence'] for row in rows] == [1]
    assert drains[0]['retained_rows'] == 1 and drains[0]['cumulative_dropped'] == 2
    trace._append(4., None, 'state', None, 'closed', 0, 0, 0, None, None, None, None)
    # Prior loss still invalidates later drains, but newly retained rows persist.
    with pytest.raises(ValueError, match='trace overflow'):
        soak.drain_trace(trace, tmp_path)
    rows = [json.loads(line) for line in (tmp_path/'trace.jsonl').read_text().splitlines()]
    drains = [json.loads(line) for line in (tmp_path/'trace-drains.jsonl').read_text().splitlines()]
    assert [row['sequence'] for row in rows] == [1, 4]
    assert [row['cumulative_dropped'] for row in drains] == [2, 2]


@pytest.mark.asyncio
async def test_bad_snapshot_preserves_actual_owner_and_pool_values(tmp_path):
    import asyncio
    from collections import Counter
    import json
    from queue import Queue
    from threading import Lock
    from types import SimpleNamespace
    from pycompute_guard import ComputeGuard
    from pycompute_guard._trace import _TraceKey
    from pycompute_guard._scheduler import Record

    inspector = soak.Inspector.__new__(soak.Inspector)
    inspector.guard = guard = ComputeGuard()
    guard._queue_capacity = 0
    # Actual queue occupancy is invalid (Q=0), plus pending work over S=1;
    # produce a snapshot from the real data structures without worker traffic.
    record = Record(soak.workload.observed_calibrated_work,
                    ('10', soak.ITERATIONS, soak.OPERAND, soak.PAYLOAD, str(tmp_path)), {},
                    asyncio.get_running_loop().create_future(), None, None, _TraceKey(1,10))
    guard._waiting[record] = None
    inspector.pool = SimpleNamespace(_pending_work_items={7: SimpleNamespace(args=(b'123',)),
                                                           8: SimpleNamespace(args=(b'4567',))},
                                     _work_ids=Queue())
    inspector.output = tmp_path
    inspector.lock = Lock()
    inspector.live = {10,11}
    inspector.refs = {}
    inspector.peaks = Counter()
    inspector.bad = False
    with pytest.raises(ValueError, match='actual scheduler bounds'):
        inspector.snapshot('violating')
    row = json.loads((tmp_path/'owner.jsonl').read_text())
    assert row['waiting'] == [10] and row['owner_record_payload_bytes'] == len(soak.PAYLOAD)
    assert row['pool_pending_ids'] == [7,8] and row['pool_pending_payload_bytes'] == 7
    assert row['actual_live'] == [10,11]
