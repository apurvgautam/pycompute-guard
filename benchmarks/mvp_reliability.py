"""Local protected-only finite-wave reliability checks; no network or rate target."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from dataclasses import asdict
import hashlib
import gc
import json
import os
from pathlib import Path
import pickle
import platform
from statistics import median
import subprocess
import sys
import threading
import time
from typing import Any
import weakref

import pycompute_guard
from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, ResponseTimeoutError, RunOptions, inspect_resources
from pycompute_guard._trace import _GuardTrace, _trace_request_id
from benchmarks import workload, guard_trace, standalone

ITERATIONS = 7_000_000
OPERAND = 17
PAYLOAD = b'\x07' * 4096
CHECKSUM = workload.expected_checksum(ITERATIONS, OPERAND, len(PAYLOAD))
TRACE_CAP = 256
SAMPLE_SECONDS = 5
WAVE_MIN_SECONDS = 1.25
RUN_TIMEOUT = .2
QUEUE_RESPONSE_TIMEOUT = .04
HEALTHY_TIMEOUT = 5.
DURATION = 1800
SMOKE_DURATION = 8
WAVE_LIMIT = 1500  # independent safety cap; no catch-up waves
MODES = ('healthy', 'churn', 'q0')


def require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def sha(path: Path) -> str:
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def write_json(path: Path, row: Any) -> None:
    with path.open('x', encoding='utf-8') as stream:
        stream.write(json.dumps(row, indent=2, sort_keys=True, allow_nan=False) + '\n')


def append(path: Path, row: dict) -> None:
    with path.open('a', encoding='utf-8') as stream:
        stream.write(json.dumps(row, sort_keys=True, allow_nan=False) + '\n')


def read_delta(path: Path, offset: int) -> tuple[list[dict], int]:
    if not path.exists():
        return [], offset
    rows = []
    with path.open('rb') as stream:
        stream.seek(offset)
        while line := stream.readline(65536):
            require(len(rows) < 128 and len(line) < 65536, 'unexpectedly large per-wave evidence')
            if not line.endswith(b'\n'):
                break  # retry partial concurrent writer line on next poll
            rows.append(json.loads(line))
            offset = stream.tell()
    return rows, offset


def fixed_plan(mode: str, smoke: bool) -> dict:
    require(mode in MODES and type(smoke) is bool, 'invalid plan')
    return dict(schema=1, mode=mode, smoke=smoke, reference_certified=False,
                slots=1, queue=0 if mode == 'q0' else 2, iterations=ITERATIONS,
                operand=OPERAND, payload_bytes=len(PAYLOAD), payload_sha256=hashlib.sha256(PAYLOAD).hexdigest(),
                checksum=CHECKSUM, start_method='spawn', wave_min_seconds=WAVE_MIN_SECONDS,
                wave_limit=3 if mode == 'q0' else WAVE_LIMIT,
                duration=None if mode == 'q0' else SMOKE_DURATION if smoke else DURATION,
                watchdog_seconds=45 if smoke or mode == 'q0' else DURATION+120,
                healthy_response_seconds=HEALTHY_TIMEOUT, running_response_seconds=RUN_TIMEOUT,
                queued_response_seconds=QUEUE_RESPONSE_TIMEOUT, sample_seconds=SAMPLE_SECONDS,
                trend_windows=None if smoke or mode == 'q0' else [[60,360],[1500,1800]],
                trace_capacity=TRACE_CAP, max_callers_per_wave=5,
                expected_phases={'healthy':['success'], 'churn':['cancelled/timeout running','cancelled queued',
                                 'timeout queued','overloaded','success'], 'q0':['cancelled running','overloaded','success']}[mode])


def config(plan: dict) -> GuardConfig:
    return GuardConfig(max_workers=1, max_queue=plan['queue'], queue_timeout=None, response_timeout=None)


def process_snapshot(app: int) -> list[dict]:
    # ps itself is a transient child; exclude precisely its PID. No unrelated
    # process command lines are persisted. Group membership also finds a child
    # reparented unexpectedly; app starts in a dedicated session.
    proc = subprocess.Popen(['ps','-axo','pid=,ppid=,pgid=,rss=,state=,command='], stdout=subprocess.PIPE, text=True)
    stdout, _ = proc.communicate(timeout=5)
    require(proc.returncode == 0, 'ps failed')
    selected = []
    for line in stdout.splitlines():
        pid, ppid, pgid, rss, state, command = line.strip().split(None,5)
        if int(pid) != proc.pid and int(pgid) == app:
            selected.append(dict(pid=int(pid), ppid=int(ppid), pgid=int(pgid), rss_bytes=int(rss)*1024,
                                 state=state, command=command))
    return sorted(selected, key=lambda row: row['pid'])


def sample_assessment(sample: dict, start: dict, finish: dict) -> dict:
    before, after = sample['ps_before_ns'], sample['ps_after_ns']
    identity = (start['event'] == 'started' and finish['event'] == 'finished' and
                int(start['id']) == int(finish['id']) == sample['request_id'] and
                start['pid'] == finish['pid'] == sample['worker_pid'])
    comparable = (identity and start['monotonic_ns'] <= before <= after <= finish['monotonic_ns'])
    return dict(label='sample_assessment', wave=sample['wave'], request_id=sample['request_id'],
                worker_pid=sample['worker_pid'], ps_before_ns=before, ps_after_ns=after,
                invocation_start_ns=start['monotonic_ns'], invocation_finish_ns=finish['monotonic_ns'],
                comparable=comparable, reason=None if comparable else 'invocation_identity_or_interval_mismatch')


def drain_trace(trace: _GuardTrace, output: Path) -> list[dict]:
    # Keep every retained row and cumulative overflow observation before
    # asserting validity. The trace buffer itself is bounded.
    rows=[asdict(row) for row in trace.drain()]
    for row in rows:
        append(output/'trace.jsonl',row)
    append(output/'trace-drains.jsonl',dict(ns=time.monotonic_ns(), retained_rows=len(rows),
           first_sequence=rows[0]['sequence'] if rows else None,
           last_sequence=rows[-1]['sequence'] if rows else None, cumulative_dropped=trace.dropped))
    require(trace.dropped==0,'trace overflow')
    return rows


def memory_trend(samples: list[dict], windows: list[list[int]] | None) -> dict:
    if windows is None:
        return dict(status='not_applicable_short_trial')
    selected = [[s for s in samples if lo <= s['elapsed'] < hi] for lo, hi in windows]
    counts = [len(rows) for rows in selected]
    coverage = all(len(rows) >= 45 and rows[0]['elapsed'] <= lo+10 and rows[-1]['elapsed'] >= hi-10
                   and all(b['elapsed']-a['elapsed'] <= 10 for a,b in zip(rows,rows[1:]))
                   for rows,(lo,hi) in zip(selected,windows))
    populations = {tuple(row['pids']) for rows in selected for row in rows}
    if not coverage or len(populations) != 1:
        return dict(status='blocked', counts=counts, coverage=coverage, population_count=len(populations))
    first,last = [median([row['rss_bytes'] for row in rows]) for rows in selected]
    allowance = max(first*.1,32*1024**2)
    return dict(status='pass' if last <= first+allowance else 'fail', counts=counts,
                first_median_bytes=first,last_median_bytes=last,allowance_bytes=allowance,
                population=list(next(iter(populations))), windows=windows)


class Inspector:
    """Read actual pending WorkItems and pass through real submit unchanged."""
    def __init__(self, guard: ComputeGuard, output: Path) -> None:
        self.guard, self.output = guard, output
        self.pool = guard._executor.pool
        require(self.pool is not None, 'no pool')
        self.lock = threading.Lock()
        self.live: set[int] = set()
        self.refs: dict[int, weakref.ReferenceType] = {}
        self.peaks: Counter = Counter()
        self.bad = False
        self.timeout_ids: set[int] = set()
        original = self.pool.submit

        def submit(fn, *args, **kwargs):
            # Trusted fixed local workload: inspect only the actual serialized
            # envelope handed to the real stdlib pool, not a reconstructed one.
            data = args[-1]
            target, call_args, call_kwargs = pickle.loads(data)
            rid, n, operand, payload, path = call_args
            require(target is workload.observed_calibrated_work and not call_kwargs and not kwargs
                    and (n,operand,payload,path)==(ITERATIONS,OPERAND,PAYLOAD,str(output)), 'unexpected actual pool payload')
            rid = int(rid)
            with self.lock:
                if self.live or rid in self.live:
                    self.bad = True
                self.live.add(rid)
                self.peaks['actual_future'] = max(self.peaks['actual_future'], len(self.live))
                append(output/'backend.jsonl', dict(event='submit', id=rid, ns=time.monotonic_ns(),
                        live=sorted(self.live), serialized_bytes=len(data), payload_sha256=hashlib.sha256(payload).hexdigest()))
            future = original(fn,*args,**kwargs)
            def done(f):
                with self.lock:
                    if rid not in self.live or f.cancelled() or f.exception() is not None:
                        self.bad = True
                    self.live.discard(rid)
                    # Actual backend result independently decoded even when the
                    # caller no longer owns its response.
                    outcome = f.result()
                    value = pickle.loads(outcome.payload) if outcome.kind == 'success' else None
                    if value != CHECKSUM:
                        self.bad = True
                    append(output/'backend.jsonl',dict(event='done', id=rid, ns=time.monotonic_ns(),
                            live=sorted(self.live),kind=outcome.kind,checksum=value,pid=outcome.pid))
            future.add_done_callback(done)
            return future
        self.pool.submit = submit

    def snapshot(self, label: str) -> dict:
        g = self.guard
        waiting, active, pending = set(g._waiting), set(g._active), set(g._pending)
        with g._handoff_lock:
            lane_command=g._command
        records = waiting | active | pending | ({lane_command} if lane_command is not None else set())
        def rid(record):
            key=record.trace_key
            return key.request_id if key is not None else None
        def ids(group):
            return sorted(map(rid,group),key=lambda value: (-1 if value is None else value))
        def payload_size(args, index):
            # Never inspect/format arbitrary payload contents, and retain a
            # null observation if an unexpected shape cannot be measured.
            if -len(args)<=index<len(args) and isinstance(args[index],bytes):
                return len(args[index])
            return None
        for record in records:
            if rid(record) is not None:
                self.refs.setdefault(rid(record), weakref.ref(record))
        command = None if lane_command is None else rid(lane_command)
        # CPython standard-GIL: dict.copy is a point-in-time dict snapshot;
        # manager thread may retire an item immediately afterward. No claim
        # that the owner/backend snapshots form one atomic global observation.
        items = self.pool._pending_work_items.copy()
        pool_sizes = [payload_size(item.args,-1) for item in items.values()]
        owner_sizes = [payload_size(record.args,3) for record in records]
        work_ids=self.pool._work_ids.qsize()
        with self.lock:
            live = sorted(self.live)
            bad_backend=self.bad
        loop = asyncio.get_running_loop()
        timers = list(loop._scheduled)
        guard_timers = [h for h in timers if h._callback == g._timer_fired and not h.cancelled()]
        row = dict(label=label, ns=time.monotonic_ns(), waiting=ids(waiting), active=ids(active),
                   pending=ids(pending), owner_records=len(records), command=command, command_present=lane_command is not None,
                   lane_busy=g._busy, pool_pending_ids=list(items), pool_pending_payload_sizes=pool_sizes,
                   pool_pending_payload_bytes=sum(pool_sizes) if None not in pool_sizes else None,
                   pool_work_id_queue=work_ids, actual_live=live, backend_observation_bad=bad_backend,
                   owner_record_payload_sizes=owner_sizes, owner_record_payload_bytes=sum(owner_sizes) if None not in owner_sizes else None,
                   guard_timer=g._timer is not None, timer_token=g._timer_token is not None,
                   guard_scheduled_timers=len(guard_timers), loop_scheduled=len(timers),
                   loop_cancelled_timers=sum(h.cancelled() for h in timers), asyncio_tasks=len(asyncio.all_tasks()),
                   weak_records_alive=sorted(rid for rid,ref in self.refs.items() if ref() is not None))
        # Never discard measured violations by asserting before writing.
        append(self.output/'owner.jsonl',row)
        require(pending <= active and not active & waiting and len(active)<=1 and len(waiting)<=g._queue_capacity,
                'actual scheduler bounds')
        require(all(rid(record) is not None for record in records),'missing owner identity')
        require(lane_command is None or lane_command in active,'unowned lane command')
        require(work_ids<=1,'actual pool work-ID queue bound')
        require(len(items)<=1 and None not in pool_sizes,'actual pool pending bound or payload shape')
        require(all(size==len(PAYLOAD) for size in owner_sizes),'unexpected owner payload shape')
        require(not bad_backend and len(live)<=1,'actual submission/completion bound')
        require(len(guard_timers)<=1 and len(timers)<=16 and row['asyncio_tasks']<=6 and len(self.refs)<=256, 'timer/task/record accumulation')
        self.peaks['weak_records_alive']=max(self.peaks['weak_records_alive'],len(row['weak_records_alive']))
        for name in ('owner_records','pool_pending_payload_bytes','owner_record_payload_bytes','guard_scheduled_timers',
                     'loop_scheduled','loop_cancelled_timers','asyncio_tasks','pool_work_id_queue'):
            self.peaks[name]=max(self.peaks[name],row[name])
        self.peaks['pool_pending']=max(self.peaks['pool_pending'],len(items))
        return row

    def idle(self, label: str) -> None:
        row=self.snapshot(label)
        require(not any(row[key] for key in ('owner_records','command_present','lane_busy','pool_pending_ids','pool_work_id_queue','actual_live',
                    'guard_timer','timer_token','guard_scheduled_timers','loop_scheduled'))
                and row['asyncio_tasks']==1,'not fully drained: '+str(row))
        # A delivered timeout exception has a traceback cycle through run_with
        # and its Record. Natural cyclic GC may reclaim it later. Keep only
        # weak references, bound the number and verify after measurement GC.
        require(set(row['weak_records_alive'])<=self.timeout_ids,'unexpected live retired records')
        self.refs={rid:ref for rid,ref in self.refs.items() if ref() is not None}
        self.timeout_ids.intersection_update(self.refs)


def replay_wave(rows: list[dict], expected: dict[int, str], queue: int, sequence: int) -> tuple[int, Counter]:
    """Strict independent per-wave owner-state replay with no past-wave retention."""
    waiting: dict[int,None] = {}
    active: set[int] = set()
    pending: set[int] = set()
    history: dict[int,dict[str,dict]] = {rid:{} for rid in expected}
    counts: Counter = Counter()
    attempts: set[int] = set()
    previous_time = -1.
    for r in rows:
        require(guard_trace._valid(r) and r['sequence']==sequence+1,'bad trace row/sequence')
        sequence = r['sequence']
        require(previous_time<=r['time'],'nonmonotonic trace time')
        previous_time=r['time']
        event,rid,reason = r['event'],r['request_id'],r['reason']
        require(r['state']=='ready' and rid in history and event not in history[rid], 'foreign/duplicate trace event')
        h=history[rid]
        if h:
            require(r['attempt']==next(iter(h.values()))['attempt'],'changed attempt')
        if event in ('admit_reserved','admit_queued','reject'):
            require(not h and r['attempt'] not in attempts,'multiple admission decisions or attempt alias')
            attempts.add(r['attempt'])
            if event=='admit_reserved':
                require(not active and not waiting,'unsafe immediate reuse'); active.add(rid); pending.add(rid)
            elif event=='admit_queued':
                require(len(active)==1 and len(waiting)<queue,'bad queued admission'); waiting[rid]=None
            else:
                require(reason=='overloaded' and len(active)==1 and len(waiting)==queue,'wrong rejection')
        else:
            require('admit_reserved' in h or 'admit_queued' in h,'not admitted')
            first=h.get('admit_reserved') or h['admit_queued']
            if event!='handoff':
                require(all(r[k]==first[k] for k in ('response_deadline','queue_deadline')),'mutated deadlines')
            if event=='reserve':
                require(not active and next(iter(waiting),None)==rid and 'abandon' not in h and 'deliver' not in h and
                        r['time']<r['response_deadline'],
                        'unsafe FIFO reservation'); del waiting[rid]; active.add(rid); pending.add(rid)
            elif event=='queue_removed':
                require(rid in waiting and (reason=='abandon' and 'abandon' in h or reason=='expiry' and
                         r['response_deadline'] is not None and r['time']>=r['response_deadline']), 'unsafe queued removal')
                del waiting[rid]
            elif event=='dispatch':
                require(rid in pending and r['time']<r['response_deadline'],'dispatch without pending or expired'); pending.remove(rid)
            elif event=='handoff':
                require(rid in active and 'dispatch' in h and h['dispatch']['time']<=r['lane_taken_at']<=r['time'], 'bad handoff')
            elif event=='submit_ack':
                require(rid in active and reason=='accepted' and 'handoff' in h and
                        h['handoff']['lane_taken_at']==r['lane_taken_at']<=r['backend_at']<=r['time'] and
                        r['backend_at']<r['response_deadline'], 'bad/expired backend acceptance')
            elif event=='backend_observed':
                require(rid in active and reason=='success' and 'submit_ack' in h and
                        h['submit_ack']['backend_at']<=r['backend_at']<=r['time'],'backend not owned')
            elif event=='retire':
                require(rid in active and reason=='backend_completion' and 'backend_observed' in h,'retire without proof'); active.remove(rid)
            elif event=='abandon':
                require(reason=='cancelled' and 'deliver' not in h and (rid in active or rid in waiting),'bad abandonment')
            elif event=='deliver':
                require(reason==expected[rid] and (reason=='cancelled' and 'abandon' in h or
                        reason=='response_timeout' and r['response_deadline']<=r['time'] or
                        reason=='success' and 'retire' in h and r['time']<r['response_deadline']), 'bad delivery')
            else:
                raise ValueError('unexpected trace event '+event)
        h[event]=r
        require((len(waiting),len(active),len(pending))==(r['waiting'],r['active'],r['pending']) and
                len(waiting)<=queue and len(active)<=1 and pending<=active,'trace occupancy disagreement')
        for key in ('waiting','active','pending'):
            counts[key]=max(counts[key],r[key])
    require(not waiting and not active and not pending,'trace incomplete drain')
    for rid,h in history.items():
        outcome=expected[rid]
        if outcome=='overloaded':
            require(set(h)=={'reject'},'bad rejection history')
        else:
            require(h.get('deliver',{}).get('reason')==outcome,'missing terminal delivery')
            if 'dispatch' in h:
                require(all(k in h for k in ('handoff','submit_ack','backend_observed','retire')),'incomplete backend lifecycle')
            else:
                require('queue_removed' in h and 'admit_queued' in h and 'reserve' not in h,'unexpected no execution')
    return sequence,counts


def validate_lifetimes(worker_rows: list[dict], backend_rows: list[dict], callers: dict[int,dict],
                       execution_ids: list[int], running_abandoned: int | None, worker_pid: int) -> None:
    require([int(r['id']) for r in worker_rows]==[rid for rid in execution_ids for _ in range(2)],
            'unexpected worker invocation or missing execution')
    require([r['event'] for r in worker_rows]==['started','finished']*len(execution_ids),'worker event pairing')
    require([r['id'] for r in backend_rows]==[rid for rid in execution_ids for _ in range(2)] and
            [r['event'] for r in backend_rows]==['submit','done']*len(execution_ids),'actual backend lifecycle')
    previous_end=0
    for i,rid in enumerate(execution_ids):
        start,end=worker_rows[i*2:i*2+2]
        submit,done=backend_rows[i*2:i*2+2]
        require(start['pid']==end['pid']==done['pid']==worker_pid and
                start['iterations']==ITERATIONS and start['operand']==OPERAND and
                start['payload_size']==len(PAYLOAD) and start['payload_sha256']==submit['payload_sha256']==hashlib.sha256(PAYLOAD).hexdigest() and
                done['kind']=='success' and end['checksum']==done['checksum']==CHECKSUM and end['workload_cpu_ns']>0,
                'wrong worker payload/checksum/identity')
        require(submit['live']==[rid] and done['live']==[] and submit['serialized_bytes']>=len(PAYLOAD),
                'actual backend ownership/payload mismatch')
        require(previous_end<=submit['ns'] and callers[rid]['sent_ns']<=submit['ns']<=start['monotonic_ns']<end['monotonic_ns']<=done['ns'],
                'unsafe backend overlap or clock order')
        previous_end=done['ns']
        if rid==running_abandoned:
            require(start['monotonic_ns']<=callers[rid]['terminal_ns']<end['monotonic_ns'],
                    'running abandonment did not occur during actual invocation')
            if callers[rid]['outcome']=='cancelled':
                require(start['monotonic_ns']<=callers[rid]['cancel_ns']<=callers[rid]['terminal_ns'], 'running cancel receipt invalid')
        else:
            require(callers[rid]['outcome']=='success' and callers[rid]['terminal_ns']>=done['ns'] and
                    callers[rid]['checksum']==CHECKSUM, 'caller completion mismatch')


async def trial(plan: dict, output: Path) -> dict:
    mode,queue=plan['mode'],plan['queue']
    guard=ComputeGuard(config(plan))
    trace=_GuardTrace(TRACE_CAP)
    guard._trace=trace
    report=dict(valid=False, reference_certified=False, plan=plan, waves=0, measurement_elapsed=None,
                close_confirmed=False, invalid_reasons=[], outcome_counts={}, peaks={}, trace_events=0,
                actual_execution_count=0, memory_trend={'status':'not_observed'})
    sequence=0
    inspector=None
    workers=set()
    tasks: dict[int,asyncio.Task]={}
    sampled=[]
    sampled_incomparable=0
    sample_attempts=0
    worker_offset=backend_offset=0
    outcomes: Counter=Counter()
    trace_peaks: Counter=Counter()
    def trace_batch():
        return drain_trace(trace,output)
    try:
        before=process_snapshot(os.getpid())
        append(output/'process.jsonl',dict(label='before_start',rows=before))
        require({r['pid'] for r in before}=={os.getpid()}, 'unexpected starting process group')
        preflight=inspect_resources(config(plan))
        write_json(output/'resource-preflight.json',{**asdict(preflight), "observed_at": preflight.observed_at.isoformat()})
        require(preflight.budget is not None and (preflight.budget.max_workers,preflight.budget.max_queue)==(1,queue), 'preflight budget mismatch')
        await guard.start()
        write_json(output/'resources.json',{**asdict(guard.resources), "observed_at": guard.resources.observed_at.isoformat()})
        require(guard.state=='ready' and (guard._slots,guard._queue_capacity)==(1,queue),'budget/start mismatch')
        workers=set(guard._executor.initial_pids)
        require(len(workers)==1 and guard._executor.pool._mp_context.get_start_method()=='spawn', 'native spawn qualification missing')
        worker_pid=next(iter(workers))
        worker_path=output/f'worker-{worker_pid}.jsonl'
        ready=process_snapshot(os.getpid())
        append(output/'process.jsonl',dict(label='ready',rows=ready))
        pids={r['pid'] for r in ready}
        trackers=[r['pid'] for r in ready if 'multiprocessing.resource_tracker' in r['command']]
        require(len(trackers)==1 and pids=={os.getpid(),worker_pid,*trackers} and all(r['ppid']==os.getpid() for r in ready if r['pid']!=os.getpid()), 'unexpected ready process population')
        report['app_pid']=os.getpid(); report['worker_pid']=worker_pid; report['tracker_pid']=trackers[0]
        rows=trace_batch()
        require([r['state'] for r in rows]==['starting','ready'] and [r['event'] for r in rows]==['state','state'] and
                [r['sequence'] for r in rows]==[1,2],'startup trace missing')
        sequence=2
        inspector=Inspector(guard,output)
        await asyncio.sleep(.02)
        inspector.idle('initial_idle')
        started=time.monotonic()
        next_sample=0.
        while report['waves']<plan['wave_limit'] and (plan['duration'] is None or time.monotonic()-started<plan['duration']):
            wave=report['waves']
            wave_start=time.monotonic()
            base=wave*5+1
            a,b,c,d,e=range(base,base+5)
            callers: dict[int,dict]={}
            expected: dict[int,str]={}
            execution_ids=[a]
            if mode!='healthy': execution_ids.append(e)
            expected[a]='success' if mode=='healthy' else 'response_timeout' if mode=='churn' and wave%2 else 'cancelled'
            if mode=='churn': expected.update({b:'cancelled',c:'response_timeout',d:'overloaded',e:'success'})
            elif mode=='q0': expected.update({d:'overloaded',e:'success'})

            async def invoke(rid: int, deadline: float) -> None:
                token=_trace_request_id.set(rid)
                row=dict(id=rid,wave=wave,sent_ns=time.monotonic_ns(),response_timeout=deadline)
                callers[rid]=row
                append(output/'callers.jsonl',dict(event='send',**row))
                try:
                    result=await guard.run_with(RunOptions(response_timeout=deadline),workload.observed_calibrated_work,
                                                str(rid),ITERATIONS,OPERAND,PAYLOAD,str(output))
                    row.update(outcome='success',checksum=result)
                except asyncio.CancelledError:
                    row.update(outcome='cancelled')
                except OverloadedError:
                    row.update(outcome='overloaded')
                except ResponseTimeoutError:
                    row.update(outcome='response_timeout')
                except Exception as exc:
                    row.update(outcome='unexpected',error=type(exc).__name__+': '+str(exc))
                finally:
                    row['terminal_ns']=time.monotonic_ns()
                    append(output/'callers.jsonl',dict(event='terminal',**row))
                    _trace_request_id.reset(token)

            def send(rid,deadline=HEALTHY_TIMEOUT):
                tasks[rid]=asyncio.create_task(invoke(rid,deadline))
            def cancel(rid):
                ns=time.monotonic_ns()
                callers[rid]['cancel_ns']=ns
                append(output/'callers.jsonl',dict(event='cancel_receipt',id=rid,wave=wave,ns=ns))
                require(tasks[rid].cancel(),'cancellation lost before requested')
            async def wait(predicate, timeout=6.):
                stop=time.monotonic()+timeout
                while not predicate():
                    require(time.monotonic()<stop,'bounded wave wait expired')
                    await asyncio.sleep(.005)
            def first_started():
                rows,_=read_delta(worker_path,worker_offset)
                return bool(rows and rows[0]['event']=='started' and int(rows[0]['id'])==a)
            send(a,RUN_TIMEOUT if expected[a]=='response_timeout' else HEALTHY_TIMEOUT)
            await wait(first_started)
            row=inspector.snapshot('worker_started')
            require(row['active']==[a] and not row['waiting'] and row['pool_pending_ids'] and row['actual_live']==[a], 'actual running ownership missing')
            # Sample the same phase every time: first actual invocation, not
            # idle versus active mismatches. Churn mutations occur after sampling.
            sample=None
            sample_elapsed=time.monotonic()-started
            if sample_elapsed>=next_sample:
                ps_before_ns=time.monotonic_ns()
                snap=process_snapshot(os.getpid())
                ps_after_ns=time.monotonic_ns()
                sample_elapsed=ps_before_ns/1e9-started
                sample=dict(label='first_running',wave=wave,elapsed=sample_elapsed,request_id=a,worker_pid=worker_pid,
                            ps_before_ns=ps_before_ns,ps_after_ns=ps_after_ns,rows=snap)
                sample_attempts+=1
                append(output/'process.jsonl',sample)
                require({r['pid'] for r in snap}==pids and all(r['rss_bytes']>0 and not r['state'].startswith('Z') for r in snap) and
                        all(r['ppid']==os.getpid() for r in snap if r['pid']!=os.getpid()),'process population changed')
                next_sample=(int(sample_elapsed/SAMPLE_SECONDS)+1)*SAMPLE_SECONDS
            if mode=='churn':
                send(b); send(c,QUEUE_RESPONSE_TIMEOUT); send(d)
                await asyncio.sleep(0)
                row=inspector.snapshot('saturated')
                require(row['active']==[a] and row['waiting']==[b,c] and tasks[d].done() and callers[d]['outcome']=='overloaded','churn saturation absent')
                cancel(b)
                if expected[a]=='cancelled': cancel(a)
                await asyncio.sleep(0)
                row=inspector.snapshot('abandonment')
                require(row['active']==[a] and row['waiting']==[c] and b not in row['actual_live'], 'queued cancel or running retention missing')
                send(e)
                await asyncio.sleep(0)
                row=inspector.snapshot('backfill')
                require(row['active']==[a] and row['waiting']==[c,e],'unsafe backfill')
                await tasks[c]
                row=inspector.snapshot('queued_timeout')
                require(row['active']==[a] and row['waiting']==[e] and callers[c]['outcome']=='response_timeout','queued timeout not observed')
                await tasks[a]
                row=inspector.snapshot('running_caller_terminal')
                require(row['active']==[a] and row['actual_live']==[a] and row['waiting']==[e],'running timeout/cancel unsafe reuse')
            elif mode=='q0':
                send(d); await asyncio.sleep(0)
                row=inspector.snapshot('zero_queue_reject')
                require(row['active']==[a] and not row['waiting'] and callers[d]['outcome']=='overloaded','Q=0 reject absent')
                cancel(a); await tasks[a]
                row=inspector.snapshot('zero_queue_abandoned')
                require(row['active']==[a] and row['actual_live']==[a] and not row['waiting'],'Q=0 retention absent')
                await wait(lambda: not guard._active and not guard._busy)
                send(e)
            if mode!='healthy':
                def second_started():
                    rows,_=read_delta(worker_path,worker_offset)
                    return len(rows)>=3 and rows[2]['event']=='started' and int(rows[2]['id'])==e
                await wait(second_started)
                row=inspector.snapshot('replacement_started')
                require(row['active']==[e] and row['actual_live']==[e] and not row['waiting'],'replacement actual ownership missing')
            await asyncio.gather(*tasks.values())
            await wait(lambda: not guard._active and not guard._waiting and not guard._busy)
            # Drop caller tasks before checking unreachable Records and loop
            # timers; natural event-loop turns, not gc.collect() or clearing internals.
            tasks.clear()
            await asyncio.sleep(.03)
            inspector.timeout_ids.update(rid for rid,outcome in expected.items() if outcome=='response_timeout')
            inspector.idle('wave_drained')
            require({rid:r['outcome'] for rid,r in callers.items()}==expected,'unexpected caller outcome')
            worker_rows,worker_offset=read_delta(worker_path,worker_offset)
            backend_rows,backend_offset=read_delta(output/'backend.jsonl',backend_offset)
            validate_lifetimes(worker_rows,backend_rows,callers,execution_ids,a if mode!='healthy' else None,worker_pid)
            if sample is not None:
                assessment=sample_assessment(sample,worker_rows[0],worker_rows[1])
                append(output/'process.jsonl',assessment)
                if assessment['comparable']:
                    sampled.append(dict(elapsed=sample['elapsed'],pids=sorted(pids),rss_bytes=sum(r['rss_bytes'] for r in sample['rows'])))
                else:
                    sampled_incomparable+=1
            rows=trace_batch()
            sequence,peaks=replay_wave(rows,expected,queue,sequence)
            for key,value in peaks.items(): trace_peaks[key]=max(trace_peaks[key],value)
            # Cross-check admission and actual execution identities as well as
            # standalone caller and backend clocks.
            require([r['request_id'] for r in rows if r['event']=='submit_ack']==execution_ids,'trace/actual backend identities disagree')
            require(all(r['response_deadline'] is None or r['event']=='reject' or
                        r['response_deadline']>=callers[r['request_id']]['sent_ns']/1e9 for r in rows),'trace deadline precedes caller send')
            backend_by_id={(r['id'],r['event']):r for r in backend_rows}
            for r in rows:
                if r['event']=='submit_ack':
                    require(backend_by_id[(r['request_id'],'submit')]['ns']/1e9<=r['backend_at'],'actual submit/ack clock mismatch')
                elif r['event']=='backend_observed':
                    require(backend_by_id[(r['request_id'],'done')]['ns']/1e9<=r['backend_at'],'actual completion/observation clock mismatch')
                if r['event'] in ('admit_reserved','admit_queued'):
                    require(abs(r['response_deadline']-r['time']-callers[r['request_id']]['response_timeout'])<1e-6,'wrong deadline policy')
            outcomes.update(expected.values())
            report['actual_execution_count']+=len(execution_ids)
            report['waves']+=1
            append(output/'waves.jsonl',dict(wave=wave,expected=expected,execution_ids=execution_ids,
                   sequence=sequence,elapsed=time.monotonic()-started,valid=True))
            await asyncio.sleep(max(0.,WAVE_MIN_SECONDS-(time.monotonic()-wave_start)))
        report['measurement_elapsed']=time.monotonic()-started
        require(report['waves']>=3 and (mode=='q0' or report['measurement_elapsed']>=plan['duration']),'insufficient duration/waves')
        require(worker_path.stat().st_size==worker_offset and (output/'backend.jsonl').stat().st_size==backend_offset,
                'unreconciled backend events or partial record')
        require({p.name for p in output.glob('worker-*.jsonl')}=={worker_path.name},'unexpected worker evidence')
        report['memory_trend']=memory_trend(sampled,plan['trend_windows'])
        require(report['memory_trend']['status'] in ('pass','not_applicable_short_trial'),'memory trend failed or blocked')
        # Forensic check *after* natural-memory measurement; never use GC to
        # keep the soak stable or discard an in-run accumulation observation.
        report['post_measurement_gc_collected']=gc.collect()
        inspector.idle('post_measurement_gc')
        require(not inspector.refs,'retired records survive final cyclic collection')
    except Exception as exc:
        report['invalid_reasons'].append(type(exc).__name__+': '+str(exc))
    finally:
        if tasks:
            for task in tasks.values():
                if not task.done(): task.cancel()
            await asyncio.gather(*tasks.values(),return_exceptions=True)
            tasks.clear()
        try:
            await guard.close()
            await asyncio.sleep(.05)
            rows=trace_batch()
            if not report['invalid_reasons']:
                require([r['event'] for r in rows]==['state','shutdown_proven','state'] and
                        [r['state'] for r in rows]==['closing','closing','closed'] and
                        [r['sequence'] for r in rows]==list(range(sequence+1,sequence+4)), 'closure trace missing')
                sequence+=3
                inspector.idle('after_close')
            closed=process_snapshot(os.getpid())
            append(output/'process.jsonl',dict(label='after_close',rows=closed))
            require(guard.state=='closed' and not any(r['pid'] in workers for r in closed) and
                    all(r['pid']==os.getpid() or 'multiprocessing.resource_tracker' in r['command'] for r in closed),'pool cleanup unconfirmed')
            report['close_confirmed']=True
        except Exception as exc:
            report['invalid_reasons'].append('closure: '+type(exc).__name__+': '+str(exc))
        report.update(outcome_counts=dict(outcomes),trace_events=sequence,trace_dropped=trace.dropped,
                      peaks=dict(inspector.peaks) if inspector else {},trace_peaks=dict(trace_peaks),
                      memory_samples=len(sampled),memory_sample_attempts=sample_attempts,
                      memory_incomparable_samples=sampled_incomparable)
        report['valid']=not report['invalid_reasons'] and report['close_confirmed']
        write_json(output/'summary.json',report)
    return report


def source_hashes() -> dict:
    files=[*Path('benchmarks').glob('*.py'),*Path('src/pycompute_guard').glob('*.py'),
           *Path(pycompute_guard.__file__).resolve().parent.glob('*.py')]
    return {str(p.resolve()):sha(p) for p in files}


def run(args: argparse.Namespace) -> bool:
    output=args.output.resolve(); output.mkdir(parents=True)
    plan=fixed_plan(args.mode,args.smoke)
    write_json(output/'plan.json',plan)
    import importlib.metadata
    manifest=dict(reference_certified=False, purpose='local standalone protected reliability only',
                  command=[sys.executable,'-m','benchmarks.mvp_reliability',*sys.argv[1:]],
                  candidate=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
                  git_status=subprocess.check_output(['git','status','--porcelain'],text=True),
                  python=sys.version,executable=sys.executable,platform=platform.platform(),uname=list(platform.uname()),
                  deps={d.metadata['Name']:d.version for d in importlib.metadata.distributions()},
                  cpu_logical=os.cpu_count(), runtime_source=pycompute_guard.__file__,source_hashes=source_hashes(),
                  plan_sha256=sha(output/'plan.json'),planned_at_unix=time.time())
    write_json(output/'manifest.json',manifest)
    result=dict(executed=args.execute, valid=False, reference_certified=False, manifest_sha256=sha(output/'manifest.json'))
    if args.execute:
        directory=output/'trial'; directory.mkdir()
        command=[sys.executable,'-m','benchmarks.mvp_reliability','_trial',str(output),result['manifest_sha256']]
        timed_out=interrupted=cleanup=False
        with (directory/'stdout.log').open('xb') as stdout,(directory/'stderr.log').open('xb') as stderr:
            child=subprocess.Popen(command,stdout=stdout,stderr=stderr,start_new_session=True)
            try:
                child.wait(timeout=plan['watchdog_seconds'])
            except subprocess.TimeoutExpired: timed_out=True
            except KeyboardInterrupt: interrupted=True
            gone=not (timed_out or interrupted) and standalone.wait_gone(child.pid)
            if not gone:
                cleanup=True
                try: os.killpg(child.pid,9)
                except ProcessLookupError: pass
                try: child.wait(timeout=10)
                except subprocess.TimeoutExpired: pass
                gone=child.poll() is not None and standalone.wait_gone(child.pid)
        result.update(command=command,pid=child.pid,returncode=child.returncode,watchdog_expired=timed_out,
                      interrupted=interrupted,external_cleanup_attempted=cleanup,process_group_gone_observed=gone)
        try:
            summary=json.loads((directory/'summary.json').read_text())
            result['valid']=bool(summary['valid'] and summary['close_confirmed'] and child.returncode==0 and gone and not cleanup and source_hashes()==manifest['source_hashes']
                                 and sha(output/'plan.json')==manifest['plan_sha256']
                                 and sha(output/'manifest.json')==result['manifest_sha256'])
        except Exception as exc: result['summary_error']=str(exc)
    write_json(output/'supervisor.json',result)
    write_json(output/'sha256.json',{str(p.relative_to(output)):sha(p) for p in sorted(output.rglob('*')) if p.is_file()})
    return result['valid'] if args.execute else True


def main() -> None:
    if len(sys.argv)>1 and sys.argv[1]=='_trial':
        _,_,path,digest=sys.argv
        output=Path(path)
        require(sha(output/'manifest.json')==digest,'manifest changed')
        manifest=json.loads((output/'manifest.json').read_text())
        plan=json.loads((output/'plan.json').read_text())
        require(sha(output/'plan.json')==manifest['plan_sha256'] and plan==fixed_plan(plan['mode'],plan['smoke']) and
                source_hashes()==manifest['source_hashes'],'frozen evidence/settings changed')
        require(os.getpid()==os.getpgrp(),'dedicated process group required')
        result=asyncio.run(trial(plan,output/'trial'))
        raise SystemExit(0 if result['valid'] else 1)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode',choices=MODES,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--smoke',action='store_true',help='short check; never sustained evidence')
    parser.add_argument('--execute',action='store_true',help='opt in; otherwise write frozen plan only')
    args=parser.parse_args()
    if sys.platform!='darwin' or not Path('src/pycompute_guard/guard.py').is_file():
        parser.error('run from local macOS checkout root only')
    if args.output.exists(): parser.error('output exists; never overwrite evidence')
    raise SystemExit(0 if run(args) else 1)


if __name__=='__main__':
    main()
