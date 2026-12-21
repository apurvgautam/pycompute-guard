"""Shared client worker and RPC observations for occupied reopen witnesses."""
from __future__ import annotations

import asyncio
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

from pycompute_guard import ComputeGuard, GuardConfig, OverloadedError, RunOptions, SharedConfig
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, Result
from pycompute_guard._shared_rpc import _SharedRpc

if __package__:
    from .shared_dns_guard_client import until, work
    from .shared_dns_witness import require
else:
    from shared_dns_guard_client import until, work
    from shared_dns_witness import require


def bounded_work(directory: str, name: str, value: int) -> dict:
    # This module is also injected into the existing unbounded hybrid image.
    sys.path.append('/example')
    from app import work as cpu_work
    from read_limits import worker_report

    root = Path(directory)
    (root / (name + '.probe')).write_text(json.dumps(worker_report()))
    result = work(directory, name, value)
    result['checksum'] = cpu_work()['checksum']
    (root / (name + '.finished')).touch()
    return result


async def client(config_file: Path, root: Path, role: str, coordinator: str, mode: str = '') -> None:
    config = SharedConfig(**json.loads(config_file.read_text()))
    require(role in {'holder', 'contender'}, 'Unexpected client role')
    label = 'a' if role == 'holder' else 'b'
    require(config.project_id == f'project-{label}' and config.slot_id == f'slot-{label}',
            'Unexpected fixture enrollment')
    require((config.acquire_url, config.observe_url, config.settlement_url) ==
            tuple(f'https://{IPv4Address(coordinator)}:{port}' for port in (8743, 8744, 8745)),
            'Unexpected coordinator origins')
    require(mode in {'', 'bounded'}, 'Unexpected witness mode')
    await reopen(config, root, role, bounded=mode == 'bounded')


async def reopen(config: SharedConfig, root: Path, role: str, *, bounded: bool = False) -> None:
    require(role in {'holder', 'contender'}, 'Unexpected client role')
    guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=1, queue_timeout=None,
                                     response_timeout=90), shared=config)
    original = _SharedRpc.run
    expected_fields = None
    acknowledged = asyncio.Event()
    workers = {}

    def emit(event, **data):
        print(json.dumps({'event': event, 'project': config.project_id,
                          'parent_pid': os.getpid(), **data}), flush=True)

    async def signal(name):
        await until(lambda: (root / name).is_file())

    async def observe_complete(rpc, request, emit_reply):
        nonlocal expected_fields
        if role != 'holder' or request.operation != Operation.COMPLETE or request.fields['seq'] != 1:
            return await original(rpc, request, emit_reply)
        fields = dict(request.fields)
        require((fields['lane'], fields['generation'], fields['reason']) == (1, 1, 'RETIRED'),
                'Unexpected original completion identity')
        if expected_fields is None:
            expected_fields = fields
        else:
            require(fields == expected_fields, 'Completion retry changed the request')
        replies = []

        def witnessed(reply):
            replies.append(reply)
            emit_reply(reply)

        joined = await original(rpc, request, witnessed)
        require(joined and len(replies) == 1, 'Completion attempt did not positively join')
        reply = replies[0]
        if reply != ErrorCode.UNAVAILABLE:
            require(isinstance(reply, Result), 'Unexpected completion result')
            require(all(reply.fields[key] == fields[key] for key in
                        ('domain_id', 'generation', 'boot_nonce', 'lane', 'seq')),
                    'Completion acknowledgement changed identity')
            require(reply.fields['slot_id'] == config.slot_id
                    and (reply.fields['state'], reply.fields['reason'], reply.fields['origin'],
                         reply.fields['uncertain']) == ('SETTLED', 'RETIRED', 'CLIENT', False),
                    'Missing exact terminal acknowledgement')
            acknowledged.set()
        return joined

    async def worker_job(name, value, *, cancel=False, contend=False):
        marker = root / (name + '.started')
        running = asyncio.create_task(guard.run(bounded_work if bounded else work, str(root), name, value))
        if contend:
            emit('submitted', job=name)
        try:
            await until(lambda: marker.exists() or running.done())
            require(marker.is_file(), 'Expected a real worker invocation')
            started = json.loads(marker.read_text())
            pid = started['pid']
            require(pid != os.getpid() and started['ppid'] == os.getpid(),
                    'Unrelated worker process')
            stat = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
            parent_pid, start_ticks = int(stat[1]), int(stat[19])
            require(parent_pid == os.getpid() and workers.setdefault(pid, start_ticks) == start_ticks,
                    'Unexpected kernel worker identity')
            evidence = {'probe': json.loads((root / (name + '.probe')).read_text())} if bounded else {}
            emit('started', job=name, worker_pid=pid, worker_start_ticks=start_ticks, **evidence)
            if cancel:
                await signal(name + '.cancel')
                running.cancel()
                try:
                    await running
                except asyncio.CancelledError:
                    require(not (root / (name + '.finished')).exists(), 'Work ended before caller cancellation')
                    emit('caller_cancelled', job=name, worker_pid=pid)
                else:
                    raise RuntimeError('Caller did not cancel')
                await until(lambda: (root / (name + '.finished')).is_file())
            else:
                result = await running
                require((result['pid'], result['value']) == (pid, value)
                        and (not bounded or type(result['checksum']) is int), 'Unexpected worker result')
            if name == 'original':
                await asyncio.wait_for(acknowledged.wait(), timeout=15)
            await until(lambda: not guard._active and not guard._waiting, seconds=15)
            if cancel:
                emit('retired', job=name, worker_pid=pid, active=0, waiting=0)
            else:
                emit('result', job=name, worker_pid=pid, value=value, active=0, waiting=0,
                     exact_ack=name == 'original' and acknowledged.is_set())
        finally:
            if not running.done():
                (root / (name + '.release')).touch()
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)

    with patch.object(_SharedRpc, 'run', observe_complete):
        async with guard:
            emit('ready')
            if role == 'holder':
                await signal('original.go')
                await worker_job('original', 11)
                await signal('fresh.go')
                await worker_job('fresh', 12)
                if bounded:
                    await signal('cancelled.go')
                    await worker_job('cancelled', 13, cancel=True)
                require(len(workers) == 1, 'Reopening replayed work in a different worker')
            else:
                await signal('reject.go')
                marker = root / 'reject.started'
                try:
                    await guard.run_with(RunOptions(queue_timeout=0), work, str(root), 'reject', -1)
                except OverloadedError:
                    require(not marker.exists(), 'Rejected worker invocation occurred')
                    emit('rejected', job='reject', no_worker=True)
                else:
                    raise RuntimeError('Uncertain occupied capacity did not reject contender')
                if bounded:
                    await signal('contend.go')
                    await worker_job('contend', 21, contend=True)
            await signal('close')
        require(guard.state == 'closed', 'Guard did not close')
    if role == 'contender':
        require(not (root / 'reject.started').exists(), 'Rejected worker marker appeared before close')
    require(all(not Path(f'/proc/{pid}').exists() for pid in workers), 'Worker was not physically reaped')
    emit('closed', reaped_workers=sorted(workers))


if __name__ == '__main__':
    asyncio.run(client(Path(sys.argv[1]), Path(sys.argv[2]), *sys.argv[3:]))
