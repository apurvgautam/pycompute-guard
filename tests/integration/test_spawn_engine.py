import asyncio
import os
from concurrent.futures.process import BrokenProcessPool

import pytest

from pycompute_guard import (
    ComputeGuard, GuardConfig, InvalidCallableError, RunOptions, SerializationError,
    WorkerError, UnavailableError,
)


def work(value, *, offset):
    return os.getpid(), value + offset


def work_with_estimate(value, *, estimated_bytes):
    return os.getpid(), value + estimated_bytes


@pytest.mark.asyncio
@pytest.mark.parametrize("budget", [None, 10])
async def test_spawn_preserves_callable_estimated_bytes_keyword(budget):
    default = 7 if budget else None
    async with asyncio.timeout(15):
        async with ComputeGuard(GuardConfig(
            max_workers=1, memory_budget_bytes=budget, default_estimated_bytes=default,
        )) as guard:
            pid, result = await guard.run(work_with_estimate, 2, estimated_bytes=100)
            assert pid != os.getpid()
            assert result == 102
            if budget:
                opts = RunOptions(estimated_bytes=4)
                with pytest.raises(SerializationError):
                    await guard.run_with(opts, work_with_estimate, lambda: None, estimated_bytes=10)
                assert guard._active_estimated_bytes == 0
                assert await guard.run_with(opts, work_with_estimate, 3, estimated_bytes=200) == (pid, 203)
            assert guard._active_estimated_bytes == 0


def failure(kind):
    if kind == "timeout":
        raise TimeoutError("private")
    if kind == "cancel":
        raise asyncio.CancelledError()
    raise BrokenProcessPool("user error")


def bad_result():
    return lambda: None


def crash():
    os._exit(13)


@pytest.mark.asyncio
async def test_spawn_roundtrip_and_user_errors():
    async with asyncio.timeout(15):
        async with ComputeGuard(GuardConfig(max_workers=1)) as guard:
            pid, result = await guard.run(work, 2, offset=3)
            assert pid != os.getpid()
            assert result == 5
            assert guard.resources.worker_context.initial_checked == 1
            for kind in ("timeout", "cancel", "broken"):
                with pytest.raises(WorkerError):
                    await guard.run(failure, kind)
            with pytest.raises(SerializationError) as exc:
                await guard.run(bad_result)
            assert exc.value.stage == "result"
            with pytest.raises(SerializationError) as exc:
                await guard.run(work, lambda: None, offset=3)
            assert exc.value.stage == "argument"
            with pytest.raises(InvalidCallableError):
                await guard.run(lambda: None)
            assert guard.state == "ready"


@pytest.mark.asyncio
async def test_spawn_crash():
    async with asyncio.timeout(15):
        guard = ComputeGuard(GuardConfig(max_workers=1))
        await guard.start()
        with pytest.raises(UnavailableError):
            await guard.run(crash)
        await guard.close()
        assert guard.state == "closed"


def blocked(marker):
    from pathlib import Path
    import time

    Path(marker).write_text(str(os.getpid()))
    release = Path(marker + ".release")
    stop = time.monotonic() + 25
    while not release.exists() and time.monotonic() < stop:
        time.sleep(.01)


@pytest.mark.asyncio
async def test_spawn_crash_with_live_peer(tmp_path):
    import multiprocessing
    from pycompute_guard import inspect_resources
    report = inspect_resources()
    if report.cpu.effective_ceiling is None or report.cpu.effective_ceiling < 2:
        pytest.skip("two worker test requires independently observed capacity")
    before = {p.pid for p in multiprocessing.active_children()}
    async with asyncio.timeout(15):
        guard = ComputeGuard(GuardConfig(max_workers=2))
        await guard.start()
        marker = tmp_path / "peer"
        peer = asyncio.create_task(guard.run(blocked, str(marker)))
        try:
            while not marker.exists():
                await asyncio.sleep(.01)
            with pytest.raises(UnavailableError):
                await guard.run(crash)
            with pytest.raises(UnavailableError):
                await peer
        finally:
            marker.with_name(marker.name + ".release").touch()
            await guard.close()
            await asyncio.gather(peer, return_exceptions=True)
        assert guard.state == "closed"
        assert {p.pid for p in multiprocessing.active_children()} <= before


@pytest.mark.asyncio
async def test_spawn_repeated_running_abandonment_drains_before_reuse(tmp_path):
    import multiprocessing
    from pycompute_guard import OverloadedError

    before = {p.pid for p in multiprocessing.active_children()}
    async with asyncio.timeout(15):
        async with ComputeGuard(GuardConfig(max_workers=1, max_queue=0)) as guard:
            worker_pid = None
            for wave in range(3):
                marker = tmp_path / f"abandoned-{wave}"
                task = asyncio.create_task(guard.run(blocked, str(marker)))
                try:
                    while not marker.exists() or not marker.read_text():
                        await asyncio.sleep(.01)
                    pid = int(marker.read_text())
                    assert pid != os.getpid()
                    if worker_pid is None:
                        worker_pid = pid
                    assert pid == worker_pid
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                    assert len(guard._active) == 1
                    for _ in range(10):
                        with pytest.raises(OverloadedError):
                            await guard.run(work, wave, offset=1)
                        assert len(guard._active) == 1
                finally:
                    marker.with_name(marker.name + ".release").touch()
                    await asyncio.gather(task, return_exceptions=True)

                # Do not submit another call until the abandoned invocation
                # actually returns and its backend completion releases the slot.
                while guard._active:
                    await asyncio.sleep(.01)
                pid, result = await guard.run(work, wave, offset=1)
                assert pid == worker_pid
                assert result == wave + 1
        assert guard.state == "closed"
        assert {p.pid for p in multiprocessing.active_children()} <= before
