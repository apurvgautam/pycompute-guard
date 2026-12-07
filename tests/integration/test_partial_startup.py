"""Real initial-process/manager boundary faults in isolated, watched processes."""
from __future__ import annotations

import asyncio
import concurrent.futures.process as futures_process
import multiprocessing as mp
import os
from pathlib import Path
import sys
import threading
import time
import traceback
from multiprocessing.connection import wait
from unittest.mock import patch

import pytest

from pycompute_guard import ComputeGuard, GuardConfig, LifecycleError, ShutdownError, UnavailableError
from pycompute_guard._trace import _GuardTrace
from pycompute_guard import _executor


_REAL_WORKER = futures_process._process_worker
_WORKER_DIR = "PCG_STARTUP_FAULT_TEST_WORKER_DIR"


def _application_marker(path):
    Path(path).write_text(str(os.getpid()))


def _watched_worker(*args):
    """Record an independent worker witness; otherwise use the real worker.

    The daemon is a test containment measure only, not Guard functionality.
    The worker exits on loss of its exact multiprocessing parent handle or
    after a last-resort wall-clock bound, even if the queue reader hangs.
    """
    directory = Path(os.environ[_WORKER_DIR])
    parent = mp.parent_process()
    assert parent is not None
    pid = os.getpid()
    witness = directory / f"worker-{pid}-{parent.pid}"
    witness.touch()

    def watchdog():
        deadline = time.monotonic() + 50
        while time.monotonic() < deadline:
            if not parent.is_alive():
                break
            time.sleep(.05)
        (directory / f"watchdog-{pid}").touch()
        os._exit(91)

    threading.Thread(target=watchdog, daemon=True).start()
    _REAL_WORKER(*args)


def _crashing_initializer(gate, barrier):
    # Fault occurs AFTER the real manager was started and the startup gate
    # is released, not during fake executor construction/submission.
    gate.wait()
    os._exit(23)


async def _exercise(directory: Path, fault: str, workers: list):
    # Process.start is a different observation surface from pool._processes.
    # Keep exact multiprocessing Process handles (OS exit sentinels), not
    # just numeric PIDs which could be reused, even after pool shutdown.
    spawn_process = type(mp.get_context("spawn").Process())
    real_start = spawn_process.start
    manager = futures_process._ExecutorManagerThread
    real_manager_init = manager.__init__
    real_shutdown = futures_process.ProcessPoolExecutor.shutdown
    real_submit = futures_process.ProcessPoolExecutor.submit
    boundary_entered = threading.Event()
    release_boundary = threading.Event()
    submitted = []
    pools = []
    shutdown = []

    def capture_start(process):
        real_start(process)
        workers.append(process)
        if fault == "after-launch":
            # Real OS process exists, but ProcessPoolExecutor._spawn_process
            # has not yet registered it. Inject at the launch return boundary.
            assert len(pools) == 1 and process.pid not in pools[0]._processes
            assert pools[0]._executor_manager_thread is None
            pause_with_live_worker()
            raise RuntimeError("synthetic post-launch fault")

    def observe_submit(pool, fn, *args, **kwargs):
        submitted.append(fn)
        pools.append(pool)
        return real_submit(pool, fn, *args, **kwargs)

    def pause_with_live_worker():
        # Ensure the actual spawned child entered the worker process target.
        assert len(workers) == 1
        worker = workers[0]
        witness = directory / f"worker-{worker.pid}-{os.getpid()}"
        deadline = time.monotonic() + 10
        while not witness.exists() and time.monotonic() < deadline:
            time.sleep(.01)
        assert witness.exists()
        assert not wait([worker.sentinel], timeout=0)
        boundary_entered.set()
        assert release_boundary.wait(10)

    def injected_manager_init(thread, pool):
        # CPython has launched an initial spawn worker before constructing
        # the manager. At this boundary the worker is registered in the pool.
        assert fault != "after-launch"
        assert len(workers) == 1 and pool._processes[workers[0].pid] is workers[0]
        assert pool._executor_manager_thread is None
        pause_with_live_worker()
        if fault == "before-manager":
            raise RuntimeError("synthetic manager construction fault")
        real_manager_init(thread, pool)

    def observe_shutdown(pool, *args, **kwargs):
        assert not args and kwargs == {"wait": True, "cancel_futures": False}
        real_shutdown(pool, *args, **kwargs)
        shutdown.append([bool(wait([p.sentinel], timeout=0)) for p in workers])

    guard = ComputeGuard(GuardConfig(max_workers=1, max_queue=0))
    guard._trace = _GuardTrace(128)
    application = directory / "application-called"
    unconfirmed = fault in {"after-launch", "before-manager"}
    initializer = _executor._initialize if unconfirmed else _crashing_initializer

    with (patch.object(spawn_process, "start", capture_start),
          patch.object(futures_process, "_process_worker", _watched_worker),
          patch.object(manager, "__init__", injected_manager_init),
          patch.object(futures_process.ProcessPoolExecutor, "submit", observe_submit),
          patch.object(futures_process.ProcessPoolExecutor, "shutdown", observe_shutdown),
          patch.object(_executor, "_initialize", initializer)):
        starting = asyncio.create_task(guard.start())
        try:
            assert await asyncio.to_thread(boundary_entered.wait, 12), "startup boundary not reached"
            assert guard.state == "starting"
            with pytest.raises(UnavailableError):
                await guard.run(_application_marker, str(application))
            assert submitted == [_executor._probe]
            assert not application.exists()
        finally:
            release_boundary.set()

        error = ShutdownError if unconfirmed else UnavailableError
        with pytest.raises(error):
            await starting
        assert len(workers) == 1
        worker = workers[0]
        assert submitted == [_executor._probe]
        assert not application.exists()
        assert not guard._active and not guard._pending and not guard._waiting
        assert guard._command is None and not guard._busy
        assert guard.resources is not None
        assert guard.resources.worker_context.initial_checked == 0
        assert guard._trace.dropped == 0
        trace = guard._trace.drain()
        states = [event.state for event in trace if event.event == "state"]
        assert states[:2] == ["starting", "failed"]
        assert "ready" not in states
        assert not any(event.event in {"admit_reserved", "admit_queued", "dispatch"} for event in trace)

        if unconfirmed:
            # Public shutdown returned but the OS process exit sentinel is
            # NOT ready: it did not join. The Guard must retain uncertainty.
            assert shutdown == [[False]]
            assert guard.state == "failed"
            assert not wait([worker.sentinel], timeout=0)
            assert worker.exitcode is None
            assert states == ["starting", "failed"]
            assert sum(e.event == "shutdown_unproven" for e in trace) == 1
            assert not any(e.event == "shutdown_proven" for e in trace)
            with pytest.raises(ShutdownError):
                await guard.close()
            with pytest.raises(UnavailableError):
                await guard.run(_application_marker, str(application))
            assert submitted == [_executor._probe]
            assert not application.exists()
            assert not wait([worker.sentinel], timeout=0)
            # Test external cleanup only; do not pretend the Guard joined.
            worker.terminate()
            worker.join(timeout=5)
            assert wait([worker.sentinel], timeout=0)
            assert worker.exitcode is not None
            with pytest.raises(ShutdownError):
                await guard.close()
            assert guard.state == "failed"
        else:
            # A real failure from a running manager can be retired. Check
            # the independent exit sentinel AT shutdown return, not after
            # the test process exits or after the harness kills anything.
            assert shutdown == [[True]]
            assert wait([worker.sentinel], timeout=0)
            assert worker.exitcode == 23
            assert guard.state == "closed"
            assert states == ["starting", "failed", "closed"]
            assert sum(e.event == "shutdown_proven" for e in trace) == 1
            assert not any(e.event == "shutdown_unproven" for e in trace)
            await guard.close()

        with pytest.raises(UnavailableError):
            await guard.run(_application_marker, str(application))
        with pytest.raises(LifecycleError):
            await guard.start()
        assert submitted == [_executor._probe]
        assert not application.exists()
        assert len(shutdown) == 1
        assert not mp.active_children()
        assert not list(directory.glob("watchdog-*"))


def _scenario(directory, fault):
    path = Path(directory)
    os.environ[_WORKER_DIR] = directory
    workers = []
    try:
        asyncio.run(_exercise(path, fault, workers))
    except BaseException:
        (path / "scenario-error").write_text(traceback.format_exc())
        raise
    finally:
        # Reap only handles actually launched by this isolated scenario,
        # including on assertion failure. Never enumerate or signal by PID.
        for worker in workers:
            if not wait([worker.sentinel], timeout=0):
                worker.terminate()
            worker.join(timeout=5)
            if not wait([worker.sentinel], timeout=0):
                worker.kill()
                worker.join(timeout=5)
            assert wait([worker.sentinel], timeout=0), "test cleanup unconfirmed"
            worker.close()
    (path / "scenario-complete").touch()


@pytest.mark.parametrize("fault", ["after-launch", "before-manager", "initializer-crash"])
def test_real_partial_startup_retirement(tmp_path, fault):
    # These hooks describe a CPython implementation boundary; an unsupported
    # runtime cannot silently substitute a fake test for real evidence.
    if sys.implementation.name != "cpython" or not (3, 11) <= sys.version_info[:2] <= (3, 14):
        pytest.skip("partial-startup injection targets supported CPython 3.11–3.14")
    if not hasattr(futures_process, "_ExecutorManagerThread") or not hasattr(futures_process, "_process_worker"):
        pytest.skip("required CPython worker/manager boundary unavailable")

    scenario = mp.get_context("spawn").Process(target=_scenario, args=(str(tmp_path), fault))
    scenario.start()
    try:
        scenario.join(timeout=35)
        if scenario.is_alive():
            pytest.fail("external startup-fault watchdog expired; retirement evidence unconfirmed")
        error = tmp_path / "scenario-error"
        assert scenario.exitcode == 0, error.read_text() if error.exists() else "isolated scenario failed"
        assert (tmp_path / "scenario-complete").exists()
    finally:
        # The only signal here is to our own exact scenario process handle.
        # On watchdog failure, the test workers independently exit on this
        # parent's death or their own finite watchdog bound.
        if scenario.is_alive():
            scenario.terminate()
            scenario.join(timeout=5)
        if scenario.is_alive():
            scenario.kill()
            scenario.join(timeout=5)
        assert not scenario.is_alive(), "scenario cleanup unconfirmed"
        scenario.close()
