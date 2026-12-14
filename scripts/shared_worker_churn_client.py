"""Single-process ASGI application and spawnable work for native churn trials."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, suppress
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import sys
import time

if __package__:
    from .shared_deployed_recovery_client import publish, require
else:
    from shared_deployed_recovery_client import publish, require


def run_work(root: str, parent: int, value: int) -> dict:
    path = Path(root)
    pid = os.getpid()
    require(os.getppid() == parent, 'Executor worker started under the wrong parent')
    entered = time.monotonic_ns()
    publish(path / 'entered.json', {'pid': pid, 'parent': parent, 'entered_ns': entered})
    deadline = time.monotonic() + 95
    while time.monotonic() < deadline:
        adopted = os.getppid()
        challenge = path / 'challenge'
        if adopted != parent and challenge.exists() and not (path / 'answered.json').exists():
            publish(path / 'answered.json', {'pid': pid, 'parent': adopted, 'nonce': challenge.read_text()})
        if (path / 'release').exists():
            finished = time.monotonic_ns()
            publish(path / 'finished.json', {'pid': pid, 'parent': adopted, 'finished_ns': finished})
            if adopted != parent:
                os._exit(0)
            return {'pid': pid, 'value': sum(value for _ in range(value))}
        time.sleep(.015)
    if os.getppid() != parent:
        os._exit(74)
    raise RuntimeError('Synthetic work exceeded its watchdog')


def held(guard) -> dict:
    """Read local reservations from the owning event loop at an HTTP barrier."""
    identity = guard._registration_driver.registration.identity
    return {
        'pid': os.getpid(),
        'time_ns': time.monotonic_ns(),
        'workers': guard._slots,
        'held_bytes': guard._active_estimated_bytes,
        'registration': {
            'slot_id': identity.slot_id, 'project_id': identity.project_id, 'lanes': identity.lanes,
            'generation': identity.generation, 'nonce_sha256': hashlib.sha256(identity.boot_nonce.encode()).hexdigest(),
        } if identity is not None else None,
        'claims': [
            {'phase': record.phase.name, 'estimated_bytes': record.estimated_bytes}
            for record in guard._active
        ],
    }


def serve(settings: dict, listener_fd: int) -> None:
    # The gate in the supervisor keeps the interpreter from importing the
    # application or creating the FastAPI lifespan until membership is verified.
    require(Path('/proc/self/cgroup').read_text().splitlines() == [f"0::{settings['cgroup']}"],
            'App did not start within its assigned cgroup')
    from fastapi import FastAPI, HTTPException
    import uvicorn

    from pycompute_guard import (
        ComputeGuard, GuardConfig, OverloadedError, QueueTimeoutError, RunOptions,
        SharedConfig, UnavailableError,
    )

    root = Path(settings['root'])
    memory = settings['memory_budget_bytes']
    shared = SharedConfig(**json.loads(Path(settings['shared']).read_text()))

    async def watch_close():
        while not (root / 'close').exists():
            await asyncio.sleep(.025)
        server.should_exit = True

    @asynccontextmanager
    async def lifespan(app):
        guard = ComputeGuard(GuardConfig(
            max_workers=1, max_queue=1, queue_timeout=12, response_timeout=80,
            memory_budget_bytes=memory, default_estimated_bytes=memory,
        ), shared=shared)
        async with guard:
            app.state.guard = guard
            watcher = asyncio.create_task(watch_close())
            try:
                yield
            finally:
                watcher.cancel()
                with suppress(asyncio.CancelledError):
                    await watcher
        publish(root / 'closed.json', held(guard))

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get('/state')
    async def state():
        return held(app.state.guard)

    @app.post('/work/{job}')
    async def work(job: str, immediate: bool = False):
        if re.fullmatch(r'[a-z][a-z0-9-]{0,47}', job) is None:
            raise HTTPException(status_code=400)
        directory = root / job
        if not directory.is_dir():
            raise HTTPException(status_code=404)
        try:
            return await app.state.guard.run_with(
                RunOptions(queue_timeout=0 if immediate else 'default'),
                run_work, str(directory), os.getpid(), 7,
            )
        except (OverloadedError, QueueTimeoutError) as exc:
            raise HTTPException(status_code=429) from exc
        except UnavailableError as exc:
            raise HTTPException(status_code=503) from exc

    with socket.socket(fileno=listener_fd) as listener:
        server = uvicorn.Server(uvicorn.Config(
            app, host='127.0.0.1', workers=1, lifespan='on',
            timeout_graceful_shutdown=10, access_log=False, proxy_headers=False,
        ))
        server.run(sockets=[listener])


if __name__ == '__main__':
    serve(json.loads(Path(sys.argv[1]).read_text()), int(sys.argv[2]))
