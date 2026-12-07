"""Four single-worker HTTP conditions; launched only by the local runner."""
from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
import socket
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, asdict
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.fastapi import FastAPIAdapter
from benchmarks.workload import event, observed_work


MODES = ("unmanaged", "bounded", "uvicorn", "protected")


def unavailable(code: str) -> HTTPException:
    return HTTPException(503, detail={"code": code, "message": "capacity unavailable"})


class DirectPool:
    """Direct spawn pool. Futures are not cancelled by caller abandonment."""
    def __init__(self, slots: int, output: Path) -> None:
        self.pool = ProcessPoolExecutor(max_workers=slots, mp_context=multiprocessing.get_context("spawn"))
        self.log = output / "server.jsonl"
        self.output = output
        self.backend: set[asyncio.Future[int]] = set()

    def submit(self, request_id: str, iterations: int, operand: int, payload: bytes) -> asyncio.Future[int]:
        future = asyncio.wrap_future(self.pool.submit(observed_work, request_id, iterations,
                                                       operand, payload, str(self.output)))
        self.backend.add(future)
        event(self.log, "submitted", request_id, retained=len(self.backend))
        def retired(done: asyncio.Future[int]) -> None:
            self.backend.remove(done)
            error = done.exception()
            event(self.log, "backend_returned", request_id, retained=len(self.backend),
                  error=type(error).__name__ if error else None)
        future.add_done_callback(retired)
        return future

    async def run(self, request_id: str, iterations: int, operand: int, payload: bytes) -> int:
        return await asyncio.shield(self.submit(request_id, iterations, operand, payload))

    async def close(self) -> None:
        await asyncio.to_thread(self.pool.shutdown, wait=True, cancel_futures=False)
        if self.backend:
            await asyncio.gather(*self.backend, return_exceptions=True)


@dataclass(eq=False)
class Job:
    id: str
    iterations: int
    operand: int
    payload: bytes
    reply: asyncio.Future[int]
    queue_deadline: float | None
    response_deadline: float | None
    reserved: bool = False


class BoundedPool(DirectPool):
    """Minimal owner-loop FIFO comparator; slot retained until backend return.

    Queue and response deadlines start at local admission. No disconnect receive
    monitor here: Uvicorn disconnect alone does not cancel the endpoint task.
    """
    def __init__(self, slots: int, queue: int, output: Path, policy_off: bool) -> None:
        super().__init__(slots, output)
        self.slots, self.queue = slots, queue
        self.policy_off = policy_off
        self.active: set[Job] = set()
        self.waiting: deque[Job] = deque()

    def observe(self, kind: str, job: Job, **fields: object) -> None:
        event(self.log, kind, job.id, active=len(self.active), waiting=len(self.waiting), **fields)

    def abandon(self, job: Job) -> None:
        if not job.reply.done():
            job.reply.cancel()
        elif not job.reply.cancelled():
            job.reply.exception()
        if not job.reserved:
            try:
                self.waiting.remove(job)
            except ValueError:
                pass
        self.observe("caller_abandoned", job)
        self.promote()

    def expire(self, job: Job, code: str) -> None:
        decision = asyncio.get_running_loop().time()
        if job.reply.done():
            return
        if not job.reserved:
            try:
                self.waiting.remove(job)
            except ValueError:
                pass
        elif code == "queue_timeout":
            return
        job.reply.set_exception(unavailable(code))
        self.observe(code, job, source="timer", decision_monotonic=decision)
        self.promote()

    def promote(self) -> None:
        loop = asyncio.get_running_loop()
        while self.waiting and len(self.active) < self.slots:
            job = self.waiting.popleft()
            now = loop.time()
            if job.reply.done():
                continue
            if job.queue_deadline is not None and now >= job.queue_deadline:
                job.reply.set_exception(unavailable("queue_timeout"))
                self.observe("queue_timeout", job, source="promotion", decision_monotonic=now)
                continue
            if job.response_deadline is not None and now >= job.response_deadline:
                job.reply.set_exception(unavailable("response_timeout"))
                self.observe("response_timeout", job, source="promotion", decision_monotonic=now)
                continue
            self.reserve(job, now)

    def reserve(self, job: Job, decision_monotonic: float) -> None:
        job.reserved = True
        self.active.add(job)
        self.observe("reserved", job, decision_monotonic=decision_monotonic)
        try:
            future = self.submit(job.id, job.iterations, job.operand, job.payload)
        except Exception as exc:
            self.active.remove(job)
            if not job.reply.done():
                job.reply.set_exception(exc)
            self.observe("submit_failed", job)
            return

        def completed(done: asyncio.Future[int]) -> None:
            self.active.remove(job)
            self.observe("released", job)
            if not job.reply.done():
                now = asyncio.get_running_loop().time()
                if job.response_deadline is not None and now >= job.response_deadline:
                    job.reply.set_exception(unavailable("response_timeout"))
                    self.observe("response_timeout", job, source="completion", decision_monotonic=now)
                elif done.exception() is not None:
                    job.reply.set_exception(done.exception())
                else:
                    job.reply.set_result(done.result())
                    # Observe the owner-loop decision separately from eventual
                    # route/HTTP delivery. The caller may still cancel before
                    # consuming this completed reply future.
                    self.observe("caller_result", job, decision_monotonic=now)
            self.promote()
        future.add_done_callback(completed)

    async def run(self, request_id: str, iterations: int, operand: int, payload: bytes) -> int:
        self.promote()
        immediate = len(self.active) < self.slots and not self.waiting
        if not immediate and len(self.waiting) >= self.queue:
            event(self.log, "immediate_rejected", request_id, active=len(self.active), waiting=len(self.waiting))
            raise unavailable("overloaded")
        loop = asyncio.get_running_loop()
        now = loop.time()
        job = Job(request_id, iterations, operand, payload, loop.create_future(),
                  None if self.policy_off else now + 1.0,
                  None if self.policy_off else now + 3.0)
        deadline_fields = {"admission_monotonic": now, "queue_deadline": job.queue_deadline,
                           "response_deadline": job.response_deadline}
        if immediate:
            self.observe("admitted", job, immediate=True, **deadline_fields)
            self.reserve(job, now)
        else:
            self.waiting.append(job)
            self.observe("admitted", job, **deadline_fields)
        handles = []
        if job.queue_deadline is not None:
            handles.append(loop.call_at(job.queue_deadline, self.expire, job, "queue_timeout"))
        if job.response_deadline is not None:
            handles.append(loop.call_at(job.response_deadline, self.expire, job, "response_timeout"))
        try:
            return await asyncio.shield(job.reply)
        except asyncio.CancelledError:
            self.abandon(job)
            raise
        finally:
            for handle in handles:
                handle.cancel()


class Input(BaseModel):
    request_id: str = Field(pattern=r"^[a-z]+-[0-9]+$")
    operand: int = Field(ge=0, le=65535)


def build_app(args: argparse.Namespace) -> FastAPI:
    output = Path(args.output)
    log = output / "server.jsonl"
    payload = bytes([7]) * args.payload_size

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        guard = None
        direct = None
        if args.mode == "protected":
            guard = ComputeGuard(GuardConfig(max_workers=args.slots, max_queue=args.queue,
                                             queue_timeout=None if args.policy_off else 1.0,
                                             response_timeout=None if args.policy_off else 3.0))
            await guard.start()
            app.state.adapter = FastAPIAdapter(guard)
            # Public diagnostics only. No private guard probes.
            (output / "guard-resources.json").write_text(json.dumps(asdict(guard.resources), default=str, indent=2))
        else:
            direct = (BoundedPool(args.slots, args.queue, output, args.policy_off)
                      if args.mode == "bounded" else DirectPool(args.slots, output))
            app.state.direct = direct

        async def lag_monitor():
            loop = asyncio.get_running_loop()
            due = loop.time() + 1.0
            while True:
                await asyncio.sleep(max(0, due - loop.time()))
                event(log, "event_loop_lag", "sample", lag_seconds=max(0, loop.time() - due))
                due = loop.time() + 1.0
        task = asyncio.create_task(lag_monitor())
        event(log, "ready", "server")
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            if guard is not None:
                await guard.close()
            if direct is not None:
                await direct.close()
            event(log, "closed", "server")

    app = FastAPI(lifespan=lifespan)

    @app.get("/light")
    async def light():
        return {"status": "ok"}

    @app.post("/compute")
    async def compute(body: Input, request: Request):
        request_id = body.request_id
        event(log, "route_entered", request_id)
        try:
            if args.mode == "protected":
                result = await app.state.adapter.run_after_body(request, observed_work, request_id,
                                                                 args.iterations, body.operand, payload, str(output))
            else:
                result = await app.state.direct.run(request_id, args.iterations, body.operand, payload)
        except HTTPException as exc:
            event(log, "route_error", request_id, status=exc.status_code, code=exc.detail.get("code"))
            raise
        except asyncio.CancelledError:
            event(log, "route_cancelled", request_id)
            # No reply is useful after receive reports a known disconnect.
            # The adapter's cancellation is intentional; avoid Uvicorn's 500 log.
            from starlette.responses import Response
            return Response(status_code=499)
        except Exception as exc:
            event(log, "route_error", request_id, status=500, code=type(exc).__name__)
            raise
        event(log, "route_returned", request_id, checksum=result)
        return {"result": result}

    return app


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=MODES, required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--slots", type=int, required=True)
    parser.add_argument("--queue", type=int, required=True)
    parser.add_argument("--iterations", type=int, required=True)
    parser.add_argument("--payload-size", type=int, choices=(0, 65536), required=True)
    parser.add_argument("--policy-off", action="store_true")
    args = parser.parse_args()
    if not (1 <= args.slots <= 4 and 0 <= args.queue <= 32 and 1 <= args.iterations <= 20_000_000):
        parser.error("server configuration exceeds local harness safety limits")
    # The listening socket is bound exclusively to localhost with an OS-chosen
    # free port, eliminating both a port race and arbitrary remote traffic.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        (Path(args.output) / "port").write_text(str(sock.getsockname()[1]))
        server = uvicorn.Server(uvicorn.Config(build_app(args), workers=1, http="h11", loop="asyncio",
                                                access_log=False, timeout_keep_alive=5,
                                                timeout_graceful_shutdown=10,
                                                limit_concurrency=args.slots + args.queue if args.mode == "uvicorn" else None,
                                                log_level="warning"))
        asyncio.run(server.serve(sockets=[sock]))


if __name__ == "__main__":
    main()
