"""Four single-worker HTTP conditions; launched only by the local runner."""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import multiprocessing
import socket
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Callable

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.fastapi import FastAPIAdapter
from pycompute_guard._trace import _trace_request_id
from benchmarks.guard_trace import Collector, synthetic_id
from benchmarks.workload import event, expected_checksum, observed_calibrated_work, observed_work


MODES = ("unmanaged", "bounded", "uvicorn", "protected")


def unavailable(code: str) -> HTTPException:
    return HTTPException(503, detail={"code": code, "message": "capacity unavailable"})


class DirectPool:
    """Direct spawn pool. Futures are not cancelled by caller abandonment."""
    def __init__(self, slots: int, output: Path, work: Callable[..., int] = observed_work) -> None:
        self.pool = ProcessPoolExecutor(max_workers=slots, mp_context=multiprocessing.get_context("spawn"))
        self.log = output / "server.jsonl"
        self.output = output
        self.work = work
        self.backend: set[asyncio.Future[int]] = set()

    def submit(self, request_id: str, iterations: int, operand: int, payload: bytes) -> asyncio.Future[int]:
        future = asyncio.wrap_future(self.pool.submit(self.work, request_id, iterations,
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
    def __init__(self, slots: int, queue: int, output: Path, policy_off: bool,
                 work: Callable[..., int] = observed_work) -> None:
        super().__init__(slots, output, work)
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
    payload = bytes([7]) * (args.payload_size or 0)
    frozen_trace = None
    if getattr(args, "calibrated_trace", None) is not None:
        data = Path(args.calibrated_trace).read_bytes()
        if hashlib.sha256(data).hexdigest() != args.trace_sha256:
            raise ValueError("calibrated trace hash mismatch")
        frozen_trace = {}
        for row in json.loads(data):
            if row["kind"] != "compute":
                continue
            n, operand, size = row["iterations"], row["operand"], row["payload_size"]
            if (row["id"] in frozen_trace or type(n) is not int or not 1 <= n <= 20_000_000
                    or type(operand) is not int or not 0 <= operand <= 65535
                    or type(size) is not int or size not in (0, 65536)
                    or row["expected"] != expected_checksum(n, operand, size)):
                raise ValueError("invalid calibrated trace input")
            frozen_trace[row["id"]] = (n, operand, size)
    work = observed_calibrated_work if frozen_trace is not None else observed_work
    collection_window = getattr(args, "collection_window_ns", None)
    if collection_window is not None and args.mode != "protected":
        raise ValueError("Telemetry comparison requires protected standalone mode")

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        guard = None
        direct = None
        collector = None
        scrapes = None
        if args.mode == "protected":
            if collection_window is not None:
                from benchmarks.telemetry_scrape import GuardScrapes

                scrapes = GuardScrapes(collection_window, output / "prometheus.jsonl")
            config = GuardConfig(max_workers=args.slots, max_queue=args.queue,
                                 queue_timeout=None if args.policy_off else 1.0,
                                 response_timeout=None if args.policy_off else 3.0)
            guard = (ComputeGuard(config) if scrapes is None
                     else ComputeGuard(config, telemetry=scrapes.collector))
            collector = Collector(output)
            guard._trace = collector.trace
            try:
                await guard.start()
            except BaseException:
                await collector.finish()
                raise
            if scrapes is not None:
                scrapes.start()
            app.state.adapter = FastAPIAdapter(guard)
            # Public resource diagnostics are distinct from the private owner trace.
            (output / "guard-resources.json").write_text(json.dumps(asdict(guard.resources), default=str, indent=2))
        else:
            direct = (BoundedPool(args.slots, args.queue, output, args.policy_off, work)
                      if args.mode == "bounded" else DirectPool(args.slots, output, work))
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
                try:
                    await guard.close()
                finally:
                    assert collector is not None
                    await collector.finish()
            if direct is not None:
                await direct.close()
            if scrapes is not None:
                await scrapes.join()
            event(log, "closed", "server")

    app = FastAPI(lifespan=lifespan)

    @app.get("/light")
    async def light():
        return {"status": "ok"}

    @app.post("/compute")
    async def compute(body: Input, request: Request):
        request_id = body.request_id
        if args.mode == "protected":
            try:
                trace_id = synthetic_id(request_id)
            except ValueError:
                raise HTTPException(422, detail="invalid synthetic compute ID") from None
        iterations, operand, work_payload = args.iterations, body.operand, payload
        if frozen_trace is not None:
            item = frozen_trace.get(request_id)
            if item is None or body.operand != item[1]:
                raise HTTPException(422, detail="request does not match calibrated trace")
            iterations, operand, size = item
            work_payload = b"\x07" * size
            event(log, "route_entered", request_id, iterations=iterations, operand=operand,
                  payload_size=size, payload_sha256=hashlib.sha256(work_payload).hexdigest())
        else:
            event(log, "route_entered", request_id)
        try:
            if args.mode == "protected":
                token = _trace_request_id.set(trace_id)
                try:
                    result = await app.state.adapter.run_after_body(request, work, request_id,
                                                                     iterations, operand, work_payload, str(output))
                finally:
                    _trace_request_id.reset(token)
            else:
                result = await app.state.direct.run(request_id, iterations, operand, work_payload)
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
    parser.add_argument("--iterations", type=int)
    parser.add_argument("--payload-size", type=int, choices=(0, 65536))
    parser.add_argument("--policy-off", action="store_true")
    parser.add_argument("--calibrated-trace", type=Path)
    parser.add_argument("--trace-sha256")
    parser.add_argument("--collection-window-ns", nargs=2, type=int, metavar=("ORIGIN", "END"))
    args = parser.parse_args()
    if (args.calibrated_trace is None) != (args.trace_sha256 is None):
        parser.error("calibrated trace and hash must be supplied together")
    if args.calibrated_trace is None:
        if args.iterations is None or not 1 <= args.iterations <= 20_000_000 or args.payload_size is None:
            parser.error("exploratory server requires bounded iterations and payload size")
    elif args.iterations is not None or args.payload_size is not None:
        parser.error("calibrated trace cannot be combined with manual iterations or payload size")
    if not (1 <= args.slots <= 4 and 0 <= args.queue <= 32):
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
