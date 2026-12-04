"""FastAPI adapter contracts, including ASGI receive ownership and real HTTP."""
import asyncio
from concurrent.futures import Future
from contextlib import asynccontextmanager
from dataclasses import replace
import os
from pathlib import Path
import pickle
import socket
import subprocess
import sys
import threading

import httpx
import pytest
import uvicorn
from fastapi import FastAPI, HTTPException, Request

from pycompute_guard import (
    ComputeGuard, ComputeGuardError, ConfigurationError, GuardConfig,
    InvalidCallableError, LifecycleError, OverloadedError, QueueTimeoutError,
    ResponseTimeoutError, RunOptions, SerializationError, ShutdownError,
    SubmissionError, UnavailableError, WorkerError, inspect_resources,
)
from pycompute_guard._executor import Outcome
from pycompute_guard.fastapi import FastAPIAdapter
import pycompute_guard.fastapi as adapter_module


def identity(value):
    return value


def colliding_keywords(*, fn, options, request, response_timeout):
    return fn, options, request, response_timeout


class Backend:
    """Controllable independent ledger; cancellation cannot retire a future."""
    def __init__(self, queue=1, slots=1):
        self.queue = queue
        self.slots = slots
        self.report = None
        self.items = []
        self.shutdown_count = 0

    def start(self, config):
        report = inspect_resources(GuardConfig(max_workers=1, max_queue=0))
        self.report = replace(report, budget=replace(
            report.budget, max_workers=self.slots, max_queue=self.queue))
        return self.report

    def submit(self, fn, args, kwargs):
        class NoCancel(Future):
            def cancel(self):
                raise AssertionError("adapter cancelled backend future")

        future = NoCancel()
        self.items.append((fn, args, kwargs, future))
        return future

    def finish(self, index):
        fn, args, kwargs, future = self.items[index]
        future.set_result(Outcome("success", pickle.dumps(fn(*args, **kwargs))))

    def shutdown(self):
        self.shutdown_count += 1
        return True


def fake_guard(*, queue=1, slots=1):
    guard = ComputeGuard(GuardConfig(queue_timeout=None))
    backend = Backend(queue, slots)
    guard._executor = backend
    return guard, backend


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(.001)


class Receive:
    def __init__(self, *messages):
        self.messages = asyncio.Queue()
        for message in messages:
            self.messages.put_nowait(message)
        self.received = []
        self.active = 0
        self.blocked = asyncio.Event()
        self.joined = asyncio.Event()

    async def __call__(self):
        self.active += 1
        assert self.active == 1, "receive ownership raced"
        try:
            if self.messages.empty():
                self.blocked.set()
            message = await self.messages.get()
            self.received.append(message)
            return message
        finally:
            self.active -= 1
            self.joined.set()

    def disconnect(self):
        self.messages.put_nowait({"type": "http.disconnect"})

    def request(self):
        return Request({"type": "http", "method": "POST", "path": "/"}, self)


def body(data=b"", *, more=False):
    return {"type": "http.request", "body": data, "more_body": more}


def test_optional_import_failure_only_for_missing_fastapi(tmp_path):
    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ, PYTHONPATH=str(root / "src"))
    subprocess.run([sys.executable, "-S", "-c", """
import sys
import pycompute_guard
assert 'fastapi' not in sys.modules
try:
    import pycompute_guard.fastapi
except ImportError as exc:
    assert 'pycompute-guard[fastapi]' in str(exc)
else:
    raise AssertionError('optional import unexpectedly succeeded')
"""], cwd=tmp_path, env=env, check=True, timeout=30)
    (tmp_path / "fastapi.py").write_text("import missing_adapter_dependency\n")
    subprocess.run([sys.executable, "-S", "-c", """
try:
    import pycompute_guard.fastapi
except ModuleNotFoundError as exc:
    assert exc.name == 'missing_adapter_dependency'
else:
    raise AssertionError('dependency error swallowed')
"""], cwd=tmp_path, env=env, check=True, timeout=30)


@pytest.mark.parametrize("value", [True, False, 0, -1, 86401, 1.0, "5", 10**100])
def test_invalid_retry_after(value):
    with pytest.raises(ConfigurationError):
        FastAPIAdapter(ComputeGuard(), retry_after_seconds=value)


@pytest.mark.parametrize("value", [None, 1, 86400])
def test_adapter_construction_does_not_start_guard(value):
    guard = ComputeGuard()
    FastAPIAdapter(guard, retry_after_seconds=value)
    assert guard.state == "new"


ERRORS = [
    (ConfigurationError, 500, "invalid_configuration"),
    (LifecycleError, 500, "invalid_lifecycle"),
    (InvalidCallableError, 500, "invalid_callable"),
    (SubmissionError, 500, "submission_failed"),
    (SerializationError, 500, "serialization_failed"),
    (WorkerError, 500, "worker_error"),
    (ShutdownError, 500, "shutdown_failed"),
    (OverloadedError, 503, "overloaded"),
    (QueueTimeoutError, 503, "queue_timeout"),
    (ResponseTimeoutError, 503, "response_timeout"),
    (UnavailableError, 503, "unavailable"),
    (ComputeGuardError, 500, "guard_error"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("error,status,code", ERRORS)
@pytest.mark.parametrize("retry", [None, 3])
async def test_http_error_rendering(error, status, code, retry, monkeypatch):
    guard = ComputeGuard()

    async def fail(*args, **kwargs):
        exc = error("PRIVATE-EXCEPTION-PAYLOAD")
        if isinstance(exc, WorkerError):
            exc.original_exception = ValueError("PRIVATE-WORKER-EXCEPTION")
        # Rendering must use constants rather than hostile instance attributes.
        exc.code = "PRIVATE-CODE"
        raise exc

    monkeypatch.setattr(guard, "run_with", fail)
    adapter = FastAPIAdapter(guard, retry_after_seconds=retry)
    app = FastAPI()

    @app.get("/")
    async def route():
        return await adapter.run(identity, "PRIVATE-ARGUMENT")

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://test") as client:
        response = await client.get("/")
    assert response.status_code == status
    assert "PRIVATE" not in response.text
    assert set(response.json()) == {"detail"}
    assert set(response.json()["detail"]) == {"code", "message"}
    assert response.json()["detail"]["code"] == code
    assert response.json()["detail"]["message"]
    if code == "overloaded":
        assert response.json()["detail"]["message"] == "Compute capacity unavailable"
    eligible = error in (OverloadedError, QueueTimeoutError)
    assert response.headers.get("Retry-After") == (str(retry) if retry and eligible else None)


@pytest.mark.asyncio
async def test_lifespan_composition_and_partial_failure():
    for fail in (False, True):
        guard, backend = fake_guard()
        events = []

        @asynccontextmanager
        async def existing():
            events.append("existing enter")
            try:
                yield {"existing": "preserved"}
            finally:
                assert guard.state == "closed"
                events.append("existing exit")

        @asynccontextmanager
        async def dependent():
            assert guard.state == "ready"
            events.append("dependent enter")
            try:
                if fail:
                    raise RuntimeError("startup failure")
                yield
            finally:
                assert guard.state == "ready"
                events.append("dependent exit")

        @asynccontextmanager
        async def lifespan(app):
            async with existing() as state:
                async with guard:
                    app.state.compute = FastAPIAdapter(guard)
                    try:
                        async with dependent():
                            yield state
                    finally:
                        del app.state.compute

        app = FastAPI(lifespan=lifespan)

        async def enter():
            async with app.router.lifespan_context(app) as state:
                assert state == {"existing": "preserved"}
                assert guard.state == "ready"
                assert app.state.compute is not None
                events.append("running")

        if fail:
            with pytest.raises(RuntimeError):
                await enter()
        else:
            await enter()
        assert events == ["existing enter", "dependent enter",
                          *([] if fail else ["running"]),
                          "dependent exit", "existing exit"]
        assert backend.shutdown_count == 1
        assert not hasattr(app.state, "compute")


@pytest.mark.asyncio
async def test_body_integrity_success_and_plain_run_no_receive():
    guard, backend = fake_guard()
    async with guard:
        adapter = FastAPIAdapter(guard)
        receive = Receive(body(b"abc", more=True), body(b"def", more=True), body())
        request = receive.request()
        assert await request.body() == b"abcdef"
        assert len(receive.received) == 3
        call = asyncio.create_task(adapter.run_after_body_with(
            request, RunOptions(), colliding_keywords,
            fn=1, options=2, request=3, response_timeout=4))
        await until(lambda: receive.blocked.is_set() and len(backend.items) == 1)
        backend.finish(0)
        assert await call == (1, 2, 3, 4)
        assert len(receive.received) == 3
        assert receive.active == 0

        # Streaming / other receive owners opt out using plain run.
        receive = Receive(body(b"not consumed"))
        call = asyncio.create_task(adapter.run(identity, 42))
        await until(lambda: len(backend.items) == 2)
        backend.finish(1)
        assert await call == 42
        assert not receive.received
        assert receive.messages.qsize() == 1


@pytest.mark.asyncio
async def test_unconsumed_empty_get_body_is_misuse_and_watcher_stops():
    guard, backend = fake_guard()
    async with guard:
        adapter = FastAPIAdapter(guard)
        receive = Receive(body(), body(b"never consumed"))
        request = Request({"type": "http", "method": "GET", "path": "/"}, receive)
        with pytest.raises(HTTPException) as exc:
            await adapter.run_after_body(request, identity, 1)
        assert exc.value.status_code == 500
        assert exc.value.detail["code"] == "invalid_lifecycle"
        assert len(receive.received) == 1
        assert receive.messages.qsize() == 1
        assert receive.active == 0
        # Handoff could have happened before abandonment; drain if so.
        await until(lambda: not guard._busy)
        if backend.items:
            backend.finish(0)
        await until(lambda: not guard._active)


@pytest.mark.asyncio
async def test_timeout_and_saturation_cleanup_and_retry_after():
    guard, backend = fake_guard()
    async with guard:
        adapter = FastAPIAdapter(guard, retry_after_seconds=2)
        receive = Receive()
        running = asyncio.create_task(adapter.run_after_body(receive.request(), identity, 1))
        await until(lambda: len(backend.items) == 1 and receive.blocked.is_set())
        expiry = Receive()
        queued = asyncio.create_task(adapter.run_after_body_with(
            expiry.request(), RunOptions(queue_timeout=60), identity, 2))
        await until(lambda: len(guard._waiting) == 1 and expiry.blocked.is_set())
        rejection = Receive()
        with pytest.raises(HTTPException) as exc:
            await adapter.run_after_body(rejection.request(), identity, 3)
        assert exc.value.status_code == 503
        assert exc.value.detail["code"] == "overloaded"
        assert exc.value.headers == {"Retry-After": "2"}
        assert not rejection.active
        next(iter(guard._waiting)).queue_deadline = asyncio.get_running_loop().time()
        guard._advance()
        with pytest.raises(HTTPException) as exc:
            await queued
        assert exc.value.status_code == 503
        assert exc.value.detail["code"] == "queue_timeout"
        assert exc.value.headers == {"Retry-After": "2"}
        assert not expiry.active
        assert not guard._waiting
        response = Receive()
        queued = asyncio.create_task(adapter.run_after_body_with(
            response.request(), RunOptions(response_timeout=60), identity, 4))
        await until(lambda: len(guard._waiting) == 1 and response.blocked.is_set())
        next(iter(guard._waiting)).response_deadline = asyncio.get_running_loop().time()
        guard._advance()
        with pytest.raises(HTTPException) as exc:
            await queued
        assert exc.value.status_code == 503
        assert exc.value.detail["code"] == "response_timeout"
        assert exc.value.headers is None
        assert not response.active
        assert not guard._waiting
        backend.finish(0)
        assert await running == 1
        assert not receive.active


@pytest.mark.asyncio
async def test_repeated_external_cancellation_joins_watcher_before_return():
    guard, backend = fake_guard()
    async with guard:
        entered = asyncio.Event()
        cleaning = asyncio.Event()
        release = asyncio.Event()
        joined = asyncio.Event()

        async def receive():
            entered.set()
            try:
                await asyncio.Future()
            finally:
                cleaning.set()
                await release.wait()
                joined.set()

        request = Request({"type": "http"}, receive)
        call = asyncio.create_task(FastAPIAdapter(guard).run_after_body(request, identity, 1))
        try:
            await until(lambda: entered.is_set() and len(backend.items) == 1)
            call.cancel()
            await asyncio.wait_for(cleaning.wait(), 5)
            call.cancel()
            await asyncio.sleep(0)
            call.cancel()
            await asyncio.sleep(0)
            assert not call.done()
            assert len(guard._active) == 1
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert joined.is_set()
        assert len(guard._active) == 1
        backend.finish(0)
        await until(lambda: not guard._active)


@pytest.mark.asyncio
@pytest.mark.parametrize("order", ["abandon_queued", "withdraw", "handoff", "result"])
async def test_disconnect_receipt_to_abandonment_orders(order, monkeypatch):
    guard, backend = fake_guard()
    async with guard:
        adapter = FastAPIAdapter(guard)
        active = asyncio.create_task(adapter.run(identity, 1))
        await until(lambda: len(backend.items) == 1 and not guard._busy)
        receive = Receive()
        observed = asyncio.Event()
        release_watcher = asyncio.Event()
        lane_entered = threading.Event()
        release_lane = threading.Event()
        original = adapter_module._watch_disconnect

        async def paused_watcher(request):
            await original(request)
            observed.set()
            await release_watcher.wait()

        monkeypatch.setattr(adapter_module, "_watch_disconnect", paused_watcher)
        if order == "withdraw":
            submit = guard._submit

            def pause_before_handoff(record):
                lane_entered.set()
                assert release_lane.wait(5)
                submit(record)

            monkeypatch.setattr(guard, "_submit", pause_before_handoff)

        waiting = asyncio.create_task(adapter.run_after_body(receive.request(), identity, 2))
        try:
            await until(lambda: len(guard._waiting) == 1 and receive.blocked.is_set())
            receive.disconnect()
            await asyncio.wait_for(observed.wait(), 5)
            assert len(guard._waiting) == 1
            if order == "abandon_queued":
                release_watcher.set()
                with pytest.raises(asyncio.CancelledError):
                    await waiting
                assert not guard._waiting
                assert len(guard._active) == len(backend.items) == 1
                backend.finish(0)
                await until(lambda: not guard._active)
            else:
                backend.finish(0)
                if order == "withdraw":
                    await until(lane_entered.is_set)
                    assert len(guard._active) == 1
                    assert guard._command is not None
                    release_watcher.set()
                    with pytest.raises(asyncio.CancelledError):
                        await waiting
                    assert not guard._active
                    assert guard._command is None
                    release_lane.set()
                    await until(lambda: not guard._busy)
                    assert len(backend.items) == 1
                else:
                    await until(lambda: len(backend.items) == 2 and not guard._busy)
                    assert len(guard._active) == 1
                    assert guard._command is None
                    if order == "result":
                        backend.finish(1)
                        assert await waiting == 2
                        assert not guard._active
                    else:
                        release_watcher.set()
                        with pytest.raises(asyncio.CancelledError):
                            await waiting
                        assert len(guard._active) == 1
                        assert not backend.items[1][-1].cancelled()
                        backend.finish(1)
                        await until(lambda: not guard._active)
                assert not guard._waiting
            assert await active == 1
            assert receive.active == 0
            assert not guard._active
            assert len(backend.items) == (1 if order in ("abandon_queued", "withdraw") else 2)
        finally:
            release_watcher.set()
            release_lane.set()
            for task in (active, waiting):
                if not task.done():
                    task.cancel()
            await asyncio.gather(active, waiting, return_exceptions=True)


@pytest.mark.asyncio
async def test_real_uvicorn_chunked_requests_and_disconnects():
    """Raw clients exercise ASGI receive on a real local HTTP connection."""
    guard, backend = fake_guard()
    seen = {}
    ended = {}

    @asynccontextmanager
    async def lifespan(app):
        async with guard:
            app.state.compute = FastAPIAdapter(guard, retry_after_seconds=1)
            yield

    app = FastAPI(lifespan=lifespan)

    @app.post("/compute")
    async def compute(payload: dict[str, int], request: Request):
        value = payload["n"]
        seen[value] = await request.body()
        ended[value] = asyncio.Event()
        try:
            return {"n": await request.app.state.compute.run_after_body(
                request, identity, value)}
        finally:
            ended[value].set()

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    server = uvicorn.Server(uvicorn.Config(
        app, lifespan="on", access_log=False, log_level="critical",
        timeout_graceful_shutdown=5,
    ))
    listeners = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listeners.bind(("127.0.0.1", 0))
    listeners.listen()
    host, port = listeners.getsockname()
    serving = asyncio.create_task(server.serve(sockets=[listeners]))
    writers = []

    async def send(value):
        reader, writer = await asyncio.open_connection(host, port)
        writers.append(writer)
        chunks = [b'{"n":', str(value).encode(), b'}']
        writer.write(
            b"POST /compute HTTP/1.1\r\nHost: localhost\r\n"
            b"Transfer-Encoding: chunked\r\nContent-Type: application/json\r\n"
            b"Connection: close\r\n\r\n"
        )
        for chunk in chunks:
            writer.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
            await writer.drain()
        writer.write(b"0\r\n\r\n")
        await writer.drain()
        return reader, writer

    async def disconnect(writer):
        writer.close()
        await writer.wait_closed()

    try:
        async with asyncio.timeout(15):
            await until(lambda: server.started)
            _, running = await send(1)
            await until(lambda: len(backend.items) == 1)
            assert seen[1] == b'{"n":1}'
            _, queued = await send(2)
            await until(lambda: len(guard._waiting) == 1)
            assert seen[2] == b'{"n":2}'
            rejected, rejection_writer = await send(3)
            response = await rejected.read()
            assert b"503 Service Unavailable" in response
            assert b"retry-after: 1" in response.lower()
            assert b'"code":"overloaded"' in response
            await disconnect(rejection_writer)
            await disconnect(queued)
            await until(lambda: ended[2].is_set() and not guard._waiting)
            assert len(guard._active) == len(backend.items) == 1
            await disconnect(running)
            await until(lambda: ended[1].is_set())
            assert len(guard._active) == 1
            assert not backend.items[0][-1].cancelled()
            async with httpx.AsyncClient(base_url=f"http://{host}:{port}") as client:
                health = await client.get("/health")
                assert health.status_code == 200
                assert health.json() == {"status": "ok"}
            succeeding, succeeding_writer = await send(4)
            await until(lambda: len(guard._waiting) == 1)
            backend.finish(0)
            await until(lambda: len(backend.items) == 2)
            assert backend.items[1][1] == (4,)
            backend.finish(1)
            response = await succeeding.read()
            assert b"200 OK" in response
            assert b'{"n":4}' in response
            await disconnect(succeeding_writer)
            assert seen[4] == b'{"n":4}'
            assert ended[4].is_set()
            assert not guard._active
            assert not guard._waiting
    finally:
        for writer in writers:
            if not writer.is_closing():
                writer.close()
        server.should_exit = True
        await asyncio.wait_for(serving, 10)
        listeners.close()
    assert references_closed(guard, backend)


def references_closed(guard, backend):
    return guard.state == "closed" and backend.shutdown_count == 1


@pytest.mark.asyncio
async def test_example_post_health_and_validation():
    from examples.fastapi_app import app

    async with asyncio.timeout(30):
        async with app.router.lifespan_context(app):
            assert app.state.service_name == "example"
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                         base_url="http://test") as client:
                response = await client.post("/compute", json={"n": 1000})
                assert response.status_code == 200
                assert response.json() == {"result": 332833500}
                response = await client.get("/health")
                assert response.status_code == 200
                response = await client.post("/compute", json={"n": -1})
                assert response.status_code == 422
        assert not hasattr(app.state, "compute")
        assert not hasattr(app.state, "service_name")


@pytest.mark.asyncio
@pytest.mark.parametrize("worker_failure", [False, True])
async def test_completed_disconnect_wins_over_already_delivered_outcome(worker_failure, monkeypatch):
    """Both children settle before the adapter can act on FIRST_COMPLETED."""
    import gc

    guard, backend = fake_guard()
    async with guard:
        adapter = FastAPIAdapter(guard)
        receive = Receive(body())
        request = receive.request()
        assert await request.body() == b""
        observed = asyncio.Event()
        resume = asyncio.Event()
        children = []
        delivered = []
        loop = asyncio.get_running_loop()
        contexts = []
        previous_handler = loop.get_exception_handler()

        class PausedAsyncio:
            # Interpose only on the adapter module's wait, not on shared
            # asyncio APIs used by the scheduler or test harness.
            def __getattr__(self, name):
                return getattr(asyncio, name)

            async def wait(self, tasks, **kwargs):
                children.extend(tasks)
                done, pending = await asyncio.wait(tasks, **kwargs)
                assert children[0] in done and children[1] in pending
                observed.set()
                await resume.wait()
                return done, pending

        monkeypatch.setattr(adapter_module, "asyncio", PausedAsyncio())
        original_run_with = adapter.run_with

        async def traced_wait(*args, **kwargs):
            try:
                result = await original_run_with(*args, **kwargs)
            except HTTPException as exc:
                delivered.append((exc.status_code, exc.detail))
                raise
            delivered.append(result)
            return result

        monkeypatch.setattr(adapter, "run_with", traced_wait)
        loop.set_exception_handler(lambda _, context: contexts.append(context))
        call = asyncio.create_task(adapter.run_after_body(request, identity, 7))
        try:
            await until(lambda: len(backend.items) == 1 and receive.blocked.is_set())
            receive.disconnect()
            await asyncio.wait_for(observed.wait(), 5)
            assert children[0].done()
            assert not children[1].done()
            assert len(guard._active) == 1
            assert not call.done()
            if worker_failure:
                backend.items[0][-1].set_result(
                    Outcome("worker", pickle.dumps(ValueError("PRIVATE-WORKER"))))
            else:
                backend.finish(0)
            await until(lambda: children[1].done())
            assert not guard._active
            assert not guard._waiting
            assert len(backend.items) == 1
            assert not call.done()
            if worker_failure:
                assert delivered == [(500, {"code": "worker_error", "message": "Compute callable failed"})]
            else:
                assert delivered == [7]
            # Even an available result or translated HTTPException must not
            # win once the watcher has a known disconnect.
            resume.set()
            with pytest.raises(asyncio.CancelledError):
                await call
            assert all(child.done() for child in children)
            assert receive.active == 0
            assert not guard._active
            # Do not retrieve the losing Task's exception ourselves: dropping
            # references gives the loop a chance to report an unhandled error.
            children.clear()
            gc.collect()
            await asyncio.sleep(0)
            assert contexts == []
        finally:
            resume.set()
            if not call.done():
                call.cancel()
            await asyncio.gather(call, return_exceptions=True)
            loop.set_exception_handler(previous_handler)


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_send", [False, True])
async def test_asgi_send_order_after_result_and_watcher_join(fail_send):
    """Once result wins, a subsequent send/disconnect is the server's concern."""
    guard, backend = fake_guard()
    async with guard:
        adapter = FastAPIAdapter(guard)
        app = FastAPI()
        reads = []
        watcher_entered = asyncio.Event()
        watcher_joined = asyncio.Event()
        disconnect = asyncio.Event()
        sent = []

        @app.post("/")
        async def handler(payload: dict[str, int], request: Request):
            assert await request.body() == b'{"n":7}'
            return {"result": await adapter.run_after_body(request, identity, payload["n"])}

        async def receive():
            reads.append("body" if not reads else "watcher")
            if len(reads) == 1:
                return body(b'{"n":7}')
            assert len(reads) == 2, "adapter read after relinquishing receive ownership"
            watcher_entered.set()
            try:
                await disconnect.wait()
                return {"type": "http.disconnect"}
            finally:
                watcher_joined.set()

        async def send(message):
            assert watcher_joined.is_set(), "response started before watcher cleanup"
            assert not guard._active
            assert not guard._waiting
            sent.append(message)
            if message["type"] == "http.response.start":
                assert message["status"] == 200
            elif message["type"] == "http.response.body":
                assert message["body"] == b'{"result":7}'
                # A peer may disappear during send, before an ASGI
                # disconnect notification is received by the application.
                disconnect.set()
                if fail_send:
                    raise OSError("peer closed during send")
            else:
                raise AssertionError("unexpected ASGI send")

        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1", "method": "POST", "scheme": "http",
            "path": "/", "raw_path": b"/", "query_string": b"", "root_path": "",
            "headers": [(b"content-type", b"application/json")],
            "client": ("127.0.0.1", 12345), "server": ("test", 80),
        }
        call = asyncio.create_task(app(scope, receive, send))
        try:
            await until(lambda: watcher_entered.is_set() and len(backend.items) == 1)
            assert not disconnect.is_set()
            assert not watcher_joined.is_set()
            backend.finish(0)
            if fail_send:
                with pytest.raises(OSError, match="peer closed during send"):
                    await call
            else:
                await call
            assert disconnect.is_set()
            assert watcher_joined.is_set()
            assert reads == ["body", "watcher"]
            assert [message["type"] for message in sent] == [
                "http.response.start", "http.response.body"]
            assert sent[0]["status"] == 200
            assert not guard._active
            assert not guard._waiting
            assert len(backend.items) == 1
        finally:
            if not call.done():
                call.cancel()
            await asyncio.gather(call, return_exceptions=True)
