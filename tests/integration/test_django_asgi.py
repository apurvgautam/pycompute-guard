"""Verify the Django example without taking over its HTTP receive channel."""

import asyncio
from contextlib import asynccontextmanager
import json
import multiprocessing
import os
from pathlib import Path
import socket
import time

import pytest

from pycompute_guard import GuardConfig

pytest.importorskip("django")
uvicorn = pytest.importorskip("uvicorn")
from examples.django_asgi import app as example, views


def witnessed_work(n: int) -> int:
    """Log real worker invocation and retirement outside the ASGI process."""
    root = Path(os.environ["PCG_DJANGO_WORKER_TEST_DIR"])
    (root / f"start-{n}").write_text(str(os.getpid()))
    try:
        if n == 9:
            raise RuntimeError("private worker failure")
        if n in (1, 5):
            deadline = time.monotonic() + 25
            while not (root / f"release-{n}").exists():
                if time.monotonic() >= deadline:
                    raise RuntimeError("worker test barrier expired")
                time.sleep(0.01)
        return sum(i * i for i in range(n))
    finally:
        (root / f"finish-{n}").touch()


class Exchange:
    """One ASGI exchange with independently controlled inbound messages."""

    def __init__(self, app, scope, *messages):
        self.inbound = asyncio.Queue()
        for message in messages:
            self.inbound.put_nowait(message)
        self.sent = []

        async def send(message):
            self.sent.append(message)

        self.task = asyncio.create_task(app(scope, self.inbound.get, send))

    def feed(self, message):
        self.inbound.put_nowait(message)

    async def response(self):
        await self.task
        start, body = self.sent
        assert start["type"] == "http.response.start"
        assert body["type"] == "http.response.body"
        return start["status"], json.loads(body["body"])


def request(app, *messages):
    return Exchange(app, {
        "type": "http", "http_version": "1.1", "method": "POST",
        "path": "/compute", "headers": [(b"content-type", b"application/json")],
        "query_string": b"", "client": ("127.0.0.1", 12345), "server": ("127.0.0.1", 80),
    }, *messages)


def body(data, *, more=False):
    return {"type": "http.request", "body": data, "more_body": more}


def launch(app, n):
    return request(app, body(json.dumps({"n": n}).encode()))


async def until(predicate, *, seconds=10):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(0.01)


@pytest.fixture
def configured(monkeypatch, tmp_path):
    monkeypatch.setenv("PCG_DJANGO_WORKER_TEST_DIR", str(tmp_path))
    monkeypatch.setattr(views, "sum_squares", witnessed_work)

    def configure(queue_timeout=None, response_timeout=None):
        config = GuardConfig(
            max_workers=1, max_queue=1, queue_timeout=queue_timeout, response_timeout=response_timeout,
        )
        return example.ExampleApplication(example.app.django_app, config)

    return configure


@asynccontextmanager
async def running(app, tmp_path):
    lifespan = Exchange(app, {"type": "lifespan"}, {"type": "lifespan.startup"})
    try:
        await until(lambda: bool(lifespan.sent))
        assert lifespan.sent == [{"type": "lifespan.startup.complete"}]
        yield app.guard
    finally:
        (tmp_path / "release-1").touch()
        (tmp_path / "release-5").touch()
        lifespan.feed({"type": "lifespan.shutdown"})
        await asyncio.wait_for(lifespan.task, 15)
    assert lifespan.sent[-1] == {"type": "lifespan.shutdown.complete"}
    assert app.guard is None


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [None, "startup", "shutdown"])
async def test_reports_lifecycle_on_serving_loop(monkeypatch, fails):
    loop = asyncio.get_running_loop()
    calls = []
    app = example.ExampleApplication(example.app.django_app, GuardConfig())

    class GuardContext:
        def __init__(self, config):
            assert config is app.config

        async def __aenter__(self):
            assert asyncio.get_running_loop() is loop
            calls.append("startup")
            if fails == "startup":
                raise RuntimeError("private startup detail")
            return self

        async def __aexit__(self, *_):
            assert asyncio.get_running_loop() is loop
            assert app.guard is None
            calls.append("shutdown")
            if fails == "shutdown":
                raise RuntimeError("private shutdown detail")

    monkeypatch.setattr(example, "ComputeGuard", GuardContext)
    assert await launch(app, 4).response() == (503, {"code": "unavailable"})
    lifecycle = Exchange(app, {"type": "lifespan"},
                         {"type": "lifespan.startup"}, {"type": "lifespan.shutdown"})
    await lifecycle.task
    if fails:
        assert lifecycle.sent[-1] == {
            "type": f"lifespan.{fails}.failed", "message": f"Compute Guard {fails} failed",
        }
    else:
        assert lifecycle.sent == [
            {"type": "lifespan.startup.complete"}, {"type": "lifespan.shutdown.complete"},
        ]
    assert calls == (["startup"] if fails == "startup" else ["startup", "shutdown"])
    assert await launch(app, 4).response() == (503, {"code": "unavailable"})


@pytest.mark.asyncio
async def test_body_validation_and_worker_error(configured, monkeypatch, tmp_path):
    app = configured()
    async with running(app, tmp_path):
        partial = request(app, body(b'{"n":', more=True), {"type": "http.disconnect"})
        await partial.task
        assert not partial.sent
        invalid_inputs = (b'{"n":true}', b'{"n":1,"n":2}', b'{"n":2000001}', b'[["n",1]]', b'\xff')
        for invalid in invalid_inputs:
            assert await request(app, body(invalid)).response() == (400, {"code": "invalid_input"})
        oversized = b'{"n":4}' + b" " * 1024
        assert await request(app, body(oversized)).response() == (413, {"code": "body_too_large"})
        assert not list(tmp_path.glob("start-*"))

        seen = []
        original_loads = views.json.loads

        def record_loads(text, **kwargs):
            if kwargs.get("object_pairs_hook") is tuple:
                seen.append(text)
            return original_loads(text, **kwargs)

        monkeypatch.setattr(views.json, "loads", record_loads)
        exchange = request(app, body(b'{"', more=True), body(b'n":4}'))
        assert await exchange.response() == (200, {"result": 14})
        assert seen == ['{"n":4}']
        assert int((tmp_path / "start-4").read_text()) != os.getpid()
        assert (tmp_path / "finish-4").exists()
        assert await launch(app, 9).response() == (500, {"code": "compute_failed"})
        assert await launch(app, 8).response() == (200, {"result": 140})


@pytest.mark.asyncio
async def test_detached_requests_retain_running_capacity(configured, tmp_path):
    app = configured()
    async with running(app, tmp_path) as guard:
        active = launch(app, 1)
        await until(lambda: (tmp_path / "start-1").exists())
        queued = launch(app, 2)
        await until(lambda: len(guard._waiting) == 1)
        assert await launch(app, 3).response() == (503, {"code": "overloaded"})

        queued.feed({"type": "http.disconnect"})
        await queued.task
        assert not queued.sent
        assert not guard._waiting
        active.feed({"type": "http.disconnect"})
        await active.task
        assert not active.sent
        assert len(guard._active) == 1
        assert not (tmp_path / "finish-1").exists()

        succeeding = launch(app, 4)
        await until(lambda: len(guard._waiting) == 1)
        assert not (tmp_path / "start-4").exists()
        (tmp_path / "release-1").touch()
        assert await succeeding.response() == (200, {"result": 14})
        assert (tmp_path / "finish-1").exists()
        assert not (tmp_path / "start-2").exists()
        assert not (tmp_path / "start-3").exists()
        assert not guard._active
        assert not guard._waiting
    assert guard.state == "closed"
    worker_pid = int((tmp_path / "start-1").read_text())
    assert worker_pid != os.getpid()
    assert worker_pid not in {child.pid for child in multiprocessing.active_children()}


@pytest.mark.asyncio
async def test_queue_and_response_deadlines(configured, tmp_path):
    app = configured(queue_timeout=0.05, response_timeout=3)
    async with running(app, tmp_path) as guard:
        active = launch(app, 5)
        await until(lambda: (tmp_path / "start-5").exists())
        assert await launch(app, 2).response() == (503, {"code": "queue_timeout"})
        assert await active.response() == (503, {"code": "response_timeout"})
        assert len(guard._active) == 1
        assert not (tmp_path / "finish-5").exists()
        assert not (tmp_path / "start-2").exists()
        (tmp_path / "release-5").touch()
        await until(lambda: not guard._active)
        assert await launch(app, 4).response() == (200, {"result": 14})


@pytest.mark.asyncio
async def test_real_uvicorn_disconnect_of_running_work(configured, tmp_path):
    app = configured()
    server = uvicorn.Server(uvicorn.Config(
        app, lifespan="on", http="h11", ws="none", access_log=False, log_level="critical",
        timeout_graceful_shutdown=5,
    ))
    writers = []

    async def send(host, port, n):
        reader, writer = await asyncio.open_connection(host, port)
        writers.append(writer)
        payload = json.dumps({"n": n}).encode()
        writer.write(b"POST /compute HTTP/1.1\r\nHost: localhost\r\n"
                     b"Content-Type: application/json\r\nConnection: close\r\n"
                     + f"Content-Length: {len(payload)}\r\n\r\n".encode() + payload)
        await writer.drain()
        return reader, writer

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        host, port = sock.getsockname()
        serving = asyncio.create_task(server.serve(sockets=[sock]))
        try:
            async with asyncio.timeout(20):
                await until(lambda: server.started)
                guard = app.guard
                _, client = await send(host, port, 1)
                await until(lambda: (tmp_path / "start-1").exists())
                client.close()
                await client.wait_closed()
                await until(lambda: not server.server_state.tasks)
                assert len(guard._active) == 1
                assert not (tmp_path / "finish-1").exists()

                reader, _ = await send(host, port, 4)
                await until(lambda: len(guard._waiting) == 1)
                assert not (tmp_path / "start-4").exists()
                (tmp_path / "release-1").touch()
                response = await reader.read()
                assert b"200 OK" in response
                assert b'{"result": 14}' in response
        finally:
            (tmp_path / "release-1").touch()
            for writer in writers:
                writer.close()
            server.should_exit = True
            await asyncio.wait_for(serving, 15)
    assert guard.state == "closed"
    assert app.guard is None
