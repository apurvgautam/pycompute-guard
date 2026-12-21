"""Exercise the Flask launcher, real Waitress sockets, and real Guard workers."""

import asyncio
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, suppress
from http.client import HTTPConnection, HTTPResponse
import json
import multiprocessing
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import threading
import time

import pytest

from pycompute_guard import GuardConfig, UnavailableError
from pycompute_guard._trace import _GuardTrace

pytest.importorskip("flask")
pytest.importorskip("waitress")
from examples.flask_wsgi import app, server


def witnessed_work(n: int) -> int:
    root = Path(os.environ["PCG_FLASK_WORKER_TEST_DIR"])
    try:
        (root / f"start-{n}").write_text(str(os.getpid()))
        if n == 9:
            raise RuntimeError("private worker failure")
        if n == 1:
            until(lambda: (root / "release-1").exists(), seconds=25)
        return sum(i * i for i in range(n))
    except KeyboardInterrupt:
        (root / f"interrupt-{n}").touch()
        raise
    finally:
        (root / f"finish-{n}").touch()


def until(predicate, *, seconds=10):
    deadline = time.monotonic() + seconds
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("Timed out waiting for test condition")
        time.sleep(.01)


def request(port, data, content_type="application/json"):
    conn = HTTPConnection(server.HOST, port, timeout=10)
    try:
        conn.request("POST", "/compute", data, {"Content-Type": content_type})
        with conn.getresponse() as response:
            body = response.read()
            if response.headers.get_content_type() == "application/json":
                body = json.loads(body)
            return response.status, body
    finally:
        conn.close()


def open_request(port, n):
    client = socket.create_connection((server.HOST, port), timeout=10)
    body = json.dumps({"n": n}).encode()
    try:
        client.sendall(b"POST /compute HTTP/1.1\r\nHost: localhost\r\n"
                       b"Content-Type: application/json\r\nConnection: close\r\n"
                       + f"Content-Length: {len(body)}\r\n\r\n".encode() + body)
    except OSError:
        client.close()
        raise
    return client


def response(client):
    with HTTPResponse(client) as reply:
        reply.begin()
        return reply.status, json.load(reply)


def on_owner(owner, read):
    async def observe():
        return read()

    return asyncio.run_coroutine_threadsafe(observe(), owner._loop).result(timeout=5)


def admission(owner):
    return on_owner(owner, lambda: (len(owner._guard._active), len(owner._guard._waiting)))


def bridge_waiters(owner):
    with owner._lock:
        return len(owner._requests)


def record_listener(monkeypatch):
    ready = Future()
    original = server.create_server

    def create(*args, **kwargs):
        try:
            listener = original(*args, **kwargs)
        except Exception as error:
            ready.set_exception(error)
            raise
        ready.set_result(int(listener.effective_port))
        return listener

    monkeypatch.setattr(server, "create_server", create)
    return ready


@pytest.fixture
def configured(monkeypatch, tmp_path):
    monkeypatch.setenv("PCG_FLASK_WORKER_TEST_DIR", str(tmp_path))
    monkeypatch.setattr(app, "sum_squares", witnessed_work)

    def make_owner(queue_timeout=None, response_timeout=None):
        owner = server.GuardOwner(GuardConfig(
            max_workers=1, max_queue=1, queue_timeout=queue_timeout, response_timeout=response_timeout,
        ))
        owner._guard._trace = _GuardTrace(1000)
        return owner

    return make_owner


@contextmanager
def running(owner, monkeypatch, tmp_path):
    stop = threading.Event()
    ready = record_listener(monkeypatch)
    with ThreadPoolExecutor(max_workers=1) as executor:
        serving = executor.submit(server.serve, 0, stop.is_set, owner)
        try:
            yield ready.result(timeout=20)
        finally:
            (tmp_path / "release-1").touch()
            stop.set()
            serving.result(timeout=20)
    assert_threads_retired(owner)


def assert_threads_retired(owner):
    assert not owner._thread.is_alive()
    assert bridge_waiters(owner) == 0
    assert not any(thread.name.startswith("waitress-") for thread in threading.enumerate())


def child_pids():
    return {child.pid for child in multiprocessing.active_children()}


def test_imports_do_not_start_resources():
    subprocess.run([sys.executable, "-c", """
import multiprocessing.process
import socket
import threading

def forbidden(*args, **kwargs):
    raise AssertionError("Flask example started resources during import")

socket.socket.bind = forbidden
threading.Thread.start = forbidden
multiprocessing.process.BaseProcess.start = forbidden
import examples.flask_wsgi.app
import examples.flask_wsgi.server
"""], cwd=Path(__file__).resolve().parents[2], timeout=20, check=True)


def test_unavailable_bridge_and_application_body_limit(configured):
    payload = b'{"n":4}'
    hook = {"waitress.client_disconnected": lambda: False}
    owner = configured()
    for application, environ in ((app.create_app(), hook), (app.create_app(owner), {}),
                                 (app.create_app(owner), hook)):
        reply = application.test_client().post(
            "/compute", data=payload, content_type="application/json", environ_overrides=environ,
        )
        assert (reply.status_code, reply.json) == (503, {"code": "unavailable"})
    reply = app.create_app(owner).test_client().post(
        "/compute", data=payload + b" " * 1024, content_type="application/json", environ_overrides=hook,
    )
    assert (reply.status_code, reply.json) == (413, {"code": "body_too_large"})
    assert not owner._thread.is_alive()


def test_loopback_input_validation_and_worker_failure(configured, monkeypatch, tmp_path):
    owner = configured()
    with running(owner, monkeypatch, tmp_path) as port:
        with socket.create_connection((server.HOST, port), timeout=10) as client:
            client.sendall(
                b"POST /compute HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                b"Expect: 100-continue\r\nContent-Length: 7\r\n\r\n"
            )
            with client.makefile("rb") as interim:
                assert interim.readline() == b"HTTP/1.1 100 Continue\r\n"
                assert interim.readline() == b"\r\n"
            client.sendall(b'{"n":')

        assert request(port, b'{"n":4}', "text/plain") == (415, {"code": "unsupported_media_type"})
        for data in (b'{"n":true}', b'{"n":1,"n":2}', b'{"n":2000001}', b'{"n":-1}',
                     b'[["n",1]]', b'{"n":4,"extra":0}', b'{"n":', b'\xff'):
            assert request(port, data) == (400, {"code": "invalid_input"})
        payload = b'{"n":4}'
        for size in (app.MAX_BODY_SIZE, app.MAX_BODY_SIZE + 1):
            status, body = request(port, payload.ljust(size, b" "))
            assert status == 413 and isinstance(body, bytes)
        reply = app.create_app(owner).test_client().post(
            "/compute", data=b'{"n":4}', content_type="application/json",
            environ_overrides={"waitress.client_disconnected": lambda: True},
        )
        assert (reply.status_code, reply.json) == (503, {"code": "unavailable"})
        trace = on_owner(owner, owner._guard._trace.drain)
        assert [event.event for event in trace] == ["state", "state"]
        assert not list(tmp_path.glob("start-*"))

        assert request(port, payload.ljust(app.MAX_BODY_SIZE - 1, b" ")) == (200, {"result": 14})
        pid = int((tmp_path / "start-4").read_text())
        assert pid != os.getpid()
        assert (tmp_path / "finish-4").exists()
        assert request(port, b'{"n":9}') == (500, {"code": "compute_failed"})
        assert (tmp_path / "finish-9").exists()
        assert request(port, b'{"n":8}') == (200, {"result": 140})
        n = 2_000_000
        assert request(port, b'{"n":2000000}') == (200, {"result": (n - 1) * n * (2 * n - 1) // 6})
    assert pid not in child_pids()


def test_loopback_queued_and_running_disconnects(configured, monkeypatch, tmp_path):
    owner = configured()
    monkeypatch.setattr(server, "BRIDGE_TIMEOUT", 15)
    with running(owner, monkeypatch, tmp_path) as port, ExitStack() as clients:
        active = clients.enter_context(open_request(port, 1))
        until(lambda: (tmp_path / "start-1").exists())
        queued = clients.enter_context(open_request(port, 2))
        until(lambda: admission(owner) == (1, 1))
        assert request(port, b'{"n":3}') == (503, {"code": "overloaded"})

        queued.close()
        until(lambda: admission(owner) == (1, 0) and bridge_waiters(owner) == 1)
        replacement = clients.enter_context(open_request(port, 4))
        until(lambda: admission(owner) == (1, 1))
        assert not (tmp_path / "finish-1").exists()

        active.close()
        until(lambda: bridge_waiters(owner) == 1)
        assert admission(owner) == (1, 1)
        assert request(port, b'{"n":5}') == (503, {"code": "overloaded"})
        assert not (tmp_path / "start-4").exists()
        assert not (tmp_path / "finish-1").exists()

        (tmp_path / "release-1").touch()
        assert response(replacement) == (200, {"result": 14})
        assert admission(owner) == (0, 0)
        for n in (2, 3, 5):
            assert not (tmp_path / f"start-{n}").exists()
        assert (tmp_path / "finish-1").exists()
        trace = on_owner(owner, owner._guard._trace.drain)
        first = next(event.attempt for event in trace if event.event == "admit_reserved")
        assert [event.event for event in trace if event.attempt == first and event.event in {
            "abandon", "backend_observed", "retire",
        }] == ["abandon", "backend_observed", "retire"]


@pytest.mark.parametrize("bridge_deadline", [False, True])
def test_loopback_deadlines_and_recovery(configured, monkeypatch, tmp_path, bridge_deadline):
    owner = configured(queue_timeout=.05, response_timeout=None if bridge_deadline else 2)
    monkeypatch.setattr(server, "BRIDGE_TIMEOUT", 1.5 if bridge_deadline else 10)
    with running(owner, monkeypatch, tmp_path) as port, open_request(port, 1) as active:
        until(lambda: (tmp_path / "start-1").exists())
        assert request(port, b'{"n":2}') == (503, {"code": "queue_timeout"})
        assert response(active) == (503, {"code": "response_timeout"})
        assert admission(owner) == (1, 0)
        assert not (tmp_path / "finish-1").exists()
        assert not (tmp_path / "start-2").exists()
        (tmp_path / "release-1").touch()
        until(lambda: admission(owner) == (0, 0))
        assert request(port, b'{"n":4}') == (200, {"result": 14})


def test_loopback_completion_racing_peer_close(configured, monkeypatch, tmp_path):
    owner = configured()
    with running(owner, monkeypatch, tmp_path) as port, open_request(port, 1) as active:
        until(lambda: (tmp_path / "start-1").exists())
        (tmp_path / "release-1").touch()
        active.close()
        until(lambda: admission(owner) == (0, 0) and bridge_waiters(owner) == 0)
        assert request(port, b'{"n":4}') == (200, {"result": 14})
        trace = on_owner(owner, owner._guard._trace.drain)
        first = next(event.attempt for event in trace if event.event == "admit_reserved")
        assert sum(event.event == "retire" and event.attempt == first for event in trace) == 1


@pytest.mark.parametrize("unproven", [False, True])
def test_cli_interrupt_settles_waiters_and_reports_retirement(configured, monkeypatch, tmp_path, capsys, unproven):
    owner = configured()
    monkeypatch.setattr(server, "GuardOwner", lambda _: owner)
    ready = record_listener(monkeypatch)
    if unproven:
        real_shutdown = owner._guard._executor.shutdown

        def shutdown():
            assert real_shutdown()
            return False

        monkeypatch.setattr(owner._guard._executor, "shutdown", shutdown)

    def client_side():
        port = ready.result(timeout=20)
        interrupted = False
        try:
            with open_request(port, 1):
                until(lambda: (tmp_path / "start-1").exists())
                with open_request(port, 2):
                    until(lambda: admission(owner) == (1, 1))
                    signal.raise_signal(signal.SIGINT)
                    interrupted = True
                    until(lambda: bridge_waiters(owner) == 0)
                    with pytest.raises(UnavailableError):
                        owner.run(witnessed_work, 7, lambda: False)
                    assert not (tmp_path / "finish-1").exists()
        finally:
            if not interrupted and owner._thread.is_alive():
                signal.raise_signal(signal.SIGINT)
            (tmp_path / "release-1").touch()

    with ThreadPoolExecutor(max_workers=1) as executor:
        exchange = executor.submit(client_side)
        assert server.main(["--port", "0"]) == int(unproven)
        exchange.result(timeout=20)
    pid = int((tmp_path / "start-1").read_text())
    assert (tmp_path / "finish-1").exists()
    assert not (tmp_path / "start-2").exists()
    assert not (tmp_path / "start-7").exists()
    assert pid not in child_pids()
    assert_threads_retired(owner)
    assert capsys.readouterr().err == ("Compute Guard shutdown failed\n" if unproven else "")
    trace = owner._guard._trace.drain()
    assert [event.event for event in trace if event.event.startswith("shutdown_")] == [
        "shutdown_unproven" if unproven else "shutdown_proven",
    ]


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process-group signals")
def test_cli_group_interrupt_retires_running_worker(tmp_path):
    probe = """
import sys

sys.path.insert(0, sys.argv[1])
from test_flask_wsgi import _GuardTrace, app, assert_threads_retired, server, witnessed_work

app.sum_squares = witnessed_work
owner_class = server.GuardOwner
owners = []

def create_owner(config):
    owner = owner_class(config)
    owner._guard._trace = _GuardTrace(1000)
    owners.append(owner)
    return owner

server.GuardOwner = create_owner
status = server.main(["--port", "0"])
(owner,) = owners
assert_threads_retired(owner)
trace = owner._guard._trace.drain()
assert [event.state for event in trace if event.event == "state"] == ["starting", "ready", "closing", "closed"]
assert [event.event for event in trace if event.event.startswith("shutdown_")] == ["shutdown_proven"]
assert [event.reason for event in trace if event.event == "backend_observed"] == ["worker_error"]
raise SystemExit(status)
"""
    test_file = Path(__file__).resolve()
    with subprocess.Popen(
        [sys.executable, "-c", probe, str(test_file.parent)], cwd=test_file.parents[2],
        env={**os.environ, "PCG_FLASK_WORKER_TEST_DIR": str(tmp_path)},
        start_new_session=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) as launcher:
        try:
            assert select.select([launcher.stdout], [], [], 20)[0], "Launcher did not report its port"
            listener = launcher.stdout.readline().strip()
            assert listener.startswith(f"Serving on http://{server.HOST}:"), listener
            port = int(listener.rsplit(":", 1)[1])
            with open_request(port, 1):
                started = tmp_path / "start-1"
                until(lambda: started.exists() and started.stat().st_size > 0)
                pid = int(started.read_text())
                assert pid != launcher.pid
                assert os.getpgid(pid) == launcher.pid
                assert not (tmp_path / "finish-1").exists()
                os.killpg(launcher.pid, signal.SIGINT)
                _, stderr = launcher.communicate(timeout=15)
                assert launcher.returncode == 0, stderr
        finally:
            if launcher.returncode is None:
                with suppress(ProcessLookupError):
                    os.killpg(launcher.pid, signal.SIGKILL)

    assert (tmp_path / "interrupt-1").exists()
    assert (tmp_path / "finish-1").exists()
    with pytest.raises(ProcessLookupError):
        os.getpgid(pid)


@pytest.mark.parametrize("stage", ["bind", "setup", "thread"])
def test_cli_listener_startup_failure_cleans_resources(configured, monkeypatch, capsys, caplog, stage):
    owner = configured()
    monkeypatch.setattr(server, "GuardOwner", lambda _: owner)
    original = server.create_server
    partial = []

    def fail_after_setup(*args, **kwargs):
        assert on_owner(owner, lambda: owner._guard.state) == "ready"
        listener = original(*args, **kwargs)
        partial.append((kwargs["map"], listener.socket))
        raise OSError("private listener setup failure")

    children = child_pids()
    if stage == "bind":
        with socket.socket() as occupied:
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                occupied.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            occupied.bind((server.HOST, 0))
            occupied.listen()
            assert server.main(["--port", str(occupied.getsockname()[1])]) == 1
    elif stage == "setup":
        monkeypatch.setattr(server, "create_server", fail_after_setup)
        assert server.main(["--port", "0"]) == 1
        [(pending, listener_socket)] = partial
        assert not pending
        assert listener_socket.fileno() == -1
    else:
        start = threading.Thread.start
        started = []

        def fail_second_waitress_thread(thread):
            if thread.name == "waitress-1":
                raise RuntimeError("private thread start failure")
            start(thread)
            if thread.name == "waitress-0":
                started.append(thread)

        monkeypatch.setattr(threading.Thread, "start", fail_second_waitress_thread)
        assert server.main(["--port", "0"]) == 1
        [thread] = started
        assert not thread.is_alive()
        assert "thread(s) still running" not in caplog.text

    assert capsys.readouterr().err == "Flask WSGI launcher failed\n"
    assert child_pids() == children
    assert_threads_retired(owner)
    trace = owner._guard._trace.drain()
    assert [event.state for event in trace if event.event == "state"] == [
        "starting", "ready", "closing", "closed",
    ]
