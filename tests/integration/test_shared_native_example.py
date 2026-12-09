"""Exercise the exact runnable native example as independent CLI/app processes."""

import json
import os
from pathlib import Path
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack

import pytest


pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="Linux native example"),
    pytest.mark.skipif(getattr(os, "geteuid", lambda: 0)() == 0, reason="non-root demo only"),
    pytest.mark.skipif(not shutil.which("openssl"), reason="synthetic TLS fixture"),
]

_EXAMPLE = Path(__file__).resolve().parents[2] / "examples/shared_native"
_CLI = [sys.executable, "-m", "pycompute_guard", "coordinator"]


def _command(*args, code=0):
    result = subprocess.run(args, cwd=_EXAMPLE, capture_output=True, text=True, timeout=40)
    assert result.returncode == code, result.stderr
    return result.stdout


def _ports():
    with ExitStack() as close:
        sockets = [close.enter_context(socket.socket()) for _ in range(3)]
        for listener in sockets:
            listener.bind(("127.0.0.1", 0))
        return [str(listener.getsockname()[1]) for listener in sockets]


def _wait(predicate, *, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(.3)
    pytest.fail("Expected observation not reached")


def test_native_example_independent_processes_and_durable_restart():
    # /tmp is intentionally refused by the example/library. Test only under
    # an existing protected home (including in non-root Linux containers).
    home = Path.home()
    if any(
        parent.is_symlink() or parent.stat().st_mode & 0o022
        or parent.stat().st_uid not in (0, os.geteuid())
        for parent in (*home.parents, home)
    ):
        pytest.skip("requires a protected home directory")
    with tempfile.TemporaryDirectory(dir=home) as temporary:
        root = Path(temporary) / "example"
        ports = _ports()
        provision = [sys.executable, "provision.py", "--directory", str(root),
                     "--global-slots", "1", "--ports", *ports]
        _command(*provision)
        config = root / "server/config.json"
        original = config.read_bytes()
        _command(*provision, code=1)
        assert original == config.read_bytes()
        assert not list((root / "server/state").iterdir())
        paths = [root / "app-a/credential", root / "app-b/credential",
                 root / "operator/credential"]
        if len({path.read_bytes() for path in paths}) != 3:
            pytest.fail("Distinct enrollment credentials required")
        for path in root.rglob("*"):
            assert path.stat().st_uid == os.geteuid()
            assert stat.S_IMODE(path.stat().st_mode) == (0o700 if path.is_dir() else 0o600)
        domain = (root / "operator/domain-id").read_text().strip()
        bootstrap = [*_CLI, "bootstrap", "--config", str(config)]
        serve = [*_CLI, "serve", "--config", str(config)]
        _command(*bootstrap)
        _command(*bootstrap, code=1)
        processes = []

        def start(*args):
            process = subprocess.Popen(args, cwd=_EXAMPLE, text=True,
                                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            processes.append(process)
            return process

        def status(principal="operator", *extra, code=0):
            output = _command(*_CLI, "status", "--observe-url",
                              f"https://127.0.0.1:{ports[1]}", "--domain-id", domain,
                              "--ca-file", str(root / principal / "ca.pem"),
                              "--credential-file", str(root / principal / "credential"),
                              "--json", *extra, code=code)
            return json.loads(output)

        def ready():
            result = subprocess.run(
                [*_CLI, "status", "--observe-url", f"https://127.0.0.1:{ports[1]}",
                 "--domain-id", domain, "--ca-file", str(root / "operator/ca.pem"),
                 "--credential-file", str(root / "operator/credential"), "--json"],
                cwd=_EXAMPLE, capture_output=True, text=True, timeout=5,
            )
            if result.returncode == 0:
                snapshot = json.loads(result.stdout)["result"]
                if snapshot["readiness"] == "READY":
                    return snapshot
            return None

        def counts(active, queued):
            snapshot = status()["result"]
            assert snapshot["global_limit"] == 1
            return (snapshot["active"], snapshot["queued"]) == (active, queued)

        def stop(process):
            process.send_signal(signal.SIGTERM)
            out, err = process.communicate(timeout=10)
            assert process.returncode == 0, (out, err)

        try:
            service = start(*serve)
            initial = _wait(ready)
            assert (initial["active"], initial["queued"]) == (0, 0)
            # Actual listener addresses, not merely the intended config.
            expected_ports = {f"{int(port):04X}" for port in ports}
            listeners = {line.split()[1] for line in Path("/proc/net/tcp").read_text().splitlines()[1:]
                         if line.split()[3] == "0A" and line.split()[1].split(":")[1] in expected_ports}
            assert listeners == {f"0100007F:{port}" for port in expected_ports}
            a = start(sys.executable, "app.py", "--config", str(root / "app-a/shared.json"),
                      "--seconds", "10")
            _wait(lambda: counts(1, 0))
            b = start(sys.executable, "app.py", "--config", str(root / "app-b/shared.json"),
                      "--seconds", "1")
            _wait(lambda: counts(1, 1))
            assert a.poll() is None and b.poll() is None and a.pid != b.pid
            intervals = []
            for app, label in ((a, "a"), (b, "b")):
                out, err = app.communicate(timeout=40)
                assert app.returncode == 0, (out, err)
                assert f"slot-{label}: app {app.pid} ready; submitting" in out
                workers = [line.split() for line in out.splitlines() if line.startswith("Worker ")]
                assert len(workers) == 2
                assert workers[0][2] == "started" and workers[1][2] == "finished"
                assert workers[0][1] == workers[1][1]
                assert int(workers[0][1]) not in (a.pid, b.pid, service.pid)
                intervals.append(tuple(int(worker[3]) for worker in workers))
                assert f"slot-{label}: guard closed" in out
            # Both spawned workers are on the same Linux monotonic clock.
            assert intervals[0][1] <= intervals[1][0]
            _wait(lambda: counts(0, 0))
            assert status("app-a")["result"]["slot_id"] == "slot-a"
            assert status("app-a", "--slot-id", "slot-b", code=1)["error"]["code"] == "DENIED"
            stop(service)
            service = start(*serve)
            snapshot = _wait(ready)
            assert (snapshot["active"], snapshot["queued"]) == (0, 0)
            for slot in ("slot-a", "slot-b"):
                result = status("operator", "--slot-id", slot)["result"]
                assert result["generation"] == 1 and result["registration_status"] == "CLOSED"
            stop(service)
        finally:
            # Stop only processes owned by this test harness; this is not
            # recovery, and no ledger grants are released by test cleanup.
            for process in reversed(processes):
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.communicate(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.communicate(timeout=10)
