"""Run a bounded synthetic local comparison of modes 1, 4 and 5 on Linux.

This smoke uses three distinct private loopback project fixtures per mode, a
fresh synthetic TLS/SQLite domain for shared mode, and one immutable arrival
trace. It does not install/enforce OS controls, test modes 2/3/6, certify a
reference environment, establish external containment, or authorize recovery.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from typing import Any

import httpx

from benchmarks import shared_coordinator, shared_load, shared_matrix
from examples.shared_native.provision import _json, _openssl, _parent_is_protected, _write

MODES = (1, 4, 5)
NOT_EXECUTED = (2, 3, 6)
ENVELOPE = "constrained"
SEED = 206
WARMUP = 1.
DURATION = 4.
RATE = 6.
ITERATIONS = 10_000
CAP = 16
WATCHDOG = 40.
STOP_WATCHDOG = 25.
GROUP_WATCHDOG = 4.
TRACE_CAPACITY = 100_000
PROJECTS = shared_matrix.PROJECTS
PRIVATE = "fixture-private"


def _json_file(path: Path, value: Any) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, allow_nan=False, indent=2)
        stream.write("\n")


def _new_directory(path: Path) -> None:
    path.mkdir(mode=0o700)


def _check_output(output: Path) -> None:
    if sys.platform != "linux" or os.geteuid() == 0:
        raise ValueError("non-root Linux required")
    if not output.is_absolute() or ".." in output.parts or output == output.parent:
        raise ValueError("new absolute directory required")
    if not _parent_is_protected(output.parent):
        raise ValueError("protected existing parent required")
    if not shutil.which("openssl"):
        raise ValueError("OpenSSL required for fresh synthetic TLS")
    if output.exists() or output.is_symlink():
        raise ValueError("fresh output required")


def _coordinator_ports() -> tuple[int, int, int]:
    # Select distinct currently free loopback ports together. The coordinator
    # binds them itself, and we require its real readiness marker. A bind race
    # fails the trial; there is no retry, discovery, or alternate target.
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(3)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        ports = [listener.getsockname()[1] for listener in listeners]
    return ports[0], ports[1], ports[2]


def _provision(directory: Path, ports: tuple[int, int, int]) -> Path:
    """Synthetic three-project fixture, exclusive new files and no ledger reuse.

    Use the same TLS material generation and private-file helpers as the native
    deployment example, but explicitly provision the constrained G1/B3 domain
    with three separate one-lane enrollments. Bootstrap is an independent step.
    """
    if (sys.platform != "linux" or os.geteuid() == 0 or not directory.is_absolute()
            or ".." in directory.parts or not _parent_is_protected(directory.parent)
            or len(ports) != 3 or len(set(ports)) != 3 or any(
                type(port) is not int or not 1024 <= port <= 65535 for port in ports)):
        raise ValueError("invalid synthetic fixture context")
    _new_directory(directory)
    server, operator = directory / "server", directory / "operator"
    for target in (server, operator, server / "state", *(directory / p for p in PROJECTS)):
        _new_directory(target)
    ca_key, ca = operator / "ca.key", operator / "ca.pem"
    server_key, server_cert = server / "tls.key", server / "tls.pem"
    csr, extensions = server / "tls.csr", operator / "server-extensions.cnf"
    _write(extensions, "basicConstraints=critical,CA:FALSE\n"
           "keyUsage=critical,digitalSignature,keyEncipherment\n"
           "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n")
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
             "-days", "2", "-subj", "/CN=pycompute-guard synthetic benchmark CA",
             "-addext", "basicConstraints=critical,CA:TRUE",
             "-addext", "keyUsage=critical,keyCertSign,cRLSign",
             "-keyout", str(ca_key), "-out", str(ca))
    _openssl("req", "-new", "-newkey", "rsa:2048", "-nodes",
             "-subj", "/CN=pycompute-guard synthetic benchmark server",
             "-keyout", str(server_key), "-out", str(csr))
    _openssl("x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key),
             "-CAcreateserial", "-days", "2", "-sha256", "-extfile", str(extensions),
             "-out", str(server_cert))

    domain = secrets.token_hex(16)
    _write(operator / "domain-id", domain + "\n")
    transport: dict[str, Any] = {"bind_host": "127.0.0.1", "tls_cert_file": str(server_cert),
                                 "tls_key_file": str(server_key)}
    urls = {}
    for name, port in zip(("acquire", "observe", "settlement"), ports):
        authority = f"127.0.0.1:{port}"
        transport[f"{name}_port"] = port
        transport[f"{name}_authorities"] = [authority]
        urls[f"{name}_url"] = f"https://{authority}"
    projects = []
    for project in PROJECTS:
        slot = "slot-" + project.rsplit("-", 1)[1]
        app = directory / project
        credential = secrets.token_hex(32) + "\n"
        _write(server / f"{slot}.token", credential)
        _write(app / "credential", credential)
        _write(app / "ca.pem", ca.read_text(encoding="ascii"))
        _json(app / "shared.json", {**urls, "domain_id": domain,
                                  "project_id": project, "slot_id": slot,
                                  "ca_file": str(app / "ca.pem"),
                                  "credential_file": str(app / "credential")})
        projects.append({"id": project, "cap": 1, "queue_limit": 1, "slots": [
            {"id": slot, "lanes": 1, "queue_limit": 1,
             "credential_file": str(server / f"{slot}.token")}]})
    admin = secrets.token_hex(32) + "\n"
    _write(server / "admin.token", admin)
    _write(operator / "credential", admin)
    config = server / "config.json"
    _json(config, {"schema_version": 1, "domain_id": domain,
                   "state_dir": str(server / "state"), "global_limit": 1,
                   "global_queue_limit": 3, "projects": projects,
                   "admin": {"id": "operator", "credential_file": str(server / "admin.token")},
                   "transport": transport})
    return config


def _environment() -> dict[str, str]:
    return {**os.environ, "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1",
            "MKL_NUM_THREADS": "1", "NUMEXPR_NUM_THREADS": "1",
            "PYTHONUNBUFFERED": "1"}


def _bootstrap(config: Path, log: Path) -> None:
    with log.open("xb") as stream:
        result = subprocess.run([sys.executable, "-m", "pycompute_guard", "coordinator",
                                 "bootstrap", "--config", str(config)],
                                stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                                env=_environment(), start_new_session=True, timeout=WATCHDOG)
    if result.returncode != 0:
        raise ValueError("synthetic bootstrap failed")


class _OwnedProcess:
    def __init__(self, command: list[str], log: Path) -> None:
        self.log = log
        self.evidence: dict[str, Any] = {
            "launch_monotonic": time.monotonic(), "ready_monotonic": None,
            "requested_sigterm_shutdown": False, "stop_requested_monotonic": None,
            "exit_observed_monotonic": None, "returncode": None,
            "final_group_state": None, "process_group_gone_observed": False,
            "forced_group_cleanup": False,
        }
        with log.open("xb") as stream:
            self.process = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                            stdout=stream, stderr=subprocess.STDOUT,
                                            env=_environment(), start_new_session=True)
        self.evidence["pid"] = self.process.pid
        self.evidence["process_group_id"] = self.process.pid

    def running(self) -> bool:
        return self.process.poll() is None

    def group_state(self) -> str:
        try:
            os.killpg(self.process.pid, 0)
        except ProcessLookupError:
            return "gone"
        except PermissionError:
            return "unknown_permission"
        return "present"

    def request_stop(self) -> None:
        if self.running():
            self.evidence["requested_sigterm_shutdown"] = True
            self.evidence["stop_requested_monotonic"] = time.monotonic()
            # Request ordinary shutdown of the original leader only. The
            # service/guard owns its graceful worker drain.
            self.process.terminate()

    def finish(self) -> None:
        deadline = (self.evidence["stop_requested_monotonic"] or time.monotonic()) + STOP_WATCHDOG
        try:
            self.process.wait(timeout=max(0., deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            # Only signal our dedicated session while the original leader is
            # unreaped. Its PID cannot have been recycled. Never signal a
            # group solely because an old numeric ID still appears present.
            self.evidence["forced_group_cleanup"] = True
            if os.getpgid(self.process.pid) == self.process.pid:
                os.killpg(self.process.pid, signal.SIGKILL)
            try:
                self.process.wait(timeout=GROUP_WATCHDOG)
            except subprocess.TimeoutExpired:
                pass
        self.evidence["returncode"] = self.process.poll()
        if self.evidence["returncode"] is not None:
            self.evidence["exit_observed_monotonic"] = time.monotonic()
        deadline = time.monotonic() + GROUP_WATCHDOG
        while True:
            state = self.group_state()
            if state == "gone" or time.monotonic() >= deadline:
                break
            time.sleep(.05)
        self.evidence["final_group_state"] = state
        self.evidence["process_group_gone_observed"] = state == "gone"


def _check_stop(stop: Callable[[], bool]) -> None:
    if stop():
        raise InterruptedError("controlled smoke stop requested")


def _ready_coordinator(process: _OwnedProcess, stop: Callable[[], bool]) -> None:
    deadline = process.evidence["launch_monotonic"] + WATCHDOG
    while time.monotonic() < deadline and process.running():
        _check_stop(stop)
        if shared_coordinator.READY_MARKER in process.log.read_text(encoding="utf-8", errors="replace").splitlines():
            process.evidence.update(ready_monotonic=time.monotonic(),
                                    readiness_source="coordinator_wrapper_ready_marker")
            return
        time.sleep(.05)
    raise ValueError("coordinator readiness unconfirmed")


def _ready_project(process: _OwnedProcess, project_dir: Path, stop: Callable[[], bool]) -> str:
    deadline = process.evidence["launch_monotonic"] + WATCHDOG
    with httpx.Client(timeout=.5, trust_env=False, follow_redirects=False,
                      transport=httpx.HTTPTransport(retries=0, trust_env=False)) as client:
        while time.monotonic() < deadline and process.running():
            _check_stop(stop)
            port_file = project_dir / "port"
            try:
                raw = port_file.read_text(encoding="ascii")
            except FileNotFoundError:
                raw = ""
            if re.fullmatch(r"[1-9][0-9]{0,4}", raw) and int(raw) <= 65535:
                port = int(raw)
                endpoint = f"http://127.0.0.1:{port}"
                try:
                    reply = client.get(endpoint + "/light")
                    if reply.status_code == 200 and reply.json() == {"status": "ok"} and process.running():
                        # A successful HTTP probe alone could hit unrelated
                        # traffic. Require this fresh process's own ready row.
                        with (project_dir / "server.jsonl").open(encoding="utf-8") as stream:
                            ready = any(
                                row.get("event") == "ready" and row.get("pid") == process.process.pid
                                for row in map(json.loads, stream))
                        if ready:
                            process.evidence.update(port=port, ready_monotonic=time.monotonic(),
                                                    readiness_source="http_light_and_server_ready_row",
                                                    readiness_http_status=200)
                            return endpoint
                except (httpx.HTTPError, ValueError, FileNotFoundError):
                    pass
            time.sleep(.05)
    raise ValueError("project readiness unconfirmed")


def _shutdown(processes: dict[str, _OwnedProcess], issues: list[str]) -> None:
    # Request all project closes first while the coordinator is still alive.
    # Coordinator controlled shutdown comes only after project cleanup attempts.
    for names in (PROJECTS, ("coordinator",)):
        for name in names:
            if name in processes:
                try:
                    processes[name].request_stop()
                except OSError:
                    issues.append(f"{name}:shutdown_request_failed")
        for name in names:
            if name not in processes:
                continue
            owned = processes[name]
            try:
                owned.finish()
            except (OSError, subprocess.SubprocessError):
                issues.append(f"{name}:cleanup_error")
            e = owned.evidence
            allowed_codes = (0,) if name == "coordinator" else (0, -signal.SIGTERM)
            if (not e["requested_sigterm_shutdown"] or e["returncode"] not in allowed_codes
                    or not e["process_group_gone_observed"] or e["forced_group_cleanup"]):
                issues.append(f"{name}:clean_exit_or_group_disappearance_unconfirmed")


def _run_mode(mode_dir: Path, trace_dir: Path, mode: int, trace_sha256: str,
              stop: Callable[[], bool]) -> dict[str, Any]:
    _new_directory(mode_dir)
    logs = mode_dir / "logs"
    _new_directory(logs)
    for project in PROJECTS:
        _new_directory(mode_dir / project)
    issues: list[str] = []
    processes: dict[str, _OwnedProcess] = {}
    lifecycle: dict[str, Any] = {
        "schema_version": 1, "mode": mode, "trace_sha256": trace_sha256,
        "same_host_monotonic": sys.platform == "linux", "issues": issues,
        "processes": {},
    }
    try:
        _check_stop(stop)
        if mode == 5:
            coordinator_output = mode_dir / "coordinator"
            _new_directory(coordinator_output)
            ports = _coordinator_ports()
            config = _provision(mode_dir / PRIVATE, ports)
            _check_stop(stop)
            _bootstrap(config, logs / "bootstrap.log")
            _check_stop(stop)
            coordinator = processes["coordinator"] = _OwnedProcess(
                [sys.executable, "-m", "benchmarks.shared_coordinator",
                 "--config", str(config), "--output", str(coordinator_output),
                 "--trace-capacity", str(TRACE_CAPACITY)], logs / "coordinator.log")
            coordinator.evidence["listener_ports_requested"] = dict(zip(
                ("acquire", "observe", "settlement"), ports))
            _ready_coordinator(coordinator, stop)
        endpoints = {}
        for project in PROJECTS:
            _check_stop(stop)
            command = [sys.executable, "-m", "benchmarks.shared_server",
                       "--mode", str(mode), "--envelope", ENVELOPE, "--project", project,
                       "--slots", "1", "--queue", "0" if mode == 1 else "2",
                       "--output", str(mode_dir / project),
                       "--trace", str(trace_dir / "trace.json"), "--trace-sha256", trace_sha256]
            if mode == 5:
                command.extend(["--shared-config", str(mode_dir / PRIVATE / project / "shared.json")])
            owned = processes[project] = _OwnedProcess(command, logs / f"{project}.log")
            endpoints[project] = _ready_project(owned, mode_dir / project, stop)

        _check_stop(stop)
        if (not all(owned.running() for owned in processes.values())
                or len({owned.process.pid for owned in processes.values()}) != len(processes)):
            raise ValueError("fixture exited or identities not distinct")
        shared_load.validate_endpoints(endpoints)
        asyncio.run(shared_load.run_traffic(endpoints, trace_dir, mode_dir / "load"))
        _check_stop(stop)
    except (Exception, KeyboardInterrupt) as exc:
        # Preserve all available raw evidence but do not serialize exception
        # messages (a dependency could include private configuration text).
        issues.append(f"mode_execution_failed:{type(exc).__name__}")
    finally:
        _shutdown(processes, issues)
        lifecycle["processes"] = {name: owned.evidence for name, owned in processes.items()}
        _json_file(mode_dir / "lifecycle.json", lifecycle)
    try:
        from benchmarks.shared_smoke_report import validate_mode
        validation = validate_mode(mode_dir, trace_dir, mode)
        if type(validation.get("valid")) is not bool:
            raise ValueError("invalid validation result")
    except Exception as exc:
        validation = {"valid": False, "invalid_reasons": [f"mode_validation_failed:{type(exc).__name__}"]}
    if issues:
        validation["valid"] = False
        validation.setdefault("invalid_reasons", []).extend(issues)
    _json_file(mode_dir / "validation.json", validation)
    return validation


def _hash_public_evidence(output: Path) -> None:
    # Do not enumerate or hash any private provisioning/ledger files. The
    # root index is intentionally not a generic inputs.verify_index tree.
    files: dict[str, str] = {}
    for directory, subdirs, filenames in os.walk(output, followlinks=False):
        subdirs[:] = [name for name in subdirs if name != PRIVATE]
        if any((Path(directory) / name).is_symlink() for name in subdirs):
            raise ValueError("unexpected evidence directory")
        for filename in filenames:
            path = Path(directory) / filename
            if path == output / "sha256.json":
                continue
            if path.is_symlink() or not path.is_file():
                raise ValueError("unexpected evidence path")
            files[str(path.relative_to(output))] = hashlib.sha256(path.read_bytes()).hexdigest()
    _json_file(output / "sha256.json", dict(sorted(files.items())))


def run_smoke(output: Path, stop: Callable[[], bool] = lambda: False) -> dict[str, Any]:
    _check_output(output)
    previous_umask = os.umask(0o077)
    try:
        _new_directory(output)
        summary: dict[str, Any] = {
            "schema_version": 1, "purpose": "bounded local synthetic smoke, not reference",
            "reference_certified": False, "six_mode_complete": False,
            "child_os_controls_applied": False, "os_controls_verified": False,
            "nominal_envelope_recipe": ENVELOPE, "modes_planned": list(MODES),
            "modes_not_executed": {str(m): "OS control modes are outside local smoke scope"
                                   for m in NOT_EXECUTED},
            "trace_sha256": None, "platform": sys.platform, "machine": platform.machine(),
            "python_version": platform.python_version(), "logical_cpu_count": os.cpu_count(),
            "affinity_cpu_count": len(os.sched_getaffinity(0)),
            "numeric_library_threads_per_fixture": 1,
            "modes": {}, "issues": [], "valid": False,
            "private_evidence": "mode-5/fixture-private contains synthetic credentials, TLS keys and durable state; never share or reset",
            "hash_index_scope": "all raw evidence files except fixture-private; integrity only, not authentication",
        }
        try:
            _check_stop(stop)
            manifest = shared_load.freeze_trace(
                output / "trace", warmup=WARMUP, duration=DURATION, seed=SEED,
                distribution="equal", cap=CAP, smoke=shared_load.SmokeInputs(RATE, ITERATIONS))
            summary["trace_sha256"] = manifest["trace_sha256"]
            for mode in MODES:
                _check_stop(stop)
                validation = _run_mode(output / f"mode-{mode}", output / "trace", mode,
                                       manifest["trace_sha256"], stop)
                summary["modes"][str(mode)] = validation
                if not validation["valid"]:
                    summary["issues"].append(f"mode_{mode}_incomplete_or_invalid")
                    break
        except (Exception, KeyboardInterrupt) as exc:
            summary["issues"].append(f"smoke_failed:{type(exc).__name__}")
        for mode in MODES:
            if str(mode) not in summary["modes"]:
                summary["modes_not_executed"][str(mode)] = "prior smoke failure or controlled stop"
        if stop():
            summary["issues"].append("controlled_stop_requested")
        summary["valid"] = (not summary["issues"] and not stop()
                            and set(summary["modes"]) == {str(m) for m in MODES}
                            and all(v["valid"] for v in summary["modes"].values()))
        _json_file(output / "summary.json", summary)
        _hash_public_evidence(output)
        return summary
    finally:
        os.umask(previous_umask)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True,
                        help="New absolute directory under a protected existing parent")
    args = parser.parse_args(argv)
    interrupted = False

    def request_stop(signum: int, frame: Any) -> None:
        nonlocal interrupted
        interrupted = True

    try:
        with ExitStack() as restore:
            for signum in (signal.SIGINT, signal.SIGTERM):
                restore.callback(signal.signal, signum, signal.signal(signum, request_stop))
            summary = run_smoke(args.output, lambda: interrupted)
    except (Exception, KeyboardInterrupt):
        print("Shared smoke refused or failed. Retain any created private files; use a new protected output.", file=sys.stderr)
        return 1
    if not summary["valid"]:
        print("Shared smoke incomplete or invalid; inspect protected summary and raw evidence.", file=sys.stderr)
        return 1
    print("Bounded local shared smoke complete (modes 1, 4, 5 only; not reference).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
