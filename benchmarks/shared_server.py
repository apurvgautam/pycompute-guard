"""One explicit project HTTP adapter for the P2-06 six-mode benchmark.

Local finite frozen traffic only; the external runner owns OS controls,
coordinator provisioning, containment and all reference evidence. This
server never claims that a mode label verifies an effective OS envelope.
"""
from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import socket
import sys
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field
from starlette.responses import Response
import uvicorn

from benchmarks import guard_trace, inputs, shared_matrix, shared_trace_collector
from benchmarks.server import DirectPool
from benchmarks.workload import event, expected_checksum, observed_calibrated_work
from pycompute_guard import ComputeGuard, ComputeGuardError, GuardConfig, SharedConfig, inspect_resources
from pycompute_guard._coordinator_files import FileKind, ProtectedFilePolicy, load_protected_file
from pycompute_guard._trace import _trace_request_id
from pycompute_guard.fastapi import FastAPIAdapter

MAX_TRACE_BYTES = 256 * 1024 * 1024
MAX_TRACE_ROWS = 1_000_000
ID_PATTERN = r"(warmup|measure)(compute|light)-(0|[1-9][0-9]{0,18})"


@dataclass(frozen=True)
class FrozenProjectTrace:
    compute: dict[str, tuple[int, int, int]]
    light: set[str]


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    request_id: str = Field(pattern=r"^(warmup|measure)compute-(0|[1-9][0-9]{0,18})$")
    operand: int = Field(ge=0, le=65535)


def _finite_number(value: object) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value) and value >= 0
    except OverflowError:
        return False


def load_trace(path: Path, sha256: str, project: str) -> FrozenProjectTrace:
    """Freeze the whole trace hash; validate every row, select this project.

    The hash pins integrity, not authenticity or calibration certification.
    No runtime input can select arbitrary work, payloads or other projects.
    """
    with path.open("rb") as stream:
        data = stream.read(MAX_TRACE_BYTES + 1)
    if (len(data) > MAX_TRACE_BYTES or re.fullmatch(r"[0-9a-f]{64}", sha256) is None
            or hashlib.sha256(data).hexdigest() != sha256):
        raise ValueError("invalid frozen trace size or hash")
    rows = json.loads(data, object_pairs_hook=inputs._object)
    if type(rows) is not list or not 1 <= len(rows) <= MAX_TRACE_ROWS:
        raise ValueError("invalid frozen trace count")
    frozen: dict[str, tuple[int, int, int]] = {}
    light: set[str] = set()
    seen: set[str] = set()
    for row in rows:
        if type(row) is not dict:
            raise ValueError("invalid frozen trace row")
        request_id, kind, phase = row.get("id"), row.get("kind"), row.get("phase")
        match = re.fullmatch(ID_PATTERN, request_id) if type(request_id) is str else None
        if (match is None or int(match[3]) >= 2**62
                or (phase, kind) != (match[1], match[2]) or request_id in seen
                or row.get("project") not in shared_matrix.PROJECTS
                or not _finite_number(row.get("offset"))):
            raise ValueError("invalid frozen arrival identity")
        seen.add(request_id)
        if kind == "light":
            if row.get("expected") is not None or row.get("abandon_after") is not None:
                raise ValueError("invalid light arrival")
            if row["project"] == project:
                light.add(request_id)
            continue
        n, operand, size, expected = (row.get(k) for k in ("iterations", "operand", "payload_size", "expected"))
        if (type(n) is not int or not 1 <= n <= 20_000_000
                or type(operand) is not int or not 0 <= operand <= 65535
                or type(size) is not int or size not in (0, 65536)
                or type(expected) is not int or expected != expected_checksum(n, operand, size)
                or (row.get("abandon_after") is not None and not _finite_number(row["abandon_after"]))):
            raise ValueError("invalid frozen compute input")
        if row["project"] == project:
            frozen[request_id] = (n, operand, size)
    # An isolated active-project trial may legitimately have no compute
    # arrivals for one or both other projects.
    return FrozenProjectTrace(frozen, light)


def load_shared_config(path: Path, project: str) -> SharedConfig:
    """Read only the operator's private enrollment configuration on Linux."""
    if sys.platform != "linux":
        raise ValueError("shared mode requires protected Linux enrollment")
    uid = os.geteuid()
    try:
        data = load_protected_file(str(path.absolute()), FileKind.CONFIG, ProtectedFilePolicy(
            owner_uid=uid, trusted_directory_uids=tuple(sorted({0, uid})),
        )).data
        config = SharedConfig(**json.loads(data, object_pairs_hook=inputs._object))
    except (ComputeGuardError, OSError, TypeError, ValueError) as exc:
        # Keep even malformed credential/config input out of stderr and raw
        # evidence. The parser error uses only the exception class.
        raise ValueError(f"cannot load protected SharedConfig ({type(exc).__name__})") from None
    if config.project_id != project:
        raise ValueError("SharedConfig project does not match project server")
    return config


def validate_settings(args: argparse.Namespace, *, enrollment: SharedConfig | None = None) -> None:
    if args.project not in shared_matrix.PROJECTS:
        raise ValueError("unknown benchmark project")
    if type(args.mode) is not int or args.mode not in shared_matrix.MODES:
        raise ValueError("unknown six-mode benchmark mode")
    recipe = shared_matrix.mode_settings(args.envelope, args.mode)
    if type(args.slots) is not int or args.slots != recipe["pool_workers_per_application"]:
        raise ValueError("pool worker count does not match six-mode recipe")
    if type(args.queue) is not int or args.queue != (2 * args.slots if recipe["guard"] else 0):
        raise ValueError("queue count does not match six-mode recipe")
    if (args.mode in shared_matrix.SHARED) != (enrollment is not None or args.shared_config is not None):
        raise ValueError("SharedConfig is required exactly in modes 5 and 6")
    if enrollment is not None and enrollment.project_id != args.project:
        raise ValueError("SharedConfig project does not match project server")
    if not args.output.is_dir() or any(args.output.iterdir()):
        raise ValueError("expected a fresh empty project output directory")


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.write_text(json.dumps(value, default=str, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def build_app(args: argparse.Namespace, *, enrollment: SharedConfig | None = None,
              bind_host: str = "127.0.0.1") -> FastAPI:
    validate_settings(args, enrollment=enrollment)
    output = args.output.resolve()
    log = output / "server.jsonl"
    frozen = load_trace(args.trace, args.trace_sha256, args.project)
    shared = enrollment
    if shared is None and args.shared_config is not None:
        shared = load_shared_config(args.shared_config, args.project)
    recipe = shared_matrix.mode_settings(args.envelope, args.mode)
    guarded = recipe["guard"]
    collection_window = getattr(args, "collection_window_ns", None)
    if collection_window is not None and args.mode != 5:
        raise ValueError("Shared telemetry comparison requires mode 5")
    # The same fixed callable and bytes execute in all six modes.
    payloads = {0: b"", 65536: b"\x07" * 65536}
    payload_hashes = {size: hashlib.sha256(data).hexdigest() for size, data in payloads.items()}
    local = GuardConfig(max_workers=args.slots, max_queue=args.queue,
                        queue_timeout=None if args.policy_off or not guarded else 1.0,
                        response_timeout=None if args.policy_off or not guarded else 3.0)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        guard = None
        direct = None
        collector = None
        monitor = None
        scrapes = None
        try:
            _write_json(output / "server-settings.json", {
                "schema_version": 1, "mode": args.mode, "mode_name": recipe["name"],
                "project": args.project, "envelope_requested": args.envelope,
                "slots": args.slots, "queue": args.queue if guarded else None,
                "guard": guarded, "shared": shared is not None,
                "policy_off": args.policy_off, "queue_timeout": local.queue_timeout,
                "response_timeout": local.response_timeout,
                "trace_sha256": args.trace_sha256, "project_compute_count": len(frozen.compute),
                "project_light_count": len(frozen.light),
                "server_workers": 1, "bind_host": bind_host,
                "child_os_controls_requested": recipe["child_os"],
                "os_controls_verified": False, "reference_certified": False,
                "calibration_certified": False,
                "direct_policy_queue_wait": None,
            })
            if guarded:
                if collection_window is not None:
                    from benchmarks.telemetry_scrape import GuardScrapes

                    scrapes = GuardScrapes(collection_window, output / "prometheus.jsonl")
                guard = (ComputeGuard(local, shared=shared) if scrapes is None
                         else ComputeGuard(local, shared=shared, telemetry=scrapes.collector))
                if shared is not None:
                    collector = shared_trace_collector.Collector(output)
                    guard._shared_trace = collector.trace
                else:
                    collector = guard_trace.Collector(output)
                    guard._trace = collector.trace
                await guard.start()
                # Guard startup validates the explicit local resource budget,
                # using its real worker launch and (in shared mode) enrolls.
                assert guard.resources is not None and guard.resources.budget is not None
                _write_json(output / "guard-resources.json", asdict(guard.resources))
                if (guard.resources.budget.max_workers != args.slots
                        or guard.resources.budget.max_queue != args.queue):
                    raise ValueError("actual guard budget mismatches benchmark recipe")
                if shared is not None and (guard._shared is None or guard._shared.capacity != args.slots):
                    raise ValueError("actual shared lane count mismatches benchmark recipe")
                if scrapes is not None:
                    scrapes.start()
                app.state.adapter = FastAPIAdapter(guard)
            else:
                # Pure direct pool: one non-allocating, pre-start resource
                # inspection rejects known-illegal worker counts. This is
                # not verification of worker, child or parent OS controls.
                inspection = inspect_resources(local)
                _write_json(output / "direct-resource-inspection.json", asdict(inspection))
                if inspection.budget is None or inspection.budget.max_workers != args.slots:
                    raise ValueError("direct pool budget unavailable")
                direct = DirectPool(args.slots, output, observed_calibrated_work)

            async def lag_monitor() -> None:
                loop = asyncio.get_running_loop()
                due = loop.time() + 1.0
                while True:
                    await asyncio.sleep(max(0, due - loop.time()))
                    event(log, "event_loop_lag", "sample", lag_seconds=max(0, loop.time() - due))
                    due += 1.0

            app.state.direct = direct
            monitor = asyncio.create_task(lag_monitor())
            event(log, "ready", "server")
            yield
        finally:
            if monitor is not None:
                monitor.cancel()
                await asyncio.gather(monitor, return_exceptions=True)
            if guard is not None:
                try:
                    await guard.close()
                finally:
                    if collector is not None:
                        await collector.finish()
            if direct is not None:
                await direct.close()
            if scrapes is not None:
                await scrapes.join()
            event(log, "closed", "server")

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get("/light")
    async def light(request_id: str | None = None):
        # No-ID GET is a readiness probe, not a scheduled benchmark arrival.
        # Measured light work remains constant and never enters an executor.
        if request_id is not None:
            if request_id not in frozen.light:
                raise HTTPException(422, detail="request does not match unused project light input")
            frozen.light.remove(request_id)
        return {"status": "ok"}

    @app.post("/compute")
    async def compute(body: Input, request: Request):
        request_id = body.request_id
        # Pop only after validation so a malformed request cannot consume a
        # planned arrival. The finite trace also bounds direct submissions.
        item = frozen.compute.get(request_id)
        if item is None or body.operand != item[1]:
            raise HTTPException(422, detail="request does not match unused project trace input")
        iterations, operand, size = frozen.compute.pop(request_id)
        event(log, "route_entered", request_id, iterations=iterations, operand=operand,
              payload_size=size, payload_sha256=payload_hashes[size])
        try:
            if guarded:
                token = _trace_request_id.set(guard_trace.synthetic_id(request_id))
                try:
                    result = await app.state.adapter.run_after_body(
                        request, observed_calibrated_work, request_id, iterations, operand, payloads[size], str(output))
                finally:
                    _trace_request_id.reset(token)
            else:
                result = await app.state.direct.run(request_id, iterations, operand, payloads[size])
        except HTTPException as exc:
            event(log, "route_error", request_id, status=exc.status_code,
                  code=exc.detail.get("code") if isinstance(exc.detail, dict) else None)
            raise
        except asyncio.CancelledError:
            event(log, "route_cancelled", request_id)
            return Response(status_code=499)
        except Exception as exc:
            event(log, "route_error", request_id, status=500, code=type(exc).__name__)
            # Do not emit a traceback or exception text containing config or
            # worker internals. The typed error category remains evidence.
            raise HTTPException(500, detail={"code": "unexpected_error"}) from None
        event(log, "route_returned", request_id, checksum=result)
        return {"result": result}

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", type=int, choices=shared_matrix.MODES, required=True)
    parser.add_argument("--envelope", choices=inputs.ENVELOPES, required=True)
    parser.add_argument("--project", choices=shared_matrix.PROJECTS, required=True)
    parser.add_argument("--slots", type=int, required=True)
    parser.add_argument("--queue", type=int, required=True, help="0 direct; 2*slots guarded")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--trace-sha256", required=True)
    parser.add_argument("--shared-config", type=Path)
    parser.add_argument("--policy-off", action="store_true")
    parser.add_argument("--collection-window-ns", nargs=2, type=int, metavar=("ORIGIN", "END"))
    args = parser.parse_args()
    try:
        app = build_app(args)
    except (OSError, TypeError, ValueError, ComputeGuardError) as exc:
        # Never echo config contents, credential paths or trace row values.
        parser.error(f"invalid project server inputs ({type(exc).__name__})")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        (args.output / "port").write_text(str(sock.getsockname()[1]), encoding="ascii")
        server = uvicorn.Server(uvicorn.Config(app, workers=1, http="h11", loop="asyncio",
                                                access_log=False, timeout_keep_alive=5,
                                                timeout_graceful_shutdown=10, log_level="warning"))
        asyncio.run(server.serve(sockets=[sock]))
        if not server.started:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
