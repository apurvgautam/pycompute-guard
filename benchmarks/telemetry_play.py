"""Serve and generate one frozen P4-G arm in pre-provisioned reference scopes."""
from __future__ import annotations

import argparse
import asyncio
from functools import partial
import hashlib
import json
import os
from pathlib import Path
from subprocess import CalledProcessError
import sys
import time
from typing import Any
from urllib.parse import urlsplit

import httpx
import uvicorn

from benchmarks import calibrate, inputs, matrix, reference_env, run, server, shared_coordinator, shared_load
from benchmarks import shared_matrix, shared_server
from benchmarks.shared_weighted_trial import TRACE_CAPACITY, _application_role, _host_address, _origin, _role_boot, _slot
from benchmarks.telemetry_pairs import balanced_pairs
from benchmarks.telemetry_prepare import _head, candidate_sources, match_runtime
from benchmarks.telemetry_scrape import INTERVAL_NS, START_JITTER_NS, scheduled_ticks
from pycompute_guard import ComputeGuardError
from pycompute_guard._coordinator_cli_local import _file_policy
from pycompute_guard._coordinator_config import CoordinatorConfig, parse_coordinator_config
from pycompute_guard._coordinator_files import FileKind, load_protected_file
from pycompute_guard._coordinator_trace import CoordinatorTrace

READY_ROUTE = "/telemetry-trial-ready"


def _study(directory: Path, pair_number: int) -> tuple[dict[str, Any], dict[str, Any], Path]:
    inputs.require(sys.platform == "linux" and os.uname().machine == "x86_64",
                   "P4-G playback requires the audited Linux x86-64 environment")
    index = inputs.verify_index(directory)
    plan = inputs.read_json(directory / "study.json")
    pair_dir = directory / f"pair-{pair_number:02}"
    pair = plan["pairs"][pair_number - 1]
    recipe = balanced_pairs(plan["seed"])[pair_number - 1]
    inputs.require(
        plan["schema_version"] == 2 and plan["git_head"] == _head()
        and plan["source_hashes"] == candidate_sources()
        and plan["deployment"] in ("native", "compose")
        and plan["roles"]["boot_id"] == reference_env.boot_id(Path("/proc"))
        and pair["pair"] == pair_number and pair["arrival_seed"] == recipe.arrival_seed
        and tuple(pair["order"]) == recipe.order
        and index[f"{pair_dir.name}/standalone-trace.json"] == pair["standalone_trace_sha256"]
        and index[f"{pair_dir.name}/shared/trace.json"] == pair["shared_trace_sha256"],
        "candidate, environment, or paired inputs mismatch",
    )
    return plan, pair, pair_dir


def _window(plan: dict[str, Any], origin_ns: int) -> tuple[int, int]:
    inputs.require(time.monotonic_ns() < origin_ns, "choose a future same-host trial origin")
    length_ns = (plan["measurement_seconds"] + plan["warmup_seconds"]) * 1_000_000_000
    inputs.require(plan["scrape_interval_ns"] == INTERVAL_NS and plan["scrape_start_jitter_ns"] == START_JITTER_NS
                   and plan["scrape_offsets_ns"] == list(scheduled_ticks(0, length_ns)),
                   "collection schedule differs from the frozen study")
    return origin_ns, origin_ns + length_ns


def _ready(plan: dict[str, Any], pair: dict[str, Any], *, profile: str, variant: str,
           project: str | None, window: tuple[int, int]) -> dict[str, Any]:
    return {"study_sha256": hashlib.sha256(matrix.json_bytes(plan)).hexdigest(),
            "git_head": plan["git_head"], "deployment": plan["deployment"], "pair": pair["pair"],
            "profile": profile, "variant": variant, "project": project, "window_ns": list(window),
            "trace_sha256": pair[f"{profile}_trace_sha256"]}


async def _verify_ready(endpoints: dict[str | None, str], plan: dict[str, Any], pair: dict[str, Any], *,
                        profile: str, variant: str, window: tuple[int, int]) -> dict[str, Any]:
    records = {}
    async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=3.0) as client:
        for project, endpoint in endpoints.items():
            expected = _ready(plan, pair, profile=profile, variant=variant, project=project, window=window)
            deadline = min(time.monotonic() + 3, window[0] / 1_000_000_000)
            async with asyncio.timeout_at(deadline):
                async with client.stream("GET", endpoint + READY_ROUTE, headers={"accept-encoding": "identity"}) as response:
                    inputs.require(response.status_code == 200 and
                                   response.headers.get("content-encoding", "identity") == "identity",
                                   "invalid telemetry readiness response")
                    body = bytearray()
                    async for chunk in response.aiter_raw(chunk_size=shared_load.MAX_RESPONSE_BYTES):
                        inputs.require(len(body) + len(chunk) <= shared_load.MAX_RESPONSE_BYTES,
                                       "oversized telemetry readiness response")
                        body.extend(chunk)
            record = json.loads(body, object_pairs_hook=inputs._object)
            inputs.require(matrix.json_bytes(record) == matrix.json_bytes(expected),
                           "application readiness does not match the frozen telemetry arm")
            records[project or profile] = record
    return records


def coordinate(args: argparse.Namespace, plan: dict[str, Any], pair: dict[str, Any]) -> int:
    from pycompute_guard._coordinator_service import run_coordinator_service

    role = _application_role(plan)
    provenance = match_runtime(plan, "coordinator")
    window = _window(plan, args.origin_ns)
    policy = _file_policy()
    config_path = str(args.config.absolute())
    config = parse_coordinator_config(load_protected_file(config_path, FileKind.CONFIG, policy).data)
    recipe = plan["shared"]
    inputs.require(recipe == shared_matrix.mode_settings("primary", 5)
                   and plan["coordinator_trace_capacity"] == TRACE_CAPACITY, "unexpected mode 5 recipe")
    inputs.require(not config.weighted_policy and config.pressure is None and config.dns_slot_id is None
                   and config.global_limit == recipe["global"]["G"]
                   and config.global_queue_limit == recipe["global"]["B"]
                   and [p.id for p in config.projects] == list(shared_matrix.PROJECTS),
                   "coordinator must use the frozen unweighted mode 5 configuration")
    _host_address(config.transport.bind_host, plan["deployment"])
    for kind in ("acquire", "observe", "settlement"):
        for authority in getattr(config.transport, kind + "_authorities"):
            _origin(authority, plan["deployment"])
    for project, budget in zip(config.projects, recipe["projects"], strict=True):
        inputs.require(project.weight == 1 and project.cap == budget["P_p"]
                       and project.queue_limit == budget["B_p"] and len(project.slots) == 1,
                       "coordinator project differs from the frozen mode 5 configuration")
        slot = project.slots[0]
        inputs.require((slot.id, slot.lanes, slot.queue_limit) == (_slot(project.id), budget["L_i"], budget["B_i"]),
                       "coordinator enrollment differs from the frozen mode 5 configuration")
    inputs.require(not args.output.resolve().is_relative_to(Path(config.state_dir).resolve()),
                   "coordinator output must be outside the ledger directory")

    def verify_config(actual: CoordinatorConfig) -> None:
        inputs.require(actual == config, "coordinator configuration changed before service startup")

    record = _ready(plan, pair, profile="shared", variant=args.variant, project=None, window=window)
    with shared_coordinator._output_directory(str(args.output.absolute()), policy, create=True) as fd:
        with shared_coordinator._open_evidence_file(fd, "telemetry-launch.json") as stream:
            stream.write(matrix.json_bytes({"ready_record": record, "runtime": provenance,
                                            "process_identity": role["process_identity"]}).decode())
        return shared_coordinator._run_service(config_path, policy, CoordinatorTrace(TRACE_CAPACITY), fd, TRACE_CAPACITY,
                                              partial(run_coordinator_service, verify_config=verify_config))


def serve(args: argparse.Namespace, plan: dict[str, Any], pair: dict[str, Any], pair_dir: Path) -> int:
    role = _application_role(plan)
    provenance = match_runtime(plan, "application")
    calibration = plan["calibration"]
    frozen = inputs.load(Path(calibration["workloads_path"]), Path(calibration["rates_path"]),
                         profile="primary", deployment=plan["deployment"],
                         envelope="primary", multiplier=.7, smoke=False)
    inputs.require(frozen.provenance == calibration, "application calibration differs from the frozen study")
    window = _window(plan, args.origin_ns)
    origin = _origin(args.address, plan["deployment"])
    host, port = origin.removeprefix("http://").split(":")
    args.output.mkdir(mode=0o700)
    collection_window = window if args.variant == "enabled" else None
    common = argparse.Namespace(output=args.output, slots=3, queue=6, policy_off=False,
                                collection_window_ns=collection_window)
    if args.profile == "standalone":
        inputs.require(args.project is None and args.shared_config is None,
                       "standalone uses one application and its local budget")
        app = server.build_app(argparse.Namespace(
            **vars(common), mode="protected", payload_size=None, iterations=None,
            calibrated_trace=pair_dir / "standalone-trace.json", trace_sha256=pair["standalone_trace_sha256"],
        ))
    else:
        inputs.require(args.project in shared_matrix.PROJECTS and args.shared_config is not None,
                       "shared requires a project and its protected enrollment file")
        enrolled = shared_server.load_shared_config(args.shared_config, args.project)
        inputs.require(enrolled.slot_id == _slot(args.project) and enrolled.dns_profile_file is None,
                       "application enrollment differs from the frozen mode 5 configuration")
        for url in (enrolled.acquire_url, enrolled.observe_url, enrolled.settlement_url):
            _origin(urlsplit(url).netloc, plan["deployment"])
        app = shared_server.build_app(argparse.Namespace(
            **vars(common), mode=5, envelope="primary", project=args.project,
            trace=pair_dir / "shared" / "trace.json", trace_sha256=pair["shared_trace_sha256"],
            shared_config=None,
        ), enrollment=enrolled, bind_host=host)
    ready = _ready(plan, pair, profile=args.profile, variant=args.variant, project=args.project, window=window)

    @app.get(READY_ROUTE, include_in_schema=False)
    async def telemetry_ready():
        return ready

    matrix.write_new(args.output / "telemetry-launch.json", {
        "ready_record": ready, "process_identity": role["process_identity"], "origin": origin,
        "runtime": provenance,
    })
    service = uvicorn.Server(uvicorn.Config(
        app, host=host, port=int(port), workers=1, http="h11", loop="asyncio",
        access_log=False, timeout_keep_alive=5, timeout_graceful_shutdown=10, log_level="warning",
    ))
    asyncio.run(service.serve())
    return 0 if service.started else 1


async def generate(args: argparse.Namespace, plan: dict[str, Any], pair: dict[str, Any], pair_dir: Path) -> int:
    role = reference_env.role_snapshot(os.getpid())
    inputs.require(_role_boot(role) == plan["roles"]["boot_id"]
                   and role["affinity_union"] == plan["roles"]["generator_cpus"],
                   "generator must run in the preregistered scope")
    provenance = match_runtime(plan, "generator")
    window = _window(plan, args.origin_ns)
    addresses = [_origin(address, plan["deployment"]) for address in args.address]
    warmup, duration = plan["warmup_seconds"], plan["measurement_seconds"]
    cpu_start = time.process_time()
    if args.profile == "shared":
        inputs.require(len(addresses) == len(set(addresses)) == 3, "three distinct project origins required")
        trace, manifest, verified = shared_load._reconstruct_trace_evidence(pair_dir / "shared")
        actual = manifest["settings"]
        inputs.require(
            verified is not None and manifest["calibration"] == plan["calibration"]
            and actual["warmup"] == warmup and actual["duration"] == duration
            and actual["seed"] == pair["arrival_seed"] and actual["distribution"] == "equal"
            and actual["abandon_after"] is None and actual["cap"] == plan["client_outstanding_cap"],
            "shared arrivals mismatch the study",
        )
        endpoints = dict(zip(shared_matrix.PROJECTS, addresses, strict=True))
        ready = await _verify_ready(endpoints, plan, pair, profile=args.profile, variant=args.variant, window=window)
        report = await shared_load._run_frozen_traffic(
            endpoints, trace, manifest, args.output, origin_ns=args.origin_ns,
        )
    else:
        inputs.require(len(addresses) == 1, "one standalone origin required")
        trace = [run.Arrival(**row) for row in inputs.read_json(pair_dir / "standalone-trace.json")]
        ready = await _verify_ready({None: addresses[0]}, plan, pair, profile=args.profile, variant=args.variant,
                                    window=window)
        args.output.mkdir(mode=0o700)
        report = await run.run_traffic(addresses[0], trace, plan["client_outstanding_cap"], args.output,
                                       None, warmup, duration, origin_ns=args.origin_ns)
    matrix.write_new(args.output / "telemetry-client.json", {
        "process_identity": role["process_identity"], "profile": args.profile,
        "pair": pair["pair"], "variant": args.variant, "window_ns": window, "report": report,
        "generator_cpu_seconds": time.process_time() - cpu_start,
        "readiness": ready, "runtime": provenance,
    })
    calibrate.hash_evidence(args.output)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    app = commands.add_parser("serve")
    generator = commands.add_parser("generate")
    coordinator = commands.add_parser("coordinate")
    for command in (app, generator, coordinator):
        command.add_argument("--study", type=Path, required=True)
        command.add_argument("--output", type=Path, required=True)
        command.add_argument("--pair", type=int, choices=range(1, 6), required=True)
        command.add_argument("--variant", choices=("disabled", "enabled"), required=True)
        command.add_argument("--origin-ns", type=int, required=True)
    for command in (app, generator):
        command.add_argument("--profile", choices=("standalone", "shared"), required=True)
    coordinator.add_argument("--config", type=Path, required=True)
    app.add_argument("--address", required=True)
    app.add_argument("--project", choices=shared_matrix.PROJECTS)
    app.add_argument("--shared-config", type=Path)
    generator.add_argument("--address", required=True, action="append")
    args = parser.parse_args()
    try:
        plan, pair, pair_dir = _study(args.study, args.pair)
        inputs.require(not args.output.exists() and not args.output.is_symlink()
                       and not args.output.resolve().is_relative_to(args.study.resolve()),
                       "choose fresh run output separate from the frozen study")
        if args.command == "serve":
            return serve(args, plan, pair, pair_dir)
        if args.command == "coordinate":
            return coordinate(args, plan, pair)
        return asyncio.run(generate(args, plan, pair, pair_dir))
    except (OSError, ValueError, IndexError, KeyError, TypeError, RecursionError, httpx.HTTPError, CalledProcessError,
            ComputeGuardError):
        parser.error("Invalid trial configuration, environment, or input evidence")


if __name__ == "__main__":
    status = main()
    if status == 3:
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(status)
    raise SystemExit(status)
