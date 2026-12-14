"""Preregister and run the weighted mode 5 subset on operator-provisioned fixtures."""
from __future__ import annotations

import argparse
import asyncio
from functools import partial
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import random
import socket
import subprocess
import sys
import sysconfig
import tempfile
from typing import Any
from urllib.parse import urlsplit

import httpx
import uvicorn

from benchmarks import calibrate, inputs, reference_env, shared_coordinator, shared_load, shared_matrix
from benchmarks.shared_server import build_app, load_shared_config
import pycompute_guard
from pycompute_guard import ComputeGuardError
from pycompute_guard._coordinator_cli_local import _file_policy
from pycompute_guard._coordinator_config import CoordinatorConfig, parse_coordinator_config
from pycompute_guard._coordinator_files import FileKind, load_protected_file
from pycompute_guard._coordinator_trace import CoordinatorTrace

PROJECTS = shared_matrix.PROJECTS
WEIGHTS = dict(zip(PROJECTS, (1, 2, 4), strict=True))
CASES = {
    "equal": ("primary", "equal"),
    "mixed": ("mixed", "equal"),
    "skew": ("primary", "skew"),
    "idle": ("primary", "shift"),
}
WARMUP = 60.
REPETITIONS = 5
ENVELOPE = "primary"
MULTIPLIER = 2.
READY_ROUTE = "/weighted-trial-ready"
TRACE_CAPACITY = 1_000_000
PRIVATE_NETWORKS = tuple(map(ipaddress.IPv4Network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))


class UnsupportedHost(ValueError):
    """Raised before processing any operator inputs in an unsupported runtime."""


def _host() -> None:
    if (sys.platform != "linux" or platform.machine() != "x86_64"
            or sys.implementation.name != "cpython" or sys.version_info[:2] != (3, 12)
            or sysconfig.get_config_var("Py_GIL_DISABLED") or os.geteuid() == 0):
        raise UnsupportedHost("Weighted trials require non-root Linux x86-64 standard-GIL CPython 3.12.")


def _candidate() -> dict[str, Any]:
    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=shared_matrix.ROOT, text=True).strip()

    inputs.require(not git("status", "--porcelain", "--untracked-files=no"),
                   "commit tracked changes before freezing or playing weighted trials")
    inputs.require(Path(pycompute_guard.__file__).resolve() ==
                   shared_matrix.ROOT / "src/pycompute_guard/__init__.py",
                   "use the source checkout bound to the study")
    hashes = shared_matrix.source_hashes()
    inputs.require(not ({"benchmarks/shared_weighted_trial.py", "benchmarks/shared_load.py"} -
                        set(git("ls-files", "benchmarks/*.py").splitlines())),
                   "weighted trial harness must be tracked by the frozen candidate")
    return {"git_head": git("rev-parse", "HEAD"), "source_hashes": hashes}


def _phases(case: str, duration: float) -> list[dict[str, Any]] | None:
    if case != "idle":
        return None
    edges = (0., WARMUP + duration / 3, WARMUP + 2 * duration / 3, WARMUP + duration)
    return [{"start_offset": start, "end_offset": end, "weights": dict(zip(PROJECTS, demand, strict=True))}
            for start, end, demand in zip(edges[:-1], edges[1:], ((1, 0, 0), (1, 1, 1), (1, 1, 0)), strict=True)]


def _trials(seed: int, duration: float) -> dict[str, Any]:
    ids = [(case, repeat) for case in CASES for repeat in range(1, REPETITIONS + 1)]
    random.Random(f"phase3-weighted:{seed}").shuffle(ids)
    return {f"{case}-{repeat:02}": {
        "case": case, "repetition": repeat, "order": i + 1, "seed": seed + i,
        "profile": CASES[case][0], "distribution": CASES[case][1],
        "shift_phases": _phases(case, duration),
        "requires_measured_jain_window": case in {"equal", "mixed"},
    } for i, (case, repeat) in enumerate(ids)}


def _role_boot(role: dict[str, Any]) -> str:
    identity = role["process_identity"]
    boot = identity["before"]["boot_id"]
    inputs.require(role["status"] == "observed-local-process"
                   and identity["status"] == "stable-across-observation"
                   and identity["before"] == identity["after"] and bool(boot)
                   and role["all_threads_same_affinity"] is True,
                   "stable same-affinity role observation required")
    return boot


def _preflight(app: dict[str, Any], generator: dict[str, Any], deployment: str) -> dict[str, Any]:
    for report in (app, generator):
        inputs.require(report["schema_version"] == 1
                       and report["requested_deployment_not_verified"] == deployment
                       and report["requested_envelope"] == ENVELOPE
                       and report["python_version"].startswith("3.12.")
                       and report["collector_sha256"] == shared_matrix.digest(Path(reference_env.__file__)),
                       "preflight must use the matching candidate, environment, and role")
    app_role, gen_role = app["application"], generator["generator"]
    boot = _role_boot(app_role)
    inputs.require(boot == _role_boot(gen_role) == reference_env.boot_id(Path("/proc"))
                   and app_role["process_identity"]["before"] != gen_role["process_identity"]["before"],
                   "app and generator must be separate observations from this Linux boot")
    inputs.require(app["host"]["system"] == generator["host"]["system"]
                   and app["host"]["architecture"] == generator["host"]["architecture"]
                   and app["host"]["logical_cpu_count"] == generator["host"]["logical_cpu_count"]
                   and app["host"]["ram_bytes"] == generator["host"]["ram_bytes"],
                   "preflight host observations differ")
    # Separate container namespaces can reuse a numeric PID. The identities above
    # also check ownership context, while evaluate() uses PID numbers alone.
    checks = reference_env.evaluate(app["host"], app_role, gen_role, ENVELOPE)["observation_checks"]
    checks.pop("distinct_observed_app_generator_pids")
    inputs.require(all(value == "observed-match" for value in checks.values()),
                   "primary four-CPU preflight observations unavailable or mismatched")
    return {"boot_id": boot, "app_cpus": app_role["affinity_union"],
            "generator_cpus": gen_role["affinity_union"], "observations": checks}


def _preflight_bytes(directory: Path) -> bytes:
    index = inputs.verify_index(directory)
    path = directory / "preflight.json"
    data = path.read_bytes()
    inputs.require(index == {"preflight.json": hashlib.sha256(data).hexdigest()}, "invalid preflight snapshot")
    return data


def prepare(output: Path, *, deployment: str, workloads: Path, rates: Path, app_preflight: Path,
            generator_preflight: Path, audit: Path, seed: int, duration: float, cap: int) -> dict[str, Any]:
    """Freeze the original calibration, preregistration and all arrivals."""
    _host()
    candidate = _candidate()
    inputs.require(deployment in ("native", "compose"), "choose native or Compose")
    inputs.require(shared_load._integer(seed, 0, 2**63 - len(CASES) * REPETITIONS)
                   and shared_load._number(duration, 180, shared_load.MAX_DURATION)
                   and shared_load._integer(cap, 1, shared_load.MAX_CAP),
                   "invalid seed, duration or outstanding cap")
    inputs.require(output.parent.is_dir() and not output.exists() and not output.is_symlink(),
                   "choose a new output directory with an existing parent")
    protected = (app_preflight, generator_preflight, workloads.parent, rates.parent)
    inputs.require(not any(output.resolve().is_relative_to(path.resolve()) for path in protected),
                   "output must be separate from the input evidence")
    app, generator = (_preflight_bytes(path) for path in (app_preflight, generator_preflight))
    audit_raw = audit.read_bytes()
    inputs.require(0 < len(audit_raw) <= 1024 * 1024 and bool(audit_raw.decode("utf-8").strip()),
                   "an independent environment audit is required")
    trials = _trials(seed, duration)
    with tempfile.TemporaryDirectory(prefix=".weighted-", dir=output.parent) as temporary:
        directory = Path(temporary) / "study"
        directory.mkdir(mode=0o700)
        for name, data in (("application-preflight.json", app), ("generator-preflight.json", generator),
                           ("environment-audit.txt", audit_raw)):
            (directory / name).write_bytes(data)
        roles = _preflight(inputs.read_json(directory / "application-preflight.json"),
                           inputs.read_json(directory / "generator-preflight.json"), deployment)
        inputs.require(sorted(os.sched_getaffinity(0)) == roles["app_cpus"],
                       "prepare in the original application calibration scope")
        calibration_hashes: tuple[str, str] | None = None
        for name, trial in trials.items():
            manifest = shared_load.freeze_trace(
                directory / name, warmup=WARMUP, duration=duration, seed=trial["seed"], cap=cap,
                distribution=trial["distribution"], profile=trial["profile"], shift_phases=trial["shift_phases"],
                workloads=workloads, rates=rates, deployment=deployment, envelope=ENVELOPE, multiplier=MULTIPLIER,
            )
            trial["trace_sha256"] = manifest["trace_sha256"]
            trial["calibration"] = manifest["calibration"]
            hashes = (manifest["calibration"]["workload_index_sha256"],
                      manifest["calibration"]["rate_index_sha256"])
            inputs.require(calibration_hashes is None or calibration_hashes == hashes,
                           "calibration changed during trial preparation")
            calibration_hashes = hashes
        plan = {
            "schema_version": 1, "candidate": candidate, "reference_certified": False,
            "deployment": deployment, "envelope": ENVELOPE, "mode": shared_matrix.mode_settings(ENVELOPE, 5),
            "roles": roles, "weights": WEIGHTS, "adaptive_admission": False, "memory_estimates": False,
            "seed": seed, "duration_seconds": duration, "warmup_seconds": WARMUP, "client_outstanding_cap": cap,
            "offered_rate_multiplier": MULTIPLIER, "intentional_abandonment": False, "client_retries": False,
            "coordinator_trace_capacity": TRACE_CAPACITY,
            "deadlines_seconds": {"queue": 1., "response": 3., "client": shared_load.DEADLINE},
            "criteria": {
                "measured_eligible_opportunities_per_jain_window": 126, "minimum_normalized_jain": .95,
                "minimum_grants_in_every_continuously_eligible_window_of_20": 1,
                "exclude": ["warmup", "drain", "ineligible project", "direct grant", "trace gap", "restart"],
                "skew_and_idle": ["continuously eligible opportunity floor", "work conservation", "idle borrowing"],
            },
            "trials": trials,
        }
        inputs.require(_candidate() == candidate, "candidate changed while freezing trials")
        (directory / "study.json").write_bytes(shared_matrix.json_bytes(plan))
        calibrate.hash_evidence(directory)
        inputs.require(not output.exists() and not output.is_symlink(), "output appeared while freezing trials")
        directory.rename(output)
    return plan


def _trial(study: Path, name: str) -> tuple[
        dict[str, Any], list[shared_load.ProjectArrival], dict[str, Any], inputs.CalibrationEvidence]:
    _host()
    index = inputs.verify_index(study)
    plan = inputs.read_json(study / "study.json")
    inputs.require(plan["schema_version"] == 1 and plan["candidate"] == _candidate()
                   and plan["weights"] == WEIGHTS and plan["mode"] == shared_matrix.mode_settings(ENVELOPE, 5)
                   and plan["envelope"] == ENVELOPE and plan["deployment"] in ("native", "compose")
                   and plan["roles"]["boot_id"] == reference_env.boot_id(Path("/proc")),
                   "study candidate or environment does not match the trial")
    schedule = _trials(plan["seed"], plan["duration_seconds"])
    inputs.require(name in schedule and set(plan["trials"]) == set(schedule)
                   and plan["trials"][name] == (schedule[name] | {
                       key: plan["trials"][name][key] for key in ("trace_sha256", "calibration")}),
                   "unknown trial or modified trial recipe")
    trial_dir = study / name
    arrivals, manifest, frozen = shared_load._reconstruct_trace_evidence(trial_dir)
    settings = manifest["settings"]
    trial = plan["trials"][name]
    if frozen is None:
        raise ValueError("missing original application calibration")
    inputs.require(manifest["trace_sha256"] == trial["trace_sha256"]
                   and manifest["calibration"] == trial["calibration"]
                   and frozen.provenance["deployment"] == plan["deployment"]
                   and frozen.provenance["envelope"] == ENVELOPE and frozen.multiplier == MULTIPLIER
                   and settings["profile"] == trial["profile"] and settings["distribution"] == trial["distribution"]
                   and settings["seed"] == trial["seed"] and settings["warmup"] == WARMUP
                   and settings["duration"] == plan["duration_seconds"] and settings["abandon_after"] is None
                   and settings["cap"] == plan["client_outstanding_cap"]
                   and (trial["shift_phases"] is None or settings["phases"] == trial["shift_phases"]),
                   "trace differs from the frozen weighted workload")
    inputs.require(index[f"{name}/trace.json"] == trial["trace_sha256"], "study trace digest mismatch")
    return plan, arrivals, manifest, frozen


def _run_output(output: Path, study: Path, manifest: dict[str, Any]) -> None:
    calibration = manifest["calibration"]
    protected = (study, Path(calibration["workloads_path"]).parent, Path(calibration["rates_path"]).parent)
    inputs.require(not any(output.resolve().is_relative_to(path.resolve()) for path in protected),
                   "run output must be outside frozen inputs")


def _host_address(address: str, deployment: str) -> ipaddress.IPv4Address:
    ip = ipaddress.IPv4Address(address)
    inputs.require(ip == ipaddress.IPv4Address("127.0.0.1") or
                   deployment == "compose" and any(ip in network for network in PRIVATE_NETWORKS),
                   "use an explicit numeric loopback or Compose private IPv4 address")
    return ip


def _origin(address: str, deployment: str) -> str:
    host, separator, raw_port = address.rpartition(":")
    inputs.require(separator == ":" and raw_port.isascii() and raw_port.isdigit() and len(raw_port) <= 5,
                   "origin needs an explicit host and port")
    port = int(raw_port)
    inputs.require(1024 <= port <= 65535 and str(port) == raw_port, "invalid unprivileged fixture port")
    return f"http://{_host_address(host, deployment)}:{port}"


def _ready(name: str, project: str, plan: dict[str, Any], manifest: dict[str, Any]) -> dict[str, Any]:
    return {"trial": name, "project": project, "mode": 5, "trace_sha256": manifest["trace_sha256"],
            "candidate_git_head": plan["candidate"]["git_head"], "calibration_runtime_matched": True,
            "cpu_affinity": plan["roles"]["app_cpus"], "boot_id": plan["roles"]["boot_id"]}


def _application_role(plan: dict[str, Any]) -> dict[str, Any]:
    host = reference_env.host_snapshot()
    maximum = reference_env.verified_quota_maximum(host["kernel_release"], host["architecture"])
    role = reference_env.role_snapshot(os.getpid(), quota_maximum=maximum)
    inputs.require(_role_boot(role) == plan["roles"]["boot_id"] and role["affinity_union"] == plan["roles"]["app_cpus"],
                   "application role must match the preregistered four-CPU affinity")
    group = role["cgroup"] or {}
    inputs.require(group.get("status") == "visible-domain-only"
                   and group.get("leaf_effective_cpuset") == plan["roles"]["app_cpus"]
                   and group.get("cpu_limit_files_complete_visible_scope") is True
                   and group.get("minimum_verified_visible_configured_cpu_quota_ratio") ==
                   {"numerator": 4, "denominator": 1}
                   and group.get("visible_memory_bytes_upper_bound") == 4 * shared_matrix.GIB,
                   "application launch controls do not match the primary preflight")
    return role


def _slot(project: str) -> str:
    return "slot-" + project.rsplit("-", 1)[1]


def _validate_coordinator(conf: CoordinatorConfig, plan: dict[str, Any]) -> None:
    inputs.require(conf.weighted_policy is True and conf.global_limit == plan["mode"]["global"]["G"]
                   and conf.global_queue_limit == plan["mode"]["global"]["B"] and conf.dns_slot_id is None
                   and getattr(conf, "pressure", None) is None
                   and [project.id for project in conf.projects] == list(PROJECTS),
                   "coordinator must use the weighted-only mode 5 policy")
    _host_address(conf.transport.bind_host, plan["deployment"])
    for kind in ("acquire", "observe", "settlement"):
        for authority in getattr(conf.transport, kind + "_authorities"):
            _origin(authority, plan["deployment"])
    for project, budget in zip(conf.projects, plan["mode"]["projects"], strict=True):
        inputs.require(project.weight == WEIGHTS[project.id] and project.cap == budget["P_p"]
                       and project.queue_limit == budget["B_p"] and len(project.slots) == 1,
                       "coordinator project caps or weight differ from the study")
        slot = project.slots[0]
        inputs.require((slot.id, slot.lanes, slot.queue_limit) == (_slot(project.id), budget["L_i"], budget["B_i"]),
                       "coordinator enrollment differs from the study")


def coordinate(study: Path, name: str, *, config: Path, output: Path) -> int:
    plan, _, manifest, _ = _trial(study, name)
    role = _application_role(plan)
    capacity = plan["coordinator_trace_capacity"]
    inputs.require(capacity == TRACE_CAPACITY, "coordinator trace capacity differs from the study recipe")
    policy = _file_policy()
    absolute = str(config.absolute())
    conf = parse_coordinator_config(load_protected_file(absolute, FileKind.CONFIG, policy).data)
    _validate_coordinator(conf, plan)
    _run_output(output, study, manifest)
    inputs.require(not output.resolve().is_relative_to(Path(conf.state_dir).resolve()),
                   "run output must be outside the ledger directory")
    from pycompute_guard._coordinator_service import run_coordinator_service

    def verify_config(actual: CoordinatorConfig) -> None:
        _validate_coordinator(actual, plan)
        inputs.require(actual == conf, "coordinator config changed before service startup")
        inputs.require(not output.resolve().is_relative_to(Path(actual.state_dir).resolve()),
                       "run output must be outside the ledger directory")

    with shared_coordinator._output_directory(str(output.absolute()), policy) as fd:
        shared_coordinator._write_jsonl(fd, "weighted-launch.json", iter(({
            "trial": name, "trace_sha256": manifest["trace_sha256"], "pid": os.getpid(),
            "candidate_git_head": plan["candidate"]["git_head"], "weights": WEIGHTS,
            "process_identity": role["process_identity"],
        },)))
        return shared_coordinator._run_service(absolute, policy, CoordinatorTrace(capacity), fd, capacity,
                                              partial(run_coordinator_service, verify_config=verify_config))


def serve(study: Path, name: str, project: str, *, bind: str, output: Path, shared_config: Path) -> int:
    plan, _, manifest, frozen = _trial(study, name)
    inputs.require_runtime_match(frozen)
    role = _application_role(plan)
    enrolled = load_shared_config(shared_config, project)
    inputs.require(enrolled.slot_id == _slot(project) and enrolled.dns_profile_file is None,
                   "application enrollment differs from the study")
    for url in (enrolled.acquire_url, enrolled.observe_url, enrolled.settlement_url):
        _origin(urlsplit(url).netloc, plan["deployment"])
    host, port = _origin(bind, plan["deployment"])[len("http://"):].split(":")
    budget = plan["mode"]["projects"][PROJECTS.index(project)]
    _run_output(output, study, manifest)
    output.mkdir(mode=0o700)
    app = build_app(argparse.Namespace(mode=5, envelope=ENVELOPE, project=project, slots=budget["S_i"],
                                     queue=budget["Q_i"], trace=study / name / "trace.json", output=output,
                                     shared_config=None, trace_sha256=manifest["trace_sha256"],
                                     policy_off=False), enrollment=enrolled, bind_host=host)
    ready = _ready(name, project, plan, manifest)

    @app.get(READY_ROUTE)
    async def weighted_ready():
        return ready

    (output / "weighted-launch.json").write_bytes(shared_matrix.json_bytes({
        "ready_record": ready, "pid": os.getpid(), "bind": bind,
        "process_identity": role["process_identity"],
    }))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind((host, int(port)))
        config = uvicorn.Config(app, workers=1, http="h11", loop="asyncio", access_log=False,
                                timeout_keep_alive=5, timeout_graceful_shutdown=10, log_level="warning")
        server = uvicorn.Server(config)
        asyncio.run(server.serve(sockets=[listener]))
    return 0 if server.started else 1


async def generate(study: Path, name: str, *, addresses: list[str], output: Path) -> dict[str, Any]:
    plan, arrivals, manifest, _ = _trial(study, name)
    role = reference_env.role_snapshot(os.getpid())
    inputs.require(_role_boot(role) == plan["roles"]["boot_id"]
                   and role["affinity_union"] == plan["roles"]["generator_cpus"],
                   "generator must match the separate preregistered affinity")
    endpoints = {project: _origin(address, plan["deployment"])
                 for project, address in zip(PROJECTS, addresses, strict=True)}
    inputs.require(len(set(endpoints.values())) == len(PROJECTS), "project origins must be distinct")
    _run_output(output, study, manifest)
    inputs.require(not output.exists() and not output.is_symlink(), "choose fresh separate run evidence")
    # Only replay after the three operator-owned apps report their pinned
    # startup context. The app verified the original calibration's affinity.
    runtime = {"trial": name, "generator": role["process_identity"],
               "generator_affinity": role["affinity_union"], "projects": {}}
    async with httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=3.) as client:
        for project, endpoint in endpoints.items():
            async with client.stream("GET", endpoint + READY_ROUTE) as response:
                body = bytearray()
                async for chunk in response.aiter_raw(chunk_size=shared_load.MAX_RESPONSE_BYTES):
                    inputs.require(len(body) + len(chunk) <= shared_load.MAX_RESPONSE_BYTES, "invalid readiness response")
                    body.extend(chunk)
                expected = shared_matrix.json_bytes(_ready(name, project, plan, manifest))
                inputs.require(response.status_code == 200 and
                               shared_matrix.json_bytes(json.loads(body, object_pairs_hook=inputs._object)) == expected,
                               "project readiness does not match the frozen trial")
                runtime["projects"][project] = json.loads(expected)
    with shared_coordinator._output_directory(str(output.absolute()), _file_policy(), create=True) as fd:
        return await shared_load._run_frozen_traffic(endpoints, arrivals, manifest, output,
                                                     weighted_runtime=runtime, output_fd=fd)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    freeze = commands.add_parser("prepare", help="freeze 20 trials in the application calibration scope")
    freeze.add_argument("--deployment", choices=("native", "compose"), required=True)
    for key in ("workloads", "rates", "app-preflight", "generator-preflight", "audit", "output"):
        freeze.add_argument("--" + key, required=True, type=Path)
    freeze.add_argument("--seed", type=int, required=True)
    freeze.add_argument("--duration", type=float, default=180.)
    freeze.add_argument("--cap", type=int, default=128)
    launch = commands.add_parser("coordinate", help="launch one operator-provisioned traced coordinator")
    launch.add_argument("--config", type=Path, required=True)
    app = commands.add_parser("serve", help="launch one calibrated project app")
    app.add_argument("--project", choices=PROJECTS, required=True)
    app.add_argument("--bind", required=True, help="numeric IPv4 host:port")
    app.add_argument("--shared-config", type=Path, required=True)
    load = commands.add_parser("generate", help="replay one trial from the disjoint generator scope")
    load.add_argument("--origin", action="append", required=True, help="numeric host:port, in project a/b/c order")
    for command in (launch, app, load):
        command.add_argument("--study", type=Path, required=True)
        command.add_argument("--trial", required=True)
        command.add_argument("--output", type=Path, required=True)
    args = vars(parser.parse_args(argv))
    command = args.pop("command")
    try:
        if command == "prepare":
            prepare(**args)
            return 0
        args["name"] = args.pop("trial")
        if command == "coordinate":
            return coordinate(**args)
        if command == "serve":
            return serve(**args)
        args["addresses"] = args.pop("origin")
        summary = asyncio.run(generate(**args))
        return 0 if summary["valid_client_observation"] else 1
    except UnsupportedHost as exc:
        print(exc, file=sys.stderr)
        return 2
    except (ComputeGuardError, OSError, ValueError, KeyError, TypeError,
            subprocess.SubprocessError, httpx.HTTPError) as exc:
        # Private paths, config contents and HTTP payloads are omitted here.
        print(f"Weighted trial {command} blocked ({type(exc).__name__}).", file=sys.stderr)
        return 2


if __name__ == "__main__":
    result = main()
    if result == 3:
        # Admission owner cleanup timed out. The operator still owns and must
        # retain the ledger and all possibly charged work.
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(result)
    raise SystemExit(result)
