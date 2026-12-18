"""Freeze the P4-G paired comparison inputs on the audited reference host."""
from __future__ import annotations

import argparse
from dataclasses import asdict
import hashlib
from importlib import metadata, util
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from typing import Any
from zipfile import BadZipFile, ZipFile

from benchmarks import calibrate, inputs, matrix, run, shared_load, shared_matrix
from benchmarks.shared_weighted_trial import TRACE_CAPACITY, _preflight, _preflight_bytes
from benchmarks.telemetry_pairs import balanced_pairs
from benchmarks.telemetry_scrape import INTERVAL_NS, START_JITTER_NS, scheduled_ticks

RUNTIME_ROLES = ("application", "generator", "coordinator", "operator")
_SOURCE_PREFIX = "src/pycompute_guard/"
_IMPORT_OWNERS = {
    "pycompute_guard": "pycompute-guard", "fastapi": "fastapi", "h11": "h11", "httpcore": "httpcore",
    "httpx": "httpx", "prometheus_client": "prometheus-client", "psutil": "psutil", "uvicorn": "uvicorn",
}


def _git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=matrix.ROOT, text=True).strip()


def _head() -> str:
    inputs.require(not _git("status", "--porcelain", "--untracked-files=no"),
                   "freeze the tracked candidate before preregistration")
    tracked = set(_git("ls-files", "benchmarks", "src/pycompute_guard").splitlines())
    inputs.require(set(matrix.source_hashes()) <= tracked, "benchmark source must be tracked by the candidate")
    return _git("rev-parse", "HEAD")


def _files(root: Path) -> dict[str, str]:
    return {p.relative_to(root).as_posix(): matrix.digest(p) for p in sorted(root.rglob("*"))
            if p.is_file() and (p.suffix == ".py" or p.name == "py.typed")}


def candidate_sources() -> dict[str, str]:
    paths = _git("ls-files", "benchmarks", "src/pycompute_guard", "pyproject.toml").splitlines()
    return {name: matrix.digest(matrix.ROOT / name) for name in paths
            if name.endswith((".py", "py.typed", "pyproject.toml"))}


def runtime_inventory(sources: dict[str, str]) -> dict[str, Any]:
    inputs.require(sys.flags.ignore_environment and sys.flags.no_user_site,
                   "run the P4-G harness with python -E -s from the frozen checkout")
    import pycompute_guard

    package = Path(pycompute_guard.__file__).resolve().parent
    expected = {name.removeprefix(_SOURCE_PREFIX): digest for name, digest in sources.items()
                if name.startswith(_SOURCE_PREFIX)}
    inputs.require(package != (matrix.ROOT / _SOURCE_PREFIX).resolve() and _files(package) == expected,
                   "imported pycompute-guard must be installed and match the frozen checkout")
    installed = {}
    distributions = {}
    for dist in metadata.distributions():
        name = re.sub(r"[-_.]+", "-", dist.metadata["Name"]).lower()
        inputs.require(name not in installed and dist.files is not None,
                       "require one recorded installation per Python distribution")
        files = {}
        for path in dist.files:
            if (".." in path.parts or "__pycache__" in path.parts or path.name in
                    {"RECORD", "INSTALLER", "REQUESTED", "direct_url.json"}):
                continue
            files[path.as_posix()] = matrix.digest(Path(dist.locate_file(path)))
        installed[name] = {"version": dist.version,
                           "installed_files_sha256": hashlib.sha256(matrix.json_bytes(files)).hexdigest()}
        distributions[name] = dist
    for module, name in _IMPORT_OWNERS.items():
        spec = util.find_spec(module)
        dist = distributions.get(name)
        inputs.require(spec is not None and spec.origin is not None and dist is not None and
                       any(Path(dist.locate_file(p)).resolve() == Path(spec.origin).resolve()
                           for p in dist.files if p.name == Path(spec.origin).name),
                       f"import for {module} does not match the installed distribution")
    return {"python": sys.version, "interpreter_sha256": matrix.digest(Path(sys.executable)),
            "distributions": installed, "core_package_source_sha256": expected}


def freeze_runtime(output: Path, wheel: Path) -> None:
    head = _head()
    sources = candidate_sources()
    runtime = runtime_inventory(sources)
    wheel_digest = matrix.digest(wheel)
    with ZipFile(wheel) as archive:
        names = archive.namelist()
        core = {name.removeprefix("pycompute_guard/"): hashlib.sha256(archive.read(name)).hexdigest()
                for name in names if name.startswith("pycompute_guard/") and name.endswith((".py", "py.typed"))}
        inputs.require(len(names) == len(set(names)) and core == runtime["core_package_source_sha256"],
                       "wheel source differs from the installed candidate")
        dist = metadata.distribution("pycompute-guard")
        wheel_metadata = [name for name in names if name.endswith(".dist-info/METADATA")]
        inputs.require(len(wheel_metadata) == 1 and
                       archive.read(wheel_metadata[0]) == dist.read_text("METADATA").encode(),
                       "wheel metadata differs from the installed candidate")
    inputs.require(matrix.digest(wheel) == wheel_digest and _head() == head and candidate_sources() == sources,
                   "candidate or wheel changed during runtime inventory")
    matrix.write_new(output, {"git_head": head, "source_hashes": sources, "core_wheel_sha256": wheel_digest,
                              "runtime": runtime})


def match_runtime(plan: dict[str, Any], role: str) -> dict[str, Any]:
    record = plan["runtime_roles"][role]
    inputs.require(runtime_inventory(plan["source_hashes"]) == record["runtime"],
                   f"installed code or dependencies differ from the preregistered {role} runtime")
    return {"inventory_sha256": hashlib.sha256(matrix.json_bytes(record)).hexdigest(),
            "core_wheel_sha256": record["core_wheel_sha256"], "python_executable": sys.executable,
            "imported_core_package": sys.modules["pycompute_guard"].__file__}


def prepare(
    output: Path, *, deployment: str, workloads: Path, rates: Path,
    app_preflight: Path, generator_preflight: Path, audit: Path, seed: int,
    application_runtime: Path, generator_runtime: Path, coordinator_runtime: Path, operator_runtime: Path,
) -> dict[str, Any]:
    inputs.require(sys.platform == "linux" and os.uname().machine == "x86_64",
                   "P4-G preparation requires the audited Linux x86-64 reference environment")
    inputs.require(deployment in ("native", "compose"), "expected native or Compose")
    head = _head()
    sources = candidate_sources()
    runtime_roles = {role: inputs.read_json(path) for role, path in zip(
        RUNTIME_ROLES, (application_runtime, generator_runtime, coordinator_runtime, operator_runtime), strict=True)}
    for record in runtime_roles.values():
        inputs.require(record["git_head"] == head and record["source_hashes"] == sources
                       and re.fullmatch(r"[a-f0-9]{64}", record["core_wheel_sha256"]) is not None,
                       "runtime inventory does not match the frozen source and wheel")
    inputs.require(len({record["core_wheel_sha256"] for record in runtime_roles.values()}) == 1,
                   "reference roles must use the same candidate wheel")
    app_raw, generator_raw = (_preflight_bytes(path) for path in (app_preflight, generator_preflight))
    with audit.open("rb") as stream:
        audit_raw = stream.read(1024 * 1024 + 1)
    inputs.require(0 < len(audit_raw) <= 1024 * 1024 and bool(audit_raw.decode("utf-8").strip()),
                   "an independent environment audit is required")
    frozen = inputs.load(workloads, rates, profile="primary", deployment=deployment,
                         envelope="primary", multiplier=.7, smoke=False)
    duration = matrix.duration_for("primary", frozen.rate)
    inputs.require(duration <= min(matrix.SOAK, shared_load.MAX_DURATION)
                   and (frozen.rate + 10) * (duration + matrix.WARMUP) <= matrix.ARRIVAL_LIMIT,
                   "offered sample minimum exceeds the bounded runners")
    inputs.require(output.parent.is_dir() and not output.exists() and not output.is_symlink()
                   and not any(output.resolve().is_relative_to(path.resolve()) for path in
                               (workloads.parent, rates.parent, app_preflight, generator_preflight)),
                   "choose a new output outside the input evidence")
    with tempfile.TemporaryDirectory(prefix=".p4-", dir=output.parent) as temporary:
        directory = Path(temporary) / "study"
        directory.mkdir(mode=0o700)
        for name, data in (("application-preflight.json", app_raw), ("generator-preflight.json", generator_raw),
                           ("environment-audit.txt", audit_raw)):
            (directory / name).write_bytes(data)
        observed = _preflight(inputs.read_json(directory / "application-preflight.json"),
                              inputs.read_json(directory / "generator-preflight.json"), deployment)
        inputs.require(sorted(os.sched_getaffinity(0)) == observed["app_cpus"],
                       "preregister in the original application calibration scope")
        pairs = []
        for i, pair in enumerate(balanced_pairs(seed), start=1):
            pair_dir = directory / f"pair-{i:02}"
            pair_dir.mkdir()
            trace = run.make_trace(matrix.WARMUP, duration, frozen.rate, pair.arrival_seed, None, None, False,
                                   frozen=frozen)
            standalone_raw = matrix.json_bytes([run.arrival_record(arrival) for arrival in trace])
            (pair_dir / "standalone-trace.json").write_bytes(standalone_raw)
            shared = shared_load.freeze_trace(
                pair_dir / "shared", warmup=matrix.WARMUP, duration=duration, seed=pair.arrival_seed,
                distribution="equal", cap=matrix.CAP, workloads=workloads, rates=rates,
                deployment=deployment, envelope="primary", multiplier=.7,
            )
            inputs.require(shared["calibration"] == frozen.provenance, "calibration changed during preregistration")
            pairs.append({
                **asdict(pair), "pair": i,
                "standalone_trace_sha256": hashlib.sha256(standalone_raw).hexdigest(),
                "shared_trace_sha256": shared["trace_sha256"],
            })
        offsets = scheduled_ticks(0, (matrix.WARMUP + duration) * 1_000_000_000)
        plan = {
            "schema_version": 2, "reference_certified": False, "deployment": deployment,
            "git_head": head, "source_hashes": sources, "roles": observed, "runtime_roles": runtime_roles,
            "calibration": frozen.provenance, "seed": seed, "pairs": pairs,
            "warmup_seconds": matrix.WARMUP, "measurement_seconds": duration, "drain_seconds": matrix.DRAIN,
            "scrape_interval_ns": INTERVAL_NS, "scrape_start_jitter_ns": START_JITTER_NS,
            "scrape_offsets_ns": list(offsets),
            "client_outstanding_cap": matrix.CAP, "client_retries": False,
            "standalone": {"slots": 3, "queue": 6},
            "shared": shared_matrix.mode_settings("primary", 5),
            "coordinator_trace_capacity": TRACE_CAPACITY,
            "phase_3_preview_policies_enabled": False,
        }
        inputs.require(_head() == head and candidate_sources() == sources,
                       "candidate changed during preregistration")
        (directory / "study.json").write_bytes(matrix.json_bytes(plan))
        calibrate.hash_evidence(directory)
        inputs.require(not output.exists() and not output.is_symlink(), "output appeared during preregistration")
        directory.rename(output)
    return plan


def main() -> int:
    if sys.argv[1:2] == ["inventory"]:
        inventory = argparse.ArgumentParser(description="Freeze final installed benchmark runtime evidence")
        inventory.add_argument("--output", type=Path, required=True)
        inventory.add_argument("--wheel", type=Path, required=True)
        args = inventory.parse_args(sys.argv[2:])
        try:
            freeze_runtime(args.output, args.wheel)
        except (OSError, ValueError, KeyError, TypeError, BadZipFile, subprocess.CalledProcessError) as exc:
            inventory.error(f"could not freeze the benchmark runtime: {exc}")
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deployment", choices=("native", "compose"), required=True)
    for key in ("output", "workloads", "rates", "app-preflight", "generator-preflight", "audit",
                *(f"{role}-runtime" for role in RUNTIME_ROLES)):
        parser.add_argument("--" + key, required=True, type=Path)
    parser.add_argument("--seed", required=True, type=int)
    args = parser.parse_args()
    try:
        prepare(**vars(args))
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as exc:
        parser.error(f"could not preregister the P4-G study: {exc}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
