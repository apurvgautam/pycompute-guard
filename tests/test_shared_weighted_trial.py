"""Weighted preregistration and fixture boundaries without live environment claims."""
from __future__ import annotations

from collections import Counter
from contextlib import nullcontext
from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import stat
from threading import Event
from types import SimpleNamespace

import pytest

from benchmarks import calibrate, inputs, shared_load, shared_matrix, shared_server, shared_weighted_trial as weighted
from pycompute_guard import SharedConfig
from pycompute_guard import _coordinator_service as service
from pycompute_guard._coordinator_config import AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig
from pycompute_guard._coordinator_files import ProtectedFilePolicy


def _fixture_config():
    projects = tuple(
        ProjectConfig(id=project, cap=3, queue_limit=3, weight=weight,
                      slots=(SlotConfig(id=weighted._slot(project), lanes=3, queue_limit=3,
                                        credential_file=f"/protected/{project}.token"),))
        for project, weight in weighted.WEIGHTS.items()
    )
    return CoordinatorConfig(
        schema_version=1, global_limit=3, global_queue_limit=9, weighted_policy=True, projects=projects,
        domain_id="a" * 32, state_dir="/protected/state",
        admin=AdminConfig(id="operator", credential_file="/protected/operator.token"),
        transport=TransportConfig(tls_cert_file="/protected/cert.pem", tls_key_file="/protected/tls.key",
                                  acquire_authorities=("127.0.0.1:8743",), observe_authorities=("127.0.0.1:8744",),
                                  settlement_authorities=("127.0.0.1:8745",)),
    )


def test_weighted_coordinator_profile_requires_actual_config():
    fixture = _fixture_config()
    plan = {"mode": shared_matrix.mode_settings("primary", 5), "deployment": "native"}
    weighted._validate_coordinator(fixture, plan)
    with pytest.raises(ValueError, match="weighted-only"):
        weighted._validate_coordinator(replace(fixture, weighted_policy=False), plan)
    project = fixture.projects[0]
    with pytest.raises(ValueError, match="enrollment"):
        wrong_lanes = replace(project, slots=(replace(project.slots[0], lanes=1),))
        weighted._validate_coordinator(replace(fixture, projects=(wrong_lanes, *fixture.projects[1:])), plan)
    with pytest.raises(ValueError, match="caps or weight"):
        wrong_weight = replace(project, weight=3)
        weighted._validate_coordinator(replace(fixture, projects=(wrong_weight, *fixture.projects[1:])), plan)
    with pytest.raises(ValueError, match="weighted-only"):
        object.__setattr__(fixture, "pressure", object())
        weighted._validate_coordinator(fixture, plan)


@pytest.mark.parametrize("changes, error", [
    ({"weighted_policy": False}, "weighted-only"),
    ({"state_dir": "/protected/different-ledger"}, "config changed"),
])
def test_coordinate_rejects_replacement_before_startup(tmp_path, monkeypatch, changes, error):
    config = tmp_path / "coordinator.json"
    original = asdict(_fixture_config())
    config.write_text(json.dumps(original))
    plan = {"mode": shared_matrix.mode_settings("primary", 5), "deployment": "native",
            "coordinator_trace_capacity": weighted.TRACE_CAPACITY, "candidate": {"git_head": "candidate"}}
    manifest = {"trace_sha256": "trace"}
    monkeypatch.setattr(weighted, "_trial", lambda *args: (plan, [], manifest, None))
    monkeypatch.setattr(weighted, "_application_role", lambda _: {"process_identity": {}})
    monkeypatch.setattr(weighted, "_run_output", lambda *args: None)
    monkeypatch.setattr(weighted, "_file_policy", lambda: object())
    monkeypatch.setattr(weighted.shared_coordinator, "_output_directory", lambda *args: nullcontext(-1))
    monkeypatch.setattr(weighted.shared_coordinator, "_write_jsonl", lambda *args: None)

    def load(path, *_):
        return SimpleNamespace(data=Path(path).read_bytes())

    def launch(path, policy, trace, fd, capacity, run_service):
        config.write_text(json.dumps(original | changes))
        run_service(path, policy, stop=Event(), ready=Event(), trace=trace)

    monkeypatch.setattr(weighted, "load_protected_file", load)
    monkeypatch.setattr(service, "load_protected_file", load)
    monkeypatch.setattr(service, "load_principal_registry", lambda *args: pytest.fail("startup used replacement"))
    monkeypatch.setattr(weighted.shared_coordinator, "_run_service", launch)
    with pytest.raises(ValueError, match=error):
        weighted.coordinate(tmp_path / "study", "equal-01", config=config, output=tmp_path / "run")


def test_serve_uses_verified_enrollment_and_records_ipv4_bind(tmp_path, monkeypatch):
    name, project, host = "equal-01", "project-a", "172.20.0.5"
    study, output = tmp_path / "study", tmp_path / "app"
    (study / name).mkdir(parents=True)
    trace = study / name / "trace.json"
    trace.write_text(json.dumps([{"project": project, "id": "measurelight-0", "phase": "measure",
                                  "kind": "light", "offset": 60., "expected": None, "abandon_after": None}]))
    enrollment = SharedConfig(acquire_url="https://172.20.0.4:8743", observe_url="https://172.20.0.4:8744",
                              settlement_url="https://172.20.0.4:8745", domain_id="a" * 32,
                              project_id=project, slot_id="slot-a", ca_file="/private/ca",
                              credential_file="/private/token")
    plan = {"mode": shared_matrix.mode_settings("primary", 5), "deployment": "compose",
            "candidate": {"git_head": "candidate"}, "roles": {"app_cpus": [0, 1, 2, 3], "boot_id": "boot"}}
    manifest = {"trace_sha256": shared_matrix.digest(trace)}
    monkeypatch.setattr(weighted, "_trial", lambda *args: (plan, [], manifest, None))
    monkeypatch.setattr(inputs, "require_runtime_match", lambda _: None)
    monkeypatch.setattr(weighted, "_application_role", lambda _: {"process_identity": {}})
    monkeypatch.setattr(weighted, "_run_output", lambda *args: None)
    monkeypatch.setattr(weighted, "load_shared_config", lambda *_: enrollment)
    monkeypatch.setattr(shared_server, "load_shared_config", lambda *_: pytest.fail("enrollment reloaded"))

    class VerifiedEnrollmentUsed(Exception):
        pass

    def start_guard(local, *, shared):
        assert shared is enrollment
        raise VerifiedEnrollmentUsed

    class Server:
        def __init__(self, config):
            self.config = config
            self.started = False

        async def serve(self, *, sockets):
            with pytest.raises(VerifiedEnrollmentUsed):
                async with self.config.app.router.lifespan_context(self.config.app):
                    pytest.fail("guard startup did not reach the verified enrollment")
            self.started = True

    def bind(address):
        assert address == (host, 8800)

    monkeypatch.setattr(shared_server, "ComputeGuard", start_guard)
    monkeypatch.setattr(weighted.uvicorn, "Server", Server)
    monkeypatch.setattr(weighted, "socket", SimpleNamespace(AF_INET=0, SOCK_STREAM=0,
                        socket=lambda *_: nullcontext(SimpleNamespace(bind=bind))))
    assert weighted.serve(study, name, project, bind=f"{host}:8800", output=output,
                          shared_config=tmp_path / "enrollment.json") == 0
    assert inputs.read_json(output / "server-settings.json")["bind_host"] == host


@pytest.mark.asyncio
@pytest.mark.skipif(os.name != "posix", reason="protected evidence directory uses POSIX descriptors")
async def test_weighted_generator_evidence_is_private_and_indexed(tmp_path, monkeypatch):
    coordinator = weighted.shared_coordinator
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    monkeypatch.setattr(coordinator, "_linux_flags", lambda: (0, flags))
    monkeypatch.setattr(coordinator, "_open_parent", lambda *args: os.open(tmp_path, flags))
    policy = ProtectedFilePolicy(os.geteuid(), (os.geteuid(),))
    output = tmp_path / "traffic"
    endpoints = {project: f"http://127.0.0.1:{8800+i}" for i, project in enumerate(weighted.PROJECTS)}
    arrival = shared_load.ProjectArrival("measurelight-0", "measure", "light", 0., 0, None, None,
                                         project=weighted.PROJECTS[0])
    manifest = {"settings": {"cap": 1, "duration": .1, "warmup": 0., "workloads": []}, "trace_sha256": "trace"}

    async def request(client, endpoint, item, origin, end):
        assert stat.S_IMODE((output / "manifest.json").stat().st_mode) == 0o600
        assert stat.S_IMODE((output / "requests.jsonl").stat().st_mode) == 0o600
        return asdict(item) | {"planned_monotonic": origin, "actual_send_monotonic": origin,
                               "terminal_monotonic": origin, "outcome": "success"}

    monkeypatch.setattr(shared_load, "_request", request)
    with coordinator._output_directory(str(output), policy, create=True) as fd:
        result = await shared_load._run_frozen_traffic(endpoints, [arrival], manifest, output,
                                                       weighted_runtime={}, output_fd=fd)
    assert result["valid_client_observation"]
    assert stat.S_IMODE(output.stat().st_mode) == 0o700
    assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in output.iterdir())
    assert set(inputs.verify_index(output)) == {"manifest.json", "requests.jsonl", "summary.json"}


@pytest.mark.parametrize("origin", ("localhost:8000", "0.0.0.0:8000", "127.0.0.1:08000",
                                    "8.8.8.8:8800", "127.0.0.1:80", "127.0.0.1:8800/path"))
def test_origins_only_accept_unprivileged_explicit_private_ipv4(origin):
    with pytest.raises(ValueError):
        weighted._origin(origin, "compose")
    assert weighted._origin("127.0.0.1:8800", "native") == "http://127.0.0.1:8800"
    assert weighted._origin("172.20.0.9:8800", "compose") == "http://172.20.0.9:8800"
    with pytest.raises(ValueError):
        weighted._origin("172.20.0.9:8800", "native")


def test_five_preregistered_repetitions_and_idle_phases():
    trials = weighted._trials(44, 180.)
    assert trials == weighted._trials(44, 180.)
    assert trials != weighted._trials(45, 180.)
    assert Counter(trial["case"] for trial in trials.values()) == dict.fromkeys(weighted.CASES, 5)
    assert set(trial["order"] for trial in trials.values()) == set(range(1, 21))
    assert set(trial["seed"] for trial in trials.values()) == set(range(44, 64))
    idle = trials["idle-01"]["shift_phases"]
    assert [(phase["start_offset"], phase["end_offset"], tuple(phase["weights"].values())) for phase in idle] == [
        (0., 120., (1, 0, 0)), (120., 180., (1, 1, 1)), (180., 240., (1, 1, 0)),
    ]


def test_preflight_rejects_affinity_overlap(monkeypatch):
    boot_id = "0" * 36
    monkeypatch.setattr(weighted.reference_env, "boot_id", lambda _: boot_id)
    host = {"system": "Linux", "architecture": "x86_64", "logical_cpu_count": 8, "ram_bytes": 16 * 2**30}
    app_cpus = [0, 1, 2, 3]
    group = {"leaf_effective_cpuset": app_cpus, "status": "visible-domain-only",
             "cpu_limit_files_complete_visible_scope": True, "visible_memory_bytes_upper_bound": 4 * 2**30,
             "minimum_verified_visible_configured_cpu_quota_ratio": {"numerator": 4, "denominator": 1}}

    def role(pid, cpus):
        identity = {"pid": pid, "boot_id": boot_id}
        return {"status": "observed-local-process", "observed_pid": pid, "all_threads_same_affinity": True,
                "affinity_union": cpus, "cgroup": group, "process_identity": {
                    "status": "stable-across-observation", "before": identity, "after": identity,
                }}

    common = {"schema_version": 1, "requested_deployment_not_verified": "compose",
              "requested_envelope": "primary", "python_version": "3.12.12", "host": host,
              "collector_sha256": shared_matrix.digest(Path(weighted.reference_env.__file__))}
    app = common | {"application": role(42, app_cpus)}
    gen = common | {"generator": role(43, [4, 5, 6, 7])}
    assert weighted._preflight(app, gen, "compose")["app_cpus"] == app_cpus
    gen["generator"]["affinity_union"] = [3, 4, 5, 6]
    with pytest.raises(ValueError, match="observations unavailable or mismatched"):
        weighted._preflight(app, gen, "compose")


def test_preparation_indexes_every_trial_and_retains_original_on_failed_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(weighted, "_host", lambda: None)
    monkeypatch.setattr(weighted, "_candidate", lambda: {"git_head": "candidate", "source_hashes": {}})
    monkeypatch.setattr(os, "sched_getaffinity", lambda _: {0, 1, 2, 3}, raising=False)
    monkeypatch.setattr(weighted, "_preflight", lambda *args: {"app_cpus": [0, 1, 2, 3]})
    audit = tmp_path / "audit.txt"
    audit.write_text("synthetic test environmental audit")
    preflight = tmp_path / "preflight"
    preflight.mkdir()
    (preflight / "preflight.json").write_text("{}")
    calibrate.hash_evidence(preflight)
    workload, rates_dir = (tmp_path / name for name in ("workload", "rates"))
    output = tmp_path / "preregistered"

    def freeze(path, **options):
        path.mkdir()
        assert options["multiplier"] == 2. and options["envelope"] == "primary" and options["warmup"] == 60.
        assert "smoke" not in options and "abandon_after" not in options
        return {"trace_sha256": str(options["seed"]),
                "calibration": {"workload_index_sha256": "workload", "rate_index_sha256": "rates"}}

    monkeypatch.setattr(weighted.shared_load, "freeze_trace", freeze)
    options = dict(deployment="native", workloads=workload/"workloads.json", rates=rates_dir/"rates.json",
                   app_preflight=preflight, generator_preflight=preflight, audit=audit,
                   seed=42, duration=180., cap=128)
    original = weighted.prepare(output, **options)
    index = inputs.verify_index(output)
    assert len(original["trials"]) == 20
    assert json.loads((output / "study.json").read_text()) == original
    assert set(index) == {"study.json", "application-preflight.json", "generator-preflight.json", "environment-audit.txt"}
    with pytest.raises(ValueError, match="new output"):
        weighted.prepare(output, **options)
    assert inputs.verify_index(output) == index
