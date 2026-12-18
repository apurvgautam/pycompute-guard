"""Strict syntax, sanitized failures and v1 rendering for CLI inspection."""

from dataclasses import replace
from datetime import datetime, timezone
from importlib.metadata import version
import json
from unittest.mock import patch

import pytest

from pycompute_guard import cli
from pycompute_guard.config import GuardConfig
from pycompute_guard.errors import ConfigurationError
from pycompute_guard.resources import (
    CPUReport, MemoryReport, Observation, CgroupProvenance, ResourceReport,
    _budget, _identify,
)


def fixture_report(config: GuardConfig) -> ResourceReport:
    observations = _identify([
        Observation(key="cpu.quota_ceiling", source="cgroup", status="known",
                    value=1.5, scope="visible_controller_ancestry", reason="finite_quota",
                    cgroup=CgroupProvenance(version="v2", controller="cpu", hierarchy="v2_unified",
                                            topology="domain", level="ancestor", depth=1)),
        Observation(key="memory.host_total_bytes", source="os", status="known",
                    value=1024, scope="guest_or_host", reason="physical_total"),
    ])
    return _budget(ResourceReport(
        platform="linux-x86_64", observed_at=datetime(2026, 12, 4, tzinfo=timezone.utc),
        cpu=CPUReport(quota_ceiling=1.5, effective_ceiling=1.5,
                      limiting_factors=(observations[0].id,)),
        memory=MemoryReport(host_total_bytes=1024, effective_bytes=1024,
                            limiting_factors=(observations[1].id,)),
        observations=observations,
    ), config)


def test_json_schema_and_defaults(capsys):
    with patch.object(cli, "inspect_resources", side_effect=fixture_report) as inspect:
        assert cli.main(["inspect", "--json"]) == 0
    inspect.assert_called_once_with(GuardConfig())
    out = capsys.readouterr()
    assert not out.err
    assert len(out.out.splitlines()) == 1
    data = json.loads(out.out)
    assert set(data) == {
        "schema_version", "tool_version", "status", "observed_at", "platform",
        "context", "launcher_verification", "worker_verification", "worker_context",
        "cpu", "memory", "observations", "budget", "warnings", "error",
    }
    assert data["schema_version"] == 1
    assert data["tool_version"] == version("pycompute-guard")
    assert data["observed_at"] == "2026-12-04T00:00:00Z"
    assert data["status"] == "ok" and data["error"] is None
    assert data["context"] == "inspection"
    assert data["launcher_verification"] == data["worker_verification"] == "not_checked"
    assert data["budget"] == {
        "max_workers": 1, "max_queue": 2, "workers_origin": "auto", "queue_origin": "auto",
        "workers_reason": "incomplete_discovery", "queue_reason": "twice_workers",
        "queue_timeout": 1.0, "response_timeout": None,
    }
    cpu, memory = data["observations"]
    assert cpu["cgroup"]["depth"] == 1
    assert memory["cgroup"] is None
    assert data["cpu"]["limiting_factors"] == [cpu["id"]]
    assert data["memory"]["limiting_factors"] == [memory["id"]]
    assert data["warnings"][0]["code"] == "incomplete_discovery"


@pytest.mark.parametrize("args, expected", [
    (["--max-queue", "0", "--queue-timeout", "none"], GuardConfig(max_queue=0, queue_timeout=None)),
    (["--max-workers=01", "--response-timeout", "0e-999"], GuardConfig(max_workers=1, response_timeout=0)),
    (["--queue-timeout", "2.5E+0"], GuardConfig(queue_timeout=2.5)),
    (["--queue-timeout", ".25"], GuardConfig(queue_timeout=.25)),
])
def test_valid_values(args, expected, capsys):
    with patch.object(cli, "inspect_resources", side_effect=fixture_report) as inspect:
        assert cli.main(["inspect", "--json", *args]) == 0
    inspect.assert_called_once_with(expected)
    assert json.loads(capsys.readouterr().out)["status"] == "ok"


@pytest.mark.parametrize("flag, value", [
    ("--max-workers", "0"), ("--max-workers", "1025"), ("--max-queue", "65537"),
    ("--max-queue", "-1"), ("--max-queue", "+1"), ("--max-queue", "1.0"),
    ("--max-queue", "1e2"), ("--max-queue", "true"), ("--max-queue", "١"),
    ("--max-queue", "1 "), ("--max-queue", "0" * 129),
    ("--queue-timeout", "secret"), ("--queue-timeout", "None"),
    ("--queue-timeout", "nan"), ("--queue-timeout", "inf"), ("--queue-timeout", "-0"),
    ("--response-timeout", "1e999"), ("--response-timeout", "1e-999"),
    ("--response-timeout", "1e-100"), ("--response-timeout", "0" * 129),
])
def test_semantic_errors(flag, value, capsys):
    with patch.object(cli, "inspect_resources") as inspect:
        assert cli.main(["inspect", "--json", flag + "=" + value]) == 2
    inspect.assert_not_called()
    out = capsys.readouterr()
    assert not out.err
    envelope = json.loads(out.out)
    assert envelope["status"] == "error"
    assert envelope["error"]["code"] == "invalid_configuration"
    assert envelope["budget"] is None and envelope["observations"] == []
    assert "secret" not in out.out


@pytest.mark.parametrize("args", [
    [], ["secret-command"], ["inspect", "--secret"], ["inspect", "secret"],
    ["inspect", "--js"], ["inspect", "--max-workers"],
    ["inspect", "--json", "--json"], ["inspect", "--max-queue", "0", "--max-queue=1"],
    ["inspect", "--json=secret"], ["inspect", "--", "secret"],
])
def test_parser_errors(args, capsys):
    with patch.object(cli, "inspect_resources") as inspect, pytest.raises(SystemExit) as err:
        cli.main(args)
    inspect.assert_not_called()
    assert err.value.code == 2
    out = capsys.readouterr()
    assert not out.out and out.err == "pycompute-guard: invalid command syntax; use --help.\n"


@pytest.mark.parametrize("args", [["--help"], ["inspect", "--help"], ["--version"]])
def test_information(args, capsys):
    with patch.object(cli, "inspect_resources") as inspect, pytest.raises(SystemExit) as err:
        cli.main(args)
    inspect.assert_not_called()
    assert err.value.code == 0
    out = capsys.readouterr()
    assert "pycompute-guard" in out.out and not out.err


def test_partial_budget_failure_and_unexpected_failure(capsys):
    with patch.object(cli, "inspect_resources", side_effect=fixture_report):
        assert cli.main(["inspect", "--json", "--max-workers=2"]) == 2
    data = json.loads(capsys.readouterr().out)
    assert data["budget"] is None and data["cpu"]["effective_ceiling"] == 1.5
    with patch.object(cli, "inspect_resources", side_effect=RuntimeError("secret/path")):
        assert cli.main(["inspect", "--json"]) == 1
    out = capsys.readouterr()
    assert "secret" not in out.out + out.err
    assert json.loads(out.out)["error"]["code"] == "diagnostic_failure"


def test_human_diagnostic_and_secret_errors(capsys):
    with patch.object(cli, "inspect_resources", side_effect=fixture_report):
        assert cli.main(["inspect", "--max-queue=0"]) == 0
    out = capsys.readouterr()
    for term in ("Current inspection snapshot", "single-process", "Memory (diagnostic only",
                 "incomplete", "CPU-equivalents", "bytes", "cgroup", "ancestor depth=1",
                 "auto: incomplete_discovery", "manual: manual_override"):
        assert term in out.out
    assert not out.err
    assert cli.main(["inspect", "--max-queue=secret"]) == 2
    out = capsys.readouterr()
    assert not out.out and "secret" not in out.err


def test_config_projects_validated_manual_budget_and_ordered_recommendations(capsys):
    def report(config):
        raw = fixture_report(config)
        return replace(raw, platform="private-platform", observations=(
            replace(raw.observations[0], reason="private/path"),
        ))

    with patch.object(cli, "inspect_resources", side_effect=report) as inspect:
        assert cli.main([
            "config", "--json", "--max-workers=01", "--max-queue=0",
            "--queue-timeout=none", "--response-timeout=0e-999",
        ]) == 0
    inspect.assert_called_once_with(GuardConfig(
        max_workers=1, max_queue=0, queue_timeout=None, response_timeout=0,
    ))
    out = capsys.readouterr()
    assert not out.err and len(out.out.splitlines()) == 1
    assert json.loads(out.out) == {
        "schema_version": 1, "command": "config", "status": "ok", "error": None,
        "result": {"context": "inspection", "budget": {
            "max_workers": 1, "max_queue": 0, "queue_timeout": None,
            "response_timeout": 0.0, "workers_origin": "manual", "queue_origin": "manual",
        }, "recommendations": [
            "VERIFY_LAUNCH_CONTEXT", "REVIEW_MANUAL_WORKER_LIMIT", "VERIFY_RUNTIME_WORKERS",
        ]},
    }


@pytest.mark.parametrize("complete,ceiling,expected", [
    (True, 1.5, "ok"), (True, None, "unknown"), (False, 1.5, "unknown"),
])
def test_doctor_distinguishes_inspection_from_runtime_verification(complete, ceiling, expected, capsys):
    def report(config):
        raw = fixture_report(config)
        return replace(raw, cpu=replace(raw.cpu, complete=complete, effective_ceiling=ceiling))

    with patch.object(cli, "inspect_resources", side_effect=report) as inspect:
        assert cli.main(["doctor", "--json", "--queue-timeout=.25"]) == 0
    inspect.assert_called_once_with(GuardConfig(queue_timeout=.25))
    out = capsys.readouterr()
    assert not out.err and len(out.out.splitlines()) == 1
    recommendations = ["VERIFY_RUNTIME_WORKERS"]
    if expected == "unknown":
        recommendations.insert(0, "VERIFY_LAUNCH_CONTEXT")
    assert json.loads(out.out) == {
        "schema_version": 1, "command": "doctor", "status": "ok", "error": None,
        "result": {"context": "inspection", "checks": {
            "budget": "ok", "cpu_context": expected, "launcher": "unknown", "workers": "unknown",
        }, "recommendations": recommendations},
    }


@pytest.mark.parametrize("command", ["config", "doctor"])
@pytest.mark.parametrize("error,code,exit_code", [
    (ConfigurationError("private/path"), "INVALID_CONFIGURATION", 2),
    (RuntimeError("private/path"), "DIAGNOSTIC_FAILURE", 1),
])
def test_recommendation_errors_have_null_result(command, error, code, exit_code, capsys):
    with patch.object(cli, "inspect_resources", side_effect=error):
        assert cli.main([command, "--json"]) == exit_code
        out = capsys.readouterr()
        assert not out.err and len(out.out.splitlines()) == 1
        assert json.loads(out.out) == {
            "schema_version": 1, "command": command, "status": "error", "result": None,
            "error": {"code": code},
        }
        assert cli.main([command]) == exit_code
        assert capsys.readouterr() == ("", f"pycompute-guard: {code}\n")


def test_config_human_uses_selected_auto_budget_and_renders_null_as_unknown(capsys):
    with patch.object(cli, "inspect_resources", side_effect=fixture_report):
        assert cli.main(["config"]) == 0
    out = capsys.readouterr()
    assert not out.err
    assert out.out.splitlines() == [
        "context: inspection", "budget.max_workers: 1", "budget.max_queue: 2",
        "budget.queue_timeout: 1.0", "budget.response_timeout: unknown",
        "budget.workers_origin: auto", "budget.queue_origin: auto",
        "recommendations: VERIFY_LAUNCH_CONTEXT, VERIFY_RUNTIME_WORKERS",
    ]
