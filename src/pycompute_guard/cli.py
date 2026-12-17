"""Standalone resource diagnostics and explicit coordinator commands."""
from __future__ import annotations

import argparse
from dataclasses import asdict
from datetime import datetime, timezone
from importlib.metadata import version
import json
import math
import re
import sys
import time
from typing import Never, Sequence

from ._diagnostic_cli import emit_human_result, emit_json
from .config import GuardConfig, deadline
from .errors import ConfigurationError
from .resources import ResourceReport, inspect_resources

_PROG = "pycompute-guard"
_COUNT = re.compile(r"[0-9]+")
_DURATION = re.compile(r"(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_MAX_TOKEN = 128


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> Never:
        # argparse's messages can contain arbitrary arguments and paths.
        self.exit(2, "pycompute-guard: invalid command syntax; use --help.\n")


class _Once(argparse.Action):
    def __call__(
        self, parser: argparse.ArgumentParser, namespace: argparse.Namespace,
        values: str | Sequence[str] | None, option_string: str | None = None,
    ) -> None:
        if hasattr(namespace, self.dest):
            parser.error("duplicate option")
        setattr(namespace, self.dest, True if self.nargs == 0 else values)


def _coordinator_options(parent: argparse.ArgumentParser) -> None:
    commands = parent.add_subparsers(dest="coordinator_command", required=True)
    bootstrap_note = (
        "Offline bootstrap of new or approved empty state. The operator must separately "
        "verify exclusive clean containment of the budget domain before bootstrap; "
        "this command does not verify process death."
    )
    recovery_note = (
        "Admin-only exact-match recovery. The operator must externally verify the exact "
        "containment scope and charged set before supplying the request file. "
        "This command does not discover processes or prove containment."
    )
    for name, description in (
        ("bootstrap", bootstrap_note),
        ("serve", "Run an existing coordinator in the foreground with controlled shutdown."),
    ):
        local = commands.add_parser(name, allow_abbrev=False, help=description, description=description)
        local.add_argument("--config", action=_Once, default=argparse.SUPPRESS,
                           required=True, metavar="FILE", help="Explicit protected configuration file.")
    for name, description in (
        ("status", "Read one authenticated committed snapshot; self for slots, aggregate for admin by default."),
        ("projects", "Read one admin-only page of project summaries."),
        ("doctor", "Check one authenticated committed status snapshot and recommend operator actions."),
        ("fence", "Admin-only fence of one slot generation; does not release charges."),
        ("recover", recovery_note),
    ):
        remote = commands.add_parser(name, allow_abbrev=False, help=description, description=description)
        origin_flag = "--observe-url" if name in ("status", "projects", "doctor") else "--settlement-url"
        for flag, metavar in ((origin_flag, "URL"), ("--domain-id", "ID"),
                               ("--ca-file", "FILE"), ("--credential-file", "FILE")):
            remote.add_argument(flag, action=_Once, default=argparse.SUPPRESS,
                                required=True, metavar=metavar)
        remote.add_argument("--json", action=_Once, nargs=0, default=argparse.SUPPRESS,
                            help="Emit schema version 1 JSON.")
        if name in ("status", "doctor", "fence"):
            remote.add_argument("--slot-id", action=_Once, default=argparse.SUPPRESS,
                                required=name == "fence", metavar="ID")
        if name in ("status", "projects"):
            remote.add_argument("--after-lane" if name == "status" else "--after",
                                action=_Once, default=argparse.SUPPRESS,
                                metavar="N", help="Page cursor (default: 0).")
            remote.add_argument("--limit", action=_Once, default=argparse.SUPPRESS,
                                metavar="N", help="Page size (default: 8; maximum: 8).")
        elif name == "fence":
            remote.add_argument("--generation", action=_Once, default=argparse.SUPPRESS,
                                required=True, metavar="N")
        elif name == "recover":
            remote.add_argument("--request-file", action=_Once, default=argparse.SUPPRESS,
                                required=True, metavar="FILE",
                                help="Protected, externally verified exact-scope recovery request.")


def _parser(tool_version: str) -> argparse.ArgumentParser:
    parser = _Parser(prog=_PROG, allow_abbrev=False,
                     description="Read-only CPU and memory resource diagnostics and explicit coordinator commands.")
    parser.add_argument("--version", action="version", version=f"{_PROG} {tool_version}")
    sub = parser.add_subparsers(dest="command", required=True)
    for command, help_text in (
        ("inspect", "Inspect current execution context."),
        ("config", "Recommend a task budget for the current inspection context."),
        ("doctor", "Check the task budget and current inspection context."),
    ):
        local = sub.add_parser(command, allow_abbrev=False, help=help_text)
        local.add_argument("--json", action=_Once, nargs=0, default=argparse.SUPPRESS,
                           help="Emit schema version 1 JSON.")
        for name in ("max-workers", "max-queue", "queue-timeout", "response-timeout"):
            local.add_argument(f"--{name}", action=_Once, default=argparse.SUPPRESS,
                               metavar="N" if name.startswith("max") else "SECONDS|none")
    coordinator = sub.add_parser("coordinator", allow_abbrev=False,
                                 help="Explicit coordinator service, diagnostics and maintenance.")
    _coordinator_options(coordinator)
    return parser


def _count(token: str | None) -> int | None:
    if token is None:
        return None
    if len(token) > _MAX_TOKEN or not _COUNT.fullmatch(token):
        raise ConfigurationError("Invalid count")
    return int(token)


def _duration(token: str | None, default: float | None) -> float | None:
    if token is None:
        return default
    if token == "none":
        return None
    if len(token) > _MAX_TOKEN or not _DURATION.fullmatch(token):
        raise ConfigurationError("Invalid duration")
    significand = re.split("[eE]", token, maxsplit=1)[0]
    if all(char in "0." for char in significand):
        return 0.0
    seconds = float(token)
    if not math.isfinite(seconds) or seconds == 0:
        raise ConfigurationError("Unrepresentable duration")
    deadline(time.monotonic(), seconds)
    return seconds


def _config(args: argparse.Namespace) -> GuardConfig:
    defaults = GuardConfig()
    return GuardConfig(
        max_workers=_count(getattr(args, "max_workers", None)),
        max_queue=_count(getattr(args, "max_queue", None)),
        queue_timeout=_duration(getattr(args, "queue_timeout", None), defaults.queue_timeout),
        response_timeout=_duration(getattr(args, "response_timeout", None), defaults.response_timeout),
    )


def _recommendation_result(command: str, report: ResourceReport) -> dict[str, object]:
    budget = report.budget
    if budget is None:
        raise RuntimeError("No validated inspection budget")
    cpu_known = report.cpu.complete and report.cpu.effective_ceiling is not None
    recommendations = []
    if not cpu_known:
        recommendations.append("VERIFY_LAUNCH_CONTEXT")
    if budget.workers_origin == "manual":
        recommendations.append("REVIEW_MANUAL_WORKER_LIMIT")
    recommendations.append("VERIFY_RUNTIME_WORKERS")
    result: dict[str, object] = {"context": "inspection"}
    if command == "config":
        result["budget"] = {
            "max_workers": budget.max_workers,
            "max_queue": budget.max_queue,
            "queue_timeout": budget.queue_timeout,
            "response_timeout": budget.response_timeout,
            "workers_origin": budget.workers_origin,
            "queue_origin": budget.queue_origin,
        }
    else:
        result["checks"] = {
            "budget": "ok", "cpu_context": "ok" if cpu_known else "unknown",
            "launcher": "unknown", "workers": "unknown",
        }
    result["recommendations"] = recommendations
    return result


def _run_recommendation(args: argparse.Namespace) -> int:
    result = None
    error = None
    exit_code = 0
    try:
        result = _recommendation_result(args.command, inspect_resources(_config(args)))
    except ConfigurationError:
        error, exit_code = "INVALID_CONFIGURATION", 2
    except (Exception, KeyboardInterrupt):
        error, exit_code = "DIAGNOSTIC_FAILURE", 1
    if getattr(args, "json", False):
        emit_json(args.command, result, error)
    elif result is not None:
        emit_human_result(result)
    else:
        print(f"{_PROG}: {error}", file=sys.stderr)
    return exit_code


def _envelope(tool_version: str, report: ResourceReport | None,
              error: dict[str, str] | None) -> dict[str, object]:
    snapshot = report or ResourceReport(platform="unknown", observed_at=datetime.now(timezone.utc))
    result = asdict(snapshot)
    result["observed_at"] = snapshot.observed_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if error is not None:
        result["budget"] = None
    result.update(schema_version=1, tool_version=tool_version,
                  status="ok" if error is None else "error", error=error)
    return result


def _value(value: int | float | None, unit: str) -> str:
    return "unknown" if value is None else f"{value} {unit}"


def _human(report: ResourceReport) -> str:
    cpu, memory, budget = report.cpu, report.memory, report.budget
    lines = [
        "Current inspection snapshot — single-process budget, not a worker-context guarantee.",
        f"Observed at: {report.observed_at.isoformat()} ({report.platform})",
        f"Launcher verification: {report.launcher_verification}; worker verification: {report.worker_verification}",
        f"Scheduling applicability: {report.worker_context.scheduling_applicability}",
        f"CPU confidence: {'complete' if cpu.complete else 'incomplete'}; placement: {cpu.placement_scope}; bandwidth: {cpu.bandwidth_scope}",
        f"Detected host count: {_value(cpu.host_logical_count, 'logical CPUs')}",
        f"Detected allowed count: {_value(cpu.allowed_count, 'logical CPUs')}",
        f"Detected quota ceiling: {_value(cpu.quota_ceiling, 'CPU-equivalents')}",
        f"Detected effective ceiling: {_value(cpu.effective_ceiling, 'CPU-equivalents')}",
        f"CPU limiting observations: {', '.join(cpu.limiting_factors) or 'unknown'}",
        f"Memory (diagnostic only; not used for task sizing): {'complete' if memory.complete else 'incomplete'}; scope: {memory.scope}",
    ]
    for label, value in (
        ("Host total", memory.host_total_bytes), ("Limit", memory.limit_bytes),
        ("Effective", memory.effective_bytes), ("Usage", memory.usage_bytes),
        ("Headroom", memory.headroom_bytes),
    ):
        lines.append(f"  {label}: {_value(value, 'bytes')}")
    lines.append(f"Memory limiting observations: {', '.join(memory.limiting_factors) or 'unknown'}")
    lines.append("Observations (sources, scopes, reasons):")
    for obs in report.observations:
        unit = "bytes" if obs.key.startswith("memory.") else (
            "CPU-equivalents" if obs.key == "cpu.quota_ceiling" else "logical CPUs")
        detail = f"{obs.key} [{obs.source}; {obs.scope}]: {obs.status}"
        if obs.value is not None:
            detail += f"; {_value(obs.value, unit)}"
        detail += f"; {obs.reason}; id={obs.id}"
        if obs.cgroup is not None:
            c = obs.cgroup
            detail += (f"; {c.version}/{c.controller}/{c.hierarchy}/{c.topology}, "
                       f"{c.level} depth={c.depth}, ancestry_complete={c.ancestry_complete}")
        lines.append("  " + detail)
    if budget is not None:
        lines.extend((
            f"Selected workers: {budget.max_workers} slots ({budget.workers_origin}: {budget.workers_reason})",
            f"Selected queue: {budget.max_queue} slots ({budget.queue_origin}: {budget.queue_reason})",
            f"Queue timeout: {'none' if budget.queue_timeout is None else _value(budget.queue_timeout, 'seconds')}",
            f"Response timeout: {'none' if budget.response_timeout is None else _value(budget.response_timeout, 'seconds')}",
        ))
    else:
        lines.append("Selected budget: unavailable")
    lines.extend(f"Warning [{warning.code}]: {warning.message}" for warning in report.warnings)
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """Run one command, returning its process exit status."""
    tool_version = version(_PROG)
    args = _parser(tool_version).parse_args(argv)
    if args.command == "coordinator":
        if args.coordinator_command in ("bootstrap", "serve"):
            from ._coordinator_cli_local import run_local

            return run_local(args.coordinator_command, args.config)
        from ._coordinator_cli_remote import run_remote

        return run_remote(args)
    if args.command in ("config", "doctor"):
        return _run_recommendation(args)
    machine = getattr(args, "json", False)
    report = None
    error = None
    exit_code = 0
    try:
        config = _config(args)
        report = inspect_resources(config)
    except ConfigurationError as exc:
        report = exc.report
        error = {"code": "invalid_configuration", "message": "Invalid configuration or unsupported effective budget."}
        exit_code = 2
    except Exception:
        error = {"code": "diagnostic_failure", "message": "Resource inspection failed."}
        exit_code = 1
    try:
        if machine:
            output = json.dumps(_envelope(tool_version, report, error), allow_nan=False)
        elif report is not None:
            output = _human(report)
        else:
            output = ""
    except Exception:
        error = {"code": "diagnostic_failure", "message": "Resource inspection failed."}
        exit_code = 1
        output = json.dumps(_envelope(tool_version, None, error), allow_nan=False) if machine else ""
    if output:
        print(output, file=sys.stdout if machine or error is None else sys.stderr)
    if error and not machine:
        print(f"{_PROG}: {error['message']}", file=sys.stderr)
    return exit_code
