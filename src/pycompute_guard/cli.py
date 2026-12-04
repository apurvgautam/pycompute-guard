"""Read-only command-line resource diagnostics."""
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


def _parser(tool_version: str) -> argparse.ArgumentParser:
    parser = _Parser(prog=_PROG, allow_abbrev=False, description="Read-only CPU and memory resource diagnostics.")
    parser.add_argument("--version", action="version", version=f"{_PROG} {tool_version}")
    sub = parser.add_subparsers(dest="command", required=True)
    inspect = sub.add_parser("inspect", allow_abbrev=False, help="Inspect current execution context.")
    inspect.add_argument("--json", action=_Once, nargs=0, default=argparse.SUPPRESS,
                         help="Emit schema version 1 JSON.")
    for name in ("max-workers", "max-queue", "queue-timeout", "response-timeout"):
        inspect.add_argument(f"--{name}", action=_Once, default=argparse.SUPPRESS,
                             metavar="N" if name.startswith("max") else "SECONDS|none")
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
