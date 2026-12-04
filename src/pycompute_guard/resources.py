"""Read-only resource inspection and conservative task-budget selection."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from fractions import Fraction
from math import floor
import platform
import time
from typing import Literal

from .config import GuardConfig, deadline, worker_cap
from .errors import ConfigurationError

Scope = Literal["guest_or_host", "caller_thread", "launcher_thread", "worker", "process", "visible_controller_ancestry", "memory_domain", "unknown"]
Verification = Literal["not_checked", "pending", "verified", "partial", "unknown", "mismatch"]
Status = Literal["known", "unlimited", "unknown", "invalid", "inapplicable"]
Scheduling = Literal["fair_verified", "inapplicable", "unknown", "not_checked"]


@dataclass(frozen=True, kw_only=True)
class CgroupProvenance:
    version: Literal["v1", "v2"]
    controller: Literal["cpu", "cpuset", "memory"]
    hierarchy: Literal["v1_controller", "v2_unified"]
    topology: Literal["domain", "threaded", "domain_threaded", "unknown", "not_applicable"]
    level: Literal["leaf", "ancestor", "unknown"]
    depth: int | None
    ancestry_complete: bool = False


@dataclass(frozen=True, kw_only=True)
class Observation:
    key: str
    source: str
    status: Status
    value: int | float | None
    scope: Scope
    reason: str
    cgroup: CgroupProvenance | None = None
    id: str = ""


@dataclass(frozen=True, kw_only=True)
class WorkerContext:
    launcher_reasons: tuple[str, ...] = ()
    worker_reasons: tuple[str, ...] = ()
    initial_checked: int = 0
    replacement_checked: int = 0
    scheduling_applicability: Scheduling = "not_checked"


@dataclass(frozen=True, kw_only=True)
class CPUReport:
    placement_scope: Scope = "unknown"
    bandwidth_scope: Scope = "unknown"
    host_logical_count: int | None = None
    allowed_count: int | None = None
    quota_ceiling: float | None = None
    effective_ceiling: float | None = None
    complete: bool = False
    limiting_factors: tuple[str, ...] = ()


@dataclass(frozen=True, kw_only=True)
class MemoryReport:
    scope: Scope = "unknown"
    host_total_bytes: int | None = None
    limit_bytes: int | None = None
    effective_bytes: int | None = None
    usage_bytes: int | None = None
    headroom_bytes: int | None = None
    complete: bool = False
    limiting_factors: tuple[str, ...] = ()


@dataclass(frozen=True, kw_only=True)
class BudgetReport:
    max_workers: int
    max_queue: int
    workers_origin: Literal["auto", "manual"]
    queue_origin: Literal["auto", "manual"]
    workers_reason: str
    queue_reason: str
    queue_timeout: float | None
    response_timeout: float | None


@dataclass(frozen=True, kw_only=True)
class ResourceWarning:
    code: str
    message: str


@dataclass(frozen=True, kw_only=True)
class ResourceReport:
    platform: str
    observed_at: datetime
    context: Literal["inspection", "startup"] = "inspection"
    launcher_verification: Verification = "not_checked"
    worker_verification: Verification = "not_checked"
    worker_context: WorkerContext = WorkerContext()
    cpu: CPUReport = CPUReport()
    memory: MemoryReport = MemoryReport()
    observations: tuple[Observation, ...] = ()
    budget: BudgetReport | None = None
    warnings: tuple[ResourceWarning, ...] = ()


def _ordering(obs: Observation) -> tuple[str, str, str, str, str, str, int | float, str, str, bool, int | float, str, str, bool]:
    c = obs.cgroup
    return (obs.key, obs.source, obs.scope, c.version if c else "none",
            c.controller if c else "", c.hierarchy if c else "",
            c.depth if c and c.depth is not None else float("inf"),
            c.level if c else "", obs.status, obs.value is None,
            obs.value if obs.value is not None else 0, obs.reason,
            c.topology if c else "", c.ancestry_complete if c else False)


def _identify(observations: list[Observation]) -> tuple[Observation, ...]:
    result = []
    counts: dict[str, int] = {}
    for obs in sorted(set(observations), key=_ordering):
        c = obs.cgroup
        suffix = (f"{c.version}:{c.controller}:{c.hierarchy}:{c.level}:{c.depth}"
                  if c else "none")
        prefix = f"{obs.key}:{obs.source}:{obs.scope}:{suffix}"
        i = counts.get(prefix, 0)
        counts[prefix] = i + 1
        result.append(replace(obs, id=f"{prefix}:{i}"))
    return tuple(result)


def _budget(report: ResourceReport, config: GuardConfig, *, exact_cpu: Fraction | None = None) -> ResourceReport:
    warnings = list(report.warnings)
    try:
        now = time.monotonic()
        deadline(now, config.queue_timeout)
        deadline(now, config.response_timeout)
        if report.memory.effective_bytes == 0:
            raise ConfigurationError("Effective memory ceiling is zero")
        e = exact_cpu if exact_cpu is not None else report.cpu.effective_ceiling
        if e is not None and e <= 0:
            raise ConfigurationError("Effective CPU ceiling is zero")
        cap = worker_cap(report.platform)
        origin: Literal["auto", "manual"]
        if config.max_workers is None:
            if e is None or not report.cpu.complete:
                workers, reason = 1, "incomplete_discovery"
            else:
                auto = max(1, floor(e) - 1)
                workers, reason = min(auto, cap), "platform_cap" if auto > cap else "reserved_cpu"
            origin = "auto"
        else:
            workers, reason, origin = config.max_workers, "manual_override", "manual"
            if workers > cap or (e is not None and workers > max(1, floor(e))):
                raise ConfigurationError("max_workers exceeds a known resource or platform ceiling")
            if not report.cpu.complete:
                warnings.append(ResourceWarning(code="manual_incomplete_discovery", message="Manual capacity is an operator assertion under incomplete discovery."))
        if not report.cpu.complete:
            warnings.append(ResourceWarning(code="incomplete_discovery", message="Effective enforcement is not fully observable; automatic capacity is conservative."))
        queue = config.max_queue if config.max_queue is not None else workers * 2
        return replace(report, budget=BudgetReport(max_workers=workers, max_queue=queue,
            workers_origin=origin, queue_origin="manual" if config.max_queue is not None else "auto",
            workers_reason=reason, queue_reason="manual_override" if config.max_queue is not None else "twice_workers",
            queue_timeout=config.queue_timeout, response_timeout=config.response_timeout), warnings=tuple(warnings))
    except ConfigurationError as exc:
        raise ConfigurationError(str(exc), report=replace(report, budget=None, warnings=tuple(warnings))) from None


def inspect_resources(config: GuardConfig | None = None) -> ResourceReport:
    """Inspect this calling context without allocating workers or changing OS settings.

    Live discovery deliberately cannot certify globally visible ancestry;
    automatic sizing is conservative (one worker) when global ancestry or
    other enforcement dimensions cannot be established. A visible upper
    bound is not optimal sizing or proof of exclusive resource allocation.
    """
    if config is not None and not isinstance(config, GuardConfig):
        raise ConfigurationError("Expected GuardConfig")
    from ._platform import discover
    raw = discover()
    observations = _identify(raw.observations)
    cpu_vals = [o for o in observations if o.status == "known" and o.key in ("cpu.host_logical_count", "cpu.allowed_count", "cpu.quota_ceiling")]
    mem_vals = [o for o in observations if o.status == "known" and o.key in ("memory.host_total_bytes", "memory.limit_bytes")]
    exact = min(raw.cpu_bounds) if raw.cpu_bounds else None
    memory = min((o.value for o in mem_vals if isinstance(o.value, int)), default=None)
    report = ResourceReport(platform=f"{platform.system().lower()}-{platform.machine().lower()}",
        observed_at=datetime.now(timezone.utc), observations=observations, warnings=tuple(raw.warnings),
        worker_context=WorkerContext(scheduling_applicability=raw.scheduling),
        cpu=CPUReport(host_logical_count=raw.host_count, allowed_count=raw.allowed_count,
            placement_scope=raw.placement_scope, bandwidth_scope=raw.bandwidth_scope,
            quota_ceiling=float(min(raw.quotas)) if raw.quotas else None,
            effective_ceiling=float(exact) if exact is not None else None, complete=raw.cpu_complete,
            limiting_factors=tuple(o.id for o in cpu_vals if exact is not None and o.value == float(exact))),
        memory=MemoryReport(scope=raw.memory_scope, host_total_bytes=raw.host_memory,
            limit_bytes=raw.memory_limit, effective_bytes=memory, usage_bytes=raw.memory_usage,
            headroom_bytes=raw.memory_headroom, complete=raw.memory_complete,
            limiting_factors=tuple(o.id for o in mem_vals if memory is not None and o.value == memory)))
    return _budget(report, config or GuardConfig(), exact_cpu=exact)
