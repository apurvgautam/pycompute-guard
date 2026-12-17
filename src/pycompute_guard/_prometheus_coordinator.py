"""Bounded collection from the authenticated coordinator observer."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from threading import Lock
from types import MappingProxyType
from typing import TYPE_CHECKING, cast

from prometheus_client import CollectorRegistry
from prometheus_client.core import GaugeMetricFamily, Metric

from ._coordinator_config import hostname_part, normalize_origin, validate_domain_id, validate_id, validate_path
from ._coordinator_files import ProtectedFilePolicy, _effective_uid, load_credential
from ._coordinator_protocol import ErrorCode, Operation, Request, Result, WireValue, build_request
from ._coordinator_tls import build_client_tls_context
from ._prometheus_registry import register_collector
from .errors import ConfigurationError

if TYPE_CHECKING:
    from ._coordinator_client import AttemptOutcome, RpcAttempt

_LOG = logging.getLogger(__name__)
_CONFIGURATION_ERROR = "Invalid pycompute-guard coordinator collector configuration."
_PROJECT_ALIASES = frozenset(f"p{index:02d}" for index in range(1, 17))
_STATES = ("charged", "queued", "uncertain")

_Counts = tuple[int, int, int]
_ProjectCounts = tuple[tuple[str, _Counts], ...]
_Projection = tuple[_ProjectCounts, int]


def _fixed_aliases(aliases: Mapping[str, str]) -> Mapping[str, str]:
    if not isinstance(aliases, Mapping) or len(aliases) > len(_PROJECT_ALIASES):
        raise ConfigurationError(_CONFIGURATION_ERROR)
    copied: dict[str, str] = {}
    used: set[str] = set()
    for project_id, alias in aliases.items():
        project_id = validate_id(project_id)
        if type(alias) is not str or alias not in _PROJECT_ALIASES or alias in used:
            raise ConfigurationError(_CONFIGURATION_ERROR)
        copied[project_id] = alias
        used.add(alias)
    return MappingProxyType(copied)


def _families() -> tuple[GaugeMetricFamily, GaugeMetricFamily, GaugeMetricFamily, GaugeMetricFamily]:
    prefix = "pycompute_guard_coordinator_"
    return (
        GaugeMetricFamily(prefix + "claims", "Committed coordinator claims.", labels=["state"]),
        GaugeMetricFamily(
            prefix + "project_claims", "Committed coordinator claims by project alias.",
            labels=["project", "state"],
        ),
        GaugeMetricFamily(
            prefix + "snapshot_valid", "Whether this scrape verified coordinator counts.",
            labels=["view"],
        ),
        GaugeMetricFamily(prefix + "unmapped_projects", "Verified projects without configured aliases."),
    )


def _counts(fields: Mapping[str, WireValue]) -> _Counts:
    # A typed result has already validated count types and their bounds.
    return cast(int, fields["active"]), cast(int, fields["queued"]), cast(int, fields["uncertain"])


def _render(aggregate: _Counts | None, projects: _Projection | None) -> tuple[Metric, ...]:
    claims, project_claims, valid, unmapped = _families()
    valid.add_metric(["aggregate"], int(aggregate is not None))
    valid.add_metric(["projects"], int(projects is not None))
    metrics: list[Metric] = [valid]
    if aggregate is not None:
        for state, count in zip(_STATES, aggregate):
            claims.add_metric([state], count)
        metrics.append(claims)
    if projects is not None:
        mapped, unmapped_count = projects
        for alias, counts in mapped:
            for state, count in zip(_STATES, counts):
                project_claims.add_metric([alias, state], count)
        unmapped.add_metric([], unmapped_count)
        metrics.append(unmapped)
        if mapped:
            metrics.append(project_claims)
    return tuple(metrics)


def _log_loop_error(_loop: asyncio.AbstractEventLoop, _context: dict[str, object]) -> None:
    # A scrape's private loop may report pending tasks or exceptions after an
    # interrupted shutdown. Keep its diagnostics within the collector's codes.
    _LOG.warning("RPC_UNAVAILABLE")


class CoordinatorCollector:
    """Read committed counts from a private numeric HTTPS observer.

    Configure the operator process to suppress or redact HTTPX and httpcore
    log records before collecting. Collect synchronously outside a running
    event loop. An admitted scrape may block while transport cleanup joins.
    """

    def __init__(
        self, registry: CollectorRegistry, *, observe_url: str, domain_id: str,
        ca_file: str, credential_file: str, project_aliases: Mapping[str, str],
    ) -> None:
        try:
            self._origin = normalize_origin(observe_url)
            if hostname_part(self._origin) is not None:
                raise ConfigurationError(_CONFIGURATION_ERROR)
            self._domain_id = validate_domain_id(domain_id)
            self._aliases = _fixed_aliases(project_aliases)
            ca_file = validate_path(ca_file)
            credential_file = validate_path(credential_file)
        except ConfigurationError:
            raise ConfigurationError(_CONFIGURATION_ERROR) from None

        try:
            from ._coordinator_client import _DiagnosticClient
        except ImportError:
            raise ImportError("Install pycompute-guard[coordinator] for coordinator metrics.") from None

        # As with the remote CLI, load explicitly provisioned protected files
        # and keep an immutable binding to the resulting CA and credential.
        try:
            uid = _effective_uid()
            policy = ProtectedFilePolicy(uid, tuple(sorted({0, uid})))
            self._context = build_client_tls_context(ca_file, policy)
            self._credential = load_credential(credential_file, policy)
        except ConfigurationError:
            raise ConfigurationError(_CONFIGURATION_ERROR) from None
        self._diagnostic_client = _DiagnosticClient
        self._batch_lock = Lock()
        self._active_attempt: RpcAttempt | None = None
        register_collector(registry, self, role="coordinator")

    def describe(self) -> tuple[Metric, ...]:
        return _families()

    def collect(self) -> tuple[Metric, ...]:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            return _render(None, None)

        if not self._batch_lock.acquire(blocking=False):
            return _render(None, None)
        try:
            if self._active_attempt is not None:
                return _render(None, None)
            # A factory keeps Runner from replacing the caller's current loop.
            with asyncio.Runner(debug=False, loop_factory=asyncio.new_event_loop) as runner:
                runner.get_loop().set_exception_handler(_log_loop_error)
                aggregate, projects = runner.run(self._batch())
        except BaseException:
            if self._active_attempt is not None:
                _LOG.warning("CLEANUP_UNCONFIRMED")
            raise
        finally:
            self._batch_lock.release()
        return _render(aggregate, projects)

    async def _read(self, request: Request) -> Result | None:
        from ._coordinator_client import AttemptKind

        if request.operation not in (Operation.STATUS, Operation.PROJECTS):
            _LOG.warning("PROTOCOL_ERROR")
            return None
        try:
            attempt = self._diagnostic_client(
                origin=self._origin, request=request, ssl_context=self._context,
                credential=self._credential,
            ).attempt()
        except Exception:
            _LOG.warning("RPC_UNAVAILABLE")
            return None

        # Loop shutdown can be interrupted before this coroutine unwinds.
        # Keep the reservation with the collector until run confirms the join.
        self._active_attempt = attempt
        outcome: AttemptOutcome | None = None
        try:
            outcome = await attempt.run()
        except asyncio.CancelledError:
            outcome = attempt.outcome
            raise
        except Exception:
            pass
        finally:
            if (
                outcome is not None
                and outcome.kind != AttemptKind.CLEANUP_UNCONFIRMED
                and attempt.cleanup_joined
            ):
                self._active_attempt = None

        if self._active_attempt is not None:
            _LOG.warning("CLEANUP_UNCONFIRMED")
        elif outcome is None:
            _LOG.warning("RPC_UNAVAILABLE")
        elif outcome.kind != AttemptKind.REPLY:
            _LOG.warning(outcome.kind.value)
        elif isinstance(outcome.reply, ErrorCode):
            _LOG.warning(outcome.reply.value)
        elif isinstance(outcome.reply, Result):
            return outcome.reply
        else:
            _LOG.warning("PROTOCOL_ERROR")
        return None

    async def _batch(self) -> tuple[_Counts | None, _Projection | None]:
        status = await self._read(build_request(Operation.STATUS, {
            "domain_id": self._domain_id, "slot_id": None, "after_lane": 0, "limit": 1,
        }))
        if status is None:
            return None, None
        if status.fields["scope"] != "aggregate":
            _LOG.warning("AGGREGATE_REQUIRED")
            return None, None
        # A typed UNAVAILABLE snapshot can contain either all known or all
        # unknown counts. Project counts have their own committed snapshot.
        aggregate = _counts(status.fields) if status.fields["active"] is not None else None
        return aggregate, await self._projects()

    async def _projects(self) -> _Projection | None:
        mapped: list[tuple[str, _Counts]] = []
        unmapped = 0
        previous_id = ""
        for after in (0, 8):
            page = await self._read(build_request(Operation.PROJECTS, {
                "domain_id": self._domain_id, "after": after, "limit": 8,
            }))
            if page is None:
                return None
            items = cast(tuple[Mapping[str, WireValue], ...], page.fields["items"])
            cursor = page.fields["next_after"]
            if not items or (cursor is not None and (after != 0 or len(items) != 8 or cursor != 8)):
                _LOG.warning("PROTOCOL_ERROR")
                return None
            for item in items:
                project_id = cast(str, item["project_id"])
                if project_id <= previous_id:
                    _LOG.warning("PROTOCOL_ERROR")
                    return None
                previous_id = project_id
                alias = self._aliases.get(project_id)
                if alias is None:
                    unmapped += 1
                else:
                    mapped.append((alias, _counts(item)))
            if cursor is None:
                return tuple(mapped), unmapped
        return None
