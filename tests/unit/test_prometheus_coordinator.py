"""Coordinator metrics through the typed client and synthetic loopback HTTPS."""
from __future__ import annotations

import asyncio
import io
import json
import logging
from threading import Event

import httpx
import pytest
from prometheus_client import CollectorRegistry, Gauge, REGISTRY, generate_latest
from prometheus_client.openmetrics.exposition import generate_latest as generate_openmetrics
from prometheus_client.parser import text_string_to_metric_families
from prometheus_client.openmetrics.parser import text_string_to_metric_families as parse_openmetrics

from pycompute_guard import _prometheus_coordinator as metrics, _prometheus_registry as binding
from pycompute_guard._coordinator_client import AttemptKind, RpcAttempt
from pycompute_guard._coordinator_files import ProtectedFilePolicy
from pycompute_guard._coordinator_protocol import ErrorCode, Operation, build_result
from pycompute_guard.errors import ConfigurationError
from test_coordinator_cli_remote import status
from test_coordinator_client import CREDENTIAL, DOMAIN, encoded_reply, endpoints, tls

PREFIX = "pycompute_guard_coordinator_"
CA_PATH = "/private/synthetic-ca-path"
CREDENTIAL_PATH = "/private/synthetic-credential-path"
IDS = tuple(f"private-project-{index:02d}" for index in range(1, 17))
ALIASES = {project_id: f"p{index:02d}" for index, project_id in enumerate(IDS, 1)}
STATES = ("charged", "queued", "uncertain")


@pytest.fixture(autouse=True)
def process_binding(monkeypatch):
    monkeypatch.setattr(binding, "_registry", None)
    monkeypatch.setattr(binding, "_registered", set())


@pytest.fixture
def provisioned(monkeypatch, tls):
    """Only Linux-protected file loading is mocked for platform portability."""
    client, server = tls
    policy = ProtectedFilePolicy(1234, (0, 1234))

    def load_ca(path, actual_policy):
        assert path == CA_PATH and actual_policy == policy
        return client()

    def load_token(path, actual_policy):
        assert path == CREDENTIAL_PATH and actual_policy == policy
        return CREDENTIAL

    monkeypatch.setattr(metrics, "_effective_uid", lambda: policy.owner_uid)
    monkeypatch.setattr(metrics, "build_client_tls_context", load_ca)
    monkeypatch.setattr(metrics, "load_credential", load_token)
    return server()


def collector(registry, *, port=443, aliases=None, **overrides):
    config = dict(
        observe_url=f"https://127.0.0.1:{port}", domain_id=DOMAIN, ca_file=CA_PATH,
        credential_file=CREDENTIAL_PATH, project_aliases=ALIASES if aliases is None else aliases,
    )
    return metrics.CoordinatorCollector(registry, **(config | overrides))


def project_page(ids=IDS[:8], cursor=None, **overrides):
    return build_result(Operation.PROJECTS, {
        "domain_id": DOMAIN, "next_after": cursor,
        "items": [
            {"project_id": project_id, "cap": 8, "queue_limit": 8, "slots": 1,
             "active": 2, "queued": 3, "uncertain": 1}
            for project_id in ids
        ],
    } | overrides)


async def send(writer, reply):
    writer.write(reply if isinstance(reply, bytes) else encoded_reply(reply))
    await writer.drain()


def sample_map(families):
    return {
        (sample.name.removeprefix(PREFIX), tuple(sorted(sample.labels.items()))): sample.value
        for family in families for sample in family.samples
    }


def validity(*, aggregate=0, projects=0):
    return {
        ("snapshot_valid", (("view", "aggregate"),)): aggregate,
        ("snapshot_valid", (("view", "projects"),)): projects,
    }


def aggregate_samples():
    return {
        ("claims", (("state", state),)): count
        for state, count in zip(STATES, (2, 3, 1))
    }


def project_samples(aliases):
    return {
        ("project_claims", (("project", alias), ("state", state))): count
        for alias in aliases for state, count in zip(STATES, (2, 3, 1))
    }


def aggregate_status(**overrides):
    return status(aggregate=True, **({"active": 2, "queued": 3, "uncertain": 1} | overrides))


def requests(seen):
    assert all(item.endpoint == 1 and item.headers[b"authorization"] == b"Bearer " + CREDENTIAL
               for item in seen)
    return [(item.path, json.loads(item.body)) for item in seen]


STATUS = (Operation.STATUS.value, dict(domain_id=DOMAIN, slot_id=None, after_lane=0, limit=1))
PROJECTS_1 = (Operation.PROJECTS.value, dict(domain_id=DOMAIN, after=0, limit=8))
PROJECTS_2 = (Operation.PROJECTS.value, dict(domain_id=DOMAIN, after=8, limit=8))


@pytest.mark.parametrize("auto_describe", [False, True])
def test_fixed_describe_and_registration_failures_are_atomic(provisioned, monkeypatch, auto_describe):
    def never_collect(self):
        pytest.fail("Registration collected coordinator metrics")

    monkeypatch.setattr(metrics.CoordinatorCollector, "collect", never_collect)
    occupied = CollectorRegistry(auto_describe=auto_describe)
    Gauge(PREFIX + "project_claims", "Reserved name", registry=occupied)
    with pytest.raises(ConfigurationError) as collision:
        collector(occupied)
    with pytest.raises(ConfigurationError) as default:
        collector(REGISTRY)
    registry = CollectorRegistry(auto_describe=auto_describe)
    result = collector(registry)
    assert {family.name for family in result.describe()} == {
        PREFIX + suffix for suffix in ("claims", "project_claims", "snapshot_valid", "unmapped_projects")
    }
    with pytest.raises(ConfigurationError) as duplicate:
        collector(registry)
    registry.unregister(result)
    with pytest.raises(ConfigurationError) as unregistered:
        collector(registry)
    with pytest.raises(ConfigurationError) as different:
        collector(CollectorRegistry())
    assert len({str(exc.value) for exc in (collision, default, duplicate, unregistered, different)}) == 1


@pytest.mark.parametrize("overrides", [
    {"project_aliases": {"private-project": "p17"}},
    {"project_aliases": {"private-project": "P01"}},
    {"project_aliases": {"private-project": "p00"}},
    {"project_aliases": {"private-project": True}},
    {"project_aliases": {"private-project": "p01", "private-other": "p01"}},
    {"project_aliases": dict(ALIASES, extra="p16")},
    {"project_aliases": {"private-project /": "p01"}},
    {"project_aliases": []},
    {"observe_url": "https://private-observer.test:443"},
    {"domain_id": "invalid-private-domain"},
    {"credential_file": "unsupported/private/path"},
])
def test_invalid_setup_uses_fixed_error(overrides):
    with pytest.raises(ConfigurationError, match="^Invalid pycompute-guard coordinator collector configuration[.]$"):
        collector(CollectorRegistry(), **overrides)


@pytest.mark.asyncio
@pytest.mark.parametrize("format", ["text", "openmetrics"])
async def test_maximum_projection_and_exposition_is_bounded(provisioned, format):
    replies = iter((aggregate_status(), project_page(cursor=8), project_page(IDS[8:])))

    async def respond(request, writer):
        await send(writer, next(replies))

    registry = CollectorRegistry()
    async with endpoints(provisioned, respond) as (ports, seen):
        aliases = ALIASES.copy()
        collector(registry, port=ports[1], aliases=aliases)
        aliases[IDS[0]] = "private-replacement"
        assert not seen
        if format == "text":
            encoded = await asyncio.to_thread(generate_latest, registry)
            families = tuple(text_string_to_metric_families(encoded.decode()))
        else:
            encoded = await asyncio.to_thread(generate_openmetrics, registry)
            families = tuple(parse_openmetrics(encoded.decode()))
    assert requests(seen) == [STATUS, PROJECTS_1, PROJECTS_2]
    assert sum(len(family.samples) for family in families) == 54
    samples = sample_map(families)
    assert samples == (validity(aggregate=1, projects=1) | aggregate_samples()
                       | project_samples(ALIASES.values()) | {("unmapped_projects", ()): 0})
    for secret in (*IDS, "private-replacement", CA_PATH, CREDENTIAL_PATH, DOMAIN,
                   CREDENTIAL.decode(), "https://127.0.0.1", "_created"):
        assert secret.encode() not in encoded


@pytest.mark.asyncio
@pytest.mark.parametrize("aliases", [{}, {IDS[0]: "p16", "unknown-project": "p01"}])
async def test_only_known_mapped_projects_are_emitted(provisioned, aliases):
    replies = iter((aggregate_status(), project_page(IDS[:2])))

    async def respond(request, writer):
        await send(writer, next(replies))

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1], aliases=aliases)
        samples = sample_map(await asyncio.to_thread(bound.collect))
    assert requests(seen) == [STATUS, PROJECTS_1]
    assert samples == (validity(aggregate=1, projects=1) | aggregate_samples()
                       | project_samples(("p16",) if aliases else ())
                       | {("unmapped_projects", ()): 1 if aliases else 2})


@pytest.mark.asyncio
async def test_scrape_preserves_callers_current_event_loop(provisioned):
    replies = iter((aggregate_status(), project_page(IDS[:1])))

    async def respond(request, writer):
        await send(writer, next(replies))

    def collect_with_current_loop(bound):
        caller_loop = asyncio.new_event_loop()
        asyncio.set_event_loop(caller_loop)
        try:
            samples = sample_map(bound.collect())
            assert asyncio.get_event_loop() is caller_loop
            assert not caller_loop.is_closed()
            assert caller_loop.run_until_complete(asyncio.sleep(0, result=True)) is True
        finally:
            asyncio.set_event_loop(None)
            caller_loop.close()
        return samples

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        samples = await asyncio.to_thread(collect_with_current_loop, bound)
    assert requests(seen) == [STATUS, PROJECTS_1]
    assert samples == (validity(aggregate=1, projects=1) | aggregate_samples()
                       | project_samples(("p01",)) | {("unmapped_projects", ()): 0})


@pytest.mark.asyncio
async def test_inventory_churn_uses_only_this_scrapes_verified_samples(provisioned):
    replies = iter((
        aggregate_status(), project_page(IDS[:2]),
        aggregate_status(), project_page((IDS[1], "private-unmapped-project")),
    ))

    async def respond(request, writer):
        await send(writer, next(replies))

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        before = sample_map(await asyncio.to_thread(bound.collect))
        after = sample_map(await asyncio.to_thread(bound.collect))
    assert requests(seen) == [STATUS, PROJECTS_1] * 2
    fixed = validity(aggregate=1, projects=1) | aggregate_samples()
    assert before == fixed | project_samples(("p01", "p02")) | {("unmapped_projects", ()): 0}
    assert after == fixed | project_samples(("p02",)) | {("unmapped_projects", ()): 1}


@pytest.mark.asyncio
@pytest.mark.parametrize("pages", [
    [project_page(())],
    [project_page(IDS[:1], cursor=1)],
    [project_page(cursor=9)],
    [project_page(cursor=8), project_page(())],
    [project_page(cursor=8), project_page(IDS[8:9], cursor=9)],
    [project_page(cursor=8), project_page(IDS[7:9])],
    [project_page(IDS[4:12], cursor=8), project_page(IDS[:4])],
    [project_page(cursor=8), project_page(IDS[8:], cursor=15)],
    [project_page(cursor=8), project_page(IDS[8:], domain_id="b" * 32)],
    [project_page(cursor=8), ErrorCode.UNAVAILABLE],
])
async def test_bad_pagination_omits_all_project_counts(provisioned, pages):
    replies = iter((aggregate_status(), *pages))

    async def respond(request, writer):
        await send(writer, next(replies))

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        samples = sample_map(await asyncio.to_thread(bound.collect))
    assert requests(seen) == [STATUS, PROJECTS_1, PROJECTS_2][:1 + len(pages)]
    assert samples == validity(aggregate=1) | aggregate_samples()


@pytest.mark.asyncio
@pytest.mark.parametrize("status_reply, expected", [
    (ErrorCode.DENIED, validity()),
    (status(), validity()),
    (aggregate_status(domain_id="b" * 32), validity()),
    (aggregate_status(readiness="UNAVAILABLE", active=None, queued=None, uncertain=None),
     validity(projects=1) | project_samples(("p01",)) | {("unmapped_projects", ()): 0}),
    (aggregate_status(readiness="UNAVAILABLE"),
     validity(aggregate=1, projects=1) | aggregate_samples()
     | project_samples(("p01",)) | {("unmapped_projects", ()): 0}),
])
async def test_requires_aggregate_scope_and_validates_counts_independently(provisioned, status_reply, expected):
    replies = iter((status_reply, project_page(IDS[:1])))

    async def respond(request, writer):
        await send(writer, next(replies))

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        assert sample_map(bound.collect()) == validity()  # Running event loop.
        assert not seen
        samples = sample_map(await asyncio.to_thread(bound.collect))
    assert requests(seen) == ([STATUS, PROJECTS_1] if expected != validity() else [STATUS])
    assert samples == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
@pytest.mark.parametrize("success", [True, False])
async def test_caller_log_filters_and_fixed_collector_diagnostics(provisioned, caplog, level, success):
    wire_secret = b"private-wire-content"
    malformed = encoded_reply(aggregate_status(), body=wire_secret + b"x" * 9000)
    replies = iter((aggregate_status(), project_page(IDS[:1])) if success else (malformed,))

    async def respond(request, writer):
        await send(writer, next(replies))

    class CallerFilter(logging.Filter):
        def filter(self, record):
            return record.name.split(".", 1)[0] not in {"httpx", "httpcore"}

    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    caller_filter = CallerFilter()
    handler.addFilter(caller_filter)
    caplog.handler.addFilter(caller_filter)
    root = logging.getLogger()
    root.addHandler(handler)
    caplog.set_level(level)
    try:
        config = (tuple(root.handlers), root.level, root.manager.disable)
        async with endpoints(provisioned, respond) as (ports, seen):
            bound = collector(CollectorRegistry(), port=ports[1])
            assert config == (tuple(root.handlers), root.level, root.manager.disable)
            samples = sample_map(await asyncio.to_thread(bound.collect))
            assert config == (tuple(root.handlers), root.level, root.manager.disable)
        assert requests(seen) == ([STATUS, PROJECTS_1] if success else [STATUS])
    finally:
        root.removeHandler(handler)
        caplog.handler.removeFilter(caller_filter)
    for destination in (stream.getvalue(), caplog.text):
        for secret in (*IDS, DOMAIN, CREDENTIAL.decode(), CA_PATH, CREDENTIAL_PATH,
                       "https://127.0.0.1", wire_secret.decode(), "connect_tcp", "start_tls"):
            assert secret not in destination
    messages = [r.getMessage() for r in caplog.records if r.name == metrics.__name__]
    assert messages == ([] if success else ["PROTOCOL_ERROR"])
    assert samples[("snapshot_valid", (("view", "aggregate"),))] == int(success)


@pytest.mark.asyncio
async def test_cleanup_stall_retains_batch_past_logical_deadline(provisioned, monkeypatch):
    entered, release = Event(), Event()
    attempts = []
    original_close = httpx.AsyncClient.aclose
    original_run = RpcAttempt.run

    async def track_attempt(self):
        attempts.append(self)
        return await original_run(self)

    async def hold_project_cleanup(self):
        if len(attempts) == 2:
            entered.set()
            assert await asyncio.to_thread(release.wait, 15)
        await original_close(self)

    monkeypatch.setattr(RpcAttempt, "run", track_attempt)
    monkeypatch.setattr(httpx.AsyncClient, "aclose", hold_project_cleanup)
    replies = iter((aggregate_status(), project_page(cursor=8),
                    aggregate_status(), project_page(IDS[:1])))

    async def respond(request, writer):
        await send(writer, next(replies))

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        collecting = asyncio.create_task(asyncio.to_thread(bound.collect))
        try:
            assert await asyncio.to_thread(entered.wait, 10)
            async with asyncio.timeout(10):
                while attempts[1].outcome is None:
                    await asyncio.sleep(0.01)
            assert attempts[1].outcome.kind == AttemptKind.TIMEOUT
            assert not attempts[1].cleanup_joined and not collecting.done()
            assert sample_map(await asyncio.wait_for(asyncio.to_thread(bound.collect), 1)) == validity()
            assert requests(seen) == [STATUS, PROJECTS_1]
        finally:
            release.set()
            samples = sample_map(await collecting)
        assert attempts[1].cleanup_joined
        fresh = sample_map(await asyncio.to_thread(bound.collect))
    assert requests(seen) == [STATUS, PROJECTS_1] * 2
    assert samples == validity(aggregate=1) | aggregate_samples()
    assert fresh == (validity(aggregate=1, projects=1) | aggregate_samples()
                     | project_samples(("p01",)) | {("unmapped_projects", ()): 0})


@pytest.mark.asyncio
async def test_unconfirmed_join_ends_batch_and_disables_future_reads(provisioned, monkeypatch):
    original_close = httpx.AsyncClient.aclose
    calls = 0

    async def fail_second_close(self):
        nonlocal calls
        await original_close(self)
        calls += 1
        if calls == 2:
            raise RuntimeError("private-cleanup-error")

    monkeypatch.setattr(httpx.AsyncClient, "aclose", fail_second_close)
    replies = iter((aggregate_status(), project_page(cursor=8)))

    async def respond(request, writer):
        await send(writer, next(replies))

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        assert sample_map(await asyncio.to_thread(bound.collect)) == validity(aggregate=1) | aggregate_samples()
        assert sample_map(await asyncio.to_thread(bound.collect)) == validity()
    assert requests(seen) == [STATUS, PROJECTS_1]
    assert calls == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("interrupt_shutdown", [False, True])
async def test_interrupted_scrape_requires_confirmed_cleanup(provisioned, monkeypatch, caplog, interrupt_shutdown):
    attempts = []
    interrupted_loop = None
    original_close = httpx.AsyncClient.aclose
    original_run = RpcAttempt.run

    async def track_attempt(self):
        attempts.append(self)
        return await original_run(self)

    def interrupt():
        raise KeyboardInterrupt

    async def interrupt_first_close(self):
        nonlocal interrupted_loop
        await original_close(self)
        if interrupted_loop is not None:
            return
        interrupted_loop = asyncio.get_running_loop()
        interrupted_loop.call_soon(interrupt)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if interrupt_shutdown:
                # Abort shutdown while the transport coroutine still owns cleanup.
                interrupted_loop.call_exception_handler({"message": "private-loop-error"})
                interrupted_loop.call_soon(interrupt)
                await asyncio.Event().wait()

    monkeypatch.setattr(RpcAttempt, "run", track_attempt)
    monkeypatch.setattr(httpx.AsyncClient, "aclose", interrupt_first_close)

    async def respond(request, writer):
        reply = aggregate_status() if request.path == Operation.STATUS.value else project_page(IDS[:1])
        await send(writer, reply)

    async with endpoints(provisioned, respond) as (ports, seen):
        bound = collector(CollectorRegistry(), port=ports[1])
        with pytest.raises(KeyboardInterrupt):
            await asyncio.to_thread(bound.collect)
        assert interrupted_loop is not None and interrupted_loop.is_closed()
        assert len(attempts) == 1
        assert attempts[0].cleanup_joined is not interrupt_shutdown
        replacement = sample_map(await asyncio.to_thread(bound.collect))
    if interrupt_shutdown:
        assert requests(seen) == [STATUS]
        assert len(attempts) == 1 and not attempts[0].cleanup_joined
        assert replacement == validity()
        messages = [record.getMessage() for record in caplog.records if record.name == metrics.__name__]
        assert messages[:2] == ["RPC_UNAVAILABLE", "CLEANUP_UNCONFIRMED"]
        assert "private-loop-error" not in caplog.text
    else:
        assert requests(seen) == [STATUS, STATUS, PROJECTS_1]
        assert len(attempts) == 3 and all(attempt.cleanup_joined for attempt in attempts)
        assert replacement == (validity(aggregate=1, projects=1) | aggregate_samples()
                               | project_samples(("p01",)) | {("unmapped_projects", ()): 0})
