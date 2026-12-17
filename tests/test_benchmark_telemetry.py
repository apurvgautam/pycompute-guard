import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import replace
import hashlib
import json
from pathlib import Path
from threading import Event
import time
from types import SimpleNamespace

import httpx
import pytest

from benchmarks import calibrate, inputs, matrix, run, telemetry_play, telemetry_prepare, telemetry_scrape
from benchmarks.telemetry_pairs import Trial, balanced_pairs, compare, reconcile_trial
from benchmarks.telemetry_scrape import START_JITTER_NS, expected_samples, scheduled_ticks, validate_schedule


def test_balanced_pair_plan_uses_distinct_arrivals():
    pairs = balanced_pairs(2026)
    assert pairs == balanced_pairs(2026)
    assert len({pair.arrival_seed for pair in pairs}) == 5
    assert {pair.order for pair in pairs} == {("enabled", "disabled"), ("disabled", "enabled")}
    assert sum(pair.order[0] == "enabled" for pair in pairs) in (2, 3)


def test_each_ratio_has_its_own_passing_pairs_and_outlier_ceiling():
    base = Trial(1000, 180.0, 120.0, 20.0, 110.0, 100 * 1024 * 1024,
                 offered_compute=1000, offered_light=1000, correct_light=1000, light_p99_ms=40,
                 evidence_reconciled=True, profile="standalone")
    slow_compute = replace(base, compute_p95_ms=160.0)
    slow_light = replace(base, light_p95_ms=30.0)

    def pairs(*enabled):
        return [(replace(base, variant="disabled", trace_sha256=f"{i:064x}"),
                 replace(trial, variant="enabled", trace_sha256=f"{i:064x}")) for i, trial in enumerate(enabled)]

    assert compare(pairs(*([base] * 4), slow_light))["passing_numerical_comparison"]
    assert compare(pairs(*([base] * 3), slow_light, slow_compute))["passing_numerical_comparison"]
    assert not compare(pairs(*([base] * 4), replace(base, compute_p95_ms=300.0)))[
        "passing_numerical_comparison"
    ]
    with pytest.raises(ValueError, match="same measurement window"):
        compare(pairs(*([base] * 4), replace(base, measurement_seconds=200.0)))
    with pytest.raises(ValueError, match="valid measured trials"):
        sparse = Trial(1, 180.0, 1.0, 1.0, 1.0, 1)
        compare(pairs(*([base] * 4), sparse))
    comparison = compare(pairs(*([base] * 4), replace(base, correct_compute=990)))
    assert comparison["pairs"][4]["goodput_enabled_over_disabled"] == .99
    assert comparison["thresholds"]["goodput_enabled_over_disabled"]["passing_pairs"] == 5

    matching = pairs(*([base] * 5))
    disabled, enabled = matching[-1]
    for mismatch in (replace(enabled, trace_sha256=matching[0][1].trace_sha256),
                     replace(enabled, variant="disabled"), replace(enabled, offered_compute=1001)):
        with pytest.raises(ValueError, match="same frozen trace"):
            compare(matching[:-1] + [(disabled, mismatch)])
    with pytest.raises(ValueError, match="distinct frozen trace"):
        compare(matching[:-1] + matching[:1])
    with pytest.raises(ValueError, match="same supported profile"):
        compare(matching[:-1] + [(disabled, replace(enabled, profile="shared"))])


def test_schedule_requires_exact_expected_valid_samples():
    expected = expected_samples("coordinator")
    exposition = []
    for name, labels in sorted(expected):
        label_text = ",".join(f'{key}="{value}"' for key, value in labels)
        selector = "{" + label_text + "}" if labels else ""
        value = 1 if name.endswith("_snapshot_valid") else 0
        exposition.append(f"{name}{selector} {value}\n")
    start_ns = 200_000_000_000
    end_ns = start_ns + 31_000_000_000
    timeline = []
    for due_ns in scheduled_ticks(start_ns, end_ns):
        timeline.extend([
            {"event": "started", "due_ns": due_ns, "attempt_ns": due_ns},
            {"event": "completed", "due_ns": due_ns, "started_ns": due_ns, "completed_ns": due_ns + 1_000_000,
             "outcome": "rendered", "exposition": "".join(exposition)},
        ])
    assert len(timeline) == 6
    assert validate_schedule(timeline, role="coordinator", origin_ns=start_ns, end_ns=end_ns) == [1.0] * 3
    late = timeline[:]
    late[1] = late[1] | {"completed_ns": late[2]["due_ns"]}
    late_start = timeline[:]
    late_start[1] = late_start[1] | {"started_ns": start_ns + START_JITTER_NS + 1,
                                     "completed_ns": start_ns + START_JITTER_NS + 10}
    invalid = timeline[:]
    invalid[3] = invalid[3] | {"exposition": "".join(exposition).replace(" 1\n", " 0\n", 1)}
    partial = timeline[:]
    partial[5] = partial[5] | {"exposition": "".join(exposition[1:])}
    for evidence in (late, late_start, invalid, partial, timeline[:-1], timeline[2:]):
        with pytest.raises(ValueError, match="Missing, late, or invalid"):
            validate_schedule(evidence, role="coordinator", origin_ns=start_ns, end_ns=end_ns)


@pytest.fixture
def controlled_scrape_schedule(monkeypatch):
    clock = SimpleNamespace(now_ns=0)
    futures = []

    class RecordingExecutor(ThreadPoolExecutor):
        def __init__(self, *, max_workers):
            assert max_workers == 1
            super().__init__(max_workers=max_workers)

        def submit(self, fn, *args):
            future = super().submit(fn, *args)
            futures.append(future)
            return future

    monkeypatch.setattr(telemetry_scrape, "time", SimpleNamespace(monotonic_ns=lambda: clock.now_ns))
    monkeypatch.setattr(telemetry_scrape, "ThreadPoolExecutor", RecordingExecutor)
    return clock, futures


def test_scheduler_preserves_stall_and_operator_spans_window(tmp_path, monkeypatch, controlled_scrape_schedule):
    from prometheus_client import CollectorRegistry
    from prometheus_client.core import GaugeMetricFamily

    clock, futures = controlled_scrape_schedule
    started = Event()
    release = Event()
    interval = 30_000_000
    start = 1_000_000_000
    end = start + 5 * interval
    release_at = start + 65_000_000

    class StallOnce:
        calls = 0

        def collect(self):
            self.calls += 1
            if self.calls == 1:
                started.set()
                assert release.wait(timeout=5), "scheduler did not release the stalled collection"
            yield GaugeMetricFamily("example", "Synthetic scheduler probe", value=1)

    def sleep_until(due_ns):
        if due_ns == start + interval:
            assert started.wait(timeout=5), "first collection did not enter the collector"
        if due_ns == start + 3 * interval:
            assert not futures[0].done()
            clock.now_ns = release_at
            release.set()
            futures[0].result(timeout=5)
        elif due_ns > start + 3 * interval:
            futures[-1].result(timeout=5)
        clock.now_ns = due_ns

    monkeypatch.setattr(telemetry_scrape, "INTERVAL_NS", interval)
    monkeypatch.setattr(telemetry_scrape, "_sleep_until", sleep_until)
    registry = CollectorRegistry()
    collector = StallOnce()
    registry.register(collector)
    output = tmp_path / "scrapes.jsonl"
    telemetry_scrape.collect_on_schedule(registry, output, origin_ns=start, end_ns=end)
    assert clock.now_ns == end
    assert collector.calls == len(futures) == 3
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert [(row["event"], row["due_ns"] - start) for row in rows] == [
        ("started", 0), ("missed", interval), ("missed", 2 * interval), ("completed", 0),
        ("started", 3 * interval), ("completed", 3 * interval),
        ("started", 4 * interval), ("completed", 4 * interval),
    ]
    for row in rows[1:3]:
        assert row["reason"] == "previous_collection_pending"
        assert row["observed_ns"] == row["due_ns"]
    assert rows[3]["outcome"] == "late" and rows[3]["completed_ns"] == release_at
    assert "example 1.0" in rows[3]["exposition"]
    assert rows[5]["outcome"] == rows[7]["outcome"] == "rendered"


def test_scheduler_checks_actual_start_after_attempt_flush(tmp_path, monkeypatch, controlled_scrape_schedule):
    import prometheus_client

    clock, futures = controlled_scrape_schedule
    start = 1_000_000_000
    end = start + 220_000_000
    original_write = telemetry_scrape._write

    def slow_attempt_write(stream, lock, **row):
        if row["event"] == "started":
            clock.now_ns += START_JITTER_NS + 30_000_000
        original_write(stream, lock, **row)

    def sleep_until(due_ns):
        if due_ns == end:
            futures[0].result(timeout=5)
        clock.now_ns = due_ns

    def unexpected_render(registry):
        pytest.fail("collection rendered after the scheduling window")

    monkeypatch.setattr(prometheus_client, "generate_latest", unexpected_render)
    monkeypatch.setattr(telemetry_scrape, "_write", slow_attempt_write)
    monkeypatch.setattr(telemetry_scrape, "_sleep_until", sleep_until)
    output = tmp_path / "scrapes.jsonl"
    telemetry_scrape.collect_on_schedule(prometheus_client.CollectorRegistry(), output, origin_ns=start, end_ns=end)
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert rows[0]["event"] == "started"
    assert rows[1]["reason"] == "start_record_delayed"
    assert rows[1]["observed_ns"] - start > START_JITTER_NS
    with pytest.raises(ValueError, match="Missing, late, or invalid"):
        validate_schedule(rows, role="coordinator", origin_ns=start, end_ns=end)


@pytest.mark.parametrize(("ignore_environment", "no_user_site"), [(0, 0), (1, 0), (0, 1)])
def test_runtime_inventory_requires_python_import_isolation(monkeypatch, ignore_environment, no_user_site):
    flags = argparse.Namespace(ignore_environment=ignore_environment, no_user_site=no_user_site)
    monkeypatch.setattr(telemetry_prepare, "sys", argparse.Namespace(flags=flags))
    with pytest.raises(ValueError, match="python -E -s"):
        telemetry_prepare.runtime_inventory({})


@pytest.mark.parametrize("profile", ["standalone", "shared"])
def test_application_checks_calibration_runtime_before_launch(tmp_path, monkeypatch, profile):
    provenance = {"workloads_path": "/calibration/workloads.json", "rates_path": "/calibration/rates.json"}
    monkeypatch.setattr(telemetry_play, "_application_role", lambda plan: {})
    monkeypatch.setattr(telemetry_play, "match_runtime", lambda plan, role: {})

    def require_calibration(workloads, rates, **kwargs):
        assert workloads == Path(provenance["workloads_path"])
        assert rates == Path(provenance["rates_path"])
        assert kwargs == {"profile": "primary", "deployment": "native", "envelope": "primary",
                          "multiplier": .7, "smoke": False}
        raise ValueError("rate runtime environment mismatch")

    monkeypatch.setattr(inputs, "load", require_calibration)
    args = argparse.Namespace(profile=profile, output=tmp_path / "app")
    with pytest.raises(ValueError, match="rate runtime environment mismatch"):
        telemetry_play.serve(args, {"calibration": provenance, "deployment": "native"}, {}, tmp_path)
    assert not args.output.exists()


@pytest.fixture
def controlled_traffic_clock(monkeypatch):
    clock = SimpleNamespace(now=0.0)
    loop = SimpleNamespace(time=lambda: clock.now)

    class ClockedAsyncio:
        def get_running_loop(self):
            return loop

        async def sleep(self, delay):
            clock.now += delay
            await asyncio.sleep(0)

        def timeout_at(self, when):
            return asyncio.timeout(when - clock.now)

        def __getattr__(self, name):
            return getattr(asyncio, name)

    monkeypatch.setattr(run, "asyncio", ClockedAsyncio())
    monkeypatch.setattr(run, "time", SimpleNamespace(monotonic_ns=lambda: int(clock.now * 1_000_000_000)))
    return clock


@pytest.mark.asyncio
async def test_standalone_late_start_is_unsent_and_index_stays_valid(tmp_path, monkeypatch, controlled_traffic_clock):
    clock = controlled_traffic_clock
    client_class = httpx.AsyncClient

    async def unexpected_send(request):
        pytest.fail("request sent after measurement cutoff")

    @asynccontextmanager
    async def client(**kwargs):
        async with client_class(**kwargs, transport=httpx.MockTransport(unexpected_send)) as http_client:
            clock.now = 3.0
            yield http_client

    monkeypatch.setattr(run.httpx, "AsyncClient", client)
    arrival = run.Arrival("measurelight-0", "measure", "light", .5, 0, None, None)
    async with asyncio.timeout(5):
        report = await run.run_traffic("http://127.0.0.1:31337", [arrival], 1, tmp_path, None, 0, 1,
                                      origin_ns=1_000_000_000)
    calibrate.hash_evidence(tmp_path)
    row = json.loads((tmp_path / "requests.jsonl").read_text())
    assert row["actual_send_monotonic"] is None
    assert row["planned_monotonic"] < report["measurement_end"] < row["terminal_monotonic"]
    assert row["error"] == "schedule_window_elapsed"
    assert report["invalid_reasons"] == ["schedule_window_elapsed"]
    assert "requests.jsonl" in inputs.verify_index(tmp_path)


@pytest.mark.asyncio
async def test_standalone_cutoff_inside_request_task_and_inflight_drain(tmp_path, monkeypatch, controlled_traffic_clock):
    clock = controlled_traffic_clock
    client_class = httpx.AsyncClient
    origin = 1.0
    request_sent = asyncio.Event()
    cutoff_reached = asyncio.Event()
    advance = run.asyncio.sleep

    async def sleep(delay):
        if clock.now == origin:
            await request_sent.wait()
            await advance(delay)
            cutoff_reached.set()
        else:
            await advance(delay)

    async def request_handler(request):
        assert not request_sent.is_set(), "another request reached the mock transport"
        request_sent.set()
        await cutoff_reached.wait()
        clock.now += 1.0
        return httpx.Response(200, json={"status": "ok"})

    def client(**kwargs):
        return client_class(**kwargs, transport=httpx.MockTransport(request_handler))

    monkeypatch.setattr(run.asyncio, "sleep", sleep)
    monkeypatch.setattr(run.httpx, "AsyncClient", client)
    arrival = run.Arrival("measurelight-0", "measure", "light", 0, 0, None, None)
    url = "http://127.0.0.1:31337"
    async with asyncio.timeout(5):
        report = await run.run_traffic(url, [arrival], 1, tmp_path, None, 0, 1,
                                      origin_ns=int(origin * 1_000_000_000))
    row = json.loads((tmp_path / "requests.jsonl").read_text())
    assert row["actual_send_monotonic"] < report["measurement_end"] < row["terminal_monotonic"]
    assert row["outcome"] == "correct_success" and report["invalid_reasons"] == []
    async with client(base_url=url) as mock_client:
        now = clock.now
        unsent = await run.request_one(mock_client, arrival, now, cutoff=now)
    assert unsent["actual_send_monotonic"] is None and unsent["error"] == "schedule_window_elapsed"


@pytest.mark.asyncio
async def test_readiness_binds_arm_and_bounds_body(monkeypatch):
    client_class = httpx.AsyncClient
    plan = {"git_head": "head", "deployment": "native"}
    pair = {"pair": 1, "shared_trace_sha256": "trace"}
    origin = time.monotonic_ns() + 3_000_000_000
    window = (origin, origin + 10_000_000_000)
    kwargs = {"profile": "shared", "variant": "enabled", "window": window}
    actual = telemetry_play._ready(plan, pair, project="project-a", **kwargs)
    body = json.dumps(actual).encode()

    async def handle(request):
        assert request.url.path == telemetry_play.READY_ROUTE
        return httpx.Response(200, stream=httpx.ByteStream(body))

    def client(**kwargs):
        return client_class(**kwargs, transport=httpx.MockTransport(handle))

    monkeypatch.setattr(telemetry_play.httpx, "AsyncClient", client)
    endpoints = {"project-a": "http://127.0.0.1:31337"}
    assert await telemetry_play._verify_ready(endpoints, plan, pair, **kwargs) == {"project-a": actual}
    for key, invalid in (("pair", 2), ("variant", "disabled"), ("project", "project-b"), ("profile", "standalone"),
                         ("window_ns", list(reversed(window))), ("trace_sha256", "different")):
        body = json.dumps(actual | {key: invalid}).encode()
        with pytest.raises(ValueError, match="does not match"):
            await telemetry_play._verify_ready(endpoints, plan, pair, **kwargs)
    body = b"x" * (telemetry_play.shared_load.MAX_RESPONSE_BYTES + 1)
    with pytest.raises(ValueError, match="oversized"):
        await telemetry_play._verify_ready(endpoints, plan, pair, **kwargs)


def test_comparison_admission_reconciles_successful_tails_and_health():
    trace = [run.Arrival(f"{phase}{kind}-{i}", phase, kind, start + i / 10, 0, None, None,
                         "primary" if kind == "compute" else None)
             for phase, start, count in (("measure", 60, 1000), ("warmup", 0, 20))
             for kind in ("compute", "light") for i in range(count)]
    rows = [{**run.arrival_record(arrival), "planned_monotonic": 100 + arrival.offset,
             "actual_send_monotonic": 100 + arrival.offset, "terminal_monotonic": 100 + arrival.offset + .010,
             "status": 200, "outcome": "correct_success"} for arrival in trace]
    driver = {"invalid_reasons": [], "safety_credit_unresolved_at_client_end": 0,
              "origin_monotonic": 100, "measurement_start": 160, "measurement_end": 340}
    kwargs = dict(driver=driver, profile="standalone", variant="disabled", window_ns=(10**11, 340 * 10**9),
                  warmup_seconds=60, scrapes={}, process_set_cpu_seconds=20, process_set_peak_bytes=300,
                  safety_verified=True, drain_verified=True, process_set_verified=True)
    rows[0] |= {"status": 503, "outcome": "overload_rejection"}
    result = reconcile_trial(trace, rows, **kwargs)
    assert result.compute_p95_ms == pytest.approx(10)
    assert (result.offered_compute, result.correct_compute, result.correct_light) == (1000, 999, 1000)
    assert (result.profile, result.variant) == ("standalone", "disabled")
    expected_trace = matrix.json_bytes([run.arrival_record(arrival) for arrival in trace])
    assert result.trace_sha256 == hashlib.sha256(expected_trace).hexdigest()
    warmup_late = rows[:]
    warmup_late[2000] = warmup_late[2000] | {"actual_send_monotonic": 100.02, "terminal_monotonic": 100.03}
    with pytest.raises(ValueError, match="missed more than one percent"):
        reconcile_trial(trace, warmup_late, **kwargs)
    warmup_overload = rows[:]
    warmup_overload[2000] = warmup_overload[2000] | {"status": 503, "outcome": "overload_rejection"}
    with pytest.raises(ValueError, match="Unhealthy or missing warm-up"):
        reconcile_trial(trace, warmup_overload, **kwargs)
    with pytest.raises(ValueError, match="Unhealthy or missing warm-up"):
        reconcile_trial(trace[:2000], rows[:2000], **kwargs)
    with pytest.raises(ValueError, match="fewer than 1000"):
        reconcile_trial(trace[1:], rows[1:], **kwargs)
    with pytest.raises(ValueError, match="Safety, drain"):
        reconcile_trial(trace, rows, **(kwargs | {"drain_verified": False}))
    with pytest.raises(ValueError, match="registry evidence"):
        reconcile_trial(trace, rows, **(kwargs | {"variant": "enabled"}))
    rows[1]["status"] = 500
    with pytest.raises(ValueError, match="Invalid successful"):
        reconcile_trial(trace, rows, **kwargs)
