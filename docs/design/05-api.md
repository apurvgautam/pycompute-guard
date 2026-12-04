# 05 — Public Python API, CLI and package structure

**Status:** Phase 0 candidate (2026-12-04), baseline `3217b0a`. Covers P0-05 / deliverables 14, 15, 16. The signatures and examples are proposed contracts, not implemented code. D-02/D-03 approval is required before Phase 1. See [ecosystem](01-ecosystem.md), [resources](02-resources.md) and [execution](03-execution.md) for accepted design constraints; shared coordination remains independently reviewed.

## 1. Public surface (v0.1.0 proposal)

Use the provisional distribution and executable name `pycompute-guard` and import namespace `pycompute_guard`. The primary operation should read like an ordinary function invocation, except that it is awaited and runs a trusted synchronous callable in a dedicated process pool. No global singleton, ambient environment-based configuration, decorator magic, implicit endpoint classification, or pool created at import.

The following is a signature sketch; `P` is a `ParamSpec`, `R` a `TypeVar`. Configuration, options and diagnostic value objects are frozen, keyword-only dataclasses; returned diagnostic collections are immutable snapshots. The documented symbols are exported from the root package unless specifically placed in an optional submodule.

```python
from typing import Callable, Literal, ParamSpec, TypeVar

P = ParamSpec("P")
R = TypeVar("R")

class GuardConfig:
    max_workers: int | None = None
    max_queue: int | None = None
    queue_timeout: float | None = 1.0
    response_timeout: float | None = None

class RunOptions:
    queue_timeout: float | None | Literal["default"] = "default"
    response_timeout: float | None | Literal["default"] = "default"

GuardState = Literal["new", "starting", "ready", "closing", "closed", "failed"]

class ComputeGuard:
    def __init__(self, config: GuardConfig | None = None) -> None: ...
    @property
    def config(self) -> GuardConfig: ...
    @property
    def state(self) -> GuardState: ...
    @property
    def resources(self) -> ResourceReport | None: ...
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def __aenter__(self) -> "ComputeGuard": ...
    async def __aexit__(self, exc_type, exc, tb) -> None: ...
    async def run(self, fn: Callable[P, R], /,
                  *args: P.args, **kwargs: P.kwargs) -> R: ...
    async def run_with(self, options: RunOptions, fn: Callable[P, R], /,
                       *args: P.args, **kwargs: P.kwargs) -> R: ...

def inspect_resources(config: GuardConfig | None = None) -> ResourceReport: ...
```

`run_with` uses separate positional-only options rather than stealing user-function keywords (e.g. a callable's own `response_timeout` or `fn`). `run` uses config defaults; `"default"` inherits the configured duration, whereas explicit `None` disables that deadline for the call. Options never change slot or queue bounds. Static inference preserves the callable's argument and result types; runtime validation still rejects unsupported async/generator/non-importable callables. There is no public executor, future, permit, submission ID lookup, batch API, or direct `acquire/release` primitive in MVP. Applications await a value, not an executor future.

The guard is local to its owning process and asyncio loop; once started, all stateful methods and properties are owner-context operations. Construction validates pure configuration without resource discovery or running threads. `start()` validates the effective budget in the actual launch context, binds the loop and initializes the guard; returns only when READY. READY does not imply all child workers are warm. `async with` calls start/close and returns the guard; context exit never suppresses application exceptions. Startup failure unwinds owned resources or leaves the instance failed if retirement cannot be confirmed. No restarting the same instance; double/concurrent start or cross-loop/process use raises a lifecycle error. Duplicate close joins one teardown. Closing an unused NEW guard makes it CLOSED without creating resources. Admission outside READY fails explicitly. A successful close proves retirement, not just completion of waiting callers; a failed or uncertain close does not report CLOSED. See [03](03-execution.md) for precise lifecycle and retirement requirements.

## 2. Configuration, defaults and resource inspection

All counts are tasks, not CPU cores or bytes. Automatic selection and overrides can be mixed independently; there is no separate ambiguous "auto mode" boolean.

| Field | Values and units | Default and meaning |
| --- | --- | --- |
| `max_workers` | genuine integer 1–1024 (1–61 on Windows), or None | None: automatic S, also the process-pool worker ceiling and number of outstanding slot reservations. |
| `max_queue` | genuine integer 0–65536, or None | None: 2 × selected S; excludes active/dispatching/uncertain slots. Zero means reject rather than wait when no immediate reservation is available. |
| `queue_timeout` | finite representable nonnegative real seconds (int/float, not bool), or None | 1.0 seconds proposed; maximum wait for a slot reservation. Zero allows immediate reservation only. None allows indefinite queue wait, still bounded by Q and any response deadline. |
| `response_timeout` | same units and validation | None proposed; no default response deadline because workloads vary. Explicit finite duration recommended for request budgets; this is not an execution kill timer. |

Reject booleans, floats and numeric strings for counts; reject invalid duration types, NaN, infinity and negative durations. For durations, convert accepted int/float values to a finite float with overflow handled as ConfigurationError (including arbitrarily large Python integers); never treat overflow as unlimited. At admission, using the ownership clock, require a finite representable absolute monotonic deadline for each finite duration: reject a nonfinite sum, overflow or positive duration that cannot advance the clock representation (deadline <= now). Zero intentionally equals now. If the timer backend cannot schedule a valid far-future absolute deadline in one step, use bounded rechecks against the original deadline (no truncation or overflow in OS wait conversion). Validate both resolved durations before committing any queue entry or reservation; failure is ConfigurationError, no submission or retained entry. None alone denotes unlimited. Apply equivalent checks to CLI-parsed values and startup defaults; the admission check is repeated because clock magnitude changes. No silent clamping or conversion to infinity. Reject rather than silently clamp manual values above platform caps or the credible effective upper bound `max(1, floor(E))` from [02](02-resources.md). Under incomplete discovery, a validated manual worker value is the operator's assertion and carries a warning even if it fits observed bounds. Counts and resource values are never edited to hide that uncertainty. Automatic count is `max(1, floor(E)-1)` for complete credible E, then capped for platform; incomplete discovery uses one worker. Derive Q after capping S. Reject known zero effective memory or unsupported/zero budget as specified in [02]. Memory is diagnostic only; no memory budget or per-task RAM option until Phase 3. Resources and S/Q are startup snapshots, not dynamic promises; changing them requires a new guard after confirmed closure. No unrestricted override, CPU affinity modification, Docker daemon access, or hard OS limit enforcement.

Inspection provides the same policy calculation and diagnostic vocabulary used at startup, without starting a pool. An inspect call examines the current calling context; it is not a query of a live guard, and does not certify the eventual worker-launch context. Guard startup specifically probes the actual launcher and verifies worker context under [02]; mismatches must not silently widen limits. `guard.resources` is None until a report has been obtained, then the last startup/worker-verification report (including warnings; retained after closure), not a live monitor. Report provenance distinguishes caller-scoped inspection, actual launcher discovery, and verified/partially verified worker context, and snapshot time. A lazy-spawn startup report can have pending worker verification; verify each initial/replacement worker before user dispatch, refresh the immutable report on verification events (not periodic monitoring), and fail closed on unresolved known mismatch. A previously obtained report remains a historical snapshot. Never publish launcher-specific values as worker limits if launch context cannot be established; preserve them as scoped observations, use the one-slot fallback with explicit uncertainty where allowed by [02], or reject where [02] requires it. CPU placement/bandwidth scope and memory resource-domain scope are separate, including threaded v2 and distinct v1 memory memberships.

Proposed typed read-only report (documentation-level fields; nested observations are records, not arbitrary Python objects):

| Record / field | Type and semantics |
| --- | --- |
| `ResourceReport.platform`, `observed_at`, `context` | str (OS/architecture), UTC datetime, Literal["inspection", "startup"] |
| `launcher_verification`, `worker_verification` | Literal["not_checked", "pending", "verified", "partial", "unknown", "mismatch"]; inspection is not_checked; startup may be pending; verified means checked at snapshot, not continuous enforcement |
| `cpu.placement_scope`, `cpu.bandwidth_scope`, `memory.scope` | Scope enum (below); distinguish which subject/domain supplies each effective value, not one inferred process-wide scope |
| `worker_context` | WorkerContext record: `launcher_reasons`, `worker_reasons` (tuple[str, ...] of stable codes), `initial_checked`, `replacement_checked` (nonnegative int counts), and `scheduling_applicability` (Literal["fair_verified", "inapplicable", "unknown", "not_checked"]); no raw PID, cgroup path, membership or affinity identifiers |
| `cpu.host_logical_count`, `cpu.allowed_count` | int or None; counts from credible OS/affinity evidence |
| `cpu.quota_ceiling`, `cpu.effective_ceiling` | float or None; CPU-equivalents, not integer cores. Use exact ratios internally before rounding policy; exposed float is diagnostic. |
| `cpu.complete`, `memory.complete` | bool, independent confidence/coverage flags; finite visible ceilings under incomplete discovery are only known upper bounds |
| `memory.host_total_bytes`, `memory.limit_bytes`, `memory.effective_bytes`, `memory.usage_bytes`, `memory.headroom_bytes` | int or None, bytes; usage/headroom observations are scoped estimates, not admission capacity |
| `observations` | tuple[Observation, ...]: stable `id: str`, resource `key: str`, `source: str` (allowlisted source family), `status` (Literal["known", "unlimited", "unknown", "invalid", "inapplicable"]), `value: int \| float \| None`, typed `scope: Scope`, `reason: str` stable code, `cgroup: CgroupProvenance \| None` |
| `CgroupProvenance` | `version: Literal["v1", "v2"]`, `controller: Literal["cpu", "cpuset", "memory"]`, `hierarchy: Literal["v1_controller", "v2_unified"]`, `topology: Literal["domain", "threaded", "domain_threaded", "unknown", "not_applicable"]`, `level: Literal["leaf", "ancestor", "unknown"]`, `depth: int \| None`, `ancestry_complete: bool`. Depth 0 means selected controller leaf (selected memory domain for memory), 1 its visible parent etc.; unknown when membership/domain cannot be resolved; visible root is not proof of global root. No raw mount or cgroup paths. |
| `cpu.limiting_factors`, `memory.limiting_factors` | tuple[str, ...] of Observation IDs identifying the verified source(s) actually determining the reported effective ceiling (all tied constraints; empty if unknown). Include effective cpuset/affinity/OS count and finite applicable quota or memory cap as appropriate; never cite excluded/inapplicable settings as limiting. |
| `budget` | BudgetReport or None (None on diagnostic-only partial error, never a selected budget); resolved `max_workers: int`, `max_queue: int`, independent origin (`auto`/`manual`) for each, reasons including fallback or platform cap, configured queue/response durations |
| `warnings` | tuple of structured warning codes and sanitized human descriptions |

Scope is a typed Literal["guest_or_host", "caller_thread", "launcher_thread", "worker", "process", "visible_controller_ancestry", "memory_domain", "unknown"], used consistently by observation records and effective fields. Source/probe reasons supplement scope (e.g. hidden ancestry, partial Windows mask, unknown memory domain, sched_ext inapplicability); explicitly retain unverified controller settings as observations, never as effective/manual worker ceilings. Observation IDs are report-local deterministic discriminators derived only from allowlisted key/source/scope plus cgroup version/controller/hierarchy/level/depth (or non-cgroup marker) and, when multiple sanitized observations share that tuple, a nonnegative ordinal assigned after sorting by sanitized status/value/reason/topology/coverage. E.g. `cpu.quota_ceiling:cgroup:visible_controller_ancestry:v2:cpu:v2_unified:ancestor:1:0`; leaf and each walked ancestor have distinct IDs even for identical values. Exact duplicates may be deduplicated; never hash raw paths, use PID, or depend on filesystem enumeration order. Sort observations lexically by key/source/scope/version/controller/hierarchy, then by numerical depth (unknown last), then level and ordinal; non-cgroup entries use the fixed none marker. Sort limiting-factor IDs by observation order. When multiple hierarchy views/controllers are ambiguous retain their sanitized observations with unknown/incomplete scope, and do not use unverified bounds in the policy. Human output identifies hierarchy/controller, leaf/ancestor/depth and which observations limit each ceiling, including ties, without emitting raw topology names. Scope and verification are independent of completeness: a checked worker can still have hidden ancestor controls. A None ceiling alone never says "unlimited": observations distinguish a valid unlimited readback from unknown, malformed, invisible ancestry or inapplicable enforcement. For an invalid configuration, `inspect_resources` raises a configuration error; where possible that error carries a sanitized partial observation report without a selected budget (no fake valid budget). Public `ConfigurationError.report: ResourceReport | None` and `UnavailableError.report: ResourceReport | None` are read-only attributes (None when no safe report is available); use the same shape for budget-related startup failure and launch/worker mismatch. Partial report fields whose observations have not been obtained are None or unknown/not_checked, and budget is None; retain available verified observations. An invalid per-call option has report=None. Discovery incompleteness alone is a reportable conservative fallback, not an inspection error. Python exposes typed snapshots; the CLI serializes these to the schema below. Keep raw cgroup paths and untrusted file text internal.

## 3. Standalone usage

Proposed example `examples/standalone.py` (run as a script, not via an interactive console):

```python
import asyncio
from pycompute_guard import ComputeGuard, GuardConfig, RunOptions
from pycompute_guard import OverloadedError, QueueTimeoutError, ResponseTimeoutError

def sum_squares(n: int, *, offset: int = 0) -> int:
    return sum((i + offset) ** 2 for i in range(n))

async def main() -> None:
    config = GuardConfig(max_queue=2, response_timeout=5.0)
    async with ComputeGuard(config) as guard:  # worker count is auto
        try:
            result: int = await guard.run(sum_squares, 10_000, offset=1)
            print(result)
            print(await guard.run_with(
                RunOptions(queue_timeout=0, response_timeout=None),
                sum_squares, 1_000,
            ))
        except (OverloadedError, QueueTimeoutError):
            print("No capacity within the queue budget")
        except ResponseTimeoutError:
            print("Stopped waiting; computation may still finish")

if __name__ == "__main__":
    asyncio.run(main())
```

A manual configuration example for an externally allocated budget with at least two CPU-equivalents is `GuardConfig(max_workers=2, max_queue=0)`. Inspect before deploying, then let startup revalidate. Two processes using this config each have two slots, not a shared two-slot budget. The main guard protects spawn imports on every platform; functions also may live in a separate importable module. Function, arguments, return value and reported exceptions must meet the [pickle contract](03-execution.md#5-executor-decision-d-02). Do not pass request objects, DB connections, sockets, locks, coroutine/generator functions, lambdas or closures. Children do not inherit usable application context; do not invoke the guard from child tasks. Caller must not mutate input objects while queued/dispatching, and must bound payload sizes. For independent parallel calls create asyncio tasks at the application layer with its own bounded producer; a bounded guard does not bound an arbitrary number of application coroutines created before admission.

## 4. Error taxonomy and deadlines

All guard-generated exceptions derive from `ComputeGuardError(Exception)`. Public error objects expose a stable string `code` and a sanitized message; distinguish caller errors from worker-origin errors. No raw user args, exception representation, traceback or pickled payload in default logging/HTTP/CLI. For controlled application handling, `WorkerError.original_exception: Exception | None` can retain a safely transported ordinary local exception when available, and expose it only to the Python caller; never propagate a remote BaseException as scheduler control flow. There is no guarantee that an original exception is pickleable. Preserve category even if its details cannot be transported. Backend uncertainty takes precedence where classification cannot prove completion. No automatic retries.

| Root-exported type | Stable code | When thrown / default HTTP mapping (adapter) |
| --- | --- | --- |
| `ConfigurationError` | `invalid_configuration` | Invalid config/options/budget; 500 if misconfigured in handler, startup otherwise fails. |
| `LifecycleError` | `invalid_lifecycle` | Invalid ownership or start operation; 500. |
| `UnavailableError` | `unavailable` | Guard not ready, closing, failed, queued work aborted at close/pool failure; 503. |
| `OverloadedError` | `overloaded` | No slot and no queue entry available; 503. |
| `QueueTimeoutError` | `queue_timeout` | Accepted call exceeded queue deadline before reservation; 503. |
| `ResponseTimeoutError` | `response_timeout` | Accepted call exceeded response deadline; 503. May have executed. |
| `InvalidCallableError` | `invalid_callable` | Detectably unsupported callable before admission; 500. |
| `SubmissionError` | `submission_failed` | Definitive non-acceptance by backend; 500. Ambiguous submit fails pool and reports unavailable. |
| `SerializationError` | `serialization_failed` | Identifiable argument/result transport failure with verified retirement; 500. Expose stage (argument/result/exception/unknown), not data. A result transport failure may follow side effects. |
| `WorkerError` | `worker_error` | Ordinary user failure with completion evidence (or classified remote BaseException); 500. User-raised TimeoutError, CancelledError, BrokenProcessPool or even a ComputeGuardError is wrapped, not interpreted as a guard signal. |
| `ShutdownError` | `shutdown_failed` | Teardown failed or cannot prove retirement on return; CLOSED is not claimed; 500 if surfaced during request. |

Timeout classes are guard-specific (not aliases of built-in TimeoutError); callers can catch them separately. External asyncio.CancelledError is propagated unchanged after scheduler abandonment; it is not a ComputeGuardError. Broken pool/uncertain work closes admissions and reports UnavailableError to callers; a later close can prove retirement or raise/stall, never silently replace capacity. Startup failures use configuration/unavailable categories as applicable. Programmer misuse and overload are distinguished even if both would fail a call; validate options/callable first without serializing or accepting payloads, then test READY/capacity.

Queue and response duration clocks start at accepted admission (monotonic), not HTTP arrival or a worker's actual start. Queue deadline ends at slot reservation; response includes queue, dispatch, serialization and scheduler delivery. Exact expiry is now >= deadline; earliest elapsed deadline wins in queue, ties favor queue timeout. Queue timeout zero allows immediate reservation; if waiting would be necessary but queue capacity exists, immediately return QueueTimeoutError without retaining work; a full/unready rejection wins before deadlines. Response timeout zero fails before dispatch for an otherwise accepted call (same admission precedence), and delayed timers cannot allow expired promotions/result delivery. These do not include application parsing or network-response time. See [03 §4](03-execution.md#4-timeouts-cancellation-and-disconnect).

Cancellation, response expiry, or HTTP disconnect remove a queued entry when scheduler abandonment linearizes. A reservation already dispatched is withdrawn only with proof of pre-handoff withdrawal; otherwise its slot survives until backend retirement. Neither awaiting with `asyncio.wait_for` nor cancelling a caller releases submitted work; a timed-out non-idempotent job might still produce side effects. The guard owns backend completion independently of its callers; no late delivery, retry, submitted-future cancellation or per-call kill. Close aborts queue and drains accepted backend work; it can wait indefinitely. A cancelled explicit close waiter can re-await close; context/lifespan exit must wait for teardown despite cancellation before allowing its loop to disappear. No hard shutdown grace parameter in MVP; external supervision must verify old workers are dead before replacing an uncertain budget.

## 5. Optional FastAPI adapter

Install using `pip install "pycompute-guard[fastapi]"`; install Uvicorn separately to run examples. Use an explicit optional submodule `pycompute_guard.fastapi` exporting:

```python
class FastAPIAdapter:
    def __init__(self, guard: ComputeGuard, *,
                 retry_after_seconds: int | None = None) -> None: ...
    async def run(self, fn: Callable[P, R], /,
                  *args: P.args, **kwargs: P.kwargs) -> R: ...
    async def run_with(self, options: RunOptions, fn: Callable[P, R], /,
                       *args: P.args, **kwargs: P.kwargs) -> R: ...
    async def run_after_body(self, request: Request, fn: Callable[P, R], /,
                             *args: P.args, **kwargs: P.kwargs) -> R: ...
    async def run_after_body_with(self, request: Request, options: RunOptions,
                                  fn: Callable[P, R], /,
                                  *args: P.args, **kwargs: P.kwargs) -> R: ...
```

The adapter owns no guard lifecycle, binds no global app state and installs no middleware or startup hooks. Its `run*` methods return the same typed value and explicitly translate ComputeGuardError to FastAPI HTTPException. Their plain variants delegate without reading ASGI receive. The `after_body` variants assert the caller consumed the full request (including final message even for empty bodies) and transferred exclusive receive ownership for the guarded wait. Use these only for regular non-streaming HTTP routes. If application cannot grant this contract, use plain run. A receive watcher does not buffer body or steal messages; unexpected body data is explicit adapter misuse (500 while connected, watcher stops and cleans up, scheduling abandonment as needed). No proactive WebSocket/upload/streaming-response disconnect guarantee. On actual disconnect, cancel and join caller wait/watcher without cancelling scheduler tracking; propagate cancellation/connection closure, no invented HTTP 499. Receipt and scheduler abandonment are separate events, so promotion could already have happened. See [03 §7](03-execution.md#7-fastapiasgi-lifecycle-and-http-mapping).

Default HTTP error shape is standard FastAPI HTTPException rendering:
`{"detail":{"code":"overloaded","message":"Compute capacity unavailable"}}`.
Map as above; stable codes, generic bounded text (including for internal failures). Use 503 for queue deadline and response deadline, not 408 or gateway 504. `retry_after_seconds` is None or a positive genuine integer seconds (propose cap 86400); omit by default. If operator has evidence for an overload recovery interval, set the configured decimal Retry-After header only for overload and queue-timeout outcomes. Do not attach it to response timeout, generic unavailability, uncertain pool failure or internal errors, and do not imply retrying is safe. For custom domain-error mapping, application can call core directly and catch WorkerError, then explicitly translate its own known domain exceptions; adapter never serializes them. A custom FastAPI error handler may change the wire shape; the default shape is the supported adapter contract.

Example `examples/fastapi_app.py`:

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from pydantic import BaseModel, Field
from pycompute_guard import ComputeGuard, GuardConfig
from pycompute_guard.fastapi import FastAPIAdapter

class Input(BaseModel):
    n: int = Field(ge=0, le=2_000_000)

def sum_squares(n: int) -> int:
    return sum(i * i for i in range(n))

@asynccontextmanager
async def existing_resources(app: FastAPI):
    app.state.service_name = "example"
    try:
        yield
    finally:
        del app.state.service_name

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with existing_resources(app):
        async with ComputeGuard(GuardConfig(
            max_queue=2, queue_timeout=0.25, response_timeout=3.0,
        )) as guard:
            app.state.compute = FastAPIAdapter(guard)
            try:
                yield
            finally:
                del app.state.compute

app = FastAPI(lifespan=lifespan)

@app.post("/compute")
async def compute(payload: Input, request: Request):
    # FastAPI has parsed the complete JSON body before this handler.
    # No other consumer may read receive while the guarded wait is active.
    adapter: FastAPIAdapter = request.app.state.compute
    result = await adapter.run_after_body(request, sum_squares, payload.n)
    return {"result": result}

@app.get("/health")
async def health():
    return {"status": "ok"}
```

Run from the repository root with `python -m uvicorn examples.fastapi_app:app --workers 1`; this example uses Pydantic as a FastAPI app dependency, not a core requirement. Send `POST /compute` JSON `{"n":1000}` (expected result 332833500); use an application/server payload-size limit as well as field validation. No route starts a new guard. Existing lifespan state/yield mappings must be preserved; nest contexts or AsyncExitStack in acquisition order and close in reverse, placing dependent contexts inside the guard. If existing resources depend on guard, reverse the nesting shown. Partial startup unwinds; legacy startup/shutdown hooks must migrate or explicitly own start/close (FastAPI does not run old hooks alongside a new lifespan). Mounted subapps are not assumed to start their own lifecycle. No automatic multi-worker support or worker-sharing claim (see [02](02-resources.md)).

## 6. CLI

Executable `pycompute-guard` and `python -m pycompute_guard` enter the same stdlib argparse implementation. Phase 1 ships `inspect` plus `--help` and `--version` only. Unknown/reserved commands are usage errors, not silent no-ops.

```sh
pycompute-guard inspect
pycompute-guard inspect --json
pycompute-guard inspect --max-workers 2 --max-queue 0 --json
python -m pycompute_guard inspect
```

Optional inspect overrides `--max-workers N`, `--max-queue N`, `--queue-timeout SECONDS|none`, `--response-timeout SECONDS|none` map to the same validation as Python. Omitted flags use GuardConfig defaults; explicitly specifying `none` disables the respective timeout; counts use plain unsigned decimal integers (no sign, float, exponent, bool or whitespace within the value). Durations accept unsigned ASCII decimal or decimal scientific notation (optional exponent sign), or exact lowercase `none`; reject overflow, nonfinite values and other formats. Determine exact textual zero before binary float conversion by checking whether every significand digit (excluding decimal point and exponent) is zero; genuine zero such as `0e-999` is accepted as zero. Reject a positive textual duration that converts to binary float zero (e.g. `1e-999`): it must not accidentally select immediate/no-wait semantics. Reject overflow such as `1e999`, and apply the monotonic deadline representability check to nonzero parsed durations. Parse bounded-length tokens (e.g. max 128 characters per value) before int/float conversion, with sanitized semantic error on invalid data. No separate config file/environment precedence in Phase 1. Inspection reads the current execution environment only, never starts workers, modifies OS limits, discovers other apps, queries Docker, or needs network. For an app-in-container report, run in its container with equivalent context; CLI cannot guarantee identical launch-thread context. Human output names sources, units, confidence, selected vs detected values, independent override origins and reasons; explicitly label memory diagnostic, single-process scope and current snapshot.

**Versioned machine output (schema_version 1 proposal):** one JSON object followed by newline to stdout, no ANSI or progress. Successful output includes schema_version, tool_version, status, observed_at (ISO 8601 UTC), platform, context, launcher_verification, worker_verification, worker_context, cpu, memory, observations, budget, warnings, error (null); counts, scope, verification, cgroup provenance, observation IDs and limiting-factor references use the same field types as Python. Numeric values remain numeric (bytes integers, CPU-equivalents nonnegative floats, seconds finite numbers); unknown values are null; no Infinity/NaN, no locale-dependent strings. Stable keys and enums; consumers ignore additive optional fields within v1, breaking renames/meaning changes require version increment. Array ordering uses the deterministic typed observation/discriminator ordering above, not meaningful priority. Cgroup provenance is null for non-cgroup sources; every limiting-factor reference resolves to a unique observation in the same report. Diagnostics reveal no raw paths, command lines, environment, arguments, auth or request payloads. Warnings are emitted within JSON; stdout stays parseable. Example illustrative incomplete native inspection, not measured data:

```json
{
  "schema_version": 1,
  "tool_version": "0.1.0",
  "status": "ok",
  "observed_at": "2026-12-04T09:00:00Z",
  "platform": "darwin-arm64",
  "context": "inspection",
  "launcher_verification": "not_checked",
  "worker_verification": "not_checked",
  "worker_context": {
    "launcher_reasons": [], "worker_reasons": [],
    "initial_checked": 0, "replacement_checked": 0,
    "scheduling_applicability": "not_checked"
  },
  "cpu": {
    "placement_scope": "unknown", "bandwidth_scope": "unknown",
    "host_logical_count": 8, "allowed_count": null,
    "quota_ceiling": null, "effective_ceiling": 8.0, "complete": false,
    "limiting_factors": ["cpu.host_logical_count:os:guest_or_host:none:0"]
  },
  "memory": {
    "scope": "guest_or_host",
    "host_total_bytes": 17179869184, "limit_bytes": null,
    "effective_bytes": 17179869184, "usage_bytes": null,
    "headroom_bytes": null, "complete": false,
    "limiting_factors": ["memory.host_total_bytes:sysctl:guest_or_host:none:0"]
  },
  "observations": [
    {"id":"cpu.host_logical_count:os:guest_or_host:none:0","cgroup":null,"key":"cpu.host_logical_count","source":"os","status":"known","value":8,"scope":"guest_or_host","reason":"os_count"},
    {"id":"cpu.quota_ceiling:native:process:none:0","cgroup":null,"key":"cpu.quota_ceiling","source":"native","status":"unknown","value":null,"scope":"process","reason":"native_limit_gap"},
    {"id":"memory.host_total_bytes:sysctl:guest_or_host:none:0","cgroup":null,"key":"memory.host_total_bytes","source":"sysctl","status":"known","value":17179869184,"scope":"guest_or_host","reason":"physical_total"},
    {"id":"memory.limit_bytes:native:process:none:0","cgroup":null,"key":"memory.limit_bytes","source":"native","status":"unknown","value":null,"scope":"process","reason":"native_limit_gap"}
  ],
  "budget": {
    "max_workers": 1, "max_queue": 2,
    "workers_origin": "auto", "queue_origin": "auto",
    "workers_reason": "incomplete_discovery", "queue_reason": "twice_workers",
    "queue_timeout": 1.0, "response_timeout": null
  },
  "warnings": [{"code":"incomplete_discovery","message":"Effective enforcement is not fully observable; using conservative defaults."}],
  "error": null
}
```

For a Linux v2 inspection with a selected CPU leaf quota of 4.0 and its visible parent quota of 1.5 (and no stricter credible placement constraint), the corresponding entries and ceiling reference would look like this excerpt from the same v1 JSON shape; parent depth identifies the limiting ancestor without disclosing the cgroup name:

```json
{
  "cpu": {
    "quota_ceiling": 1.5,
    "effective_ceiling": 1.5,
    "limiting_factors": [
      "cpu.quota_ceiling:cgroup:visible_controller_ancestry:v2:cpu:v2_unified:ancestor:1:0"
    ]
  },
  "observations": [
    {
      "id": "cpu.quota_ceiling:cgroup:visible_controller_ancestry:v2:cpu:v2_unified:leaf:0:0",
      "key": "cpu.quota_ceiling", "source": "cgroup",
      "status": "known", "value": 4.0,
      "scope": "visible_controller_ancestry", "reason": "finite_quota",
      "cgroup": {
        "version": "v2", "controller": "cpu", "hierarchy": "v2_unified",
        "topology": "domain", "level": "leaf", "depth": 0,
        "ancestry_complete": true
      }
    },
    {
      "id": "cpu.quota_ceiling:cgroup:visible_controller_ancestry:v2:cpu:v2_unified:ancestor:1:0",
      "key": "cpu.quota_ceiling", "source": "cgroup",
      "status": "known", "value": 1.5,
      "scope": "visible_controller_ancestry", "reason": "finite_quota",
      "cgroup": {
        "version": "v2", "controller": "cpu", "hierarchy": "v2_unified",
        "topology": "domain", "level": "ancestor", "depth": 1,
        "ancestry_complete": true
      }
    }
  ]
}
```

The illustration assumes independently verified ancestry coverage and fair-scheduler applicability; a visible mount root alone does not establish either.

Exit 0 = completed inspection, including conservative fallback; exit 2 = CLI syntax/invalid config or unsupported effective budget; exit 1 = unexpected diagnostic failure. Recognized `inspect --json` syntax means the parser successfully identifies exactly the inspect command and its known flags (including --json), each with the required number of raw value tokens, without unknown flags/positionals, duplicates, missing arguments or ambiguous abbreviated flags. Disable abbreviation; require strict flag cardinality. Collect values as strings, then validate separately; an explicitly supplied negative numeric token can be accepted as a raw value (or use --flag=-1), but fails semantic validation. Use `--flag=value` if a raw token would otherwise be parsed as a flag. Invalid formats, overlong tokens, overflow, out-of-range numbers and budget conflicts are semantic errors after recognition; emit one v1 JSON envelope with status "error", sanitized error object `{"code": "...", "message": "..."}`, budget null, partial diagnostics when available (otherwise null/empty/unknown), and same nonzero exit. Unexpected inspection failures use exit 1 and the same envelope with generic code/message. Parser-level failures (unknown flag/command, missing value, duplicate flag, unexpected positional), before command execution, use sanitized stderr and exit 2, no JSON guarantee. Override argparse error rendering: never echo raw argv, unrecognized tokens, invalid values, exception text, or invocation path (fixed prog); print a bounded constant usage hint and allowlisted error category only. For recognized errors, generate only constant messages or allowlisted field names/codes, including errors during conversion. Human semantic failures likewise use sanitized stderr; no raw traceback. Help/version are explicit informational invocations, not inspection JSON. Report failures honestly; no fake success based on host count when effective enforcement is unknown.

**Future, provisional only** (not registered in MVP):

| Command family | Earliest phase / boundary |
| --- | --- |
| `coordinator serve`, `coordinator status`, `coordinator projects` | Phase 2, D-04 approval of protocol, transport, operator access, configuration and restart strategy. Basic authenticated bounded/paginated status and project diagnostics, budget source, active/queued/uncertain counts and readiness/recovery guidance per [04](04-coordinator.md); no cross-project data for app credentials, implicit coordinator launch or auto exposure. |
| `config` (inspect/recommend), `doctor` | Phase 4, evaluate functionality and schema under D-06; no automatic OS mutation or budget rewrite. |
| Advanced project/metrics/status detail | Phase 4; extends Phase 2 baseline diagnostics only after approved privacy, access and overhead criteria; machine-readable versions per command. |

## 7. Minimal repository and dependencies

Proposed src layout; only documentation exists in this phase. Private modules deliberately do not define public extension interfaces.

```text
pyproject.toml                 # PEP 517 build, metadata, extras, script entry
README.md
LICENSE                        # MIT proposed; D-01 pending
IMPLEMENTATION_PLAN.md
CHECKLIST.md
docs/design/                    # phase designs, decisions and evidence links
src/pycompute_guard/
    __init__.py                 # documented public core exports only
    __main__.py                 # module CLI entry
    py.typed
    config.py                   # immutable config/options, validation
    errors.py
    resources.py                # typed report and shared budget calculation
    _platform.py                # read-only probes (split only as needed)
    guard.py                    # public lifecycle and caller bridge
    _scheduler.py               # ownership, queue, deadlines
    _executor.py                # spawn adapter, bounded lane, retirement
    fastapi.py                  # optional explicit adapter; no core import edge
    cli.py
examples/
    standalone.py
    fastapi_app.py
tests/
    unit/                       # policy/parser/scheduler/type contract
    integration/                # real spawn, lifespan, raw ASGI/client tests
    packaging/                  # clean wheel installs and CLI examples
benchmarks/                     # scripts, fixtures, raw evidence (P0-06)
.github/workflows/              # approved native/CI matrix
```

Core requires Python 3.11+, no third-party runtime dependencies, asyncio only. Proposed initial verified CPython minors/platforms per [02 §8](02-resources.md#8-proposed-support-and-verification-matrix-d-01d-03); do not claim support based on metadata alone. Stdlib process executor with explicit spawn, no global start-method changes. Use stdlib dataclasses, typing, logging, argparse, JSON and platform APIs. A PEP 517 backend such as setuptools and wheel are build dependencies only; use standard distribution metadata for CLI --version and a console script mapping to cli.main. Include py.typed in the wheel; type-check signature examples independently.

| Dependency | Packaging decision |
| --- | --- |
| FastAPI | Selectable `fastapi` extra, with tested compatible bounds. Declare Starlette/AnyIO directly only if imported directly. Root package/CLI does not import optional module; importing it without extra raises actionable ImportError with install hint, not a swallowed unrelated dependency error. |
| Uvicorn, HTTPX, pytest, pytest-asyncio, build, type checker | Examples/development/test tooling only; actual examples document installation. HTTPX is not required by core. |
| psutil, Loky/cloudpickle, AnyIO executor | Defer unless evidence justifies specific enhancement or alternative. No silent fallback to a different serializer or thread executor. |
| coordinator client, Prometheus client | Separate optional additions at Phase 2/4 if approved; no Redis, Docker SDK, remote broker or metrics service required by MVP. |

Final dependency version bounds follow the accepted matrix, minimum/latest testing and license validation described in [01](01-ecosystem.md); no untested version promises. Preserve independently installable core and extras with clean wheel evidence.

## 8. Compatibility and deferred extensions

Do not publish placeholders that look operational. Phase 2 may add a separate immutable shared configuration and opt-in construction path accepting project identity and operator-selected coordinator location; local worker/queue limits still apply. Names, transport, credentials, registration and permit API explicitly provisional pending D-04 and [coordinator review](04-coordinator.md). No default connection, unsafe fail-open, public permit handoff or coordinator-generated worker execution. Caller abandonment must not release global work authorization prematurely. Under the current [04 §5](04-coordinator.md#5-local-composition-with-03-execution) proposal, positive queue deadlines in Shared Mode remain armed from local admission through local scheduler application of the matching valid remote grant and its atomic eligibility/deadline check, not merely local claim reservation or transport receipt. A remotely waiting task consumes both a local queue entry and a local claim. A zero-wait attempt requires an immediately available local claim and lane without bypassing older eligible demand, and requests remote no-wait only. This is the only permitted attempt when Q=0 or queue timeout=0. It is also permitted when local Q is full and a new task has a free claim/lane with no older eligible waiter, even if its configured queue timeout is positive or unlimited; in that case it must not enter the local or remote waiting queue or exceed Q. Otherwise reject a new arrival at full Q. No local/remote queue fallback if denied; immediate local failure or coordinator capacity/older-demand denial maps to overload or queue-timeout as applicable. Distinguish zero-wait acquisition policy from deadline configuration. Every bounded remote no-wait acquisition has zero policy queue occupancy/duration; measure its handshake elapsed separately from accepted admission to local scheduler application of the matching valid grant, recording transport receipt separately. Only an explicitly configured queue_timeout=0 omits the positive queue deadline during that handshake; the response deadline remains active. If Q=0 or full Q forces remote no-wait while a positive queue timeout is configured, that positive deadline still applies through local grant application, despite zero policy queue duration; None means no queue deadline. Ordinary positive-duration waiting also charges the handshake against both applicable deadlines through the same owner transaction. Queue or response expiry disarms the acquisition; no dispatch from a late or unresolved grant. At owner application, now >= deadline means expiry, with earlier applicable deadline winning and ties favoring queue timeout; an expired grant must be reconciled, not used for execution. Transient network/commit unavailability or inconsistent identity/ledger maps to UnavailableError rather than a terminal capacity rejection; freeze new admissions/promotions, reconcile matching durable state, retain claims/lanes and grants while uncertain, and do not fall back to local-only. Already dispatched work drains; no new execution from unresolved responses, no release merely because caller timed out or connection vanished, and no workload retry. Even locally retired work retains its shared claim until matching terminal acknowledgment. Shared close may wait indefinitely for coordinator reconciliation; no CLOSED claim while registration/claims unresolved. These extensions are provisional, not new Phase 1 behavior; test C06 and additional outage, deadline and retry/reconciliation cases in Phase 2. In particular, instrument owner transitions with both Q=0 and Q full (all existing waiters ineligible for promotion) and a free claim/lane: a new call with queue_timeout=0.1 and response_timeout=1.0 may send one remote no-wait ACQUIRE, Q unchanged, one bounded claim occupied. Apply a matching valid grant at 0.05 seconds and verify dispatch; instead apply it at 0.2 seconds and verify QueueTimeoutError, no execution, permanent disarm and claim/permit reconciliation through the matching terminal acknowledgment. Repeat with early transport receipt at 0.05 but owner application at 0.2, and at exact deadline 0.1: neither may dispatch. Repeat with explicit queue_timeout=0 and owner application at 0.2: dispatch if otherwise eligible; after or at response deadline 1.0, verify ResponseTimeoutError, disarm and reconciliation without dispatch. With queue_timeout=None and no other expiry, apply at 0.2 and verify eligible dispatch. Repeat with remote denial (no fallback/queue, terminal overload), and with no free claim/lane or an older eligible waiter (no ACQUIRE for the new arrival). Compare ordinary positive-duration remote waiting with a charged Q entry and delayed grant past queue expiry; no dispatch. For every no-wait case record zero policy queue duration and separate handshake elapsed and transport-to-owner delay, as in [06 §3](06-validation-roadmap.md); expired grants are reconciliation, never successful-grant samples. Inspect local S/Q and global B/permit invariants throughout, including delayed grants and terminal acknowledgment. Confirm before v0.1.0 that the local admission/retirement seam can support global acquisition without changing run/result/cancellation semantics; do not freeze a coordinator interface now.

Phase 3 may add separately named estimated bytes, priorities and adaptive bounds; no overloaded interpretation of max_workers or durations, no guarantee of memory enforcement, no dynamic resizing in MVP. Any public memory estimate must use explicit bytes and distinguish unknown from zero. Phase 4 may add read-only stats/metrics snapshots and additional CLI output, separate from startup resource reports. No generic config dictionary or unvalidated kwargs to hide these future options. Version changes must preserve documented contracts or announce migration.

## 9. Acceptance checks and approval

P0-05 independent review should compare this candidate against [01–03](03-execution.md), verify signatures/examples by static trace, and ensure it contains no Phase 2+ promise. Implementation checks below are proposed gates, not completed tests; complement E01–E13 in [03](03-execution.md#8-phase-1-acceptance-cases), P1-02 resource fixtures, and P0-06 quantitative thresholds.

| Check | Expected evidence | Row |
| --- | --- | --- |
| A01 Install/import/types | Build wheel; clean base environment imports core/CLI (no FastAPI installed), optional import gives actionable error; extra environment imports adapter; verify py.typed presence, console script/module parity, inferred function argument and result types, keyword collisions including fn/options/response_timeout. Run both examples against that wheel. | P1-01/05/06 |
| A02 Config | Test automatic and independent overrides, fractional E, incomplete native fallback, caps, invalid count/duration types and limits, None vs per-call default, huge int conversion overflow, large finite duration + fake monotonic now overflow, positive duration rounding to unchanged deadline, exact zero and valid large representable durations; reject invalid resolved deadlines before queue/slot mutation including per-call overrides. Known zero memory and invalid config allocate no pool; compare caller preview vs actual launcher, lazy/replacement worker checks, hidden ancestry, mismatches, threaded memory domain and sched_ext scopes; verify error.report and optional budget. Test v1/v2/hybrid leaf and multiple ancestors, tied minima, distinct CPU and memory leaves, hidden depth/ancestry, shuffled probe ordering and duplicated observations; verify stable/disjoint IDs, effective limiting-factor references, and excluded unverified limits never referenced. | P1-02/03 |
| A03 Admission/result | S=1 Q=1 with deterministic barriers; third callable rejected, Q=0 immediate-only, user args/kwargs and typed result preserved, no pre-admission pickle, queued timeout zero, response timeout zero, tied/delayed deadlines exactly per §4. | P1-03/04 |
| A04 Errors | Inject unsupported callable, proven submit failure, ambiguous submit, argument/result serialization, user TimeoutError/CancelledError/BrokenProcessPool, ordinary exception, crash, close; assert specific classes/codes, sanitized messages, no premature slot release or retry. | P1-03/04 |
| A05 Lifecycle | Verify import/construct creates no pool; explicit and context start/close, partial startup, duplicate start and close, cross-loop/process and outside-READY handling. Cancel a close waiter and re-await; context cancellation waits for verified teardown. Hung/uncertain teardown cannot claim CLOSED. | P1-04 |
| A06 Lifespan/body/disconnect | Existing context state survives and unwinds in reverse; execute example POST and health; chunked body/final empty body and GET without assumed consumption, streaming opt-out; synthetic unexpected body misuse, real disconnect before/after reservation and handoff, race before scheduler abandonment, join losing watcher in every path. | P1-05 |
| A07 HTTP | Assert default JSON and status/code table, Retry-After absent/default, legal eligible value only when configured, no header for response timeout or uncertainty, no remote exception/payload leak, no invented disconnect response. | P1-05 |
| A08 CLI | Native and container fixtures compare probe provenance and budget with Python reports; verify fallback labels, unlimited vs unknown, exact units/nulls; JSON schema v1, deterministic keys, stdout purity, no secret paths or raw invalid inputs, exit 0/1/2 and semantic-error envelope; test malformed/overlong/overflow raw values (including secret sentinel), duration overflow `1e999`, positive underflow `1e-999` (exit 2, no zero-wait), genuine zero `0e-999` (exit 0, zero), and ordinary decimal/scientific positive values; test negative and missing values, unknown command/flag, unexpected positional, duplicates, abbreviation, invalid budget, unexpected diagnostic exception with secret text. Assert recognized syntax yields exactly one sanitized JSON envelope, parser rejection emits only bounded sanitized stderr, neither channel leaks sentinels or traceback; no worker/daemon/network read. | P1-06 |
| A09 Docs and boundaries | Confirm all examples run in approved environments; one app process per budget, native threading/byte limits, no hard execution timeout, indefinite shutdown and external supervisor advice, optional dependency behavior and no multi-worker or coordinator claim. | P1-07 |

**Decisions:** D-02 approve signatures/names, error classes and HTTP mapping, optional adapter, durations/defaults, JSON v1 and dependency/serialization/lifecycle contracts before Phase 1. D-03 approve count/default/resource policy, supported matrix and quantitative standalone thresholds. D-01 confirm naming/license/platforms; D-04 settle any standalone API impact before the first API ships (no coordinator functionality approved here). D-05/D-06 decide later features; D-08 remains separate publication authorization. No code, checklist, commit or release action is part of this candidate.
