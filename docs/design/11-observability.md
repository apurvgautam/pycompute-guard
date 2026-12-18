# D-06 proposal for Phase 4 observability

**Status** · D-06 approved on 2026-12-17 against `b07885f`. The
[implementation plan](../../IMPLEMENTATION_PLAN.md#phase-4--observability-v040),
[checklist](../../CHECKLIST.md#phase-4--observability), and
[validation roadmap](06-validation-roadmap.md) govern sequence and evidence.
D-08 separately authorizes publication of the verified v0.4.0 artifacts.

The proposed v0.4.0 scope covers opted-in metrics and read-only diagnostics
for the established [standalone](07-mvp-release-scope.md) and
[shared deployment profiles](09-shared-functional-release-scope.md).
The [v0.3.0 functional release](10-advanced-resource-sharing.md#p3-r--v030-functional-release-acceptance)
established preview behavior for weighted grants, estimated byte budgets,
and adaptive admission. P3-G still governs qualification of those previews
and of the proposed multi-process topology. The initial D-06 scope is the
metrics and CLI specified here. Any dashboard needs separate approval and a
checklist item after metrics and CLI verification.

## P4-R — v0.4.0 functional release acceptance

**Status** · Functional scope approved on 2026-12-18 (L-315). Final
candidate verification and D-08 publication approval are pending.

Release optional Prometheus collection and read-only diagnostics for the
established standalone and Linux shared profiles. The standalone scope
includes the existing FastAPI adapter. Shared scope covers the approved
single-host native Linux, private Docker Compose, native/container hybrid,
and restricted mixed numeric/DNS configurations. The collectors use a
caller-owned private registry and the coordinator collector uses authorized
private admin observations. The console and module entrypoints provide
`config`, `doctor`, and `coordinator doctor` with versioned JSON output.
The Phase 3 policies retain their opt-in preview status. Multi-process
qualification, dashboards, bundled scrape serving, and new deployment
profiles are outside the v0.4.0 scope.

| Required check | Evidence on the verification baseline |
| --- | --- |
| Metric accuracy, bounded labels, and reservation safety | Independent audit L-302 exercised real TLS, SQLite and worker lifecycles. It checked committed grants, retirement and restart uncertainty, both exposition formats, maximum project tenancy, and independently timed histogram observations. The functional checks in [section 5](#5-p4-g-verification-and-reference-evidence) and applicable prior safety gates remain required. |
| Permissions, diagnostics, and compatibility | L-288 and L-302 cover read-only CLI schema and entrypoint parity, observer role scope, and filtered diagnostic and collector output. L-303 covers clean dependency isolation and installed behavior. |
| Platform and deployment regressions | L-312 records 12 passing CI jobs for CPython 3.11–3.14 across Linux x86-64, macOS ARM64 and Windows x86-64. Four Linux x86-64 deployment smoke jobs passed for native, private Compose, hybrid and restricted mixed numeric/DNS. [Platform CI](https://github.com/apurvgautam/pycompute-guard/actions/runs/50070494501) · [Deployment smoke](https://github.com/apurvgautam/pycompute-guard/actions/runs/50070494416) |
| Package integrity and installed behavior | L-303 records strict Twine checks, 60 fresh installs spanning both archives and the applicable extras, installed CLI and spawn checks, and SHA-256 hashes. L-312 binds all 94 sdist source files and 50 wheel package files to the frozen source. |

The evidence baseline is commit
`bdd03ea8595130498e899f2ccc3f78f0571a9322` on
[`phase4-evidence/v040`](https://github.com/apurvgautam/pycompute-guard/tree/phase4-evidence/v040).

Freeze the final documented candidate. Run hosted platform and deployment checks for that revision.
Rebuild the wheel and source distribution from clean source with the
approved documentation, verify archive contents against Git, run strict
Twine checks, and test both archives in isolated environments with and
without the applicable extras. Record fresh SHA-256 hashes. The independent
release audit must reconcile prior evidence against the final diff and
verify the published claims, functional gates, installed behavior and
archive provenance. The proposed publication channel is GitHub Releases only.
D-08 must name the exact source revision, wheel and source archive hashes,
and channel before publication. Verify the tag and downloaded assets after
publication.

P4-04 overhead measurements and P4-G qualification remain open. The release
scope carries no measured goodput, latency, CPU or memory overhead claims.
The checklist and reference environment specification are checkout resources.
The native and Compose reference trials still require a dedicated Linux
x86-64 host with at least eight logical CPUs and 16 GiB of RAM. P3-G
qualification also stays open.

## 1. Enablement and ownership

Provide the optional `pycompute-guard[prometheus]` extra backed by
`prometheus-client`. Core imports and calls, `inspect`, coordinator
commands, and the FastAPI adapter retain their dependency requirements.
An explicit import of the integration without the extra gives a sanitized
install hint. The Guard hot path with instrumentation disabled skips
telemetry allocations and clock samples. The integration accepts a
dedicated, caller-created `CollectorRegistry`. Each custom collector
implements a fixed `describe()` so the registry can detect collisions
for declared names without collecting from the product collector,
regardless of the registry's `auto_describe` setting. Reserve the
`pycompute_guard_` namespace for the product. The caller must ensure
unrelated collectors in that registry avoid the namespace, including
collectors that do not declare their names to the registry. The caller
owns scrape transport, access controls, and scheduling. The Guard
collector renders in-memory snapshots. The coordinator collector performs
observer reads with bounded request counts on explicit collection. Any
HTTP serving belongs to the caller. [Prometheus custom collectors](https://prometheus.github.io/client_python/collector/custom/),
[Prometheus registry](https://prometheus.github.io/client_python/registry/).

Propose `pycompute_guard.prometheus.GuardCollector(registry)` and an optional
keyword-only `telemetry=` attachment on `ComputeGuard` before startup.
`FastAPIAdapter` already accepts the constructed Guard. Allow one
instrumented Guard at a time per process. The same collector can attach
to a new Guard of the same mode after the previous Guard has closed with
proven cleanup and its recorded calls have finished. Serialize attachment
generation registration and replacement with call entry and finish. A
call entry registered before replacement remains in that generation
until its outcome is recorded. Replacement switches the attachment
atomically and fences callbacks from the earlier binding.
Retain cumulative counters and histogram state through replacement.
Unsettled or unproven closure keeps the original attachment and all
charges whose retirement is still unproven. Individually proven
retirements can release their matching charges while overall closure
is still unproven. Propose a separate `CoordinatorCollector` in the same
integration, with `registry`,
`observe_url`, `domain_id`, `ca_file`, `credential_file`, and the project
alias mapping below supplied explicitly.
It uses the coordinator client dependency in addition to the Prometheus
extra. Allow at most one coordinator collector and one Guard collector
per process, attached to the same dedicated registry if the caller uses
both. Reject duplicate product bindings and registration collisions
for names known to the registry atomically with a fixed configuration
error. Keep the collector registry and
coordinator bindings fixed for the process lifetime.
The default Prometheus registry and registries in spawned workers are
outside this integration. Process restart establishes a new counter epoch.

Update counters, duration aggregates, and gauges at the Guard owner
boundaries. Publish an immutable, internally consistent view of the metric
state after each owner transaction that changes it. Collection copies this
bounded view with short synchronization, renders outside that section, and
never traverses live records, waits on the owner's loop, or calls the
executor. Store timing fields only with the already bounded in-flight
records. No event log, task history, or series cache keyed by identities
is needed. A collection or instrumentation failure cannot change the
Guard's scheduling, output, or charge retirement. If a telemetry update
cannot be recorded reliably, invalidate that Guard collector for the rest of the
process, omit its data samples, and emit `pycompute_guard_metrics_valid 0`.
An attached and healthy collector emits `1`, including before startup and
after shutdown. A frozen Guard retains occupied gauges if retirement is
still unproven.

## 2. Guard metric contract

Names below are the exported Prometheus sample names. Counter and gauge
values are counts except where described as Boolean. Emit one configured
`mode`, either `standalone` or `shared`. All outcome, path, and phase
values are enumerated here. Initialize applicable finite label
combinations to zero, including histogram buckets. Omit combinations
outside the selected mode. Never use an application-supplied reason as
a label.

| Exported metric | Type | Labels and measurement |
| --- | --- | --- |
| `pycompute_guard_calls_total` | Counter | `mode`, `outcome`. One terminal result for each `run_with()` call entered with the established Guard owner and current attachment generation, including calls delegated by `run()`. |
| `pycompute_guard_admitted_total` | Counter | `mode`, `path`. `immediate` or `queued` for standalone. `ordinary` or `zero_wait` for shared. One accepted local admission at that path's owner transition. |
| `pycompute_guard_local_reservation_events_total` | Counter | `mode`, `event=reserved\|retired`. One insertion or removal in the local owner's charge accounting. |
| `pycompute_guard_shared_grants_applied_total` | Counter | No labels. One matching eligible grant applied by a shared Guard, after its deadline and eligibility checks. |
| `pycompute_guard_local_reservations` | Gauge | `mode`, `state=charged\|backend_uncertain`. Cardinality of the Guard's active reservations and the subset in local backend `UNCERTAIN` phase. |
| `pycompute_guard_local_waiting` | Gauge | `mode`. Cardinality of the local waiting structure. An ordinary shared acquisition awaiting a grant can also hold a local reservation. |
| `pycompute_guard_shared_admission_open` | Gauge | No labels. `1` only while the shared Guard is ready and its reconciled acquisition gate is open. |
| `pycompute_guard_wait_seconds` | Histogram | `phase` as defined below. Seconds on the Guard owner's monotonic clock. |
| `pycompute_guard_metrics_valid` | Gauge | No labels. Boolean validity of the Guard metric snapshot. |

The reservation event counter uses a distinct family name from the
reservation gauge because OpenMetrics drops the counter sample's
`_total` suffix in family metadata. [OpenMetrics 1.0 naming rules](https://prometheus.io/docs/specs/om/open_metrics_spec/#name).

`outcome` is `success`, `cancelled`, `overloaded`, `queue_timeout`,
`response_timeout`, `unavailable`, `invalid_configuration`,
`invalid_callable`, `submission_failed`,
`serialization_failed`, `worker_error`, or `other_error`. Classify at the
outer `run_with()` return or raise boundary using the fixed Guard error
types. At coroutine entry, after checking that startup has bound the
current process ID and running loop, register the call under the
attachment synchronization before recording any outcome. Count only
entries in the currently attached generation. Include valid-owner
entries after the owner is bound and before readiness and while closing
or closed if the attachment remains current. This includes the
`unavailable` outcome at those stages. A call cancelled before
coroutine entry has no sample. Calls on a former Guard retain their
original behavior and leave telemetry untouched. For a race between
delivery and cancellation, record the outcome observed by that
coroutine. A pre-admission error can increment the call
counter without admission or reservation. A shared acquisition that
fails after local admission is still counted as admitted. Worker error,
serialization failure, and late backend return following caller timeout
leave the first caller outcome intact. This counter measures the Guard
call, independently of HTTP delivery or client disconnect handling.

Standalone admission commits on waiting insertion or immediate reserve.
Shared admission commits on waiting insertion for `ordinary`, or the
immediate local preclaim for `zero_wait`. A reserve is the local `_active`
insertion, including a shared preclaim. Retirement counts only at the
matching `_active` removal. Standalone ownership may retire through
proven withdrawal, matching completion, or proven generation teardown.
For a shared claim which can have a remote charge, local proof still
requires the existing matching terminal acknowledgement and transport
cleanup join before local removal. Cancellation, a caller deadline,
transport failure, backend loss, or proof withheld during teardown can
therefore leave `charged` positive. Entering local backend uncertainty
changes the subset gauge and leaves the total charge in place. A late
remote grant after withdrawal, a duplicate grant reply, or a replayed
settlement can drive reconciliation without an additional grant-applied
or retirement increment. Sample owner state after eligible reservation,
application, withdrawal, and release transactions, even when caller and
cleanup outcomes occur at different times.

### Admission timing

Use the [roadmap timing boundaries](06-validation-roadmap.md#timing-repetitions-and-evidence).
The reference timestamps and metrics use a clock local to the owner of each
interval. The fixed finite histogram bounds are `0`, `.001`, `.005`,
`.010`, `.025`, `.050`, `.100`, `.250`, `.500`, `1`, `2`, and `5` seconds,
plus `+Inf`. Include `_count` for the number of observations and `_sum`
for their cumulative seconds. Observe at most once per phase per admitted
record. The first six phase values cover eligible
admission. The last two cover abandonment before eligible admission.

| `phase` | Applicable interval |
| --- | --- |
| `standalone_queue` | Accepted local admission to local slot reservation. Immediate reservation observes zero. |
| `shared_local_wait` | Ordinary local admission to its pre-dispatch local claim, for an acquisition that ultimately applies an eligible grant. |
| `shared_permit_wait` | Local preclaim to application of the matching eligible grant by the local owner. Covers both shared acquisition paths. |
| `shared_admission_wait` | Ordinary local admission to matching eligible grant application. The local and permit waits partition this interval. |
| `shared_zero_wait_handshake` | Zero-wait local admission to matching eligible grant application. A positive deadline for forced zero-wait stays armed through owner application. |
| `shared_zero_wait_policy_queue` | Zero for each successful shared zero-wait acquisition. Policy queue occupancy and elapsed network handshake are separate. |
| `standalone_admission_abandoned` | Accepted admission to the first owner decision to abandon before local reservation. |
| `shared_admission_abandoned` | Accepted admission to the first owner decision to abandon before matching eligible grant application, including rejection, applicable timeout, cancellation, and closure. |

When the owner has decided to stop an acquisition, observe the abandonment
interval once at that decision even if settlement is still unresolved.
Attribute a late reply or cleanup join to reconciliation. The explicit
queue-timeout-zero path still obeys its response deadline. Keep individual
RPC attempt timing, transport receipt-to-application, durable grant commit timing, and later
reconciliation timing in the reference harness with their approved
boundaries. The reference harness observes worker start in the worker.
P4-G compares raw observations at insertion
against independent same-clock timestamps. Histogram buckets and their
aggregate quantiles are separately verified as encodings of those samples.

## 3. Shared authoritative snapshots and privacy

The coordinator collector is a client for the existing observer listener.
On explicit collection it uses one authenticated aggregate `STATUS` call
and up to two `PROJECTS` pages of eight, via the existing typed diagnostic
client. Use the existing pinned numeric IPv4 HTTPS authority, CA-only and
SAN-only verification, protected credential files, configured domain,
request/response bounds, and per-principal rate limits. Require aggregate
`STATUS` and allow only `STATUS` and `PROJECTS` on this read-only client.
An operator runs it inside the existing trusted admin boundary using the
admin credential. A slot credential can read its own slot status via the
existing CLI. In the mixed
DNS profile, the operator uses its approved numeric observer authority.
[Authorization and views](08-coordinator-transport.md#7-bounded-diagnostics-and-cli).

The caller runs synchronous coordinator collection outside a running
event loop. It uses at most one admitted batch in flight and up to three
sequential one-shot requests, each with the existing two-second logical
deadline. `RpcAttempt.run()` retains ownership until transport cleanup
finishes, including after logical expiry or cancellation. Synchronous
collection can remain blocked indefinitely if cleanup stalls. The
logical deadlines impose no hard wall-clock cap on a scrape. A call on a
running event loop or during another batch promptly emits both validity
gauges as zero with data omitted. While a batch awaits cleanup, it cannot
advance to another query, and a later scrape cannot start a replacement.
If an attempt returns without a confirmed join, disable further attempts
in that collector. A missed, failed, timed-out, or unjoined read gives
invalid scrape evidence for the affected view. If no scrape returns,
there are no samples for that scheduled observation. Validate
page shape, role, domain, and identity before projecting. Require an
inventory of 1 to 16 projects. Request the first page with `after=0`
and `limit=8`. It must contain one to eight items. A null `next_after`
ends the projection. A continuation is valid only with eight items
and `next_after=8`. Request the second page with `after=8` and
`limit=8`. It must contain one to eight items and a null `next_after`.
Require strictly increasing, unique project
IDs across the entire projection in the existing fixed order. The
projection ends after at most two pages. Failed or partial project
pagination suppresses all project count samples for that scrape.
Aggregate committed status can still be reported when verified separately.
If only slot-scoped `STATUS` is returned, suppress aggregate samples and
end the batch. An authenticated unavailable status may expose known
committed counts, as `status` already does. A typed `UNAVAILABLE`
status with null counts emits aggregate validity `0` and omits all
aggregate counts. On an unreadable or unverified snapshot omit
affected counts and report validity `0`, never an inferred zero.
`STATUS` and each page come from individual committed snapshots.
Each project's three counts come from its own page. They are neither a
single cross-page snapshot nor an atomic sum with aggregate `STATUS`.

| Exported metric | Type | Labels and measurement |
| --- | --- | --- |
| `pycompute_guard_coordinator_claims` | Gauge | `state=charged\|queued\|uncertain`. Aggregate committed `active`, `queued`, and `uncertain`. |
| `pycompute_guard_coordinator_project_claims` | Gauge | `project=p01` through `p16`, `state=charged\|queued\|uncertain`. Committed counts for explicitly mapped projects. |
| `pycompute_guard_coordinator_snapshot_valid` | Gauge | `view=aggregate\|projects`. `1` for validated committed counts for the indicated scope in this scrape, otherwise `0`. |
| `pycompute_guard_coordinator_unmapped_projects` | Gauge | No labels. Count of projects omitted from the successful project projection because they lack an explicit alias. Omit after a failed project read. |

`charged` is all durably `GRANTED` rows, including the subset marked
`uncertain`. These are overlapping gauges. Coordinator restart can retain
the charge and mark its lanes uncertain. Replay preserves the committed
result and rollback preserves the previous snapshot. Charge leaves this
gauge only on committed retirement through the approved settlement or recovery path. A
locally applied grant counter can lag, or never reflect, a committed
charge. A local reservation and a coordinator charge protect different
bounds and may account for the same work. The coordinator and Guard
figures must remain separately attributable. Current snapshots give
committed occupancy, while the harness retains committed grant and
retirement events for validation.

The project alias map is a fixed, injective operator configuration from
known project IDs to `p01` through `p16`, with an empty map allowed.
Enrollment already limits a coordinator to 16 projects. Every emitted
project label comes from the fixed alias vocabulary. Invalid aliases,
duplicates, or more than sixteen entries fail setup with a fixed error.
An unlisted project contributes to aggregate counts and the unmapped
project count. An unknown mapped ID is omitted. An over-limit or
structurally invalid remote inventory fails project projection. Reassigning an
alias requires a new collector process and operator-managed continuity in
the time-series store. Exposition never discloses the map or uses raw or
hashed project names.

The product series cap includes all combinations in both collector roles
in one process, even if some combinations cannot coexist. For the Guard
allow `2 × 12 = 24` call outcomes, 4 admission paths, 4 reservation
counters, 1 applied-grant counter, 4 reservation gauges, 2 waiting gauges,
1 shared gate gauge, 1 validity gauge, and `8 × (12 + 1 + 2) = 120`
histogram samples. The collector adds 3 aggregate gauges,
`16 × 3 = 48` project gauges, 2 snapshot validity gauges, and 1 unmapped
project gauge. The total is **215 product series per process**, below
1,000 at the declared maximum project tenancy of 16. Use custom
families without `_created`, exemplars, or automatic process/runtime
collectors. Verify the emitted sample names and count in both text and
OpenMetrics formats and across churn and overflow. Labels and samples
from the caller's other collectors are outside this product cap.

Exposition contains only fixed labels, alias labels, and numeric samples.
Shared raw identities, credentials, file paths, endpoints, cgroup paths,
host and process identifiers, enrollment metadata, nonces, memory
estimates, payloads, and exception details remain outside metrics.
Capture transport diagnostics at the collector boundary using fixed
codes. Run the coordinator collector in a dedicated, private operator
process. Before collection, the caller configures its log handlers to
suppress records from the `httpx` and `httpcore` logger namespaces and
their descendants, or to redact them to allowlisted fixed codes at every
destination. HTTPX can log the full request URL at INFO, and httpcore
can log transport metadata at DEBUG. Keep HTTP access logging disabled
for the operator scrape. The collector library leaves process-wide
logging configuration to the caller. [HTTPX logging](https://www.python-httpx.org/logging/).
Restrict metrics about tenant activity to the intended trusted audience.
Keep the observer network and credential protection from the approved
deployment. Admin scrape code and exposition belong behind operator access
controls, separate from public application routes and application slot
credentials.

## 4. Read-only CLI and recommendations

Keep `inspect --json` at its current version 1 resource-report schema.
Keep `coordinator status` and `coordinator projects` at their current
version 1 result schemas and continue to use their existing page sizes,
flags, and permissions. Slot status resolves authenticated enrollment and
shows only its own slot. An admin can inspect aggregate status or an
explicit slot and list projects. Existing authorized status/projects
results retain their operational identifiers for selection or recovery.
The new recommendation commands project only the fields below. Both the
console command and `python -m pycompute_guard` use the same contracts.
[Operator examples and permissions](../shared.md#coordinator-lifecycle-and-diagnostics).

Propose three read-only commands using existing inspection and observer
paths. Local `config` and `doctor` accept the existing `inspect` resource
flags `--max-workers`, `--max-queue`, `--queue-timeout`, and
`--response-timeout`. With the existing duration grammar, `none` means an
unlimited deadline. `coordinator doctor` accepts the `status` connection
flags `--observe-url`, `--domain-id`, `--ca-file`, `--credential-file`,
and optional `--slot-id`. It reads a single status page with
`after_lane=0` and `limit=1` and projects the bounded fields below. Shared
doctor uses the caller's current role. A slot credential can select its
own slot, and an admin can select any enrolled slot. Local diagnostics
use resource inspection in the caller's current context. A remote check
performs a single authenticated `STATUS` attempt.

| Command and JSON `command` | Success result and fixed recommendations |
| --- | --- |
| `config` (`config`) | `context` is `inspection`. `budget` contains integer `max_workers` and `max_queue`, nullable nonnegative numbers in seconds `queue_timeout` and `response_timeout`, and `workers_origin` and `queue_origin` each `auto` or `manual`. |
| `doctor` (`doctor`) | `context` is `inspection`. `checks` contains `budget`, `cpu_context`, `launcher`, and `workers`, each `ok` or `unknown`. |
| `coordinator doctor` (`coordinator_doctor`) | `context` is `aggregate` or `slot`. `readiness` is `READY`, `DRAINING`, or `UNAVAILABLE`. `counts` contains nullable integers `charged`, `queued`, and `uncertain`. `recovery_hint` is `NONE`, `RETAIN_RECONCILE`, `VERIFY_CONTAINMENT`, or `FULL_DOMAIN_RECOVERY`. |

Each result also contains a `recommendations` array of fixed codes.

`config` recommends only the validated selection produced by
`inspect_resources`, including explicit values where supplied. Local
`doctor` marks a validated budget `ok` and marks `cpu_context` `ok` when
the CPU report is complete and has a known effective ceiling. The
inspection-context launcher and worker checks are `unknown`. Both local
commands emit `VERIFY_LAUNCH_CONTEXT` when CPU context is incomplete or
its ceiling is unknown, `REVIEW_MANUAL_WORKER_LIMIT` for a manual worker
selection, and `VERIFY_RUNTIME_WORKERS` to distinguish the inspection
from actual worker verification. They use that order for emitted codes.
A successful local doctor run means the checks completed and can
include unknown results.

Coordinator doctor projects a verified status only. Copy nullable
committed counts, mapping `active` to `charged`. Translate recovery
hints respectively to an empty recommendation list,
`WAIT_FOR_RECONCILIATION`, `VERIFY_CONTAINMENT`, and
`FOLLOW_DOMAIN_RECOVERY_RUNBOOK`. A verified `DRAINING` is a successful
observation. A verified `UNAVAILABLE` produces an error with the projected
result when available, matching `status` semantics. A denied or failed
observation yields a null result.

For the new commands, `--json` emits one stdout object with the exact keys
`schema_version` (integer `1`), `command` (above), `status` (`ok` or
`error`), `result` (the object above or `null`), and `error` (`null` or
`{"code":"ENUM"}`). Local error codes are `INVALID_CONFIGURATION` and
`DIAGNOSTIC_FAILURE`. Coordinator doctor uses the existing `status` error
mapping, including `DENIED`, `UNAVAILABLE`, `RPC_UNAVAILABLE`,
`PROTOCOL_ERROR`, `DEPENDENCY_MISSING`, and `INVALID_CONFIGURATION`.
Exit 0 for a successful observation. Exit 2 for `INVALID_CONFIGURATION`,
`DEPENDENCY_MISSING`, `INVALID_REQUEST`, `BODY_TOO_LARGE`,
`HEADERS_TOO_LARGE`, or `UNSUPPORTED_MEDIA`. Other diagnostic and wire
errors exit 1. Parser failures exit 2 with existing sanitized stderr
behavior.
Human output uses the same result and fixed code meanings. Unknown values
use JSON `null` or the documented `unknown` check value and human `unknown`.
No path, endpoint, input text, file contents, identity, traceback, or raw
error appears in the new output. Changing an existing field's type or
meaning requires a new schema version. Additive fields require documented
compatibility and readers to tolerate unknown fields. Version 1 fixtures
cover authorized, denied, unknown, and invalid CLI results.

## 5. P4-G verification and reference evidence

On the frozen candidate, an independent verifier uses a separate harness
ledger to assert exact counter increments and gauge state at sampled owner
and committed transaction boundaries. Exercise immediate and queued work,
ordinary and both shared zero-wait paths, capacity rejection, explicit
zero deadlines, cancellation before and after grant/handoff, response
timeout, late/duplicate callbacks and replies, worker error, serialization
and submit failure, unjoined cleanup, coordinator loss/reopen, unknown
ownership and containment-backed retirement. Include an acquired grant
lost before local application, a commit rolled back, an uncertain commit
resolved after reopen, and an unavailable or racing diagnostics scrape.
Use existing independent instrumentation for client, coordinator, and
worker boundaries. Validate every included histogram observation within
`max(10 ms, 5% of the reference duration)` and verify that inapplicable,
unobserved, or failed acquisition observations follow the specified sample
rules. Require zero unauthorized results or sensitive data in the test
fixtures, including secret sentinels, role misuse, a malformed or oversized
response, unknown or conflicting map entries, project pagination failure,
and maximum tenancy and overflow. With synthetic observer values and the
operator logging configuration in place, capture collector process logs
at INFO and DEBUG on successful and failed transport paths. Verify the
observer URL, identities, credentials, paths, and raw transport details
are absent from every captured destination, including records from
`httpx` and `httpcore` descendants. Verify collector setup and collection
leave process-wide logging configuration unchanged. Exercise stalled
cleanup past the logical deadline and a concurrent scrape, and verify
invalid evidence and no further query before a confirmed join. Test
empty or short project pages that violate the projection rules, invalid
or extra cursors, cross-page ordering and duplicates, and unavailable
aggregate status with null counts. Exercise call entry and finish racing
with Guard replacement, cancellation before entry, startup and shutdown
calls, stale callbacks, and individual retirement during unproven
closure. Test registry isolation, declared-name collisions, duplicate
product bindings, option-off behavior, exact CLI and metric schema,
console/module parity, and clean wheel and source archive installs
both without extras and with the
applicable extras. Include the established deployment/profile regressions
and previous safety gates. Retain raw evidence and artifact provenance.

Use the [P4-G row](06-validation-roadmap.md#4-proposed-measurable-phase-gates-19)
and the [reference environment](../benchmark-reference-environment.md)
for the numerical comparison. Run primary small-payload 100 ms at healthy
`0.7R` for protected standalone and shared mode 5 equal demand, each in
native and in real Compose. Keep both workloads healthy throughout. The
reference host is dedicated, otherwise idle Linux x86-64 with at least
eight logical CPUs and 16 GiB RAM, fixed topology, a verified common
four-logical-CPU and 4 GiB app envelope, and isolated generator capacity
outside that envelope. Measure and verify effective limits, ancestry,
placement and the complete process set, including the coordinator in
shared mode. Use `S=3` and `Q=6` for standalone. Shared mode 5 uses the
roadmap's primary three-project `G=3`, `S_i=3`, and `Q_i=6` settings
with its verified local capacity and queue bounds. Keep
Phase 3 preview policies off for this matched comparison.

Freeze `R` and arrivals using the roadmap calibration before the five
independent balanced pairs per profile and environment. Within a pair,
use identical arrival traces, seeds, budgets, workers, dependencies,
transport and containment on a single candidate. Alternate or randomize
enabled and disabled order in balanced blocks. Provision fresh app,
pools, coordinator, and collector processes for each run. Use the roadmap's
60-second warm-up, 180-second measurement,
uniform extension for minimum request counts, and separate drain up to
120 seconds. Pre-register a 15-second collection interval during warm-up
and measurement. At each tick run one collection per enabled registry
and serialize through the supported exposition library. Standalone
enables the single app's Guard registry. Shared mode enables one Guard
registry in each of the three app processes and one coordinator registry
in the private operator process. The coordinator registry collects the
authenticated aggregate and counts for all three test projects using
explicit aliases. Include any process
introduced to collect or serialize metrics inside the same common app
envelope and in its CPU and memory accounting. Keep generator-only
measurement separate. The disabled variant uses the same installed
candidate and dependencies with collectors and observer reads disabled.
Record collection count, failures, and elapsed time per enabled registry
and scheduled tick alongside request and resource samples. Each
scheduled tick requires all expected data and validity gauges set to
`1` from every enabled registry. A missed collection, validity of
`0`, omitted expected data, timed-out attempt, or unjoined cleanup
fails the comparison even when the collection call returns. A scrape
still in flight does not move the schedule or replace a missed tick.
Insufficient data blocks the comparison.

The enabled configuration must deliver at least **95%** of disabled
correct goodput, at most **1.10×** disabled p95 successful latency,
**1.10×** disabled p95 light latency, and **1.10×** disabled process-set
CPU seconds per correct invocation. Incremental peak memory is limited
to **max(10% of disabled peak, 16 MiB)** using the same measurement
method in each pair. For latency and overhead ratios, the roadmap requires
a passing median paired block and at least four passing individual pairs
of five. Each individual ratio must be at most twice its limit. Report
correct goodput, CPU and latency as enabled divided by disabled, and
memory as paired increments and the allowed increments.
Preserve all previous safety requirements per trial. Retain raw trials,
per-run p95s and sample sizes, comparable process-set peaks, per-pair
ratios, observed topology, preflight evidence, exact source and
artifact hashes, and independently rerunnable commands. Record native
and Compose as separate lanes.

The available Mac and 2-vCPU ARM Linux environment can exercise local
functionality, package isolation and applicable shared integration.
Use synthetic identities and credentials, keep listeners within their
approved private deployment boundaries, and label local evidence with its
actual host, architecture, limits and profile. No qualifying reference
host has been identified. P4-G quantitative acceptance stays blocked
until the dedicated environment and the complete independent paired
measurements exist.
