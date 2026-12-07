# Private single-app benchmark trace (P1-07 / F-043 prerequisite)

This internal test/benchmark seam records the standalone guard's **owner-loop
ledger**, not worker execution or an HTTP outcome. It is deliberately not
Phase 4 telemetry, a supported application API, a logger, or an exporter.
No public constructor, run option, error or FastAPI interface has changed.
It does not establish the quantitative gates in
[06-validation-roadmap](design/06-validation-roadmap.md): the reference matrix,
matched comparator instrumentation, worker witnesses, resource samples and
independent reference verification are separate work.

## Opt-in and data handling

A synthetic benchmark (or test) can install a new, dedicated buffer before
starting a guard. Do not share it across guards, processes or loops, or
replace/remove it during a guard lifetime. Set/reset the request ID in the
calling task, including the adapter await if using FastAPI; any task created
for that wait inherits the context.

```python
from pycompute_guard import ComputeGuard
from pycompute_guard._trace import _GuardTrace, _trace_request_id

guard = ComputeGuard()
trace = _GuardTrace(capacity=50_000)  # size for the planned drain cadence
guard._trace = trace                # private, before start only

async def run_synthetic(synthetic_id, fn, arg):
    token = _trace_request_id.set(synthetic_id)
    try:
        return await guard.run(fn, arg)
    finally:
        _trace_request_id.reset(token)
```

The ID is an exact built-in integer in `[0, 2**63)` (not a boolean or
subclass). Other values are treated as untagged (`None`); never put actual
identity/credentials or arbitrary payload into the context variable. The
guard copies only the validated ID and a trace-local monotone attempt
number into an admitted record. Attempt numbers distinguish even repeated
or missing request IDs; the benchmark must use unique synthetic request IDs
and reconcile them separately with client/route/worker events. There is no
request-ID map or argument/result/exception/message/path/traceback retention
in the trace. A public call rejected at callable/options/clock validation,
a cross-owner misuse, or a call before the guard acquires an owner loop is
outside this policy trace; do not infer admission from its absence.

Only the owner loop appends to the buffer. The disabled default does not
read the request context, allocate trace events/keys, record extra clock
observations or schedule the additional handoff observation. The instrumentation adds no user
callback, formatting, I/O or trace-buffer write on the control lane
or backend callback thread. The enabled trace adds bounded per-transition
work and one additional owner notification per actual lane takeover; include
instrumentation cost in measured results and measure its overhead separately
before making performance claims.

On the owner loop, `trace.drain()` detaches the current batch (a list of
immutable, scalar-only event dataclasses) and replaces it with an empty
buffer in constant time. It can be used periodically and after confirmed
close. Any serialization, collection of batches and durable writing belong
to the harness, outside scheduler/control callbacks. The harness must bound
its own pending batch storage and record the final cumulative `trace.dropped`
count. At capacity, the buffer drops **new** observations rather than blocking
or growing; event sequence numbers advance even for drops. Neither drain nor
overflow resets the attempt/sequence counters. A nonzero drop count, sequence
gap, lost batch, absent required request correlation, or interrupted collection
invalidates the affected ledger/integrity evidence; keep the raw partial
evidence, not manufactured observations. A stalled teardown can be observed by
draining on the still-live owner loop; no forced slot release is implied.

## Event schema (private, version 1)

The harness can record `_TRACE_SCHEMA_VERSION` from the private module in
its manifest; there is no public schema compatibility promise.

Fields per event:

- `sequence`: 1-based append-attempt order in that guard's trace, including
  gaps when events were dropped.
- `time`: owner-monotonic seconds (`loop.time()`), at the owner observation
  or decision. Admission/reservation and completed-result delivery use the
  same owner-clock reading used in the associated deadline decision (not
  a second reading after it).
- `attempt`: trace-local attempt sequence, or null for generation state.
  `request_id`: validated synthetic ID, or null. IDs are copied at the
  call boundary, not read later from callback thread context.
- `event`, `reason`: event kind and optional constant classification.
- `state`: owner guard state at the observation.
- `waiting`, `active`, `pending`: exact owner counts after the indicated
  mutation; observations with no mutation repeat the current counts.
  Pending dispatch is a subset of active reservations, not additive.
  `active` also includes handed-off/in-flight, accepted and abandoned work
  and uncertain reservations. It is **not** the count of actually executing
  workers or the count of confirmed accepted backend submissions alone.
- `queue_deadline`, `response_deadline`: absolute owner monotonic deadlines
  for record-associated events, or null for unlimited/not applicable.
  Events without a record (state, early rejection, handoff observation)
  have null deadlines; join handoff to admission by attempt.
- `lane_taken_at`: owner loop's clock read on the control lane when it
  took the command under the handoff lock. Only present on handoff and
  a taken command's submit acknowledgement.
- `backend_at`: owner loop's clock read on the control lane at its
  submit-result/expiry observation, or on entry to the backend future's
  done callback (before decoding its outcome). This distinguishes
  lane/backend observations from subsequent owner callback application
  (`time`); neither means worker invocation/finish, and callback entry
  need not equal the instant the future first became available.

| Event | Meaning and reason |
| --- | --- |
| `state` | Owner enters starting, ready, closing, failed or closed. No admitted-work release implied. |
| `admit_reserved` | Accepted immediate local admission and reservation in one owner decision; active and pending increment. Policy queue duration is exactly zero. |
| `admit_queued` | Accepted waiting admission; waiting increments. |
| `reject` | No admission. Reason: `overloaded`, `unavailable`, `queue_timeout`, `response_timeout`. |
| `reserve` | FIFO promotion; waiting decrements and active/pending increment in one owner decision. Queue duration is reserve time minus accepted queued admission time. |
| `queue_removed` | Waiting entry removed without reservation: `expiry`, `abandon`, `admission_stopped`. Never counted as active retirement. |
| `dispatch` | Owner made the reserved command available to the serial lane; pending decrements, active unchanged. Does **not** establish handoff. |
| `handoff` | Owner observed the control lane had taken the command, with lane timestamp; can arrive after owner abandonment, and before any submit result. No counts change. |
| `dispatch_failed` | Owner's control-lane command scheduling raised; `withdrawn` if command was recovered before take, `uncertain` otherwise. |
| `submit_ack` | Owner received lane result: `accepted` (backend future obtained), `withdrawn` (lane found command already withdrawn; no lane/backend timestamp), `response_timeout` (lane deadline prevented submission), `serialization_failed` or `submission_failed` (proven preaccept error in adapter contract), `launcher_mismatch` or `unavailable` (fail closed). None is worker start evidence. |
| `backend_observed` | Owner received backend callback outcome. Reason: `success`, `serialization_failed`, `worker_error`, `unavailable` (including unsolicited cancellation/broken or mismatched backend), or sanitized `other_error`. Observation alone does not release any slot. |
| `deliver` | Internal result future settled once, for the caller: `success`, `queue_timeout`, `response_timeout`, `serialization_failed`, `submission_failed`, `worker_error`, `unavailable`, `other_error`, or `cancelled` (sentinel on caller abandonment, not a result/error returned to caller). This is owner delivery, not HTTP success nor a promise that caller consumed it. A successful backend result may instead yield response timeout at owner deadline check. |
| `abandon` | Caller cancellation linearized on owner, `cancelled` if not previously delivered, otherwise `already_delivered`. Expiry is recorded via `deliver` with timeout reason (and queue removal or proven withdrawal if applicable), distinct from explicit cancellation. No release from abandonment itself. |
| `uncertain` | Record retained on fail-closed transition, after confirmed withdrawals. A late normal-looking backend observation cannot settle it. |
| `shutdown_unproven` | Whole-generation join evidence unavailable; active reservations remain and no generation release is fabricated. Lane shutdown can still be in progress. |
| `shutdown_proven` | Whole-generation retirement succeeded and control lane joined. Remaining reservations are now eligible for exactly one generation release each. |
| `retire` | Active reservation removed only on proof: `pending_withdrawal` (never placed on lane), `command_withdrawal` (owner recovered command before lane took it), `submit_rejected` (lane expiry or adapter proved no backend acceptance), `backend_completion` (healthy backend terminal retirement), or `generation_retirement` (confirmed whole-generation shutdown). This is not necessarily proof that callable ran or succeeded. |

For any state event during admission stop, subsequent individual queue
removal/retirement events account for the mutations; `failed` alone is not
a release. `uncertain` flags the surviving active reservations, including
a launcher mismatch treated conservatively by the engine. Owner application
timestamps serialize in trace order; lane/backend timestamps can precede
other owner events. In-flight handoff has no release at cancellation or
timeout unless the lane subsequently proves non-submission or a backend/
generation retirement occurs. A withdrawn command may receive its lane ack
after retirement. A late completion after abandonment or while failed can
have no second delivery; a failed generation with unproven shutdown can
have permanently unresolved active reservations.

## Metrics and limitations

Replay by attempt/sequence; check every occupancy transition, single
retirement per reservation, no overlap between queue and active sets, bounds
`waiting <= Q`, `active <= S`, `pending <= active`, FIFO eligible promotions
and no promotion after deadline. No count can be obtained by adding active
and pending. Derive accepted→reserve wait from the combined immediate event
or the two queued events. Distinct owner transitions can have equal timestamps
on a coarse monotonic clock: use sequence for ordering, and accept a measured
zero elapsed queue interval even for a queued admission (which is still not an
immediate reservation). On Windows, CPython 3.11–3.12 can have an approximately
15.6 ms monotonic clock tick; [CPython 3.13 changed to a higher-resolution
clock](https://docs.python.org/3.13/whatsnew/3.13.html#time). Non-promoted wait
belongs in separate censored/decision distributions, not successful
queue-latency samples. Compare dispatch→submit acknowledgement with owner `time` values; separately report
dispatch→lane take, lane take→lane submit observation and lane observation→
owner ack using the distinct timestamp fields. Callback-entry→owner delivery
measures *observed* result availability to delivery (includes callback
decoding and owner delay); observation may be later than true availability,
and abandoned/expired/non-delivered observations need separate treatment.
Do not attribute these intervals directly to serialization alone.

Do not compare these timestamps with another process's clocks without
validated correspondence. Worker invocation start/finish, actual worker
PID/process evidence, post-abandonment CPU time, client/HTTP outcomes and
physical resource envelopes require independent worker/route/client/resource
instrumentation. A reservation held after caller abandonment is a conservative
work-ownership bound, not evidence that a CPU is busy. A backend acceptance
may never start user work. Generation retirement proof follows the engine's
supported adapter contract; workers or descendants outside that contract
cannot be certified by this trace alone. No assumption of physical execution
or process death is derived from a timeout, cancellation, missing record,
failed future or `Future.running()`.

Focused tests: `python -m pytest -q tests/unit/test_guard_trace.py`. They replay
the ledger independently and exercise fake backend transitions, pre-/post-
handoff races, deterministic deadlines including the lane deadline recheck,
proven and ambiguous submission errors, failed lane scheduling, delivery/caller
cancellation ordering and already-completed futures,
unsolicited backend cancellation, successful and unproven shutdown, overflow
and redaction, and a real spawn worker marker with running abandonment and
subsequent safe reuse. Local tests are correctness evidence, not reference
throughput/latency certification.
