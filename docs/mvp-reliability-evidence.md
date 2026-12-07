# Bounded local Phase 1 reliability evidence

Date: 2026-12-07. Code baseline: `6bf7cb7498a148a623b8868d36bf5f0e095a1f80`.
This evidence slice adds regression tests, not changes to the implementation,
public API, limits or performance criteria. It complements the earlier independent
engine, adapter and CI reviews in [CHECKLIST.md](../CHECKLIST.md). It is local
correctness evidence only, not an independent final candidate gate verdict, a
quantitative benchmark, certification of every supported platform, or publication
approval.

## Environment and bounded execution

- Native macOS 26.5.1 (25F80), Darwin 25.5.0, arm64; 10 logical/physical CPUs,
  16 GiB memory reported by `sysctl`; CPython 3.14.6, standard GIL
  (`Py_GIL_DISABLED=0`), default start method `spawn`. This is not the dedicated
  Linux x86-64 reference host.
- Test dependencies actually used: pytest 9.2.0, pytest-asyncio 1.5.0,
  FastAPI 0.165.1, Starlette 1.10.0, Uvicorn 0.55.0, HTTPX 0.29.0,
  AnyIO 4.16.0, Pydantic 2.14.4. Existing test environment was reused with
  `PYTHONPATH=src` to select the candidate checkout rather than its installed
  package.
- No long saturation experiment, production traffic or external service. The
  raw HTTP integration case uses only a loopback Uvicorn listener and fake
  backend. Real worker cases use small, importable test functions and explicit
  wait/retirement markers. Existing tests contain bounded waits/barriers;
  pytest is invoked in a fresh interpreter per repetition.

## E01–E13 traceability

Test names below omit `test_`; paths are under `tests/`. A covered observation is
not a claim that all acceptance details or every platform repetition have been
proved. Refer to [execution §8](design/03-execution.md#8-phase-1-acceptance-cases)
for the full cases.

| Case | Relevant regression cases / observations | Scope or caveat |
| --- | --- | --- |
| E01 | `unit/test_engine.py`: `fifo_saturation_and_abandonment` (S=2,Q=3, 100 excess calls, FIFO after cancellation), `queue_expiry_and_zero_waiting`, `inflight_submission_and_pending_withdrawal`; new `seeded_ownership_model` checks Q=0,1,2,3 and FIFO identities | Local bounded admission; no production offered-rate assessment. |
| E02 | Engine `positive_queue_deadline_releases_only_waiting_entry`, `exact_deadline_at_promotion_prevents_submission`, `promotion_before_queue_deadline_disarms_queue_timeout`; trace `trace_deterministic_expiry_and_pre_admission_rejection`; seeded queue-expiry events | Exact owner-loop expiry, immediate zero and delayed promotion; no quantitative waiting-time claim. |
| E03 | Engine `fifo_saturation_and_abandonment`; trace `trace_pending_and_command_withdrawals`, `trace_cancellation_in_delivery_to_caller_gap`; adapter `disconnect_receipt_to_abandonment_orders` (four parameter combinations) | Separate abandonment-before-promotion, promotion-before-withdrawal, post-handoff and delivered-result orderings. |
| E04 | Engine `inflight_submission_and_pending_withdrawal`, `immediate_backend_completion_and_slot_reuse`, `repeated_abandonment_bursts_bound_independent_backend_ledger`, `unsolicited_backend_cancellation_retains_payload_until_confirmed_join`; trace `trace_pending_and_command_withdrawals`, `trace_inflight_handoff_observable_before_ack_and_close`, `trace_backend_future_already_done_at_callback_registration`, `trace_control_lane_dispatch_failure_before_take` | Independent retained work/payload measurements and no backend cancel calls; uncertain generation is intentionally not reclaimed before join proof. |
| E05 | Engine independent backend-ledger test above; real `integration/test_spawn_engine.py::spawn_repeated_running_abandonment_drains_before_reuse`, trace `trace_real_spawn_running_abandonment`, seeded model (active and queued response expiry, repeated cancel, duplicate abandonment) | Real worker PID witness + admission held until completion; fake work/payload retention verified separately. |
| E06 | Engine `deadlines_close_and_failure_retirement`, `graceful_close_delivers_elapsed_deadline_before_unavailable` (four deadline orderings), `exact_deadline_at_promotion_prevents_submission`, `close_pending_dispatch_checks_response_deadline`, `early_timer_fire_rearms_exact_deadline` (two parameters); trace `trace_deterministic_expiry_and_pre_admission_rejection`, `trace_lane_deadline_recheck_prevents_submission`; real `spawn_roundtrip_and_user_errors` | Worker `TimeoutError`/`CancelledError` classified as worker failures, not guard deadline/cancel. |
| E07 | Trace `trace_proven_submission_failure`, `trace_ambiguous_submission_keeps_reservation`; real `spawn_roundtrip_and_user_errors`; new `real_spawn_exception_serialization_and_closure_rejection` | Argument/result/exception serialization failures, closures/lambdas, user errors, kwargs, correct post-failure result and reuse of same real worker. |
| E08 | Engine `ambiguous_submission_failed_retains_slot_on_unproven_join`, `failed_context_entry_cancellation_waits_for_retirement`, `failed_startup_without_cancellation_joins_before_return`, `lane_constructor_failure_sanitized_and_close_safe`; trace `trace_uncertain_after_backend_failure_never_retires_on_late_result` (proven/unproven); real `spawn_crash`, `spawn_crash_with_live_peer` | Real abrupt failure, peer activity and post-close child set; fake stalled/unproved join leaves reservations closed to admission. Not a dedicated real partial-startup-before-manager injection. |
| E09 | Engine `graceful_close_aborts_queue_but_drains_active`, `close_while_starting_and_cancelled_close_waiter`, `failed_context_entry_cancellation_waits_for_retirement`, `close_pending_dispatch_checks_response_deadline`; trace `trace_inflight_handoff_observable_before_ack_and_close`; new `foreign_event_loop_cannot_run_or_close_guard`; real repeated drain and crash cases | One teardown, cancellation-safe waiting, no extra active children in observed clean closures. No hard grace/termination API by design; bounded test waits are not product guarantees. |
| E10 | Adapter `lifespan_composition_and_partial_failure`, `adapter_construction_does_not_start_guard`, `optional_import_failure_only_for_missing_fastapi`, `example_post_health_and_validation`; `packaging/test_wheel.py::clean_install`; [FastAPI guide](fastapi.md) | State preservation, order, partial cleanup and legacy migration guidance; wheel case covered by packaging slice, not these repetition loops. |
| E11 | Adapter `body_integrity_success_and_plain_run_no_receive`, `unconsumed_empty_get_body_is_misuse_and_watcher_stops`, `timeout_and_saturation_cleanup_and_retry_after`, `repeated_external_cancellation_joins_watcher_before_return`, `disconnect_receipt_to_abandonment_orders`, `completed_disconnect_wins_over_already_delivered_outcome`, `asgi_send_order_after_result_and_watcher_join`, `real_uvicorn_chunked_requests_and_disconnects` | Real loopback raw chunked body and connection disconnects, synthetic empty final chunk and exclusive receive, all tested result/error and send orderings. Plain guard run is the streaming opt-out. |
| E12 | Adapter `http_error_rendering` (default and configured Retry-After); `invalid_retry_after`, `timeout_and_saturation_cleanup_and_retry_after`, `real_uvicorn_chunked_requests_and_disconnects` | Controlled HTTP codes, body categories, sanitization and eligible positive delay; not aggregate HTTP error-rate measurement. |
| E13 | Engine retained work and unsolicited cancellation checks, new fixed-seed model and trace replay, real repeated abandonment/drain and crash cases. Earlier CI/Docker references in checklist and [resource-certification record](resource-certification.md) | Bounded local count/correctness evidence only: approved native matrix repetitions, live Linux limits certification, resource accumulation trends, cold/laden endpoint latency and reference-load evidence not established here. |

## Reproduce the local repetition runs

From a candidate checkout, activate an environment with the versions above and
run the following using its `python` (actual interpreter here was
`/tmp/pycompute-guard-verify-G8cZPy-env/bin/python`). Do not use a system Python 2
binary. `set -e` makes the shell stop on the first failed repetition. The
`-k` predicate deliberately excludes non-race packaging, constructor/response
matrix and real server/worker tests from the 100-repeat group.

```sh
set -e
export PYTHONPATH=src
PY=python
for i in $(seq 1 100); do
  echo "rep=$i"
  "$PY" -m pytest -q tests/unit/test_engine.py tests/unit/test_guard_trace.py \
    tests/integration/test_fastapi_adapter.py \
    -k 'not real_spawn and not real_uvicorn and not optional_import and not example_post and not invalid_retry_after and not adapter_construction and not http_error_rendering'
done
for i in $(seq 1 10); do
  echo "rep=$i"
  "$PY" -m pytest -q tests/integration/test_spawn_engine.py \
    tests/unit/test_guard_trace.py::test_trace_real_spawn_running_abandonment \
    tests/integration/test_fastapi_adapter.py::test_real_uvicorn_chunked_requests_and_disconnects
done
"$PY" -m pytest -q tests/unit/test_mvp_reliability.py -k seeded
for i in $(seq 1 10); do
  echo "rep=$i"
  "$PY" -m pytest -q tests/unit/test_mvp_reliability.py::test_real_spawn_exception_serialization_and_closure_rejection
done
for i in $(seq 1 100); do
  echo "rep=$i"
  "$PY" -m pytest -q tests/unit/test_mvp_reliability.py::test_foreign_event_loop_cannot_run_or_close_guard
done
"$PY" -m pytest -q tests/unit/test_engine.py tests/unit/test_guard_trace.py \
  tests/integration/test_fastapi_adapter.py tests/integration/test_spawn_engine.py \
  tests/unit/test_mvp_reliability.py
```

The new model independently predicts FIFO waiting identities, accepted work,
caller settlement, exact submission order and counts, and backend-retained
payload bytes, checking each transaction after acknowledgement. It varies Q
by seed; settles 1,000 generated actions per seed (ten seeds 0–9), includes
repeated abandonment, uses elapsed owner-loop deadlines rather than arbitrary
wall-clock waits, and checks that the timer/token disappears when no live
caller remains. At completion it drains without resetting capacity and replays
the scalar ownership trace independently of the scheduler dictionaries. The
pytest seed node ID and transaction note identify a failing sequence. This
model serializes completed owner transactions and does not replace the
barrier-based tests of intervening handoff/ack races. Its bounded fixed-size
payload check is not an RSS or memory leak measurement.

## Results and limitations

| Local group | Repetitions | Observed results |
| --- | ---: | --- |
| Controlled engine/trace/adapter selection | 100 | 56 passed per repetition, 39 deselected; 5,600 passing test instances, no failure/skip. |
| Existing real worker lifecycle + real Uvicorn HTTP (fake backend) | 10 | 6 passed per repetition; 60 passing instances, no failure/skip. The real worker cases include 30 abandonment/drain waves over the 10 invocations of the three-wave test. |
| Fixed seed model | 10 seeds | 10 passed, 10,000 generated ownership transactions, plus final drain/cleanup. No dropped trace rows. |
| New exception-serialization/closure real spawn case | 10 | 1 passed per repetition, no failure/skip. |
| New foreign-event-loop case | 100 | 1 passed per repetition, no failure/skip. |
| Combined targeted regression | 1 | 111 passed in 9.16 s; no skip. |

The repeat groups contained zero observed invariant violations. The backend
ledger tests prove zero guard-initiated cancellation calls, no replacement
of retained abandoned work, and zero remaining ledger entries after confirmed
join. Unproven generation retirement tests deliberately keep reservations,
verify fail-closed admissions and do not interpret retained slots as leaks.
Real subprocess checks compare before/after `multiprocessing.active_children()`
and worker PID witnesses; no additional active children were observed in those
cases. They do not establish an independent OS-wide process-group census for
all failures. Trace replay asserts each recorded scheduler ownership transition,
including no duplicate retire, bounded S/Q and no expired promotion. No
memory, throughput or latency improvements are inferred from test execution
wall time.

Temporary local repetition logs (captured stdout/stderr; not published
reference benchmark artifacts):

| Local path | SHA-256 |
| --- | --- |
| `/tmp/pycompute-mvp-race-repetitions.log` | `811a61254776ea81ba3dd8074875905267753f16e4dc37a55663067663203b96` |
| `/tmp/pycompute-mvp-spawn-repetitions.log` | `febebc5435f1f3603040b64b6258b7250a896423320ead3e1c833444fc6b91ae` |
| `/tmp/pycompute-mvp-supplemental-repetitions.log` | `a859f51202449212a8eddd1d86dc5d88eebcffa00b9e5337f3aca6b18e559ce6` |

This slice does **not** complete the full [validation roadmap](design/06-validation-roadmap.md): local repetition
counts do not transfer to the other Linux/macOS/Windows/Python combinations;
no fresh Docker live-limit certification, real partial-spawn-manager fault
injection, externally supervised hung-generation cleanup, broad OS-wide
orphan census or long-run memory/timer/RSS trend was performed. Dedicated
reference-scale throughput, latency, CPU, memory, overhead, cold-spawn and
30-minute saturation/abandonment trials are separate evidence, not replaced
with this bounded run. Earlier independent reviews/CI are explicitly distinct
from these local results; a final candidate still needs the applicable
correctness and release-scope verification.
