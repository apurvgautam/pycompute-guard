# Real partial-startup retirement evidence (E08/E09)

Date: 2026-12-07. Code baseline: `6d7f7d15db1473d1d7fff0b257e4bd9027e6c460`.
The companion regression test is `tests/integration/test_partial_startup.py`.
This is one local implementation evidence slice for the narrowed MVP scope.
It does not change production code and is not an independent gate verdict,
full supported-matrix evidence, or a new public cleanup guarantee.

## Fault boundaries and expected outcomes

Each isolated scenario creates a real `ComputeGuard` with S=1 and Q=0,
and allows the actual CPython `ProcessPoolExecutor.submit` to register
its initial probe and start the real spawn worker. At a precisely observed
boundary, the control lane pauses while the live child independently writes
its PID and parent PID witness. The owner loop attempts a valid, importable
application call during STARTING; this must be rejected without a backend
submission or an application invocation. The test then releases the boundary.

| Fault parameter | Injection | Required public behavior and independent retirement observation |
| --- | --- | --- |
| `after-launch` | The real `Process.start()` succeeds. Its test-local wrapper raises before the executor registers the child, while the manager is still absent. | STARTING → FAILED, `start()` raises `ShutdownError`, `shutdown(wait=True, cancel_futures=False)` returns with the exact worker's exit sentinel **not signaled**. Further `run()` and `close()` fail while the worker is still alive. |
| `before-manager` | The initial child is registered, but a fault in the real manager constructor boundary prevents manager creation. | Same conservative result; actual shutdown return without joining the live process is not proof. |
| `initializer-crash` | The manager constructor executes normally; the real worker's test initializer waits for the startup gate, then exits with code 23 before any probe completes. | STARTING → FAILED → CLOSED, `start()` raises `UnavailableError`, exactly one real shutdown returns with the worker's exit sentinel **already signaled** and exit code 23. Subsequent `close()` is idempotent. |

The first two cases do not require two-worker capacity or a successful
initial probe. They reproduce the partial-launch/no-manager ambiguity with
one actual worker; the existing two-worker live-peer crash cases still
provide distinct evidence for ordinary initialized-pool failure. The third
case is the positive retirement comparison: a startup failure is not in itself
proof that retirement must remain unconfirmed.

## Evidence and isolation

- The pool submission wrapper records function identities, requires exactly
  one `_probe` submission and no `execute` submission, and otherwise calls
  the real implementation. The application function independently writes a
  marker on invocation; its absence is asserted before, during and after
  cleanup. No application slot is reserved or dispatched. The startup
  resource report records zero checked workers, the trace never reaches
  READY, and the guard admits no work on the failed generation. Duplicate
  `start()` is rejected in both terminal states.
- Private CPython fields are used **only to validate the injection location**
  (child registration and manager absence), not as termination proof. The
  harness records the actual `multiprocessing.Process` objects when
  `Process.start()` returns, independently of the executor's process table.
  The worker emits its own PID/parent witness from inside the spawned target.
  The shutdown wrapper delegates to real `shutdown` and inspects the exact
  process exit sentinel immediately after return. The OS process handle,
  exit code and `join()` provide retirement evidence. A trace assertion alone,
  PID disappearance, executor field reset or completion of a Future would
  not be sufficient.
- On an unconfirmed retirement, the test verifies the trace reports
  `shutdown_unproven` (never `shutdown_proven`), FAILED persists, and a later
  `close()` still raises. The harness, not the guard, then terminates and joins
  the same captured child. It checks the signaled sentinel, recorded exit code
  and empty scenario `multiprocessing.active_children()`. Even **after**
  harness cleanup the original guard must stay FAILED and refuse reuse. The
  confirmed case has `shutdown_proven` exactly once and requires no harness
  termination. Neither case counts test-harness cleanup as product retirement.
- The pytest process runs every scenario inside a fresh, separately spawned
  process. The tests use finite boundary waits (10–12 seconds), an external
  35-second scenario join deadline, and bounded termination/join escalation
  for that exact scenario process. Worker targets run the original
  CPython worker with an additional test-only watchdog daemon: should the
  scenario parent disappear, it exits on the parent's actual process handle
  or its own 50-second wall-clock bound. The normal success conditions require
  no watchdog marker. On any watchdog failure, the test fails and does not
  claim retirement evidence; the parent's death is not counted as proof of
  any worker's exit. Both cleanup layers signal only their own actual spawned
  process handles, never numeric PIDs or globally enumerated children.
  The resource tracker used by multiprocessing is not a pool worker.
- This harness is intentionally local and synthetic; tests do not add a
  production hard close timeout, worker termination service, or automatic
  pool replacement. E08/E09's other requirements (e.g. live-peer crash,
  retained reservations and cancellation races) are assessed separately in
  [existing reliability evidence](mvp-reliability-evidence.md).

## Local run record

Native macOS 26.5.1 arm64; CPython 3.14.6 standard GIL
(`Py_GIL_DISABLED=0`), pytest 9.2.0, pytest-asyncio 1.5.0.
The command uses the candidate checkout's source, not the installed package:

```sh
set -e
export PYTHONPATH=src
for i in $(seq 1 10); do
  echo "rep=$i"
  python -m pytest -q tests/integration/test_partial_startup.py
done
```

The actual environment was `/tmp/pcg-verify-venv/bin/python`. The final test
version passed all three cases in each of ten fresh pytest invocations
(30 passed, zero skips/failures); each invocation independently spawned the
three scenarios. No test-harness watchdog fired.

The test explicitly skips non-CPython or versions outside 3.11–3.14, or missing
required CPython worker/manager boundaries. Skips are not successful runs.
Within the supported matrix, changed injection semantics, insufficient actual
startup conditions or an unconfirmed watchdog cleanup are failures, not silent
substitution with a fake executor. Multiprocessing spawn, exact process handles,
sentinel waiting and local file witnesses are designed to work on the approved
macOS/Windows/Linux matrix, but the eleven other approved combinations and
their required ten repetitions remain **unverified in this evidence slice**.
CI execution of one run per case is not proof of those repetitions. Independent
review of the exact candidate, with the remaining scope 07 requirements,
continues separately.
