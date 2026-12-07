# Supplemental standalone async microbenchmark and cold-start observations

This candidate compares the actual public async `ComputeGuard.run` path against
awaiting a direct stdlib `ProcessPoolExecutor` via `loop.run_in_executor`. It is
independent of FastAPI/HTTP, and **not** the four-condition HTTP overhead or
open-loop load acceptance protocol described in [design 06](design/06-validation-roadmap.md).
Neither the smoke nor a longer run establishes reference certification, passes
P1-G, or proves an improvement.

## Inputs and run plan

Consume the **original** frozen workload artifact from
`benchmarks.calibrate workload` (or smoke workload stage, with `--smoke`). The
tool verifies the indexed workload data, frozen checksums, profile settings,
and underlying CPU sample accounting, retaining an exact snapshot of the original evidence.
Observational Python/platform/architecture/logical-CPU facts must match;
this does not prove physical-host identity or isolation.
The common importable function `benchmarks.calibrate.task` executes the
deterministic integer workload, returning checksum, worker PID, worker start/
finish and elapsed CPU observations in both modes. The exact operand,
iterations, payload of repeated byte 7 (including actual 64 KiB bytes for
serialization), and expected checksum are frozen, not recalibrated. Mixed
classes strictly alternate in each phase, beginning in the frozen seeded order.
Rates R are unnecessary for this *closed-loop fixed-work* comparison.

Example nonreference smoke, run from the repository root in a compatible
development environment:

```sh
python -m benchmarks.calibrate smoke --output /tmp/pcg-standalone-calibration-001
python -m benchmarks.standalone --workloads /tmp/pcg-standalone-calibration-001/workload/workloads.json \
  --output /tmp/pcg-standalone-smoke-001 --profile mixed --slots 1 --smoke --execute
```

With a separately prepared, independently validated reference environment
and original non-smoke frozen workload:

```sh
python -m benchmarks.standalone --workloads /evidence/host-a-workloads/workloads.json \
  --output /evidence/standalone-primary-plan --profile primary --slots 3
# Plan only above. If reviewed and explicitly approved for execution:
python -m benchmarks.standalone --workloads /evidence/host-a-workloads/workloads.json \
  --output /evidence/standalone-primary-run --profile primary --slots 3 --execute
```

Specify a new output directory for every invocation. Plan-only creates the
input snapshot and fixed schedule without starting any trial. Execution
rebuilds the plan from the identified frozen inputs and pins its hash before
launch; retain and review both plans. No auto sweep across profiles/envelopes.
S=3 or S=1, guard Q=2S, direct spawn max workers=S. Smoke is explicitly S=1.
A non-smoke run has five fresh paired repetitions for the warmed benchmark
and ten independent fresh cold probes **per mode**, with seeded balanced
order of modes within pairs (smoke: one warm pair and two cold pairs).
Each trial starts a new Python app process and pool, never reuses a worker
from another trial. The parent preflights the requested guard budget; the guard
startup must confirm S/Q exactly.

## Matching and observation boundaries

- Both modes have policy deadlines disabled (queue/response unlimited), no
  abandonment, no retries or call timeout, no guard private trace. Submit
  in batches of at most S async calls, await **all** results, then submit the
  next batch. There is no intentional queueing and the direct executor
  cannot accumulate more than S outstanding calls; Q is the guard's
  configured extra waiting capacity, not another load-generator allowance.
  This exercises successful delivery overhead, not queue/deadline/overload
  semantics. The same worker wrapper returns identical serialized observations
  with a different PID/time for each execution; guard context checks and its
  internal handoff/serialization are intentionally included.
- Warmed fixed-work phase: fixed 48 calls per worker/class to warm up, then
  1,000 measured calls per class; for mixed, twice these total counts in
  alternating order. Smoke uses eight warmup calls per worker/class and eight
  measured per class. Require every configured worker to return a correct
  warmup result, no new worker IDs during measurement and no overlapping
  invocations in one worker. S limits concurrent invocations and batch size.
  Timing excludes startup/warmup/close, includes batched submission, common
  per-call row writes and awaiting results. Throughput is measured correct
  count divided by the actual fixed-work wall elapsed time. This is neither
  the 60 s/180 s open-loop protocol nor saturated R calibration. Latency
  starts immediately before logging a submit and forwarding a call, ends at
  return from its async await. Worker start/finish and CPU duration are
  independent same-host observations, not executor future flags. p50/p95/p99
  nearest rank require at least 2/20/100 samples respectively; otherwise
  null; the sample count is explicit. Mixed per-class counts and distributions
  are separate. For complete valid paired trials, report ratios and range
  descriptively, without numeric overhead thresholds.
- Cold probe: fresh app/pool per probe, **one** identical frozen workload
  invocation, no warmup. Clock starts before direct pool construction or
  guard construction/start in the already running event loop. It excludes
  Python interpreter/import time. Readiness is constructor return for the lazy
  direct pool (**not worker readiness**) and successful guard start after
  initial pool/context verification. These readiness observations are
  deliberately non-equivalent; the common end-to-end measure is elapsed
  time from start to first correct result returned to async caller. The
  direct first call may spawn only one configured worker; guard startup
  creates/verifies all S. Results retain both timestamps, never infer readiness
  from a first result or silently compare them as identical worker startup.
  Warmed first-call timing is not counted as an independent cold sample.

## Evidence and cleanup

Manifest identifies environment observations, source/commands, settings,
loaded guard and checkout source hashes, dependencies, execution intent and seed; plan records exact matched settings,
frozen inputs, per-trial IDs/order and watchdog. Each trial writes raw submit
and terminal events with phase/class/ID, parent and worker clocks, actual
checksum and invalid reason, plus a summary with occupancy, warmed worker
coverage, accounting, readiness, first result and shutdown timestamps.
Each child supervisor retains exit status, stdout/stderr, whether an external
watchdog fired or cleanup was attempted, and observed process-group
disappearance. Ordinary close uses guard.close or pool shutdown(wait=True,
cancel_futures=False); no release is forced. This is POSIX-only candidate
tooling. A 60 s smoke / 3600 s non-smoke per-trial watchdog may use external
SIGKILL of its isolated process group solely for test containment. A watchdog
or external cleanup invalidates the trial and stops subsequent trials; even
successful external cleanup is not proof of in-app retirement or safe reuse.
The observed disappearance check is not proof against arbitrary detached
processes. Invalid or incomplete runs retain partial artifacts and reasons,
withhold paired comparisons, and return nonzero. Never retry by overwriting
an evidence directory. If externally interrupted before finalization retain
the partial artifacts and independently verify cleanup.

`results.json` records plan hash, execution status, per-trial status and
cold summaries/paired descriptive analysis; `sha256.json` indexes all output
files except itself. Hashes check integrity only, not authenticity.
Original calibration evidence, plan and execution outputs must be retained.

Unverified scope: reference Linux hardware/quotas/topology/idle state, native
and Compose OS controls, independent process containment, exact release
artifact/dependency lock, and the reference workload/rate approvals. This
microbenchmark provides only a supplement to HTTP lanes and their separate
resource sampling/trace/invariant accounting; it does not report policy queue
latencies, full-process CPU cost, memory metrics, formal tail significance, or
client deadline semantics. No reference runs are triggered by test execution.
