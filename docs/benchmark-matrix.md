# P1-07 single-app matrix preregistration and bounded local smoke

This is **planning and local evidence tooling**, not reference execution or an
acceptance harness. See [the proposed validation protocol](design/06-validation-roadmap.md)
and [existing runner](../benchmarks/README.md). The matrix planner consumes the
original frozen, indexed workload/rate calibration stages, using the same
validator as the HTTP runner; it never recalibrates and never uses candidate
measurements to choose R, rates, iterations, seeds, or durations.

## Preregister one environment

From the repository root in the candidate's dedicated benchmark environment:

```sh
python -m benchmarks.matrix plan \
  --workloads /evidence/host-a-workloads/workloads.json \
  --rates /evidence/host-a-native-primary-rates/rates.json \
  --deployment native --envelope primary --seed 3457 \
  --output /evidence/host-a-native-primary-plan
```

This writes only `plan.json` and its `sha256.json` index in a **new** directory.
Every block has an exact argv recipe (or a reason it cannot run), common seed and
mode ordering, frozen rate, sample-count calculation, and lane. The manifest
pins Python/platform, candidate source and roadmap hashes, git HEAD, paths and
hashes of the calibration evidence, repetition rules and proposed thresholds.
The recipe is deterministic for the same inputs, source, interpreter, seed and
output location; raw trace bytes are generated and pinned by the HTTP runner
before each block starts. The runner's JSON writer (including for the trace)
uses explicit UTF-8, LF line endings and a final LF, matching the matrix's
smoke trace hash even on hosts whose text-mode writes default to CRLF. The
versioned generator, calibration, seed, and timing parameters determine that
common trace independently of all mode outcomes.
Keep the original calibration and preregistration together. Hash indexes are
integrity aids, not authentication.

For each *independently prepared* native and Compose primary and constrained
envelope, freeze its own rate stage and its own plan. Hybrid is an additional
operator-labelled plan where applicable, not a way to merge deployment results.
The primary four-CPU/4 GiB lane uses S=3, Q=6; constrained two-CPU/2 GiB uses
S=1, Q=2. Rate validation checks the observed calibration environment and slots
and queue, not the actual OS isolation/limits. The plan **never executes** a
reference recipe: no plan execution, retry, host targeting, SSH/container
launch, OS-control setup or automatic matrix dispatch commands are supplied.
Even for an unblocked row, launching the recorded argv manually requires
independent preflight, a fixed candidate, approved protocol/thresholds and
authorization of the exact reference environment and workload first. The runner
will create its own fresh output directory below the sibling
`<plan-directory>-trials/`; the plan's hash index is unchanged. Do not execute
the generated example merely because the plan command succeeded.

For a plan-format dry run using the existing calibration **smoke** artifacts add
`--calibration-smoke`. That permits smoke artifacts explicitly, and leaves all
ordinary/soak recipes planned or blocked; it does not qualify reference R.

## Freeze one native reference block for review

From a clean candidate checkout, in the original strict rate-calibration
runtime and affinity, use the original non-smoke native/primary evidence.

```sh
python -m benchmarks.reference_block \
  --plan /evidence/host-a-native-primary-plan \
  --workloads /evidence/host-a-workloads/workloads.json \
  --rates /evidence/host-a-native-primary-rates/rates.json \
  --output /evidence/host-a-native-primary-block
```

This command reconstructs all 210 rows and freezes only
`primary-H-0.7R-rep-01`. It checks both calibration producers, preserves the
preregistered 1.0R plan and generates one canonical trace at 0.7R with the
selected row's seed, duration and four-mode order. All four run descriptors
are `BLOCKED_NOT_RUN`. Host controls, generator isolation, real timing and
reference acceptance still require independent evidence. Runtime checks use
Git and Python's local platform discovery, which may invoke fixed system
probes. The materializer starts no benchmark roles.

Use original input trees and an existing output parent under trusted
ownership. Keep them and the checkout stable throughout materialization.
Use a fresh private output directory outside the inputs and matrix trial tree.
The command publishes the unchanged plan and plan index, calibration byte
snapshots, trace, block descriptor and final `sha256.json`. Keep the original
full indexed calibration trees and retain the printed index digest separately.
Preserve any interrupted directory as incomplete evidence and use a fresh
destination for a new materialization.

`benchmarks.reference_witness.validate_attempt` replays synthetic lifecycle
records for this block. Its inputs bind `block.json` by digest, use the mode
order from `runs` and take the duration from the verified plan row. The
caller supplies independent trial, role and proof pins and a synthetic clock.
After four cleanly sealed positions it returns `RECORDED_PENDING_REVIEW`.
The [in-memory fixtures](../tests/test_benchmark_reference_witness.py) show
the required inputs. Live launch, observation and acceptance require a
supervisor and separate evidence.

### Bind a sealed block to synthetic replay

`benchmarks.reference_supervision.replay_sealed_attempt` accepts the final
index and its 13 files as bytes in memory, a canonical v1 operator request,
and a canonical v1 bundle of four expected trials. Retain the reviewed
request and trial bundle digests, candidate, attempt ID and boot ID
independently. Pin the output of strict materialization and review the
environment, calibration, scope, observation, ownership and cleanup evidence
before retaining the request digest. The nine calibration snapshots omit the
raw samples and calls needed for strict reconstruction.

The adapter checks the sealed bytes and derives the four mode positions and
measurement duration from the selected row. It checks role inventory pins,
trial digests, and setup, drain, teardown, verification and overall timing
limits before passing the synthetic witness records to replay. Binding failures
return `BLOCKED` with zero seals and unknown cleanup. Replay can reach
`RECORDED_PENDING_REVIEW`. The stored evidence digests and storage budgets
remain inputs for the operator's review. Live supervision requires separate
evidence for ownership, observed cleanup and attempt reuse, and separate
authorization. The [supervision fixtures](../tests/test_benchmark_reference_supervision.py)
demonstrate the request and trial format using the frozen 1,429-second row.

## Finite block schedule

Each block is one HTTP runner invocation containing all four modes: unmanaged
stdlib spawn, bounded stdlib FIFO comparator, Uvicorn concurrency limit, and
ComputeGuard protected. Each uses a fresh server/pool, same seeded trace and
10 light requests/s. Policy-incompatible paths remain labelled; this is not
evidence that admission semantics match.

For each of the five frozen profiles (short, primary, long, mixed,
serialization) the ordinary schedule is:

| Lane | Offered compute rate | Injected abandonment | Queue/response policy |
| --- | --- | --- | --- |
| H | 0.25R, 0.7R | None | Enabled, 1 s / 3 s where exposed |
| midpoint | 1.0R | None | Enabled; descriptive |
| O | 1.5R, 2.0R | None | Enabled |
| A | 0.7R, 1.5R | floor(10%) per phase, 50 ms deadline | Enabled |
| H-policy-off | 0.7R | None | Unlimited where exposed |

Five repetitions per profile/lane/rate: 200 ordinary blocks (800 fresh mode
trials before accounting for blockers). Repeat IDs and seeds are shared through
a profile's ordinary lanes, allowing paired H 0.7R versus O goodput comparison;
modes in a block see exactly the same trace. For repeats 1–4, independently
randomized rotations of an initial shuffled order give each mode each position
once. Repeat 5 uses an extra randomized ordering (five repeats cannot exactly
balance four positions). The planner deterministically searches seeds giving
those orders under the current runner's `random.Random(seed).shuffle` contract.
Freeze the interpreter and generator; do not choose another seed after seeing
results.

Each ordinary block warms 60 s and measures at least 180 s. The common
measurement duration is extended to an integer number of seconds sufficient for
1,000 *offered* compute calls per populated class (2,000 total alternating calls
for mixed) and 1,000 light requests, computed from frozen rate and class order
before execution. It is common to all modes and repetitions of that profile/
rate. Actual correct-success counts may be smaller; do not invent tails,
represent offered counts as successful sample sizes, or restart until valid.
Drain up to 120 s separately; observe worker coverage in warmup and verify
lifetime accounting, actual successful samples and cleanup from raw evidence.

Two additional blocks per profile, once each (ten blocks, 40 mode trials),
use fixed 30-minute measurement:
- **T** at 1.5R with the same 10% abandonment schedule, saturated/cancellation
  churn in **each** mode, not healthy.
- **H-30min** at 0.7R without injected abandonment: a distinct healthy run.
  The current all-mode runner includes comparators as well as the required
  protected condition.

Total 210 planned blocks per environment, including rows blocked by runner
limits. No expensive schedule is auto-dispatched. These extra profile and
comparator soaks are explicit planned coverage, not scope reductions.

### Blocked coverage

Every row exceeding the runner's supported rate (0.1–500/s), slots (1–4),
queue (0–32), duration (1–1,800 s), 100,000-arrival ceiling
(`(rate+10)*(warmup+duration)`), or minimum offered-count requirement has a
`BLOCKED_RUNNER_LIMIT` status, explicit reason(s) and null argv. This can
affect ordinary short/mixed overload, durations extended at slow rates, and
30-minute saturated runs. It is not resolved by shortening required runs,
chunking independent traces as if continuous, or increasing local safety
limits without a new reviewed harness/version and plan. The common 512-credit
cap (limits pending + unresolved transport) can still censor trials; retain and
invalidate those runs rather than relaxing the cap after observing them.

The plan lists explicit blockers for F recovery (0.7R, at least ten repetitions
per supported controlled failure scenario), cold-start probes (ten fresh
starts, readiness/first correct result), matched standalone async non-HTTP
comparison, and the separately required 1.5-CPU fractional-quota experiment.
Those facilities and their controlled environments are not implemented by this
planner; no silent omissions or substitution of HTTP warmup or constrained
two-CPU measurements. Each unplanned native/Compose primary/constrained
environment remains blocked until its distinct calibration, preregistration,
preflight and raw evidence exist.

## Bounded local orchestration smoke

Only this fixed smoke batch can execute via `benchmarks.matrix`. First use
the separate [calibration smoke](../benchmarks/README.md#standalone-calibration-candidate-tooling),
keeping its original work directories. Then:

```sh
python -m benchmarks.matrix smoke \
  --workloads /tmp/pcg-calibration-smoke-001/workload/workloads.json \
  --rates /tmp/pcg-calibration-smoke-001/rates/rates.json \
  --deployment native --envelope constrained --calibration-smoke \
  --output /tmp/pcg-matrix-smoke-001
```

Native/constrained POSIX **smoke** calibrations only. The batch fixes two blocks
(long and mixed 0.25R, policy-off, one repetition each), each with 1 s warmup,
2 s measurement, 20 s drain, S=1, Q=2, cap=256. Rates above 200/s are blocked
rather than automatically downscaled; the two-block upper bound is eight
fresh server runs and at most 630 offered calls per mode/trace. These timings
are far too short for reference tails. The batch executes only the existing
loopback runner, sequentially, with no arbitrary commands, target or
load-generator settings accepted from CLI. It does not dispatch a persisted
JSON plan; it freezes and executes its own two small recipes. A smoke invalid
trial may reflect the local environment/comparator or instrumentation, and is
not by itself a library defect.

`plan.json` is written before first launch, with expected raw trace hashes for
the small smoke blocks. The tool checks candidate source and frozen calibration
integrity before each invocation and validates the runner's own evidence index,
manifest settings, mode order, calibration and trace hash, the full copied
comparison projection against each mode summary, offered counts against
the plan, and exit-status consistency with invalid reasons. The copied
comparison must match the projection for the runner manifest's exact schema:
historical v6 uses the original five fields; v7 adds `guard_trace` (an object
for protected, explicitly null for comparator modes). Missing, extra or changed
projected fields, a wrong trace value type, or missing/unknown runner schema
block continuation even if files were reindexed. This is a consistency check,
not independent replay of the private trace.
Each block's stdout/stderr is retained in a separate log; all raw runner files
remain under `trials/`, including invalid/censored outcomes. Continuation after
a locally invalid block is allowed only if cleanup evidence for all modes is
present and block identity/integrity checks agree; otherwise the next block is
recorded NOT_RUN. This is an observed process-group cleanup check, not a
guarantee against arbitrary detached subprocesses or an independent watchdog.
`results.json` links the immutable plan hash, exit codes, statuses and reasons;
`sha256.json` indexes the completed evidence directory. New directories are
mandatory, no automatic replacement or retries. If externally interrupted or
aborted before final index creation, retain the partial directory as incomplete
evidence and independently verify process cleanup before proceeding. Nonzero
exit means not all local smoke blocks are valid.

## Proposed gates and reporting requirements

The planner records the roadmap thresholds as **proposals**, not acceptance
decisions. Numeric P1-G comparisons apply to the native and Compose
**primary 100 ms/small payload, four-CPU** reference lanes separately; other
cells still require correctness and raw evidence.

| Lane | Roadmap proposal |
| --- | --- |
| H | Protected at least 99% offered correct success, at most 1% unsuccessful; zero incorrect checksums. Light p95 ≤100 ms, p99 ≤250 ms. |
| H-policy-off 0.7R | Protected/bounded correct goodput ≥0.90; successful p95 ratio ≤1.25; CPU seconds/correct completed invocation ratio ≤1.20; incremental peak memory ≤max(20%, 32 MiB). |
| O | Account 100% caller/guard outcomes; correct goodput ≥80% of paired H 0.7R; no unexpected 500s; p95 immediate rejection ≤100 ms if observed (report zero rejections separately); light p95 ≤100 ms, p99 ≤250 ms. |
| A | Intentional disconnects separate; no extra unintended errors; lifetime accounting holds, no ≥99% success criterion. |
| T and separate H-30min | Bounded counts, no live records/children after confirmed drain; within-run last-five-minute median memory ≤first stabilized-five-minute median + max(10%, 32 MiB), fixed payload/load. |

Require zero correctness invariant violations in every trial, and retain all
failed/invalid/censored trials. The roadmap proposes median paired block ratio
gates, at least 4/5 individual pairs passing, and no individual exceeding 2×
its ratio limit; absolute response bounds apply to each specified lane.
Report medians and ranges across five trials, per-run percentiles and actual
sample sizes, and paired ratios/ranges, not pooled percentile averages.
Missing observations, non-equivalent semantics, too few successes, unsupported
metrics (including full CPU/correct invocation and stabilized-memory windows),
unqualified environments or unexercised cells remain BLOCKED. This tool does
not aggregate, score or claim those gates, supply a reference installation lock,
verify host controls, or stand in for fresh independent acceptance verification.

```sh
python -m pytest -q tests/test_benchmark_matrix.py
```

Unit tests cover deterministic scheduling, sample counts, blockers, fixed smoke
recipes/trace hashes, and retention/stop behavior without asserting timing or
reference performance.
