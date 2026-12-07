# P1-07 indexed matrix reporting

This is an offline, **descriptive** reporter for the [matrix preregistration
and local evidence](benchmark-matrix.md). It does not execute a plan, launch
a worker, recalibrate, measure an environment, or authorize reference
acceptance. The proposed [P1-G protocol](design/06-validation-roadmap.md)
remains subject to approval and independent reference verification.

From the repository root, using the benchmark dependencies, analyze an
existing indexed plan and its matching evidence:

```sh
python -m benchmarks.report --plan /evidence/native-primary-plan \
  --output /evidence/native-primary-report
```

The trial directory defaults to the frozen plan's `trial_root`. Use
`--trials /evidence/relocated-trials` when the original evidence has been
copied without modifying it. Index keys use the evidence producer's
native relative path spelling; cross-OS copying/analysis of indexes is not
a supported compatibility claim. For a completed indexed local matrix smoke, use
its directory as `--plan`. A plan with **no** trials is also valid input:
it produces an explicitly incomplete coverage report. No reference trial
execution is implied or supplied.

The output must be a new directory outside the plan and trial trees. It
contains `report.json` (schema v1), `report.md` (human-readable summary) and
`sha256.json` (both output digests). The JSON records the plan/index/result
hashes, candidate/source/roadmap hashes, reporter hash, and each available
trial's index/trace hash. Keep original indexed evidence and its immutable
calibration stages: hashes are integrity aids, not authentication.

## Evidence and eligibility

The reporter verifies the complete plan directory's index first; if that
index is missing, corrupt or incomplete, the plan cannot be trusted and
report generation fails. A smoke index covers the whole captured batch; an
inability to verify that index also blocks the report. Separate trial
directories under the reference plan's sibling trial root each have their
own index. With a trusted plan, missing or unreadable trial evidence is
accounted for rather than silently skipped.

For each matching indexed block the reporter checks the pinned candidate,
Python/platform, seed, rate, profile, envelope, limits, policy and mode
order; compares calibration hashes against the runner's copied snapshots;
and checks the trace hash and scheduled per-class counts. Smoke plans also
pin expected trace bytes. For ordinary plans the runner pins the actual
trace before the first mode; this reporter checks those bytes against that
manifest, not a newly generated trace. Evidence is linked to historical
candidate hashes, not required to match today's source checkout. This is
not a second raw replay oracle or a certification of hardware controls,
dependency lockfiles, semantic parity, worker warmup coverage or the
authenticity of input evidence.

Both runner schema v6 and v7 are supported. For each mode the comparison
projection must match the indexed summary. Schema v6 protected guard
internals are unavailable; this does not invalidate older otherwise valid
local observations. Schema v7 requires a valid protected `guard_trace`
replay object, null comparator traces, and the indexed protected
`guard-trace.jsonl`, `guard-trace-metadata.json` and
`guard-trace-accounting.json` files. Replay status/closure, dropped or
missing event counts, metadata/event totals, and compute accounting
coverage and outcome counts must agree. This is a consistency check of
runner evidence, not an independent event-level replay.
The raw logs/accounting files must be indexed. Checksums, class counts,
outcome sums, successful goodput and latency sample counts are checked
for consistency. Cleanup observation, runner
invalid reasons and (for smoke) the frozen orchestration results are
retained. This consumes the runner's observed ledger/trace checks, not an
independent assertion that execution and ownership were correct.

Every planned block appears with its original profile/lane/rate/repetition,
seed and one status:

- `BLOCKED`: explicitly blocked recipe (including its reasons).
- `NOT_RUN`: orchestration recorded that continuation did not occur.
- `MISSING`: no trial directory for a runnable recipe.
- `INVALID`: evidence/provenance inconsistency, failed local validation
  or incomplete cleanup; reasons are recorded.
- `CENSORED`: the local safety-credit cap caused unsent arrivals or
  invalidation; never a successful overload trial.
- `VALID_LOCAL_ONLY`: all four mode summaries locally validate and agree
  with the evidence; **not** certified reference evidence.

Unplanned directories are flagged but not incorporated. Individual mode
statuses and available observations remain in the per-block JSON even
when another mode invalidates that block. For conservatism, **all** mode
metrics from that block are excluded from aggregates and paired ratios.
A failed/incomplete observation is neither zero throughput nor a valid
repetition. No retry, filtering by performance or substitution takes
place. Missing distributions are null/unavailable, not zeros.

## Aggregates and comparisons

Results are grouped by profile, lane and rate multiplier within one
deployment/envelope plan; no pooling across environments. Mode-level
compute/light and workload-class results give run counts, offered/sent,
correct goodput, successful and unsuccessful fractions, outcome counts and
fractions (denominator: offered; divide unsuccessful count directly by
offered, including at the exact 1% boundary), and both actual-send and scheduled-send
latency distributions. Actual successful sample counts and each run's
p50/p95/p99 are retained; medians and ranges summarize **run-level**
percentiles, never a pooled request percentile. Missing values do not
contribute to a statistic. Intentional disconnect outcomes stay distinct
from client timeouts and errors.

The JSON retains sampled resource and worker observations with their
specific labels and aggregates their scalar measurements; sampled live-tree
CPU delta is **not** total CPU per correct invocation; summed RSS is
**not** unique memory or a proven full-window peak. No CPU or memory ratio
is computed from these partial metrics, nor is a stabilized-window soak
trend inferred.

Two comparisons are defined:

- Protected/bounded within explicit policy-off, no-abandonment blocks
  (including local policy-off smoke): the same trace and all offered
  compute calls correctly completed by both modes are required. Report
  correct-goodput ratio and actual-send successful p95 ratio, with actual
  numerator/denominator sample sizes. This does not prove exact admission
  semantics; small samples remain descriptive.
- Protected overload O versus protected H 0.7R: pair only the same
  profile, seed, repetition, frozen reference rate and observed environment/
  dependency metadata within one plan, without abandonment or policy-off.
  Report paired goodput ratios, not an overload/healthy latency-overhead
  claim.

A missing/ineligible pair and a zero denominator are unavailable, not
replaced by ratios of aggregate medians or means.

## Proposed numerical criteria, not acceptance

Only the primary profile, primary envelope, native or Compose separately,
with non-smoke calibration, is in the numerical scope of the roadmap.
Other cells remain descriptive. On applicable ordinary lanes the reporter
requires five distinct preregistered repetitions and compatible observed
metadata before evaluating any criterion. Each latency criterion additionally
requires 1,000 **actual applicable samples** per measured distribution
for descriptive evaluation. This is a conservative reporter sufficiency
rule; the roadmap's 1,000-offered requirement does not guarantee 1,000
successful samples, and the reporter does not amend the proposed release
protocol or invent percentile estimates. Immediate rejection p95 is
conditional on observed rejections; zero-rejection runs are listed
separately and never assigned a synthetic zero latency. All-zero rejection
runs report `NOT_OBSERVED`.

Where complete observations exist, the proposed thresholds are displayed
as `OBSERVED_MEETS` or `OBSERVED_DOES_NOT_MEET` for that metric alone.
Absolute bounds apply to each relevant run. Paired ratios require the
median to meet the bound and at least 4/5 pairs to meet it, with no
individual worse than 2× the maximum (or half the minimum). Missing
observations, too few successful samples, failed repetitions or unavailable
criteria remain `BLOCKED_INCOMPLETE` or `BLOCKED_UNAVAILABLE`; other scopes
are `NOT_APPLICABLE`. The protected O accounting observation relies on
complete runner client records and a valid guard trace replay, not
independent certification; older v6 trials cannot establish it. The
unexpected-500 observation relies on the runner's valid summary invariant.

CPU/correct invocation, full memory peak, stabilized-memory trend, and
independent A/T lifetime checks remain unavailable for gate evaluation.
The report retains blocked coverage from the preregistration (controlled
failure, cold start, non-HTTP, fractional quota and separate reference
environments). Never use a favorable local summary to fill those cells.

**Reference gate is always BLOCKED** in this tool. Actual independently
certified native/Compose hosts, locked installation and environment controls,
full instrumentation and coverage, approved protocol/thresholds, and
fresh independent acceptance review are still required.

## Tests

```sh
python -m pytest -q tests/test_benchmark_report.py
```

The tests build synthetic indexed artifacts, check mismatched/tampered
evidence, invalid/censored/missing/blocked retention, v6/v7 compatibility,
paired restrictions, missing sample behavior, exact H fraction thresholds,
missing/inconsistent v7 replay evidence, and run-level median/range
aggregation without benchmarking or asserting timing.
