# P1-07: single-app local benchmark harness (partial evidence tooling)

This harness exercises the four HTTP conditions in [the validation roadmap](../docs/design/06-validation-roadmap.md#single-app-conditions-p1-07). It is **local, descriptive tooling**, not the approved reference benchmark, and does not establish a performance gate or supported deployment matrix. It binds a synthetic server to an OS-assigned loopback port, never accepts a remote target, and shuts down each fresh server/pool before launching the next. Run from the repository root with a dedicated environment (Python 3.11+, POSIX):

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install '.[dev,fastapi]' -r benchmarks/requirements.txt
python -m benchmarks.run --smoke --output /tmp/pcg-smoke-001
```

`--smoke` fixes S=1, Q=2, 100,000 loop iterations, 20 offered compute/s, 1 s warmup, and 3 s measurement (60 offered compute and 30 light per mode); this is intentionally **not** the calibrated 100 ms workload or sufficient for meaningful tails. Each runner invocation uses a common frozen, stratified seeded arrival trace and the same client/transport, with fresh server instances in seeded shuffled order. `--help` lists the bounded knobs. For additional descriptive local runs, for example:

```sh
python -m benchmarks.run --output /tmp/pcg-local-002 \
  --slots 1 --queue 2 --iterations 500000 --rate 15 \
  --warmup 2 --duration 8 --seed 42 --policy-off
```

Do not infer an approved capacity or reference R from either command. Choose a **new** output directory for every run. Configuration bounds (workers ≤4, outstanding safety credits ≤512, total arrivals ≤100,000, per-call iterations ≤20 million, durations bounded) are local test safety controls, not library limits. The common generator cap counts pending HTTP requests plus unresolved compute transport failures conservatively for the rest of the trial. A cap hit leaves scheduled IDs explicitly marked unsent and invalidates the trial. This can censor abandonment or overloaded traces; do not quietly increase the cap and discard prior results. No client retries or environment proxies; numeric-library thread counts are set to one in the app environment; client deadline is an absolute 5 s from request coroutine start, not HTTPX's per-operation timeout. The actual-send clock denotes invocation of the client API, not wire transmission. `--abandonment` selects floor(10%) of compute IDs per phase for a 50 ms client deadline; early successful replies are not counted as disconnects. `--payload-size 65536` passes a fixed 64 KiB synthetic payload through the pool, with the same small HTTP body as the primary profile; it measures pool serialization rather than HTTP body size. User data and credentials are not needed.

## Modes and semantic matching

| Mode | Pool | Admission/timeout behavior |
| --- | --- | --- |
| `unmanaged` | stdlib spawn S | Direct submission, unbounded internal queue; common external generator safety cap only. No server-side guard deadlines. |
| `bounded` | stdlib spawn S | Minimal explicit owner-loop FIFO, S active + Q waiting; queue 1 s, response 3 s (both unlimited with `--policy-off`); retains submitted backend future until returned, even after caller abandonment. |
| `uvicorn` | stdlib spawn S | Direct submission, Uvicorn `limit_concurrency=S+Q` before routing. Restricts HTTP connections/tasks rather than CPU work, can reject `/light`; no guard deadlines. |
| `protected` | ComputeGuard spawn S | Public guard/adapter, explicitly S/Q with same queue/response settings, full-body exclusive disconnect receive. |

Every route `/compute` invokes exactly the same importable pure-Python integer workload, operand, fixed iterations, bytes and instrumentation; expected checksum independently uses a closed-form sum. `/light` is constant and never enters a pool. One server worker, asyncio/h11, access log disabled, keepalive 5 s; the direct comparator handles submission on the event loop rather than guard's control lane. The bounded comparator intentionally is **not** a production scheduler and lacks the guard's disconnect receive monitor, launch verification, ambiguity/failure recovery and shutdown ownership semantics. It observes HTTP task cancellation but ordinary peer disconnect is not equivalent. Workload counts and successes are checked independently; timings are descriptive, never an equivalent-semantics overhead proof.

## Evidence and metric definitions

The output directory contains `manifest.json` (schema v6, settings, platform, dependencies, candidate git/source hashes, mode order), `trace.json`, per-mode `launch.json`, `requests.jsonl`, `server.jsonl`, `worker-<pid>.jsonl`, `resources.jsonl`, `drain-resources.jsonl`, server log, `client-accounting.json` (all scheduled IDs), `execution-accounting.json` (both warmup and measured compute IDs, observed event counts and validation issues), `reconciliation.json` (measured compute IDs joined to caller and observed worker/route events), `summary.json`, `comparison.json`, `overhead-descriptive.json` and `sha256.json` (all other evidence files). Protected mode additionally records public startup resource diagnostics. No output is committed automatically. Keep failed or censored raw evidence and its reason. A deliberately requested SIGTERM may appear as a negative server return code after Uvicorn clean shutdown; the runner also requires the lifespan close event, checks dedicated process-group disappearance and marks forced cleanup as invalid. An absence of same-group processes is not an independent proof against arbitrary detached subprocesses.

- Offered/sent by measurement phase and route class; all outcome fractions divide by **offered**, including unsent/unknown in the denominator. Correct goodput is correct client successes per measurement second, independent of worker finishes. Worker execution throughput includes after-measurement completions for measured IDs. Warmup evidence is retained, not included in correctness latency distributions. Latencies use nearest-rank p50/p95/p99 and always disclose `n`. A 503 never counts as success. `server_rejection` identifies Uvicorn or unknown plain 503 rather than conflating it with a guard rejection.
- Measured worker start/finish/checksum and workload-only CPU time are real callable events, not `Future.running()`. Caller overlap observations use the system monotonic clock on the **same host** and require a recorded terminal time and complete worker interval. This is an observed abandoned-client overlap, not proof of owner abandonment or full abandoned CPU time. Direct submitted/returned counts and bounded comparator admission/reservation/queue occupancy are observed separately. Immediate bounded admission has zero queue duration by definition; a queued comparator interval spans admission to reservation. Protected guard admission, slot reservation and queue wait are observed separately in the private owner trace; actual retained payload bytes and disconnect-receive-to-owner timing remain **unknown** rather than inferred from endpoint/worker events. Request-ID reconciliation checks every warmup and measured compute success against exactly one route enter/return and actual worker start/finish with matching checksums and consistent timelines. All server events must originate from the launched server PID and all server/worker events must fall inside its ready/closed lifecycle. Direct and bounded modes require their submitted/returned instrumentation for dispatched work; bounded mode additionally requires admissible reservation/retirement (or an observed rejection or queued terminal event). The summary accepts an explicit condition, S/Q and policy-off setting (`summary(..., mode=..., slots=..., queue=..., policy_off=...)`; pass the original trial settings on reanalysis), and reconstructs per-ID retained and FIFO occupancy from the ordered owner log; it rejects missing streams and contradictory counters/order instead of interpreting absent evidence as zero. Immediate reservations are paired directly with their admission; queued admission while spare slots exist, rejection while capacity remains, and over-capacity counts are invalid. A queued reservation records its actual decision time and must occur strictly before the queue deadline when enabled; queue duration uses the admission and reservation decision clocks, not later log writes. Negative or ambiguous queue intervals are not used. Bounded-mode admission records the actual monotonic deadline anchor and nullable queue/response deadlines (1 s/3 s or unlimited). Timeout decisions include their monotonic time and timer/promotion/completion source; completion-time expiry is observed after backend retirement. Successful bounded owner decisions emit `caller_result` with the actual decision time; equality with or passage of a response deadline is not success, while HTTP delivery can occur later. A bounded route cancellation requires a corresponding caller-abandonment event, though ordinary peer timeout can leave the route running and eventually returning. A reply reporting timeout without the matching expiry event and elapsed configured deadline is invalid. Protected route timings still provide a lower-bound cross-check; the private trace separately records exact owner admission/deadline decisions. Direct modes cannot report guard deadlines or guard rejection; plain server rejection applies to Uvicorn-only. All HTTP replies with route observations must follow the caller send and route terminal. Protected internals are independently replayed from the private trace described below. It also surfaces foreign or light-class execution IDs, missing, duplicate or contradictory records, and unresolved route/work records; expected rejections and intentional abandonment may legitimately have no worker events. Invalid JSON (including duplicate keys or malformed encoding) or schema-invalid evidence is retained verbatim with a file/line reason and excluded from metrics. Each event has a closed field schema; peak occupancy and retained metrics consume only their respective typed event streams. Missing measured resource samples or missing loop-lag observations also invalidate a completed traffic run. Derived client outcomes still describe observed responses, but a trial with missing corroboration is invalid and never eligible for descriptive comparison.
- Samples of live app process tree (PID/creation identity, threads, RSS and user+system CPU) use `psutil` at 1 s intervals; RSS sum is not unique memory, and sampled peak is not cgroup/PSS high-water mark. Synchronous invocation intervals may not overlap within a single worker PID; global concurrent invocation intervals across distinct PIDs must not exceed the configured S in any mode, including warmup and drain. Workload CPU is checked against the single-threaded worker wall interval with a conservative 1 ms OS clock-resolution allowance; implausible CPU samples invalidate the trial and are excluded from workload CPU aggregates. Same-host deadline/route clock checks allow 1 microsecond conversion/callback resolution. CPU delta is only reported with two or more samples with unchanged process identities and nondecreasing per-process cumulative CPU, and is over the stated sample span, not necessarily the whole measurement window. Same-identity cumulative CPU decreases (including warmup and drain) invalidate the delta and trial. Event-loop lag is observed with a periodic server monitor, all phases. Instrumentation appends small JSON lines synchronously to per-process files; it adds overhead to all modes and is not production telemetry.
- Explicit local invalidation: cap hit, >1% missing/late dispatch with **local 10 ms** send-delay threshold, near-full generator core utilization in sampled periods, accounting inconsistencies, incorrect results/unexpected HTTP 5xx, unclean exit/forced cleanup. No threshold is a P1-G acceptance judgment. A successful smoke still has insufficient samples and environment controls, and no approved relative overhead assertions. A locally valid policy-off no-abandonment run with all correct measured results in both bounded/protected modes may also report descriptive goodput and p95 ratios and sampled RSS difference; partial CPU sample windows are not used to claim a CPU overhead ratio.

## Standalone calibration candidate tooling

`benchmarks.calibrate` generates isolated-worker CPU workload and saturated direct-spawn-pool rate evidence **separately from the HTTP runner**. Start with this short, explicitly nonreference smoke:

```sh
python -m benchmarks.calibrate smoke --output /tmp/pcg-calibration-smoke-001
```

This uses fixed 10,000/30,000/60,000 iterations, 5 CPU samples per profile, 0.08 s warmup/0.22 s measurements, S=1/Q=2, five fresh pools per profile. It is a correctness/format exercise, not a timing qualification. Smoke workload files cannot be consumed by the non-smoke rate command.

On a separately prepared reference host, the intended two-stage command sequence is:

```sh
# Stage 1: run once on an isolated single worker on this host, before mode trials.
python -m benchmarks.calibrate workload --seed 3457 --output /evidence/host-a-workloads
# Stage 2: after independently configuring and validating the app envelope,
# run inside that environment with the original frozen workload directory.
python -m benchmarks.calibrate rates --workloads /evidence/host-a-workloads/workloads.json \
  --deployment native --envelope primary --output /evidence/host-a-native-primary-rates
# Repeat rates, not workload calibration, for the other independently configured
# environments/envelopes; retain every result including invalid trials.
```

- Stage 1 uses sequential calls on one stable spawn worker and `process_time_ns` around the common deterministic checksum callable, not parent wall-time round trips. Pilot batches of three calls scale iterations (at most six pilots/profile); the frozen median is from a separate final **100 calls** for each short (10 ms), primary (100 ms), long (500 ms), and 64 KiB serialization (100 ms CPU) profile. The local qualification requires the final median within ±15% of the approximate target; this is a calibration-tool tolerance, not a P1-G performance gate. If it fails, preserve the invalid study and investigate instead of proceeding to rate or candidate mode trials. Iteration count is bounded at 20 million. Each frozen class has a fixed operand (12,345), repeat-byte payload (empty or exactly 65,536 bytes of value 7), iteration count, independently computed checksum, sample count and CPU median. Mixed alternates the frozen short/long classes strictly, with seed selecting the first class; it does not recalibrate either class.
- Stage 2 uses a fresh direct stdlib spawn pool per repetition, S=3/Q=6 for `primary` and `matched-worker`, S=1/Q=2 for `constrained`. The parent continually fills a bounded window of at most S+Q retained futures, stops submission at the fixed measurement end, and drains the remaining futures separately. This is a saturation procedure, not open-loop HTTP load. Warmup begins at the first returned correct result (startup excluded); every configured worker must return a result before measurement. Each of five repetitions per profile warms for 60 s and measures 180 s. Throughput is the number of independently checksum-verified results observed by the parent in the half-open measurement window divided by its duration, including warmup submissions that complete within it and excluding drain completions. The median of the five rates is reported per profile; mixed per-class counts/rates and median rates are separate. The worker wrapper returns observational metadata in addition to the checksum; it times the same CPU callable but is not yet a fully matched standalone/HTTP microbenchmark. No candidate mode outcomes are inputs into either stage.
- Every stage requires a new directory. `manifest.json` records commands, environment labels, observed host/platform/affinity/dependencies, seed or frozen workload location, source hashes, candidate git state, configuration and schema; `cpu-samples.jsonl` retains pilot/final CPU observations; each profile/run retains submit/complete IDs, class, clocks, worker PID, CPU and checksum in `calls.jsonl` and reports window, warmup worker coverage, occupancy high-water, submitted/retired accounting, drain and per-class throughput in `summary.json`. `workload-result.json` / `rates-result.json` retain partial results and invalid reasons. Only a locally valid complete stage emits `workloads.json` / `rates.json`; invalid runs exit nonzero. The rate stage checks the original workload evidence file hashes and frozen settings, and retains the consumed workload and its manifest/hash index. Keep the original stage directory. All generated evidence files are indexed in `sha256.json` (excluding the index itself); these checksums are reproducibility aids, not authentication.
- Environment labels (`native`, `compose`, `hybrid`, and envelope choice) are **operator labels**, not verified isolation or limits. The manifest explicitly states controls and reference certification are unverified; neither stage configures cgroups, affinity, topology, load isolation, throttling, fixed frequencies, container digests or an exact release dependency lock. A reference verifier must independently establish those facts, externally supervise hung workers/cleanup, retain the full OS-control evidence, and approve the frozen calibration **before** any acceptance runs. A bounded 250,000-call safety ceiling or no completion for 120 s invalidates a rate trial; the latter is not a hard process kill/recovery guarantee. Exploratory HTTP traces retain their own varying operands and single fixed iteration count. The calibrated HTTP block command below instead consumes the frozen workload and rate inputs. Never claim HTTP reference calibration or R from these commands on an unqualified host.

Run `python -m pytest -q tests/test_benchmark_calibration.py` for deterministic checksum/median/error contracts and one short real spawn smoke on POSIX; it does not assert performance rates.

## Single calibrated HTTP block (local evidence only)

After the calibration smoke above, consume its **original** frozen stage files:

```sh
python -m benchmarks.run --output /tmp/pcg-calibrated-http-smoke-001 \
  --workloads /tmp/pcg-calibration-smoke-001/workload/workloads.json \
  --rates /tmp/pcg-calibration-smoke-001/rates/rates.json \
  --deployment native --envelope constrained --profile mixed --rate-multiplier 0.25 \
  --calibration-smoke --warmup 1 --duration 2 --policy-off
```

- The commands are deliberately separate; the HTTP runner never recalibrates a candidate. `--profile` selects `short`, `primary`, `long`, `mixed`, or `serialization`; `--rate-multiplier` must be one of `0.25`, `0.7`, `1`, `1.5`, `2`. Offered compute rate is exactly the selected multiplier times that environment/profile's median saturated rate R. S and Q come from the rate artifact (explicit matching values are permitted); manual iterations/payload/rate or exploratory `--smoke` cannot be combined with calibrated inputs. Use the explicit `--calibration-smoke` switch only for smoke artifacts. For an independently prepared reference candidate omit it and use the original non-smoke artifacts, with separately approved controls and timing. No inferred reference-certification status is attached to either invocation.
- The loader verifies every indexed stage file and the workload consumed by the rate stage against the original frozen workload bytes/manifest/index. It checks workload settings/source/CPU medians, the five raw rate repetitions and their per-class counts/median rates, deployment and envelope labels, and observed rate process architecture/platform/Python/CPU count and affinity against the runner. These observed facts are not a proof of the physical host, cgroup, quota, deployment, topology, isolation, or dependency lock. Original calibration artifacts must be retained; the HTTP output copies the consumed tables, manifests and hash indexes and records their source digests, exact R and multiplier. Hashes are integrity aids, not signatures.
- Each four-condition invocation creates exactly one immutable seeded open-loop trace and uses it in every condition. A calibrated compute arrival contains workload class, exact frozen operand, iterations, payload size and expected checksum. Mixed alternates the frozen short/long order continuously across warmup and measurement; no independent random per-call operands. Each fresh server verifies the common trace hash and resolves work by scheduled request ID, not client-selected iterations; payload bytes are always `0x07`, with the 64 KiB serialization class passing the same actual bytes through the spawned pool. Route-entry and worker-start records include actual iterations, operand, payload length and SHA-256 of payload; reconciliation rejects any missing or contradictory frozen-input observations. Client/result integrity checks, independent `/light` at 10/s, and previously defined lifecycle/retention checks still apply.
- `summary.json` and `comparison.json` include `workload_classes` alongside unchanged aggregate route `classes`: offered/sent, missing or duplicate records, outcome counts/fractions of offered, correct-success sample count, goodput, observed worker starts/finishes, and per-outcome p50/p95/p99 with their actual sample counts for each selected workload class. Mixed classes are never silently pooled for a per-class latency claim. All measurements remain descriptive and may be too small for tails.
- The fixed local safety bounds still apply (including offered rate up to 500/s and ≤100,000 arrivals per invocation). A requested R multiplier outside those limits is rejected, never clipped; very fast smoke workloads or longer/faster reference cells may require subsequent explicitly approved harness changes, not a silently reduced trace. A generator cap hit/miss or other invalidation remains an invalid trial. No automatic matrix sweep, isolation or lane qualification is asserted by this command.

## Protected private trace collection and replay

Protected trials automatically install the private version-1 owner trace
before guard startup (see [instrumentation contract](../docs/benchmark-instrumentation.md)).
No public API changes or comparator probes are involved. The route uses an
injective synthetic integer ID: warmup compute index, or measurement index
plus 2**62. The context is set for the entire adapter await (including its
child waiter task), then reset; worker and client logs retain the original
string ID. Unknown/missing IDs and repeated attempts invalidate correlation.
The collector detaches at most one batch every 100 ms, with 4,096 events
per owner buffer, and awaits off-loop serialization/writing before the next
drain; at most one detached batch plus the live buffer is retained. It
continues through graceful drain and flushes after close. No disk I/O is
performed inside guard transitions. Slow writes may cause dropped
observations rather than unbounded accumulation. The measured protected
mode includes this overhead; isolated trace-disabled/enabled overhead
qualification and matched comparator instrumentation remain outstanding.

- `guard-trace.jsonl` retains exact raw owner events; `guard-trace-metadata.json`
  records schema, capacity, cadence, batch count, final event count and
  cumulative drops. A missing/unfinished metadata file, nonzero drops,
  malformed raw record, sequence gap, or missing correlation invalidates
  the trace. If the process is forcibly stopped, the partial raw file is
  preserved and final drops are unknown, not zero.
- Independent replay validates owner states, S/Q/pending counts and
  FIFO ordering, deadlines, reservation/retirement proof, backend
  acknowledgement/observation and queue/route/worker/client correlations.
  `guard-trace-accounting.json` contains per-scheduled-compute attempt
  observations and measured intervals (including warmup); rejected,
  nonpromoted, abandoned and uncertain attempts are not silently discarded.
  No reservation is inferred from a worker start, HTTP status, cancellation
  or timeout. An observed retirement is distinguished from a replayed proof;
  invalid ledgers withhold confirmed summary metrics. Failed generation
  shutdown without evidence of retirement remains unresolved.
- `summary.json` and `comparison.json` include `guard_trace` for protected
  trials only (null for other modes). Valid trace summaries report replayed
  peak occupancy across all phases, and distributions/counts for scheduled
  measurement-phase arrivals, including their eventual drain observations.
  Immediate reservation has queue duration zero; successful FIFO-promotion
  wait and nonpromoted queue dwell have separate distributions. Dispatch,
  lane take, lane submit observation, owner acknowledgement and callback
  entry to successful owner delivery use the recorded clocks rather than
  inferred timestamps. Active reservation duration starts at the first owner-observed
  abandonment or timeout, even if an already-delivered cancellation follows;
  it is a conservative ownership bound, **not worker CPU time**.
  Guard clocks are never subtracted from independent worker-process clocks.
  Exact CPU consumed after the abandonment boundary and true future
  availability remain unavailable. Worker start/finish and HTTP outcomes
  remain independently observed; a successful backend observation requires
  corresponding start/finish witnesses. Each offered compute ID requires
  exactly one independently valid client record; raw execution-stream
  and per-compute correlation errors invalidate the trace metrics too. Neither an accepted backend
  future nor a generation retirement alone proves callable execution or
  physical process death. The existing independent process-group cleanup
  check is retained.

Focused tests: `python -m pytest -q tests/test_benchmark_guard_trace.py tests/test_benchmark_harness.py`.

## What remains before P1-G

The approved reference environment requires otherwise idle Linux x86-64 (≥8 logical CPUs/16 GiB), actual four-CPU/4 GiB and secondary envelopes, separate generator cores, verified affinity/quota/cgroup context, and native and Compose blocks. Local macOS or a constrained Docker VM is not this evidence. Do not issue a performance claim from these runs. Missing tooling/evidence includes:

- Candidate calibration tooling above now supports isolated 100-call CPU medians and five saturated direct-pool runs per workload/envelope/environment, but reference execution and approval of frozen R are outstanding. The calibrated HTTP block now consumes frozen workload inputs and R and reports separate mixed/serialization classes; five balanced repetitions, full matrix orchestration, sample-count extensions, matched direct-pool non-HTTP microbenchmark and cold starts are outstanding. Current HTTP harness runs one four-condition block at one multiplier; it does **not** execute the approved matrix.
- 60 s warmup/180 s measurements and separate 30-minute H and T lanes, full A/F failure/abandonment coverage with independent observed receive and owner events, repeated churn and boundedness tests across the matrix. Current options can exercise a local load or abandonment scenario, not establish these gates.
- Protected owner trace wiring now records and replays admission/reservation/queue/retained-work ledgers, dispatch acknowledgement and delivery timing, abandonment and uncertain retirement; independent reference verification, matched instrumentation overhead, exact abandoned CPU seconds, authoritative per-envelope CPU, throttling, unique/peak memory, memory trend and generator isolation/saturation verification remain outstanding. Do not substitute sampling of route entries or worker starts for required invariants.
- Exact release artifact/dependency lock, environment/OS control manifests and repeatable Compose/native orchestration, full cross-mode paired analysis, ratio gates and independent verification. Do not treat the smoke dependency listing as an approved release lock or publish raw data without D-08 authorization.

Unit tests for deterministic trace/checksum, outcome categorization, missing-record handling and comparator ownership/FIFO are in `tests/test_benchmark_harness.py`. Run `python -m pytest -q tests/test_benchmark_harness.py tests/test_benchmark_calibration.py tests/test_benchmark_inputs.py`; no performance thresholds run in CI.

## Shared multi-project local tooling

The shared benchmark tools exercise three synthetic projects and provide pieces
of the P2-06 evidence workflow. They do not establish P2-G or reference
performance. Run from the repository root on Python 3.11+ with the dependencies
installed as above. The local shared smoke also requires Linux, a non-root user,
and OpenSSL. Use a protected existing parent directory owned by the user, then
choose a **new absolute output path** beneath it (the runner rejects `/tmp`):

```sh
python -m benchmarks.shared_smoke --output /protected/evidence/shared-smoke-001
```

This short functional run uses an equal-demand seeded trace (1 s warmup, 4 s
measurement, 6 compute requests/s, 10,000 iterations, cap 16). It runs fresh
local modes 1 (uncoordinated), 4 (standalone guard), and 5 (shared guard)
sequentially, with the nominal constrained S=1/G=1 recipe. It does not apply
or verify OS resource controls, run modes 2, 3 or 6, or target an external
service. A successful run is not a six-mode comparison, a calibrated reference
run, or a performance result. The top-level output contains `trace/`, mode
folders, `summary.json` and `sha256.json`; mode folders contain project, load,
log, lifecycle and validation evidence. Mode 5 also contains coordinator and
private fixture material. The root hash index excludes the private fixture
subtree and is not a general-purpose input verification index.

**Keep the entire output directory private.** It contains synthetic TLS
credentials, enrollment and coordinator state as well as raw logs and traces;
do not share it, source material, or production data. No production data or
credentials are needed. Preserve partial and failed evidence and its failure
reason in place; a failed or invalid run exits nonzero, stops subsequent modes,
and must not be reset or reused. Choose a new protected path for another run.

Other building blocks are deliberately separate:

- `python -m benchmarks.shared_matrix plan --deployment native --envelope constrained --output /protected/evidence/shared-plan-001`
  writes a dry recipe and launches neither services nor traffic. Optional
  frozen `--workloads`, `--rates`, and indexed `--preflight` inputs link
  observations to the plan; they do not authorize reference acceptance.
- `benchmarks.shared_load.freeze_trace` freezes the synthetic per-project
  arrival trace; `run_traffic` sends it to supplied endpoints and records
  observations. These are Python interfaces, not a full matrix runner.
  `benchmarks.shared_server` supplies the project HTTP processes, and
  `benchmarks.shared_coordinator` supplies the shared coordinator process.
  `benchmarks.shared_trace_report` independently replays collected shared
  traces and reports observed evidence; missing or invalid evidence must not
  be treated as a passing result.
- The existing `python -m benchmarks.calibrate smoke --output /tmp/pcg-calibration-smoke-001`
  is a nonreference format and correctness exercise. For reference preparation,
  the separate `calibrate workload` and `calibrate rates` commands above require
  independently prepared environments and approved frozen inputs. The read-only
  preflight can record local observations, for example:

  ```sh
  python -m benchmarks.reference_env --deployment native --envelope primary \
    --output /protected/evidence/preflight-001
  ```

  Optional `--app-pid` and `--generator-pid` identify operator-provisioned local
  processes. The preflight reports `BLOCKED`; it neither configures controls nor
  certifies the host. Preserve its output even when blocked.

### Materialize one ordinary comparison block (offline, not execution)

`benchmarks.shared_block materialize` freezes one exact row of an indexed dry
plan together with a common arrival trace and requested-only run descriptors.
For example, after producing the original **non-smoke** calibration for the
native primary envelope as described above, run in the rate-calibration
runtime context (including its process affinity):

```sh
python -m benchmarks.shared_matrix plan --deployment native --envelope primary \
  --workloads /evidence/host-a-workloads/workloads.json \
  --rates /evidence/host-a-native-primary-rates/rates.json \
  --output /protected/evidence/shared-linked-plan-001

python -m benchmarks.shared_block materialize \
  --plan /protected/evidence/shared-linked-plan-001 \
  --block-id native-primary-primary-equal-H-0.7-None-r1 \
  --workloads /evidence/host-a-workloads/workloads.json \
  --rates /evidence/host-a-native-primary-rates/rates.json \
  --duration 180 --cap 128 \
  --output /protected/evidence/shared-block-001
```

- Select the exact `blocks[].id` from the original `plan.json` (including its
  repetition suffix). A plan without linked calibration or a smoke calibration
  is not sufficient; provide both original raw indexed stage directories via
  their frozen filenames. If the plan linked `--preflight`, supply that same
  indexed directory to materialization as well; omit it otherwise. The command
  verifies and reconstructs the full plan, not just the chosen row. Changes to
  recorded candidate HEAD, source hashes, calibration or plan content require
  consistent inputs and, when appropriate, a new plan. Preserve all originals;
  the output must be new, beneath an existing parent, and outside input evidence.
- The ordinary block supports native and Compose recipe labels and the
  envelope/profile/distribution combinations present in the plan. Supported
  lanes are H (0.25R, 0.7R), midpoint (1R), O (1.5R, 2R), A (0.7R, 1.5R),
  and H-policy-off (0.7R, not in matched-worker blocks). Neither deployment is
  actually launched or verified. Hybrid, fractional-quota, F, cold-start,
  isolated-single-active, T and H-30min are not materialized by this command.
- The block fixes warmup at 60 s and derives seed, distribution, profile and
  offered compute rate from the selected row; R is not recalibrated or retuned.
  Supply a uniform measurement duration of 180–1,800 s and a common outstanding
  cap (integer 1–512). The example values are requested settings, not qualified
  capacity. Non-smoke traces require at least 1,000 measured offered arrivals
  per selected compute class and for light traffic (aggregated over projects),
  offered compute rate within 0.1–500/s and at most 100,000 total arrivals
  including warmup. A shorter/faster trace that fails these checks is rejected,
  not clipped; any extension must be uniform before paired execution. Offered
  minima do not establish successful latency sample counts or grant opportunities.
- For a `shift` row, add `--shift-phases /path/to/phases.json`: a JSON array
  of exactly three objects with `start_offset`, `end_offset` (seconds from
  the beginning of warmup), and `weights` (all of `project-a`, `project-b`,
  `project-c`, integer 0–100). Intervals must be positive, contiguous and
  cover 0 through 60 + duration, with respectively one, three and two projects
  having nonzero compute demand. The caller must freeze phase boundaries,
  identities and weights; their approval is not verified. For an A row,
  add `--abandon-after` with an explicit offset in seconds (0.001–4.999,
  strictly before the 5 s client deadline); a seeded floor(10%) of compute
  arrivals per warmup/measurement phase receives that deadline. These settings
  are required only for their respective distribution/lane and forbidden
  otherwise; they are not verified demand-shift or abandonment observations.
- The output contains `plan.json` and `plan-sha256.json` (original plan and
  index bytes), `trace/` (indexed trace, manifest and calibration snapshots)
  and `manifest.json` (chosen row, provenance, trace hash and six ordered
  `BLOCKED_NOT_RUN` descriptors pointing to the same trace); root `sha256.json`
  indexes the resulting evidence. The descriptors carry only requested envelope,
  app/pool, coordinator, client, policy/deadline, warmup, measurement and drain
  settings. A successful command reports `executed: false` and
  `reference_status: BLOCKED`; it changes no OS controls and starts no service
  or traffic. Retain the full original calibration directories, not only the
  consumed tables/manifests/index snapshots. Hashes do not authenticate evidence.

The separate Python interfaces `benchmarks.inputs.audit_evidence(...)` and
`benchmarks.shared_load.audit_trace_evidence(directory)` reconstruct indexed
raw calibration and deterministic trace evidence **offline**, without comparing
recorded rate-process facts to the auditor's current runtime. The latter
returns a summary, not an executable schedule. Non-smoke trace audits still
require the original raw calibration evidence at the recorded paths, matching
snapshots and offered minima. Neither audit qualifies a runtime or authorizes
traffic. `inputs.load(...)` and calibrated `shared_load.load_trace(...)` still
require a strict runtime match (Python version, platform, machine, logical CPU
count and process affinity); plan/materialization and calibrated `run_traffic`
retain these checks. Offline auditability does not enable a separate isolated
reference generator to replay the trace or remove the strict runtime check.
Independent app/generator environment verification and an actual reference
runner remain required, as do cap sufficiency, warmup coverage, drain and
uniform fairness/sample extensions. Do not interpret an indexed block or six
requested descriptors as a completed comparison.

A hosted four-CPU environment can support functional checks but is not the
approved reference host: that requires independently verified, otherwise idle
Linux x86-64 with at least eight logical CPUs and 16 GiB RAM, actual enforced
application envelopes, and independently isolated load generation. Reference
certification must also pass the deferred original P1 reference protocol
(F-043) and resolve and pass the required live resource evidence, including
the outstanding F-020/F-030 completeness certification, before P2-G. These
prerequisites remain unpassed; the local tools do not satisfy them. Reference
work still requires OS controls and modes 2/3/6, native and Compose runs,
approved calibration and preflight evidence, fault and sustained lanes,
matched instrumentation and worker comparisons, measured fairness and demand
shift, full C10 coverage including hybrid deployment, and the complete P2-G
matrix with its required repetitions and independent verification. The plan
records pending settings and blockers; no local smoke or plan clears them.

## P3-05 weighted mode 5 trial commands

Use one clean candidate checkout and a dedicated Linux x86-64 host with
standard-GIL CPython 3.12. Run each command as the fixture owner with
`PYTHONPATH="$PWD/src:$PWD"`. Follow the
[reference environment criteria](../docs/benchmark-reference-environment.md)
for the primary four-CPU, 4 GiB application scope and disjoint generator
scope. Place the coordinator, all three API processes and all pool and
tracker descendants inside the shared application envelope. For Compose,
use separate application and generator scopes on the same Linux host and
record the image digests, effective cgroup ancestry and private numeric
IPv4 network. The commands assume operator-provisioned scopes, enrollment,
TLS and containment. Pin any external launch manifests and commands in the
study's environment audit.

Collect an indexed reference preflight in the application namespace with
the application role visible and in the generator namespace with the
generator role visible. The same preflight directory may serve both
roles in a common namespace. The preflight tool exits with its documented
`BLOCKED` result even when its local checks match. Trial preparation
requires matching observations for the four-CPU affinity, quota and memory
and the disjoint generator CPU set, all from the same boot. Use the
narrow kernel cases supported by the preflight quota decoder. Keep the
separate host audit of hierarchy, SMT/exclusivity, scheduler applicability,
transport, executable and kernel versions, and actual descendant placement.
Record preflight findings and the planned live observations in a sanitized
UTF-8 audit file.

Run the original non-smoke calibrator for the `primary` envelope under
the application CPU affinity and make both indexed evidence trees
available at identical absolute paths in the candidate's launch contexts.
Use the study's deployment name for the rate stage.

```sh
python -m benchmarks.calibrate workload --output "$CALIBRATION/workload"
python -m benchmarks.calibrate rates --workloads "$CALIBRATION/workload/workloads.json" \
  --deployment native --envelope primary --output "$CALIBRATION/rates"
```

In the application calibration scope, preregister one deployment at a time.

```sh
python -m benchmarks.shared_weighted_trial prepare \
  --deployment native --workloads "$WORKLOADS" --rates "$RATES" \
  --app-preflight "$APP_PREFLIGHT" --generator-preflight "$GENERATOR_PREFLIGHT" \
  --audit "$ENVIRONMENT_AUDIT" --seed 305 --output "$STUDY"
```

Choose `--deployment compose` with independently collected Compose
calibration and preflights for the Compose study. Each index pins all
20 traces, including five each of equal primary durations, alternating
calibrated short and long durations with equal demand, primary duration
with 8:1:1 demand, and phased idle borrowing. The idle schedule sends
compute demand to A, then A/B/C, then A/B. The schedule includes 60
seconds of warmup, at least 180 seconds of measurement and each
profile's offered load of twice its calibrated saturation rate. Set
`--duration` during preparation if the offered sample minima require a
longer run. The frozen `study.json` provides run order and trace digests.

For each planned trial, the operator provisions a new synthetic weighted
domain and empty coordinator state directory. Use the existing protected
native or Compose provisioning procedures, adapting the project and
enrollment configuration as follows.

| Setting | Value |
| --- | --- |
| Coordinator schema and policy | `schema_version: 1`, `weighted_policy: true` |
| Coordinator caps | `global_limit: 3`, `global_queue_limit: 9` |
| Projects | `project-a`, `project-b`, `project-c` with weights 1, 2, 4 respectively |
| Each project | `cap: 3`, `queue_limit: 3`, one distinct enrollment |
| Enrollments | `slot-a`, `slot-b`, `slot-c` with `lanes: 3` and `queue_limit: 3` each |
| Each API | Three actual executor slots, six waiting slots, three authenticated lanes |
| Deadlines | Queue 1 s, response 3 s, HTTP client 5 s |

Use unique test-domain credentials and a coordinator certificate valid for
the numeric IPv4 authority. For Compose, set the coordinator's
`transport.bind_host` to its assigned private IPv4 address before bootstrap.
Set each listener authority and matching client URL to that exact address
and its respective port, and include the address as an IP SAN in the TLS
certificate. Bootstrap the protected new ledger explicitly
with `pycompute-guard coordinator bootstrap --config "$COORDINATOR_CONFIG"`.
Fixture output must be separate from the preregistration, original
calibration, credentials and ledger. The coordinator trace directory must
already exist, be empty and have mode 0700. Start the coordinator in its
assigned scope and wait for `COORDINATOR_READY`.

```sh
python -m benchmarks.shared_weighted_trial coordinate \
  --study "$STUDY" --trial "$TRIAL" --config "$COORDINATOR_CONFIG" \
  --output "$RUN/coordinator"
```

Launch three distinct project processes using the following command with each
project's unique port, enrollment and fresh output directory. Bind to
numeric loopback in native runs. In Compose, bind only to the operator's
private numeric IPv4 addresses, with the generator on the private network
and the app ports unexposed to unrelated clients.

```sh
python -m benchmarks.shared_weighted_trial serve \
  --study "$STUDY" --trial "$TRIAL" --project "$PROJECT" \
  --bind "$APP_ADDRESS" --shared-config "$PROJECT_CONFIG" \
  --output "$RUN/$PROJECT"
```

Start the generator once all three project processes are ready. Pass three
distinct numeric `host:port` values in project A/B/C order. Each project
verifies its live runtime against the original application calibration before
accepting measurement traffic. The generator verifies its own disjoint
affinity and obtains matching trial readiness records from each of the
three explicit origins before it starts the frozen schedule. Use a new
generator evidence directory beneath an existing parent with protected
ancestry. The runner creates the directory and evidence with private modes.

```sh
python -m benchmarks.shared_weighted_trial generate \
  --study "$STUDY" --trial "$TRIAL" \
  --origin "$APP_A_ADDRESS" --origin "$APP_B_ADDRESS" --origin "$APP_C_ADDRESS" \
  --output "$RUN/load"
```

After the generator completes, record the project shutdown and worker
retirement observations. Request graceful shutdown of the three apps and
wait for each to exit, then request graceful coordinator shutdown and
positive service join. Keep raw worker intervals, per-app client/claim
traces, coordinator transactions and generator observations. Separately
record runtime ancestry and resource samples, including the independently
observed worker PIDs and affinity. Preserve partial and invalid run
artifacts with their original results. Retain protected state for any
unproven shutdown or possible ownership.

The [trace reducer](shared_trace_report.py) validates finalized owner and
client epochs with the weighted project map. Its built-in weighted
summary covers the entire submitted owner epoch. For P3-05, independently
join worker/route evidence and per-claim ownership, verify the actual
measurement boundaries and exact pre-grant backed FIFO heads, then
evaluate the measured contiguous windows and skew/idle phases fixed in
the study. A whole-epoch Jain value cannot establish a measured-region
window. Before correlating intervals across processes, independently
witness that the coordinator, apps, workers and generator use a common
monotonic clock and time namespace, or establish a measured offset mapping
with its uncertainty. Classify an equal or mixed trial without 126
contiguous qualifying measured opportunities as incomplete. The local descriptive smoke uses a
different one-slot recipe. This command set does not provision the
dedicated host, validate the operator's full resource audit, or record any
release acceptance result.

## P4-G paired telemetry measurements

Prepare one study for each deployment in the independently audited
[four-CPU reference environment](../docs/benchmark-reference-environment.md).
Use the original indexed calibration and the application and generator
preflight snapshots from the same Linux host. Capture the study before
running any enabled or disabled trial.

Build a wheel from the frozen checkout and install it with the benchmark
dependencies, including `prometheus-client`, in the final role environments.
Run the following command inside each final application, generator,
coordinator and operator environment. The checkout is the source of the
harness and candidate hashes. Roles import the core from their installed
wheel. Run from the frozen checkout with `python -E -s` so Python's
environment variables and per-user site-packages cannot redirect role
imports. Keep the exact wheel and, for Compose, the image digests in the
audit. Each role uses the same wheel. Its installed interpreter and
distribution inventory must also match between arms of that role.

```sh
python -E -s -m benchmarks.telemetry_prepare inventory --wheel "$WHEEL" --output "$ROLE_RUNTIME"
```

```sh
python -E -s -m benchmarks.telemetry_prepare --deployment native \
  --workloads "$WORKLOADS" --rates "$RATES" \
  --app-preflight "$APP_PREFLIGHT" --generator-preflight "$GEN_PREFLIGHT" \
  --application-runtime "$APP_RUNTIME" --generator-runtime "$GEN_RUNTIME" \
  --coordinator-runtime "$COORDINATOR_RUNTIME" --operator-runtime "$OPERATOR_RUNTIME" \
  --audit "$ENVIRONMENT_AUDIT" --seed 2026 --output "$STUDY"
```

For each profile, follow the five pair orders in `study.json`. Both variants
of a pair use the same hashed arrival file and fresh application and worker
processes. Shared trials also use a fresh synthetic mode 5 coordinator that
uses equal project weights and the frozen enrollment bounds. Use the
ordinary approved service drain to close it after the trial. Record the
exact process launches, image and artifact hashes, effective controls,
process membership, resource samples, and clean drain. The
[D-06 protocol](../docs/design/11-observability.md#5-p4-g-verification-and-reference-evidence)
defines the required independent checks.

Use a shared future monotonic timestamp in nanoseconds for the start of
warm-up. Verify the app, generator, worker and operator clocks against the
same host and time namespace. The end timestamp is the origin plus the
warm-up and measurement durations. Launch the application in its provisioned
scope via `benchmarks.telemetry_play`. For shared mode, use `--profile shared`
and add `--project` and `--shared-config` for each of the three applications.
Make the original indexed calibration evidence available at the paths
recorded in the study. Each application verifies its own runtime against
the rate calibration before launch.
Preserve the exact address and variant used for each run.

```sh
python -E -s -m benchmarks.telemetry_play coordinate --study "$STUDY" --pair "$PAIR" \
  --variant "$VARIANT" --origin-ns "$ORIGIN_NS" --config "$COORDINATOR_CONFIG" \
  --output "$RUN/coordinator"
```

```sh
python -E -s -m benchmarks.telemetry_play serve --study "$STUDY" --pair "$PAIR" \
  --profile standalone --variant "$VARIANT" --origin-ns "$ORIGIN_NS" \
  --address "$APP_ADDRESS" --output "$RUN/app"
```

Each enabled Guard registry records collection in its process evidence
directory as `prometheus.jsonl`. Use the same window for the private operator
process in shared enabled trials.

```sh
python -E -s -m benchmarks.telemetry_scrape \
  --study "$STUDY" --pair "$PAIR" \
  --observe-url "$OBSERVE_URL" --domain-id "$DOMAIN" --ca-file "$CA_FILE" \
  --credential-file "$ADMIN_CREDENTIAL_FILE" --output "$RUN/coordinator-scrapes.jsonl" \
  --collection-window-ns "$ORIGIN_NS" "$END_NS"
```

Confirm application readiness before starting the generator in its separate
scope. For a shared run, provide one `--address` each for projects A, B
and C in that order. The generator checks a bounded readiness response from
each app for the study, pair, variant, profile, project, trace hash and
monotonic window. Leave enough time before the origin to complete these
checks. The generator records each response with its run evidence.

```sh
python -E -s -m benchmarks.telemetry_play generate --study "$STUDY" --pair "$PAIR" \
  --profile standalone --variant "$VARIANT" --origin-ns "$ORIGIN_NS" \
  --address "$APP_ADDRESS" --output "$RUN/load"
```

Record the three app registries and the operator registry inside the common
app envelope for the shared comparison. Run the operator scrape process
only for the enabled variant and retain its adjacent launch record. The
operator process stays live through the measured endpoint even if the last
collection ends early. If it exits at the endpoint, use the common group's
cumulative CPU and memory evidence or independently capture its final CPU
counter so the process contributes to both measurements. Record PID and
identity evidence for the coordinator, operator, apps and all workers.

Run `telemetry_scrape.validate_schedule` on each enabled registry's JSONL
events. The study preregisters a 15-second interval and a maximum 100 ms
scheduling delay for collection start. The worker flushes an attempt
record before collecting and checks the start deadline again after the
flush. Each completion records the collection start time and finish time.
A collection must complete before the next
tick or measured endpoint, whichever comes first. A stalled collection
retains its worker while missed ticks are written as they occur. Keep raw
attempts, completions, expositions and missed ticks even when a schedule fails.

Verify the study and load hash indexes and cross-check each launch and
readiness record. Reconcile `requests.jsonl` with the frozen arrival file
and the independently captured route, worker, Guard and coordinator
ledgers. Check prior safety gates and confirm retirement through the drain.
Derive measurement-window process-set CPU seconds and peak memory from
the independently audited resource observations. Use one memory method
throughout the lane and record its units, timing and process membership.

Pass the frozen `Arrival` or `ProjectArrival` records, raw request rows,
`telemetry-client.json` report, warm-up and origin/end timestamps to
`telemetry_pairs.reconcile_trial`. Supply raw enabled scrape rows under
`app` for standalone or under `project-a`, `project-b`, `project-c` and
`coordinator` for shared. Supply an empty registry mapping for disabled.
Pass the resource values and affirm the safety, drain and process-set
checks only after reconciling their evidence. The reducer checks warm-up
and measurement independently for at least 99% correct compute results,
healthy light responses within the prior absolute latency bounds, and
at most 1% of sends more than 10 ms late for each workload. It requires
1,000 offered requests each for primary compute and light during
measurement. It derives p95 from actual client request start to a
correct response and records the actual successful sample counts. Retain
planned-send distributions with the audit as well.

Use `telemetry_pairs.compare` on the five admitted `(disabled, enabled)`
pairs for one profile and deployment. The reducer requires matching frozen
trace hashes within each pair and distinct trace hashes across the five
pairs. Cross-check those hashes with the study's preregistered pairs.
For each latency and overhead ratio,
the median and at least four pairs must meet its limit, with every pair
within twice that limit. Apply the approved 95% goodput floor to the
median paired goodput and report every individual ratio and shortfall.
Attach the raw inputs and comparison output to the independent P4-G audit.
