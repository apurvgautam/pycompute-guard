# MVP local observational workload evidence (2026-12-07)

## Scope and frozen inputs

This is local observational evidence for [scope 07 §2](design/07-mvp-release-scope.md),
not the independent final integration verdict, sustained reliability report, or
reference performance certification. The clean execution checkout was
`acc23433ce7e0ca48267d98e8ba3456190ed5253` (source and harness unchanged from
`71a9736`; Git tree IDs `src=c2e068d1d92a3533baec60fc7454f4e94401a99b`,
`benchmarks=96ae2281a688bba93f031b6cee3405ca269d0bb0`). No implementation or
harness edits were made. The original synthetic HTTP harness uses only an
OS-assigned loopback listener, one fresh app and one spawn pool per mode,
with finite requests and finite drain. No external targets were used.

Mac arm64, macOS 26.5.1 build 25F80, Darwin 25.5.0, CPython 3.14.6,
10 logical CPUs and 17,179,869,184 host memory bytes independently read from
`sysctl`; unisolated environment. Dependencies: FastAPI 0.165.1, Starlette
1.10.0, Uvicorn 0.55.0, HTTPX 0.29.0, psutil 7.2.2; full pip inventory and
source hashes in `environment.txt`, `source.sha256`, manifests and
`import-paths.txt` (the source checkout took precedence over the installed
package). Guard startup diagnostics record explicit operator S=1/Q=2,
partial launcher/worker checks (initial checked=1), unknown placement/quota
and incomplete observability, not a one-CPU OS quota. S=1 is within the
observed ten logical CPUs; Q=2 is the fixed conservative test budget.

The initial `plan.txt` was frozen at 10:00:56 UTC before execution. One
supplement `supplement-plan.txt` was frozen **after** the first saturation
observation, before launching a lower-pressure trial for isolated running
abandonment (the initial trial showed queued abandonment only). All original
results are retained, not overwritten. Commands as executed (E expands to
the exact raw-evidence directory below; stdout/stderr and exit statuses
are retained separately):

```sh
cd /tmp/pycompute-guard-p1-mvp-observations
export PYTHONPATH=$PWD/src
P=/tmp/pycompute-guard-verify-G8cZPy-env/bin/python
E=/tmp/pcg-mvp-local-acc2343.OyLneB
"$P" -m benchmarks.run --smoke --output "$E/http-underload"
"$P" -m benchmarks.run --slots 1 --queue 2 --iterations 1500000 --rate 20 --warmup 1 --duration 3 --seed 3457 --abandonment --output "$E/http-abandonment"
"$P" -m benchmarks.calibrate smoke --output "$E/calibration"
"$P" -m benchmarks.standalone --workloads "$E/calibration/workload/workloads.json" --output "$E/standalone-plan" --profile mixed --slots 1 --smoke
"$P" -m benchmarks.standalone --workloads "$E/calibration/workload/workloads.json" --output "$E/standalone-run" --profile mixed --slots 1 --smoke --execute
# Supplemental isolated running-abandonment observation, same work and lower offer:
"$P" -m benchmarks.run --slots 1 --queue 2 --iterations 1500000 --rate 4 --warmup 1 --duration 3 --seed 3457 --abandonment --output "$E/http-running-abandonment"
```

All six commands exited 0. HTTP underload smoke uses 100,000 iterations;
all HTTP trials use one second warmup and three seconds measurement,
seed 3457, no payload (empty bytes), default safety cap 256, drain 20 s,
5 s ordinary client deadline, 1 s queue/3 s response policy for bounded
and protected, and an independent 10/s light route. Abandonment uses the
harness's existing fixed selected 50 ms client deadline. One frozen
arrival/operand/checksum table per block is consumed by all four modes in
the same recorded order (`unmanaged`, `bounded`, `protected`, `uvicorn`).
Expected checksums are independent sum-of-squares integer results; known
correct completions were reconciled to real worker invocations, not future
flags. See [benchmark harness](../benchmarks/README.md) for details.

## HTTP observations

**U** = small underload smoke, **S** = protected saturation/queued abandonment,
**R** = lower-pressure running-abandonment supplement. All measurements
below exclude warmup unless stated. For all rows timeout (client, queue,
response), unsent, malformed/unknown/duplicate ID and unexpected error
counts are zero; the observed client `disconnect` is a separate terminal
classification, not a guard policy timeout. `submitted` is directly
observed execution submission in the direct comparators and accepted
backend acknowledgement for protected. `admit` is explicit owner
admission only in bounded/protected, so `—` means no equivalent observation.
Counts divided by 3 give the corresponding rates per measurement second;
correct goodput and observed worker execution including later drain are
reported separately, not interchangeable. IDs for every outcome are
retained in client/execution accounting, trace and reconciliation files.

| Block | Mode | Offered / sent | Admit | Submitted | Correct | Overload / server 503 | Disconnect | Worker start / finish | Correct/s | Finish/s incl. drain | Light correct / offered |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| U | unmanaged | 60 / 60 | — | 60 | 60 | 0 / 0 | 0 | 60 / 60 | 20.00 | 20.00 | 30 / 30 |
| U | bounded | 60 / 60 | 60 | 60 | 60 | 0 / 0 | 0 | 60 / 60 | 20.00 | 20.00 | 30 / 30 |
| U | uvicorn | 60 / 60 | — | 59 | 59 | 0 / 1 | 0 | 59 / 59 | 19.67 | 19.67 | 30 / 30 |
| U | protected | 60 / 60 | 60 | 60 | 60 | 0 / 0 | 0 | 60 / 60 | 20.00 | 20.00 | 30 / 30 |
| S | unmanaged | 60 / 60 | — | 60 | 54 | 0 / 0 | 6 | 60 / 60 | 18.00 | 20.00 | 30 / 30 |
| S | bounded | 60 / 60 | 40 | 40 | 37 | 20 / 0 | 3 | 40 / 40 | 12.33 | 13.33 | 30 / 30 |
| S | uvicorn | 60 / 60 | — | 38 | 34 | 0 / 22 | 4 | 38 / 38 | 11.33 | 12.67 | 14 / 30 |
| S | protected | 60 / 60 | 42 | 37 | 37 | 18 / 0 | 5 | 37 / 37 | 12.33 | 12.33 | 30 / 30 |
| R | unmanaged | 12 / 12 | — | 12 | 11 | 0 / 0 | 1 | 12 / 12 | 3.67 | 4.00 | 30 / 30 |
| R | bounded | 12 / 12 | 12 | 12 | 11 | 0 / 0 | 1 | 12 / 12 | 3.67 | 4.00 | 30 / 30 |
| R | uvicorn | 12 / 12 | — | 12 | 11 | 0 / 0 | 1 | 12 / 12 | 3.67 | 4.00 | 29 / 30 |
| R | protected | 12 / 12 | 12 | 12 | 11 | 0 / 0 | 1 | 12 / 12 | 3.67 | 4.00 | 30 / 30 |

Light offered/sent = 30/30 each (10/s). The light server rejections are
S Uvicorn 16/30 and R Uvicorn 1/30, no other light rejections. All modes
have `invalid_reasons=[]` on these blocks; no invalid transport comparator
observation was generated here. Previously invalid comparator trials in the
existing evidence stay invalid; this small smoke does not supersede them.
The comparator overload meanings differ: unmanaged has no server admission
policy, Uvicorn counts connections/tasks including light, bounded has its own
FIFO and no peer-disconnect receive monitor. They lack matched guard semantics.

### Client latency samples

Milliseconds from actual send API invocation to terminal outcome; cells
show `n: p50 / p95 / p99` (nearest-rank, frequently the maximum in these
small samples; no tail or relative-performance claim). Light success and
server rejection separated; planned-clock samples also retained in each
summary. A dash indicates no samples.

| Block | Mode | Compute correct | Overload | Server rejection | Disconnect | Light correct | Light rejected |
|---|---|---|---|---|---|---|---|
| U | unmanaged | 60: 9.25 / 17.17 / 19.01 | — | — | — | 30: 2.07 / 4.22 / 9.98 | — |
| U | bounded | 60: 9.78 / 11.89 / 13.32 | — | — | — | 30: 1.57 / 2.87 / 3.83 | — |
| U | uvicorn | 59: 10.34 / 11.40 / 13.06 | — | 1: 2.58 / 2.58 / 2.58 | — | 30: 1.46 / 2.24 / 2.35 | — |
| U | protected | 60: 10.10 / 11.97 / 19.25 | — | — | — | 30: 1.38 / 2.29 / 3.75 | — |
| S | unmanaged | 54: 1463.79 / 2145.49 / 2178.43 | — | — | 6: 51.25 / 51.29 / 51.29 | 30: 1.43 / 1.92 / 2.97 | — |
| S | bounded | 37: 207.34 / 234.30 / 235.84 | 20: 1.29 / 1.62 / 1.75 | — | 3: 51.32 / 51.46 / 51.46 | 30: 1.01 / 1.80 / 1.99 | — |
| S | uvicorn | 34: 121.83 / 167.44 / 189.27 | — | 22: 2.19 / 3.60 / 7.24 | 4: 51.39 / 51.54 / 51.54 | 14: 1.45 / 2.81 / 2.81 | 16: 2.05 / 3.92 / 3.92 |
| S | protected | 37: 184.48 / 275.57 / 286.91 | 18: 2.55 / 5.22 / 5.22 | — | 5: 51.31 / 51.84 / 51.84 | 30: 2.09 / 3.23 / 3.38 | — |
| R | unmanaged | 11: 76.87 / 115.08 / 115.08 | — | — | 1: 51.44 / 51.44 / 51.44 | 30: 1.30 / 1.80 / 3.98 | — |
| R | bounded | 11: 87.82 / 147.12 / 147.12 | — | — | 1: 51.94 / 51.94 / 51.94 | 30: 2.02 / 3.67 / 8.76 | — |
| R | uvicorn | 11: 91.51 / 133.18 / 133.18 | — | — | 1: 51.39 / 51.39 / 51.39 | 29: 1.45 / 2.51 / 4.56 | 1: 2.01 / 2.01 / 2.01 |
| R | protected | 11: 89.65 / 122.64 / 122.64 | — | — | 1: 51.04 / 51.04 / 51.04 | 30: 1.43 / 3.46 / 3.77 | — |

### Queue, retained ownership, CPU and memory

`peak A/W/B` is active/waiting/backend retained, across all phases:
local bounded comparator counters or protected replay; direct modes have
only submitted-minus-returned retained counts. Admission-to-reservation
includes immediate zero samples; no equivalent direct-mode queue clock.
`overlap` counts measured work intervals containing a disconnected client
terminal clock on the same host, independent of owner abandonment.
RSS is sampled summed process RSS (MiB, not unique memory). Tree CPU delta
uses only the stable sampled live process set, and workload CPU is actual
measured worker CPU summed across measured IDs including their drain.

| Block | Mode | Peak A/W/B | Admission→reservation ms n:p50/p95/p99 | Overlap | Work CPU s | Sample n / span s | Tree CPU delta s | RSS MiB | Peak proc |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| U | unmanaged | —/—/6 | — | 0 | 0.369 | 3 / 2.00 | 0.336 | 100.4 | 3 |
| U | bounded | 1/2/1 | 60: 0.00 / 0.00 / 5.46 | 0 | 0.394 | 3 / 2.00 | 0.360 | 120.8 | 3 |
| U | uvicorn | —/—/2 | — | 0 | 0.443 | 3 / 2.00 | 0.373 | 128.3 | 3 |
| U | protected | 1/1/1 | 60: 0.00 / 0.00 / 8.50 | 0 | 0.410 | 3 / 2.00 | 0.356 | 129.7 | 3 |
| S | unmanaged | —/—/31 | — | 0 | 4.388 | 3 / 2.00 | 2.030 | 128.6 | 3 |
| S | bounded | 1/2/1 | 40: 131.14 / 151.23 / 151.98 | 0 | 2.948 | 3 / 2.00 | 2.027 | 128.2 | 3 |
| S | uvicorn | —/—/3 | — | 3 | 2.921 | 3 / 2.00 | 2.019 | 126.0 | 3 |
| S | protected | 1/2/1 | 37: 105.22 / 195.36 / 199.38 | 0 | 2.861 | 3 / 2.00 | 2.009 | 129.3 | 3 |
| R | unmanaged | —/—/2 | — | 1 | 0.893 | 3 / 2.00 | 0.576 | 128.1 | 3 |
| R | bounded | 1/1/1 | 12: 0.00 / 58.17 / 58.17 | 1 | 0.990 | 3 / 2.01 | 0.628 | 128.5 | 3 |
| R | uvicorn | —/—/2 | — | 1 | 1.038 | 3 / 2.00 | 0.663 | 103.0 | 3 |
| R | protected | 1/1/1 | 12: 0.00 / 49.33 / 49.33 | 1 | 0.996 | 3 / 2.00 | 0.649 | 129.2 | 3 |

Protected replay detail (all event streams finalized, no gap/drop, no
unresolved/uncertain attempt, shutdown proven, final closed counts zero):

| Block | Raw owner events | Promoted wait | Nonpromoted queue dwell | Active reservation after terminal | Peak abandoned active |
|---|---:|---|---|---|---:|
| U | 567 | 2: 3.42 / 8.50 / 8.50 | — | — | 0 |
| S | 469 | 37: 105.22 / 195.36 / 199.38 | 5: 49.78 / 50.46 / 50.46 | — | 0 |
| R | 119 | 1: 49.33 / 49.33 / 49.33 | — | 1: 34.64 / 34.64 / 34.64 | 1 |

- **U:** 60 admissions and retirements, all returns correct, no overload or
  disconnect; two queued/promoted in measurement. Three processes sampled.
- **S:** 42 queued admissions, 18 overloaded rejections, 37 promotions and
  successful backend completions; five measured client disconnects
  (`measurecompute-1`, `-8`, `-46`, `-52`, `-55`) have route cancellation,
  owner abandonment and queue removal, **no dispatch/invocation**. Two
  additional warmup disconnects (`warmupcompute-9`, `-10`) also remove queued
  work without invoking it. Active reservation after caller abandonment
  is not observed in S; no inference from the rejected or cancelled replies.
- **R:** 12 admissions and 12 accepted/backend-retired invocations, 11
  successful client returns, one measured disconnect (`measurecompute-9`).
  Independent worker start/finish witnesses enclose client terminal time, and
  its correct checksum survives client departure. The owner trace sequence
  95–102 records reserved → dispatch → handoff → submit accepted → abandon
  cancelled → deliver cancelled → backend success → retire with completion
  proof; no early slot release or later second caller result. Retained
  reservation duration 34.639 ms after owner abandonment, whole callable
  CPU 0.082718 s; exact CPU after abandonment is **unknown**. One active
  reservation remains charged until backend observation/retirement. No
  overlapping worker invocations. Thus queued and running abandonment were
  separately actually observed, not inferred from scheduled deadlines.

The first warmup light request in S protected returned correctly (1 sample,
1.617 ms send-to-terminal) while the first compute worker invocation was
actually executing (the first workload in a fresh pool). In all 12 fresh
servers the first warmup light reply was correct. In U unmanaged, bounded
and Uvicorn the first light send overlapped the first compute caller's
lifetime (4.676, 2.777, 2.420 ms respectively); S counterparts also
(2.584, 2.768, 4.811 ms). These are single first-traffic observations, not
startup tails. Protected starts/verifies its pool before server readiness;
HTTP generator begins only after readiness, so pre-ready light availability
**during protected spawn startup** is unobserved (not zero latency).
Standalone cold measurements below are for startup/first result, not HTTP.

Sampling is sparse (3 samples/measurement): cannot establish true peak,
unique memory, authoritative CPU envelope/throttling, payload retention in
bytes, exact disconnect-receive-to-owner interval, or after-abandon CPU.
Guard and worker clocks are not subtracted to infer cross-process intervals;
worker overlap uses same-host monotonic timestamps, and owner intervals use
only the owner clock. These observations do not test prolonged memory trend,
all fault races or general production load.

## Standalone warm and cold spawn smoke

The smoke calibration was locally valid (fixed synthetic short 10,000 and
long 60,000 iterations, operand 12,345, no payload; checksums
3,091,650,135,000 and 125,583,400,810,000; five CPU samples per profile,
not qualified reference targets). The existing calibration command also
performed its fixed short smoke rate stages; original inputs and all rate
files are retained, **not** used as R or capacity for any HTTP trial.
The original frozen workload was consumed in the standalone plan and
execution, whose `plan.json` files were byte-identical (SHA-256
`6f5b010d927212f12351051ebfd556198791d3da96fef79ca113d8e0b2b2281a`).
Both modes use the same alternating long/short calls, no policies or
abandonment, S=1, at most one outstanding; protected Q=2. Fresh app/pool
per trial, warm pair 16 warmup +16 measured each; two cold pairs with one
correct invocation each. All six trials valid, no watchdog/external cleanup.

| Warm mode | Correct / submitted incl. warmup | Measured n | p50 ms | Short n:p50 ms | Long n:p50 ms | Measured correct/s |
|---|---:|---:|---:|---|---|---:|
| Direct | 32/32 | 16 | 0.816 | 8:0.660 | 8:3.147 | 491.34 |
| Protected | 32/32 | 16 | 1.063 | 8:0.950 | 8:3.546 | 426.35 |

p95 and p99 are null (insufficient samples, both overall and per class).
Warm worker coverage was one in each trial, no replacement or overlap.
Cold readiness and first correct result are elapsed from construction/start
in already-running app event loop, not interpreter/import start. Both cold
pairs returned expected checksum; per-mode sample count two:

| Cold mode | Readiness samples ms | First result samples ms |
|---|---|---|
| Direct | 3.512, 3.713 | 95.143, 92.863 |
| Protected | 106.278, 103.803 | 110.260, 107.635 |

Direct readiness means lazy constructor return, not worker readiness;
protected readiness includes guarded initial worker qualification. No
relative overhead, throughput, startup or latency threshold is asserted.

## Raw verification and evidence retention

All 12 HTTP trials recorded lifespan close, intentional SIGTERM return -15
and disappearance of dedicated app/pool process group; all six standalone
trials recorded ordinary close, exit 0 and process group gone. No forced
cleanup requested. Supplementary direct raw review (not a fresh independent
release verifier) independently checked closed-form checksums for every
trace ID and worker result, exactly one client record per offered ID,
start/finish pairs and non-overlap, owner raw sequence continuity/counters/
terminal state, queue vs running abandon paths, and checked the recorded
server/app group IDs again using `killpg(pid, 0)` (all absent). Checksum
validation for standalone uses `(phase,id)` pairs: the first review script
incorrectly keyed standalone IDs without phase and stopped at the warm
trial, retained as `review-raw-first.py`/`.log`; corrected review of the
unchanged raw files passed (`review-raw.py`/`.log`). No workload retry or
candidate change was required. Same-group disappearance does not prove the
absence of arbitrary detached subprocesses; the harness creates known
spawn children in that group.

The complete local raw evidence remains at `/tmp/pcg-mvp-local-acc2343.OyLneB/`.
Its frozen per-file SHA-256 list `evidence.sha256` indexes 303 files (except
itself): `bfcfdbcb862f4ca1ea05301de00eeca30906e43c161e85faf7ca07c608bdae2b`.
The raw review verified all nested indexes against actual files. Principal
index SHA-256 values:

| Directory | `sha256.json` digest |
|---|---|
| `http-underload` | `6bb213ed851d16c1d082a1536a8d4454e7d4e87ad0fb6e732e4107955696bc8a` |
| `http-abandonment` | `ec01046a4d208b54a3c056a8a894c01d9c3ad8f475c75cbb0f4ec6ffefa855ad` |
| `http-running-abandonment` | `cce7ef4f1983ff52d0b38e6e5001a338292174f40e43523f199e71c2e6a165fc` |
| `calibration` | `c4748862d7abebb6ca9a2eb47b8a14536ee418413e84cd29f9ad7dbbecff2c7b` |
| `standalone-plan` | `64c67823bc3b626c9748c3a374b819a61604c0df69eaaf06824405252b067925` |
| `standalone-run` | `98638e8f5f80268f81fd962f5a78ac4902d69d4fd58c8c57d07975375b670861` |

`source.sha256` digest `0d68a6bfaaf85324c6c9b085aab45baa0e6a5672d06e02163e4c2863238d084f`;
initial `plan.txt` digest `2be8167ed8a881cc19f3a22237ccd5bbcb20409a46a2d7aa8489385c6a90409f`;
supplement plan digest `08edfed68e502b073125575abca523ec40b43e4bedea20481d63151a7b89d971`.
These are integrity aids, not signatures. Preserve the whole directory,
including startup diagnostics, manifest/launch files, exact trace, requests,
server/worker/owner ledgers/replay, resource samples, summaries, comparison
and cleanup evidence; do not interpret missing metrics as zero or publish
without D-08 authorization.

**Local observation result:** successful valid protected underload, bounded
saturation/queued disconnect and isolated running disconnect, correct
checksums, checked trace/ownership and group cleanup; comparator and
standalone smoke complete. Pre-ready cold HTTP light is unavailable with
this harness, all instrumentation limits above remain. This is descriptive
evidence, not a formal P1-G PASS, independent final verification, a substitute
for 30-minute reliability runs, matrix evidence, nor a reference performance
or certification PASS.
