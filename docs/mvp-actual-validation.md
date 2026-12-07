# MVP candidate: actual sustained and matrix validation evidence

**Recorded 2026-12-07; checkout-only verification record, not release notes.**
This supplements the requirements and preregistered runners in
[scope 07 §2](design/07-mvp-release-scope.md),
[local soak](mvp-soak.md), [matrix repetitions](mvp-matrix-repetition.md)
and [E-case mapping](mvp-reliability-evidence.md). It records evidence from
an actual candidate run, not acceptance of the whole release gate.

## Candidate and disposition

- Tested commit: `71a97360bc677f040c055300dedf7a6841c1321e` (`71a9736`),
  clean checkout; development version `0.1.0.dev0`.
- Evidence documentation baseline: `acc23433ce7e0ca48267d98e8ba3456190ed5253`.
  `git diff --stat 71a9736 acc2343` reports only `CHECKLIST.md` changed.
  `git rev-parse 71a9736:src acc2343:src 71a9736:benchmarks acc2343:benchmarks`
  gives identical respective tree IDs:
  `c2e068d1d92a3533baec60fc7454f4e94401a99b` (source) and
  `96ae2281a688bba93f031b6cee3405ca269d0bb0` (benchmarks).
  This preserves the applicability of these source observations to that
  documentation baseline, not a claim that a different release artifact
  or unreviewed future source revision was executed.

| Observation | Verdict |
| --- | --- |
| Exact-candidate native local integrated tests / strict typing | PASS — 484 tests + 27 subtests, mypy 14 files (recorded integrated results) |
| Ordinary hosted CI on exact candidate | PASS — 12/12 job results |
| Hosted matrix repetition job results and public evidence metadata | PASS — 12/12 jobs, reported required counts on all combinations |
| Independent verification of hosted repetition **raw** evidence | BLOCKED — archive download HTTP 401; only public annotations/artifact metadata accessible |
| Q=0 real native spawn | PASS — independently audited raw ledgers |
| Healthy 30-minute protected native standalone run | PASS — independently audited raw ledgers, within-run RSS trend and teardown |
| Saturated/cancellation-churn 30-minute protected native standalone run | PASS — independently audited raw ledgers, within-run RSS trend and teardown |
| Actual HTTP observational workload including queued/running disconnect, comparison and reconciliation | Pending separate local evidence (local `Task.cancel()` is not HTTP disconnect) |
| Exact intended release artifact and final installation/documentation review | Pending separate evidence (development candidate only here) |
| Whole narrowed MVP gate P1-G | Not yet accepted; above outstanding evidence and integration review remain required |
| Original Linux quantitative reference and positive resource certification | Deferred, not passed; limitations unchanged |

## Local standalone protected trials: preregistration and run provenance

On the native macOS arm64 host (`macOS-26.5.1-arm64-arm-64bit-Mach-O`,
Darwin 25.5.0 kernel, ten host logical CPUs, 16 GiB host memory), the
isolated CPython environment used Python **3.14.6** (Clang 21.0.0).
The runtime package was imported from the clean candidate `src` tree,
not an independently installed release wheel. The recorded environment
includes pytest 9.2.0, pytest-asyncio 1.5.0, mypy 2.4.1, uvicorn 0.55.0,
httpx 0.29.0 and the complete installed distribution versions in the
raw manifests. For all three trials, the preflight and startup records
independently agree on manual S=1 and Q=0 or Q=2, no inferred deadlines
in the guard budget, incomplete CPU and memory observations, 10 logical
CPUs / 16 GiB host memory and unknown CPU quota. The preflight inspection
(`resource-preflight.json`) records zero initial and replacement workers
checked and `not_checked` launcher/worker verification. The startup record
(`resources.json`) records one initial worker checked, no replacements
checked and `partial` launcher/worker verification. This is not exclusive
resource allocation or quota verification.

Local raw evidence root (local scratch retention only, not uploaded or
included in release artifacts): `/tmp/pcg-mvp-exact-71a9736.jqZywf`.
From the exact checkout with candidate `src` as `PYTHONPATH` and the
isolated interpreter, the recorded commands were equivalent to:

```sh
export PYTHONPATH="$PWD/src"
root=/tmp/pcg-mvp-exact-71a9736.jqZywf
python -m benchmarks.mvp_reliability --mode q0 --output "$root/q0-plan"
python -m benchmarks.mvp_reliability --mode healthy --output "$root/healthy-plan"
python -m benchmarks.mvp_reliability --mode churn --output "$root/churn-plan"
# After preregistration/review, sequential execution, without --smoke:
python -m benchmarks.mvp_reliability --mode q0 --execute --output "$root/q0"
python -m benchmarks.mvp_reliability --mode healthy --execute --output "$root/healthy"
python -m benchmarks.mvp_reliability --mode churn --execute --output "$root/churn"
```

These are the historical commands, not an instruction to overwrite
retained directories. Non-executing manifests were recorded at
08:57:27 UTC on December 7; Q0/healthy/churn launched sequentially,
with the final evidence index written for each before launching the next.
Exact launch timestamps and effective command/interpreter are retained in
the raw manifests; completion times below are hash-index file timestamps,
not measurement-duration estimates.

| Mode | Launch UTC | Evidence finalized UTC | Measurement elapsed (s) |
| --- | --- | --- | ---: |
| Q0 | 08:58:38.205 | 08:58:42.445 | 3.756329 |
| Healthy | 08:58:42.589 | 09:28:43.693 | 1800.649636 |
| Churn | 09:28:43.924 | 09:58:44.902 | 1800.314921 |

The frozen plan has 7,000,000 iterations, operand 17, fixed 4,096-byte
payload and checksum `114334141835238528672`, S=1, Q=2 (Q0 uses Q=0),
spawn start method, at most five callers per wave and one actual pool
submission at a time, complete drain between waves, nominal 1.25 s
minimum wave period, 1,500-wave sustained cap, 1,800 s measurement with
1,920 s watchdog. Q0 uses three waves and a 45 s watchdog. Churn includes
running cancellation on even waves and running response timeout on odd
waves, queued cancellation, queued response timeout, overload rejection
and a subsequent successful invocation. Fixed response deadlines
are 5 s (success), 0.2 s (running timeout) and 0.04 s (queued timeout).
The diagnostic trace capacity is 256 rows per drain; no arbitrary
traffic rate/remote destination, open-loop catch-up or comparator was
used. This is not a throughput benchmark.

The verifier checked all six manifests against the trusted revision,
clean status, interpreter/environment, package source origin and
25 runtime/benchmark Python source file SHA-256 hashes against the
current file bytes and candidate Git blobs. Each pre-execution plan was
byte-identical to the eventual executed plan; all file names and bytes
matched the respective SHA-256 index (three indexed files per dry plan,
16 indexed files per actual run, excluding the index itself).

### SHA-256 of preregistered files

| Mode | `plan.json` (also executed plan) | Pre-execution `manifest.json` | Pre-execution `sha256.json` |
| --- | --- | --- | --- |
| Q0 | `64375e9e5a44698adb490d8e3ca07a85bd0e7b9c0003984c0fcb85ddf406954f` | `1ae57ce7e4260c40808fde47a4709dd7b06c63904534b145cc0d768c19c5979a` | `9b28360eda6e4eafb7c7a4458da5d53fbcfe90bceb3baab51dc2dadb734c3776` |
| Healthy | `82354be6920ed3f3c6a97c5e862b4599ec945a173be73813c1213b54637eb63a` | `654a46c89cd033bb772be5a35a337272d3c97ef5d654cff897bff910b73bda1b` | `0c3d4d91869827bb46100c186d4fe234d98d3a49338e84d8723b0748cabbe322` |
| Churn | `8b35925fb2a19cd73662fc945c3cd64da172196decbb6aa1fc10cc3dcae3760c` | `8fde5e225f5a1145c07275868e8f1d1bfcc45d22ddb62306cfb021596ab90037` | `664a807590166ce7a44258b81df02f5afe3b13c4f628c6bcf173986306bc20a3` |

### SHA-256 of actual execution files

| Mode | `manifest.json` | `sha256.json` |
| --- | --- | --- |
| Q0 | `2ea869f5e7d36112080ea05c04b47943e2d5aaaf3c8e51c80519d22c732a2acb` | `77a829e77a6731a0a46fa0b68938b8d9b38f8aaac4045d986ee1ed8da805e73b` |
| Healthy | `c5ee07e0ed10c88427dc0a26c76636bbc14154cd64eaabf8cf646d2997717824` | `8743d18d7f25350475c595b06143dbe7d9220b74d7cf5f40acd1e6f9122b4d36` |
| Churn | `d3e0941c6c08df19ea8f84ecf93fe3cffc7b61b1286728691040bddc94ccb372` | `d59be76b7936decbee255cfba2185e213e0e6e3cf754c6ebc3dc77c8d30f77a6` |

| Mode | `supervisor.json` | `trial/summary.json` |
| --- | --- | --- |
| Q0 | `8009dd1dca320f9ec95fafa2473f03afd27eea561a3a33bda832c3e17387d933` | `ec41eb04327787bbc57ad6369251ea82b97a8ce24afedf0a2edda1656df1c452` |
| Healthy | `1da986a8403be6f75dbca4af7936d2ce1efef09d3cd6e44ff546aa4eab473c8e` | `b6ad61271058f48a7ea2e52befb6362d388eefd4344ac7fa3e294154fd38e116` |
| Churn | `1ddce6609a2378cf0b07beb9ed55f371cf9b14ac701c5644c3f7613ea6933e6f` | `71f9ba9e77f41e8c37a7f889454b764c15a27f441b391c9c79ca8df43f6bc0b4` |

## Actual observed results and independent audit

| Mode | Waves | Actual invocations | Success | Cancelled | Response timeout | Overloaded | Trace rows / drops |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Q0 | 3 | 6 | 3 | 3 | 0 | 3 | 53 / 0 |
| Healthy | 1439 | 1439 | 1439 | 0 | 0 | 0 | 10078 / 0 |
| Churn | 1436 | 2872 | 1436 | 2154 | 2154 | 1436 | 33751 / 0 |

The raw caller, actual worker start/finish, backend submit/completion,
owner, trace, wave and process ledgers allowed independent verification
of all request identities, expected orderings and checksums (including
work abandoned by a caller). There was one actual invocation per
healthy wave, and two in every churn/Q0 wave. In churn, A/E were the only
invoked IDs: 718 running cancellations and 718 running response timeouts;
1436 queued cancellations, 1436 queued response timeouts, 1436 rejected
at saturation, and 1436 successful backfills. In Q0, A's cancellation
retained its active work until actual backend retirement, D did not
invoke and E completed normally. No unexpected or duplicate invocation,
early reservation release, dispatch after winning queued abandonment,
unreconciled owned work, or trace drop was observed. Raw timing gaps
between successive first sends (distinct from wave-start spacing) had
minima 1.252255 s (Q0), 1.247947 s (healthy), and 1.246489 s (churn);
the independent audit checks first-send gaps >1.245 s because send
timestamps are event-loop proxies for the source-enforced 1.25 s minimum
wave-start spacing, not as a new arrival-rate setting.

| Peak count/bytes | Q0 | Healthy | Churn |
| --- | ---: | ---: | ---: |
| Active / pending / waiting (trace) | 1 / 1 / 0 | 1 / 1 / 0 | 1 / 1 / 2 |
| Actual simultaneous submitted futures / sampled pool pending WorkItems | 1 / 1 | 1 / 1 | 1 / 1 |
| Sampled owner records / payload bytes | 1 / 4096 | 1 / 4096 | 3 / 12288 |
| Sampled serialized pending payload bytes | 4237 | 4244 | 4242 |
| Guard scheduled timers / loop cancelled timers / loop scheduled handles | 1 / 0 / 1 | 1 / 0 / 1 | 1 / 1 / 2 |
| Asyncio tasks / pool work-ID queue length | 2 / 0 | 2 / 0 | 4 / 0 |
| Live weak-referenced observed records (sampled) | 1 | 1 | 149 |
| Owner ledger rows | 18 | 2881 | 11491 |

Every full-drain checkpoint had zero waiting/active/pending identities,
zero owner payload bytes/records, no live actual future or WorkItem and
zero pool pending payload bytes, no lane command or busy flag, no timers
or scheduled handles, zero pool work-ID queue length, and one asyncio
task (the trial coroutine). The churn weak ledger did not have zero
alive at every drain: first/max/last 1/147/40, within the frozen 256
reference bound; the raw IDs correspond to timeout cycles, not
owned queued or running work. Q0 and healthy had zero at their drains.
No collection was forced during measurement; one separately labeled
post-measurement `gc.collect()` yielded zero surviving weak records in
all modes. Final after-close owner checkpoints likewise showed zero
counts and bytes except for the trial coroutine. These are observed
ledger bounds, not exact measurement of every transient byte.

All actual trials report `valid=true`, `close_confirmed=true`, no
invalid reasons, return code 0, no watchdog expiration/interruption,
no external cleanup attempted, empty trial stdout/stderr, and normal
supervisor-observed process-group disappearance. Independent process
snapshots and a subsequent `ps -axo pid=,ppid=,pgid=,state=,command=`
check confirm worker absence after in-app close and no residual group
or recorded PIDs after interpreter exit. Observed app/tracker/worker
PID triples were 82556/82558/82559 (Q0), 82584/82586/82587 (healthy),
and 99466/99468/99469 (churn), with exactly those populations through
measurement. The multiprocessing tracker was still present after guard
close and exited with the app; its presence before interpreter exit is
not an orphan worker.

### Comparable process-group RSS trend

The independently calculated RSS trends sum the same app, worker and
resource tracker `ps` RSS, sampled in the same first-invocation-running
phase. Each entire `ps` timestamp interval was compared against its
corresponding actual worker start/finish markers, not merely against an
assumed wave phase. Each sustained run attempted 360 measurements;
all 360 were comparable, zero incomparable. Q0 had one comparable
sample but no applicable trend. No missing observations were imputed.

| Mode | First [60,360) s count / median bytes | Last [1500,1800) s count / median bytes | Allowed increase bytes | Observed change bytes | Verdict |
| --- | --- | --- | ---: | ---: | --- |
| Healthy | 60 / 64028672 | 60 / 53903360 | 33554432 | -10125312 | PASS |
| Churn | 60 / 54935552 | 60 / 49430528 | 33554432 | -5505024 | PASS |
| Q0 | N/A | N/A | N/A | N/A | Not applicable (short trial) |

Healthy first/last window endpoints were 60.0968–355.4845 s and
1500.3942–1795.6508 s (maximum gaps 5.0142 and 5.0269 s); churn
60.0578–355.2997 s and 1500.2416–1795.3168 s (maximum gaps 5.0067
and 5.5441 s). Max gaps across each sustained run were 5.0269 s and
5.5441 s respectively. Both windows in each run satisfy the minimum 45
samples, endpoint and 10 s coverage rules. Both trends satisfy
`last median <= first median + max(0.10 * first median, 32 MiB)`.

The sample means no exceedance of this specific within-run local RSS
trend rule; RSS includes shared pages, potentially double-counted and
subject to OS memory accounting. These are non-atomic samples of
CPython-private structures and process RSS, not a continuous exact
byte bound, physical pipe occupancy or comprehensive allocation/leak
proof. The macOS multiprocessing physical call-queue occupancy is
unmeasurable by `qsize()` here. Worker CPU durations are diagnostics
only; no isolation, throughput/goodput, overhead, absolute latency SLO,
positive resource applicability or reference certification claim follows.
Native local cancellation receipts do not constitute HTTP receipts.

### Independent verifier retention

Read-only audit root (local scratch): `/tmp/pcg-71a9736-soak-verification.vA5sVk`.
The independent script derives expectations from scope 07 and the
frozen soak plan, imports no benchmark code, verifies provenance and
raw file indices, reconciles identities/orders and independent checksum,
replays trace/ownership, inspects final counts and process absence, and
recomputes window counts/medians/gaps directly from raw comparable
samples. The retained commands were equivalent to:

```sh
v=/tmp/pcg-71a9736-soak-verification.vA5sVk
python "$v/verify.py" q0 healthy
python "$v/verify.py" churn
shasum -a 256 "$v/verify.py" "$v/q0-healthy-audit.log" "$v/churn-audit.log"
```

| Filename | SHA-256 |
| --- | --- |
| `verify.py` | `c01b399ec206ac8d73d8fa22239ffc4388ed6f30bb20b93ce49b59ef25a67595` |
| `q0-healthy-audit.log` | `e0a74aa146d8454218541652b8dba182d7dc4e712c2b334ba3d068ff00c6ff0d` |
| `churn-audit.log` | `c2be309027e33e735b92f83ea7a7870d6f171a55086385605bba70b018d7fb2e` |

Both invocations produced PASS verdicts for their named modes. Keep
all raw artifacts and audits, including the prior failed/invalid/blocked
observations documented elsewhere; these scratch paths are local
retention locations, not permanent public download URLs.

## Hosted supported-platform evidence

Ordinary CI: [run 47785140065](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785140065).
Repetition matrix: [run 47785143934](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934),
ref `mvp-evidence/phase1-71a9736`, on exact commit `71a9736` above.
Both workflows completed successfully with all 12 matrix job results.
The ordinary CI checks native architecture/standard-GIL CPython,
installs development/FastAPI extras, records development dependencies,
runs strict mypy and full regression. A passing CI job is not the
separate exact-release isolated wheel/minimum-dependency artifact audit.
The local integrated count of 484 tests +27 subtests and mypy 14 files
is recorded separately and is not inferred from the hosted run summary.

The independent hosted review verified publicly accessible job and
check-annotation metadata and uploaded artifact metadata for the
repetition workflow. Run attempt 1 completed at 09:22:49 UTC on
2026-12-07, with no retries. All expected runner/interpreter combinations
reported their full planned counts, not merely aggregate green status:

| Runner / native architecture | CPython combinations (standard GIL) | Jobs | Passing race / real / model instances per job |
| --- | --- | ---: | --- |
| `ubuntu-24.04`, x86-64 | 3.11, 3.12, 3.13, 3.14 | 4/4 | 5700 / 100 / 10 |
| `macos-15`, arm64 | 3.11, 3.12, 3.13, 3.14 | 4/4 | 5700 / 100 / 10 |
| `windows-2025`, x86-64 | 3.11, 3.12, 3.13, 3.14 | 4/4 | 5700 / 100 / 10 |
| Total | 12 combinations | 12/12 | 68400 / 1200 / 120 across all jobs |

Per job the reported counts correspond to 57 critical deterministic
nodes ×100 repetitions, 10 real lifecycle/failure nodes ×10,
and 10 fixed seeds ×1000 modeled events (10 model test instances).
Thus 5810 reported passing test instances/job, 69,720 across the matrix,
and 120,000 modeled transactions across the 12 jobs as planned. The
public metadata verified twelve distinct nonempty artifacts, each with
an available SHA-256 digest; the sanitized annotations contain
per-job reported counts/environment and manifest digests by design.
These observations are positive **job/metadata evidence**, not an
independent raw audit of the archived files, full dependency inventories,
all test-node phase reports, checkout digest snapshots or their manifests.
Unauthenticated archive download returned **HTTP 401**. No archive was
locally retrieved or its hash compared to a downloaded byte stream; no
inner `manifest.sha256` and raw-file digest verification was possible.
Consequently the raw repetition artifact review remains **BLOCKED**,
not an acceptance of the full scope 07 repetition gate. Obtain authorized
read access before the reported artifact expiration date (2027-03-07),
retain all twelve exact attempt artifacts, verify archive and manifest
digests, environment and dependency snapshots, actual node collection/phase
reports and exits, and compare
against the frozen plan before concluding the independent gate passes.

All of the preceding is limited actual MVP source evidence, not support
for non-equivalent platforms, unreviewed release packages or reference
performance. Scope 07 still requires the exact release artifact checks,
actual local HTTP observational reconciliation and verified queued/running
HTTP disconnect, any other outstanding gate evidence and final independent
integration/acceptance. Publication, tagging and release claims remain
subject to separate D-08 approval.
