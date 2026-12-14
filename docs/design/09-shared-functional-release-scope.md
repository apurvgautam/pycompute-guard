# 09 — v0.2.0 shared functional release scope amendment

**Approved scope change:** 2026-12-09, against baseline
`7235a4c`. Following the limited v0.1.0 release amendment in
[07](07-mvp-release-scope.md), the user approved a limited **functional**
shared-admission release with full reference performance certification
separately deferred. This supersedes the requirement to finish the
original Phase 1 and Phase 2 reference measurement milestones **before
v0.2.0 release acceptance only**. It does not change the approved D-04
protocol ([state](08-coordinator-state.md),
[transport](08-coordinator-transport.md),
[integration](08-coordinator-integration.md)), correctness, authentication,
recovery, deployment or packaging requirements. It does not certify any
platform, establish a test verdict, close a checklist item, authorize
additional infrastructure, or authorize publication (D-08).

**Approved F-069 refinement:** 2026-12-14, against baseline `211916d`.
The user limited release hostname origins to the mixed Docker/NSS profile
below. Release acceptance requires independent verification of the profile and
its maximum DNS concurrency before D-08.

## 1. Capability and tested-platform boundary

The candidate adds opt-in shared admission for cooperating applications
on **one Linux host**, with explicit operator-supplied global budget G,
validated local budgets, per-project caps and bounded waiting queues.
The coordinator is a durable single owner of a local SQLite ledger;
authenticated HTTPS separates application slot principals and the operator.
The coordinator admits but does not execute work; each participant still
uses its own guard and spawn pool, with one guard and one application
process/server worker per assigned budget. Grant opportunity round robin
is not CPU-second fairness, throughput, latency, hard CPU enforcement or
memory isolation. Uncertain admission, execution or retirement retains
reservations; no automatic retry of user work, standalone fallback on
outage, implicit failover, force release or automatic proof of containment.
External OS/resource enforcement and trusted finite CPU callables remain
operator responsibilities.

| Tested boundary, subject to exact-candidate verification | Release claim limit |
| --- | --- |
| Standalone CPython 3.11–3.14, Linux x86-64 (`ubuntu-24.04`), macOS arm64 (`macos-15`), Windows x86-64 (`windows-2025`), standard GIL | Preserve the applicable v0.1.0 support/evidence boundaries in [07](07-mvp-release-scope.md), including resource uncertainty/fallback. No shared runtime support on macOS or Windows. |
| Native Linux x86-64 shared service, enrolled applications and CLI | Real independent processes/worker spawn, authenticated functional tests and operator contract on exercised Python/dependency versions only. Linux runner evidence is not dedicated resource certification, arbitrary filesystem/power-loss durability or bare-host production containment certification. |
| Linux x86-64 private Docker Compose and native/container hybrid (both documented directions), CPython 3.12 candidate example | Real functional deployment, distinct credentials, private connectivity, documented platform preflights, durable-state/owner and recovery contract checks; exact exercised runtime/environment only. No general Docker platform, rootless/remote engine, Windows/WSL/macOS hybrid or cross-host support. |
| Mixed Docker/NSS hostname profile | A single hostname-enabled container Guard with one local worker and one authenticated enrollment lane. The native peer and operator use numeric IPv4 origins. See [Hostname origins](#hostname-origins). |
| Isolated Docker Desktop Linux aarch64 guest, CPython 3.12 | Limited local functional observations only where independently exercised. Not general native Linux ARM64 support, production deployment/containment certification or positive cgroup quota applicability. |

Claim only exercised combinations after the exact candidate passes;
record environment/kernel, architecture, Python patches, dependencies,
image/runtime identity and skips. Retain tested conservative resource
fallbacks and deterministic v1/v2/hybrid fixtures. A visible resource
reading is not proof of positive enforcement applicability. Other
interpreters/minors/architectures, untested deployment variants, arbitrary
OS/cgroup/storage/network configurations and non-cooperating work are
outside the verified boundary. No absolute or comparative performance
claim, speedup, sizing guidance derived from smoke rates, guarantee of
starvation-free elapsed time, or production-scale certification is
established by this release.

### Hostname origins

The hostname profile is the tested same-host mixed deployment on native
Linux x86-64. The operator verifies the approved rootful Docker Engine,
the fixture's ordinary project bridge and exact host loopback listener
publications, and the approved image and resolver configuration. The
hostname-enabled Guard runs as a non-root application in the enrolled
container with standard-GIL CPython 3.12, glibc, files-then-DNS NSS and
Docker's embedded resolver. Native peers and operator commands use numeric
IPv4 origins. Standalone native and private Compose shared deployments also
use numeric IPv4 origins. Keep exact runtime and dependency identities in
the final evidence.

The operator provisions exactly one DNS-enabled Guard in the deployment.
The runtime binds that Guard to the protected deployment and enrollment,
checks the locally observable profile, and takes an exclusive lock on the
verified enrollment profile before DNS startup. Before readiness it requires
one worker (`S=1`) and one authenticated lane (`L=1`). Missing or mismatched
configuration fails closed. The operator provisions one profile file and
one Guard process and verifies the host-side assumptions separately.
The application receives its protected enrollment without Docker daemon access.

The maximum verified DNS demand must include the work-lane reservation
and the independent lifecycle reservation held concurrently in the same
approved Guard. Observe both during actual resolver stalls in the approved
Docker/NSS deployment. Keep ownership through positive physical join,
exercise expiry, cancellation, repeat cancellation and clean reuse, and
verify progress for the numeric peer where its reservations permit it.
Independently correlate the actual Docker daemon's descriptor inventory
with the embedded resolver's listener and forwarding sockets during the
idle, blocked and post-join phases. Access errors, FD table capacity and
namespace socket counts alone leave direct daemon descriptor accounting
open. The same [DNS resource and correctness gates](08-coordinator-dns.md#5-mandatory-independent-verification-before-dns-support)
apply at this enforced maximum. Earlier higher-lane and other-topology
DNS runs remain historical verification evidence.

## 2. Required functional release exit evidence (P2-G)

The following are required checks, **not** new recorded PASS results.
Use the existing acceptance definitions in [coordinator §9](04-coordinator.md#9-measurable-phase-2-verification)
and the accepted [integration acceptance cases](08-coordinator-integration.md#5-acceptance-coverage-and-slice-boundaries).
The checklist entries cited are earlier implementation and verification
records (checkout-only: `CHECKLIST.md`); they establish prior evidence
at those sources, not automatic final-candidate acceptance. The fresh
independent verifier maps each applicable fixture and repetition to the
accepted contract, checks which existing evidence remains valid on the
candidate, and reruns affected or missing checks. Do not infer the
untested portion of a case from a prior slice PASS or a green job total.

| Case / gate | Prior recorded evidence | Required functional acceptance |
| --- | --- | --- |
| C01 admission, C05 controlled fairness | L-128/129, L-143/155: controlled guard/durable owner bounds and 120 opportunities | Verify explicit G and invalid/missing budget refusal before readiness, independent local, project and global charged/queued ledgers (including uncertain grants); G=6 fixture with ≥1,000 offers, caps, multiple slots, B=0/Q=0 and S>G. Require G=1, three continuously eligible projects, ≥120 grant opportunities, each maximum gap ≤3, counts differ ≤1 in stable full rounds, FIFO, cap-blocked and idle projects skipped, eligible spare capacity used and correct ordinary promotion after proven recovery. Unequal work durations do not change the opportunity rule. |
| C02 identity, C03 acquire/cancel reconciliation, C04 completion | L-105–126 protocol/ledger subsets; L-150/153/155/156/158/164 integration | Independently verify exact registration nonce/CAS and current-sequence retries ×100 each, conflicting/stale identities and immutable fields; both orders of commit/reply/cancel barriers, unseen-next vs missing observed history, durable seal, expiry/owner application, and delayed messages after lane advancement. Require identical COMPLETE ×100 across restart and advancement, exactly one terminal release after approved evidence, no replay of a callable, stale scope rejection. |
| C06 local/remote composition and bounded transport | L-135–145, L-146–149/153/155, L-156/164 | Independently trace actual local S/Q/L, backing lane claims, remote B/B_p/B_i, active/uncertain grants and executor submissions; no over-allocation, unsafe fallback or premature release. Exercise independent/simultaneous RPC, owner and backend stalls, abandonments at every handoff, both no-wait policies and Q=0, finite/None timeouts, ties and older eligible demand; queue deadline disarms at matching grant owner application. Require bounded physical handlers/owner queues, settlement reservation for CANCEL/COMPLETE under acquisition and observation pressure, and bounded helper lifecycle including DNS. Preserve all DNS ownership/cleanup and lane protection checks in [08 DNS §5(1–4)](08-coordinator-dns.md#5-mandatory-independent-verification-before-dns-support), including actual physical-resource evidence in the supported deployments; F-069 remains open until these checks pass. |
| C07 worker/parent failure, C08 restart and recovery | L-147/150/151/156/158–160/164/165, L-162/166 | Real child failure with live peer and delayed join, parent failure with independently observed surviving child in controlled containment, deny takeover/age-based release, prove old-generation retirement/containment independently before any authorized recovery. Restart with unseen committed grants and queues, active invocations and pre/post-commit COMPLETE, stale/dropped responses, missing history; verify exact durable reload, journal/synchronous settings, exclusive owner lock, controlled storage faults/missing/corrupt or incompatible ledger and full-domain-reset contract. FENCE retains grants; RECOVER must match domain/generation/entire charged set and positive verified evidence, release once and promote normally. An operator's evidence string, process exit, removed container or watchdog action alone does not prove retirement. |
| C09 authentication, safe exposure, diagnostic scope | L-105–126, L-155/162/163/166–168/171/175 | Exercise authorized and unauthorized roles, principal-derived lookup, wrong project/slot/domain/generation, missing/invalid credentials, bounded schema/body handling, certificate trust/name, opened-file protections, actual default listener scope and network reachability, secret redaction, no user payload or worker data on wire. Require zero unauthorized successful requests, cross-project leakage, unintended mutation or sensitive output; verify DNS SNI/Host and joined helper behavior where used, with all applicable actual Linux DNS verification in [08 DNS §5(4)](08-coordinator-dns.md#5-mandatory-independent-verification-before-dns-support). |
| C10 actual deployment and operator workflow | L-167/168/171/175/178; L-166 CLI | Real native Linux, private Compose and both approved hybrid directions: retain the identical applicable C01/C03/C04/C06/C08 core contract subset, verified durable volume/exclusive owner and reopening where relevant, authenticated scoped CLI/status/readiness, operator recovery after positive proof, optional installs, no ordinary participant DB/daemon access and clean teardown. Re-run the three exact-candidate hosted Linux x86-64 functional jobs (native, Compose, hybrid); inspect real observations, dependency/OS/architecture, logs, mounts/network scope, contention and drain/CLOSED results, skips and limitations. Earlier hosted finite smoke is real evidence of those exercised paths only; it does **not** by itself establish the full C10 subset or recovery/containment contract. For the approved [hostname profile](#hostname-origins), require the actual DNS evidence of [08 DNS §5(4)](08-coordinator-dns.md#5-mandatory-independent-verification-before-dns-support) (P2-05/C09/C10). Verify the exact libc/NSS and Docker embedded DNS profile, refusal of other hostname configurations before readiness, fresh resolution after service restart/address change, worst accepted cardinality and the post-return list limitation, actual resolver/backend sockets and connect attempts, per-process thread/FD counts and RSS/peak memory including direct Docker daemon FD accounting, and simultaneous work/lifecycle reservations under blocked lookup and cancellation. Verify positive cleanup and continued settlement on independent available lanes. Explicitly characterize platform-owned resources; block DNS support if actual boundedness or cleanup/cardinality is unproven. Independently verify any missing applicable correctness and operator scenarios before release; do not substitute an offline preflight or mock for a claimed live deployment. |
| C11 descriptive workload and tool integrity | L-169/176/180–186, L-187 user-reported only | Preserve independently verified plan, server, load/coordinator runner, trace/reducer and smoke tooling. Require valid bounded local three-mode smoke (1 unmanaged, 4 standalone, 5 shared) with fixed benign task inputs/checksums, frozen matched arrivals, independently reconciled client/work/permit lifetimes, applicable grant/terminal/cleanup counts, absence of unexpected protected errors and correct observed bounds. Record offered/sent/correct/rejected/timed-out/abandoned IDs, latency sample counts, queue/grant timing, CPU/memory/process observations and unknown values; retain invalid trials and instrument/clock limitations. No minimum goodput, relative overhead or comparative fairness target applies to these descriptive local observations. Full six-mode and supplementary matched-worker reference C11 remains unpassed/deferred; smoke is not its substitute. |
| C12 sustained reliability and outage | L-143/155 bounds, L-164/165 local outage witness | Independently run a bounded local shared protected trial (≥30 minutes) including repeated healthy and saturated/cancellation-churn/controlled-overload waves, tracking workers, claims, queues, live lane/metadata rows, retained abandoned payloads, transport/physical helpers/timers, durable DB storage/log state, process-tree memory trends and confirmed cleanup. Counts must remain within configured fixed bounds, not grow with completed sequence count; no orphan processes/records after confirmed retirement, retain charged uncertainty and closed admissions when proof is unknown. Freeze fixed workloads, sampling/limits and independent oracles first; retain the comparable within-run memory-trend reliability bound (last 5-minute median ≤ first stabilized 5-minute median + max(10%, 32 MiB)). Missing instrumentation blocks boundedness conclusions. Exercise real 60 s outage; zero unsafe admission/reuse; with healthy evidence, reconcile all test claims ≤10 s after connectivity restoration, first eligible grant ≤5 s after sufficient verified authority/capacity and eligible backed demand. Measure clocks separately; these are acceptance targets, never permit-reclamation times or permission to release on uncertainty. Measure poll and completion latency and verify settlement/poll service under saturated request paths; the full reference H/O/T/A/F and overhead lanes remain deferred. |
| Platform regression and artifact (P2-07) | L-126/157/164/178 CI, L-177 prior unreleased artifact test, L-188 portability fix | Require 12/12 exact-candidate hosted native CI jobs (the standalone matrix above, Linux shared cases as applicable), strict typing and all applicable regressions with skip audit; re-run real isolated nonroot Linux shared suites at both approved HTTPX 0.28.0/0.28.1 selections. Build sdist and wheel from the sdist at the exact intended version/revision; strict Twine and metadata/version/license/typing checks, hashes and dependency/license inventories; clean isolated installed-wheel base, FastAPI, shared and coordinator extras, approved dependency bounds/representative current selections and `pip check`. Verify no unintended optional dependencies in base, import outside checkout, documented CLI entry paths, standalone/FastAPI results and real shared CLI/examples, supported platform refusals and cleanup. Static reviewed nested examples included; generated credentials, fixture/runtime state, private evidence and unrelated artifacts excluded. README, changelog, release notes, operator/security and example/benchmark guides must reflect this scope and exact observations without unsupported claims. |

All applicable E01–E13 regression/correctness and existing deterministic
resource/failure fixtures remain required. Preserve the unchanged standalone
functional evidence requirements of [07 §2](07-mvp-release-scope.md#2-required-local-mvp-exit-evidence-p1-g),
including the independently compared native OS/CLI probe, actual non-root
daemon-free-in-container v2 aarch64 three-case limited resource readback,
fallback, worker qualification/context and retirement/cleanup evidence,
and P1 E13 local reliability. Prior independently accepted evidence may
be retained if the verifier establishes that it is unchanged and applicable
to the candidate; rerun affected or missing evidence. No waiver of the
limited positive observations merely because full positive applicability
and ancestry certification remain deferred. Preserve the approved
repetitions in [06 §2](06-validation-roadmap.md#2-correctness-and-environment-strategy-18):
each critical deterministic race ordering ≥100, each applicable real
subprocess lifecycle/failure case ≥10 across supported combinations as
applicable, and ≥10 fixed seeds ×1,000 modeled events. Record counts,
commands, oracle and coverage explicitly; a passing aggregate is not
proof of these repetitions. Require **zero** local/global/project
over-allocation, unsupported grant reuse, double releases, incorrect
checksums, unauthorized success or cross-project disclosures. Distinguish
caller outcome, proven local retirement and durable settlement. A missing
observation, unexpected skip, unconfirmed expected cleanup, unexplained
error or harness timeout blocks/fails the affected check. Any verified
in-scope behavioral defect must be fixed and independently re-verified.

### Earlier functional evidence is not final candidate acceptance

The checklist records actual hosted deployment jobs in
[48258609291](https://github.com/apurvgautam/pycompute-guard/actions/runs/48258609291),
[48259521636](https://github.com/apurvgautam/pycompute-guard/actions/runs/48259521636)
and [48260434436](https://github.com/apurvgautam/pycompute-guard/actions/runs/48260434436),
including both hybrid directions; ordinary CI
[48260434195](https://github.com/apurvgautam/pycompute-guard/actions/runs/48260434195)
passed 12/12 at `b88ad64`. They precede this candidate. Record the final
exact runs and verify details, not just job counts. L-165 observed the
60 s outage/recovery witness independently, not the full reference F
lane. L-186 records real limited local smoke/replay and preserved
invalid generator-timing trials. The Oracle Linux aarch64 2-CPU results
(L-179/L-187) are **user-reported**, not independently attested exact
candidate evidence, and the private raw records are with the user;
retain them as such. They do not substitute for a required independent
check, nor establish platform or reference support. Retain all invalid,
failed and blocked observations including late generator arrivals; do
not change the trace timing threshold to convert an invalid run to PASS.

Before collecting release evidence, pin candidate source/artifact hashes,
commands, expected independent oracles, test configuration, repetitions,
local trial durations, bounded workload, environment and measurements.
The main chat records immutable evidence locations/hashes, exact run
and dependency versions, test-to-case mapping, skips/limitations,
remaining defects and each PASS/FAIL/BLOCKED verdict. A fresh independent
integration auditor checks the exact final combined candidate, raw
records and artifact installs against this scope and all controlling
correctness contracts, with separate verdicts for required functional
checks and the deferred full certification. If code/artifacts/config
change, reopen and rerun affected evidence, including final candidate
CI. An earlier slice acceptance or scope approval is not an audit PASS.

## 3. Deferred full certification and later gates

Keep the [original reference protocol](06-validation-roadmap.md#benchmark-reference-environments),
workloads, thresholds, lane definitions, measurement repetitions and
raw-evidence requirements unchanged, as a separate unpassed future
certification milestone before reliance or broader claims. This
amendment defers the following for v0.2.0 acceptance **only**:

- Positive live resource completeness and applicable enforcement discovery
  (F-020/F-030), including the original real v1/v2/hybrid and Docker/native
  certification matrix, nested/hidden/threaded ancestry and finite quota
  applicability. Conservative fallback behavior and resource/worker
  context correctness are not deferred; do not reopen completed limited
  fallback checks just to label their deferred positive property passed.
- F-043: the full Phase 1 and Phase 2 reference implementation and
  execution, including remaining tools/orchestration, dedicated otherwise
  idle Linux x86-64 ≥8 logical CPUs/16 GiB, independent load generator,
  real primary/secondary/fractional OS resource envelopes, frozen
  calibration and identical workload, five independent repeated blocks,
  complete native/Compose/hybrid reporting and original H/O/A/T/F,
  cold/microbenchmark, CPU/memory and overhead measurement protocols.
  Existing plan, block preparation and local tools are partial evidence,
  not a full runner or certification. Investigate F-045's invalid
  comparator observations in the controlled reference environment;
  retain them and all prior invalid records, never relabel as a pass.
- Full original C11 six-mode quota-aware **and** supplementary matched-worker
  comparison and P2-G load gates, including accepted offered-load goodput,
  response/light/rejection latency, CPU/memory and coordinator overhead,
  fairness Jain ≥0.95, per-project grant gap and ≥120 qualifying benchmark
  opportunities per trial, demand shift and complete skew/idle/mixed
  reporting. Controlled C05 fairness correctness and C12 local reliability
  and recovery remain mandatory and cannot pass the benchmark fairness
  gate. A locally busy project is not continuously eligible for grants.
- F-069: defer only the original reference numerical overhead
  measurements in [08 DNS §5(5)](08-coordinator-dns.md#5-mandatory-independent-verification-before-dns-support)
  (specified benchmark RPC p95, coordinator peak memory and common
  reference resource accounting). All actual DNS verification for the
  [hostname profile](#hostname-origins) in §5(4) and the §5(5) functional proof/claim lifecycle,
  safe outage and recovery gates remain mandatory. Do not treat the
  deferred numerical reference gates as passed or excuse an actual
  functional DNS/transport defect.

Full reference performance and positive live certification remain
**deferred/unpassed**, not reduced targets or fulfilled by earlier
observations. Complete appropriate certification before broadening
support, claiming reference results or relying on those baselines in
later milestones. All Phase 3–5 quantitative and other gates, including
P3-G's fairness/pressure/churn and preserved P1/P2 reference checks,
P4-G overhead and P5-G comparable adapter gates, remain unchanged;
no permission for Phase 3 implementation or reliance on a missing
baseline follows from this release scope. Any future different target
or support claim requires prior explicit approval and independent
fresh measurement; do not erase earlier failures or blocks.

## 4. Release authorization and status

P2-G functional release acceptance remains incomplete until the required
checks in §2 and the fresh independent integration audit pass and main
chat records the exact scope and evidence. P2-06 full reference work
remains separately deferred/unpassed; preparation or acceptance of local
functional tooling does not complete that research milestone. No version
change, public release, tag, upload or announcement follows automatically
from this scope decision. D-08 is separate for the **exact version,
commit, artifacts/hashes, support statements, release notes and raw
evidence with deferred limitations**. The earlier v0.1.0 GitHub-only
publication decision (PyPI deferred) is not authorization for v0.2.0
or expansion to PyPI; obtain separate channel-specific publication
approval for the new exact candidate. Until then publication is blocked.
