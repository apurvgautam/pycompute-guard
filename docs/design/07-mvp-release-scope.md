# 07 — v0.1.0 MVP release scope amendment

**Approved scope change:** 2026-12-07, against baseline
`6bf7cb7498a148a623b8868d36bf5f0e095a1f80`. This amendment narrows
the D-01/D-03 validation and release claims for the standalone MVP to
the evidence obtainable on the available Mac, Docker Desktop Linux VM
and GitHub Actions. It supersedes the original **Phase 1 release**
environment and performance-certification requirements in
[02 — resources](02-resources.md) and
[06 — validation roadmap](06-validation-roadmap.md) only as explicitly
listed here. It does not change the API, deployment boundary, execution
correctness, reliability, safety policy or the original reference
measurement protocol. The approval is **not** a test verdict, gate
completion, permission to provision additional infrastructure or
D-08 authorization to publish.

## 1. Tested capability and platform boundary

Offer a standalone, asyncio-based guard for **one application process
and one guard per assigned budget** (one server worker for FastAPI),
executing explicitly submitted, trusted, importable, finite synchronous
CPU callables via stdlib spawn. Core and CLI work without FastAPI or a
Docker daemon. Optional FastAPI adapter, bounded admission and waiting,
FIFO reservation, conservative deadline/cancellation/disconnect
accounting and lifecycle are in scope. Slot and queue counts limit
guard-owned work, not CPU seconds, allocated bytes, arbitrary external
requests or other processes. Resource discovery is read-only and memory
is diagnostic; rely on external OS enforcement and operator-specified
allocation. There is no hard per-call kill, automatic retry, multi-worker
budget protection, scheduling guarantee against unrelated workloads,
or guaranteed throughput, CPU isolation or response latency.

The v0.1.0 native test target is standard-GIL CPython **3.11, 3.12,
3.13 and 3.14**, one job per combination below. Claim only these
combinations after the exact candidate passes; even successful hosted
CI does not certify the physical host, native cgroup ancestry or
dedicated compute envelope.

| Environment | Required v0.1.0 capability/evidence | Not certified |
| --- | --- | --- |
| Linux x86-64 (`ubuntu-24.04` CI) | Core/CLI, spawn worker/lifecycle, tests for resource parsing, visible observations, uncertainty and manual config, clean wheel installs, optional adapter tests | Applicable finite cgroup bandwidth, live nested/hidden parent hierarchy and threaded/non-leader launch on a provisioned host; complete ancestry, production Linux resource certification |
| macOS arm64 (`macos-15` CI and local Mac) | Core/CLI, spawn worker/lifecycle, host resource observations (not general quota discovery), incomplete fallback/config, clean wheel installs, optional adapter tests | General process quotas/affinity or exclusive allocation |
| Windows x86-64 (`windows-2025` CI) | Core/CLI, spawn worker/lifecycle, host/qualified affinity observations and incomplete fallback/config, clean wheel installs, optional adapter tests | Complete CPU-set, Job Object, or multi-processor-group enforcement discovery |
| Docker Desktop Linux aarch64, v2, native-architecture CPython 3.12 image | **Limited observed smoke capability only**: read-only visible limits, one-worker conservative fallback, real worker invocation/context check and confirmed teardown without daemon access inside the container. Re-run on available matching controller/architecture and record actual result. | Positive finite bandwidth applicability, complete ancestry, visible capped ancestors/threaded cases, general Linux arm64 or Docker platform support, Docker x86-64/v1/hybrid certification |

No supported matrix claim for other architectures, other interpreters,
free-threaded builds, later Python minors, Windows containers,
fork/forkserver or shared deployments. Deterministic fixtures for v1,
v2, hybrid, ancestor paths, task membership, quotas, memory, scheduling,
worker context and native probe uncertainty remain mandatory behavioral
coverage, not evidence of live certification. A passing probe is not
a hard-limit guarantee.

For incomplete detection keep the approved **one running slot / two
waiting slots** defaults, visible sources, scope and unknown reasons.
Retain raw finite CPU settings as diagnostic observations only when
applicability is unverified; do not treat their numeric ratio as a
verified bound or use it to approve/reject manual counts. Known credible
placement or CPU upper bounds still constrain overrides, which remain
validated operator assertions. Memory observations must identify their
visible ceiling and incompleteness. Do not alter any fallback,
manual-validation, worker-verification or fail-closed rule to turn a
test green.

### Evidence at amendment baseline (not final candidate acceptance)

- The last recorded integrated CI run
  [47770865174](https://github.com/apurvgautam/pycompute-guard/actions/runs/47770865174)
  passed 12/12 jobs; the checklist L-070/L-071 records 425 tests +27
  subtests locally and mypy 14 files. This precedes the final release
  revision. Earlier portability failures remain in the checklist.
- The real-resource evidence (checkout-only: `docs/resource-certification.md`)
  and checklist entries L-037/L-054 (checkout-only: `CHECKLIST.md`)
  describe independent Docker Desktop v2 aarch64
  results on Linux `6.12.76-linuxkit`, CPython 3.12.15: two CPUs in
  placement, memory limits 536870912 / 402653184 / 671088640 bytes,
  observed CPU settings 1.5 / 0.5 / visible unlimited respectively.
  Fractional and sub-one each recorded 55 passing checks and one
  **blocked** finite-applicability check; visible unlimited recorded
  54 passing checks. CPU effective ceiling 2.0 was placement only,
  not verified sustained bandwidth. Ancestry completeness was false;
  launcher check verified, worker check partial. In each case the
  one-worker/two-waiting policy, independent worker observations and
  cleanup passed. The overall three-case matrix was **BLOCKED**, exit
  2. Real v1 preflight was also BLOCKED. Do not convert these raw
  outcomes into a live certification PASS. The narrower release gate
  accepts independently verified conservative behavior in those
  conditions, not the unproved positive properties.
- The same record includes a local macOS arm64 CPython 3.14.6
  observation of ten logical CPUs, 17179869184 bytes, incomplete
  enforcement, one worker/two waiting, and successful standalone
  example. The Docker VM reports ten guest logical CPUs but
  8321712128 guest memory bytes and aarch64 architecture; neither is
  the approved Linux x86-64 reference host. CI is not an otherwise
  idle dedicated reference runner.
- Earlier packaging, harness, calibration, trace, reporting and
  preflight verification records establish bounded local/tooling
  evidence, not reference performance or final release readiness.
  Retain all previously invalid, failed and blocked raw results.

## 2. Required local MVP exit evidence (P1-G)

The following is the acceptance checklist for the narrower release
scope, not a list of completed work. Prerequisite P1-01–07 slices must
be independently accepted for this scope. The main chat records the
exact immutable candidate and verification before marking it accepted.
All E01–E13 in [execution §8](03-execution.md) remain mandatory on the
applicable tested matrix; no waiver by narrowing performance claims.

| Gate | Required evidence |
| --- | --- |
| Platform and install (P1-01/02/06/07) | All 12 exact-candidate CI jobs pass architecture/interpreter checks, strict typing, full regression including deterministic resource fixtures, real spawn and optional adapter, packaging and isolated wheel-install tests. Record OS/kernel/Python patch/dependency versions per job; any missing job or relevant skipped check is BLOCKED. A native host probe (Mac available locally) is independently compared with OS readings. Independently verify CLI human/JSON diagnostics, source/unit labels, unknown vs known bounds, override rejection, conservative fallback and sanitization. |
| Live limited Docker evidence (P1-02/03/04/06) | Run the documented opt-in non-root daemon-free-in-container v2 aarch64 three-case readback/worker probe on candidate code, record kernel, immutable image, CPython version, settings and independent observations. Verify exact memory/placement and raw quota/sentinel observations, known ceilings vs unknown bandwidth, one-slot fallback, no user task before worker qualification, safe rejection/partial diagnostics and retirement/cleanup. A finite-applicability BLOCKED verdict is permissible **only for that deferred positive property**; its uncertainty and corresponding conservative behavior must be correct. Any actual behavioral error, unconfirmed cleanup, missing required local observation or unexplained block fails/blocks the MVP gate. Preserve original full-matrix verdict. |
| Execution, fault injection and lifecycle (P1-03/04/05) | Independently trace E01–E12 and all correctness portions of E13, including ambiguous/ordinary submit and serialization failures, stalled backend retirement, unsolicited cancellation, real worker crash, partial startup, shutdown races, deadlines and late failure/results, raw HTTP body integrity and both receipt-to-abandonment race orders. Measure the actual work, payload and worker ledgers; no unsafe reuse on caller abandonment or unknown termination. Repeat each critical deterministic race ordering at least 100 times, each applicable real subprocess lifecycle/failure case at least 10 times across supported combinations; at least 10 fixed seeds × 1,000 modeled events, retaining failing seeds. Document test-to-E-case mapping, test commands, run counts, and independently derived expectations. Do not infer repetitions/coverage from a green CI aggregate. |
| E13 local load and sustained reliability (P1-03/04/05/07) | Independently exercise real native spawn on the available Mac with bounded, fixed synthetic payloads and explicit independently validated S/Q, including Q=0, saturation, repeated cancellation/response-timeout bursts, actual queued/running disconnect, normal drain, repeated waves. Include at least one **30-minute healthy** protected run and one **30-minute saturated/cancellation-churn** protected run on the available local environment. These are local reliability trials, not the Linux H/T reference lanes. Freeze workload, payload, arrival/pressure parameters, environment, duration and independent ledger/cleanup oracles before the trials; select a safe bounded generator with demonstrable actual saturation/churn and meaningful abandonment, no arbitrary target request rate. Track per-state owner/reservation, actual backend work/payload counts, records/timers, process counts and cleanup, sampled process-tree memory and first-stabilized/last five-minute trends. Confirm no accumulating retained tasks, timers, payloads or orphan pool children, no unexplained resource accumulation across repeated waves. Retain the existing fixed-load memory-trend reliability bound where comparable (last five-minute median ≤ first stabilized five-minute median + max(10%, 32 MiB) within each run; same sampling method and population, measured and justified). If environment/instrumentation cannot establish boundedness, block rather than infer it. Watchdog cleanup is a test safety mechanism, never guard retirement evidence. |
| Local observational workload report (P1-07/E13) | Independently run bounded standalone warm and cold spawn smoke and local HTTP workload/reconciliation with protected underload/saturation/abandonment, common synthetic callable, known checksum, light endpoint and documented comparator smoke (unmanaged, bounded stdlib, Uvicorn-only and protected). Use existing local harnesses as applicable; retain any invalid comparator observations as such. Record offered, sent, admitted, rejected, timed-out, disconnected and correct-completed IDs/rates; separate client/work lifetime and unknown observations; record latency sample counts/percentiles including light endpoint during cold/saturated execution, queue duration, retained abandoned work, observable CPU and memory, process counts and checked trace replay. Label instrumentation limitations and unmatched comparator semantics; no substitution of unobserved values with zero. Require successful valid protected checksums, complete applicable accounting, observed expected overload and abandonment behavior, clean confirmed drain and no unexpected errors in controlled protected trials. Invalid reference-style/comparator trials cannot support a claim; they do not establish a guard error solely because a non-equivalent comparator fails. Retain all evidence and investigate any actual guard defect. No minimum goodput, absolute latency or relative overhead target applies to these descriptive local observations. |
| Artifact and documentation (P1-01/07) | From the exact intended release revision build sdist and wheel built from that sdist, record strict Twine checks, hashes, version/license/metadata/typing marker, clean isolated base and representative FastAPI-extra installation (declared minimum/current dependency selections, `pip check`), both CLI entry paths, standalone example expected outputs, real one-worker FastAPI health and compute responses and clean shutdown. Confirm independent installation, not importing checkout source. Record dependency versions/license inventory and supported matrix. Validate README, changelog, guides and release evidence agree with this amendment and avoid unsupported claims. Preserve and link exact-candidate CI, local raw records, skipped/deferred checks and verifier report. |

For all applicable trials require **zero** violations of S/Q or backend
ownership bounds, double release, unsafe reuse, dispatch of expired
work, invocation following winning queued abandonment, mutation of
terminal records, incorrect checksums, or unreconciled owned records
after confirmed termination. No unreconciled live pool processes after
confirmed teardown. On uncertain retirement reservations remain
charged and admissions closed, not artificially drained. Distinguish
the caller outcome and work lifetime, ordinary and ambiguous failure,
and disconnect receipt and scheduler abandonment. Test harness timeouts,
missing trace/ledger evidence and unexplained cleanup block the
affected check.

Before collecting local release evidence, record the commands,
candidate revision/artifact digest, fixtures, configuration and
environment, expected checks, planned test durations/repetitions
and safe bounded workload. The fresh independent verifier derives
expectations from requirements, preserves raw owner/backend/process
ledgers and exact outcomes, and states PASS/FAIL/BLOCKED for each
required check and **separately** for deferred certification. Record
the verifier's original observations, hashes/paths, revisions,
skips/limitations and unresolved issues in the checklist. Fix and
independently re-verify any actual release-scope behavioral defect;
no scope adjustment after observing a failure without another
explicit user approval. A prior slice PASS or tool output alone does
not establish the final candidate gate.

## 3. Deferred reference certification and later gates

Keep the previously approved [reference environments, workloads, lane
protocol, repetitions, numerical performance gates and raw-evidence
rules](06-validation-roadmap.md#benchmark-reference-environments)
unchanged as the separate future Linux production-scale reference
certification/research milestone. The original P1-G quantitative
load row and applicable comparison/overhead/memory performance targets
are not v0.1.0 gates. Local sustained boundedness, repeatability,
cleanup and E13 correctness still are. The original numerical protocol
remains unpassed, not weakened, silently replaced or satisfied by
local tests.

Deferred items include:

- Full live Linux x86-64 native v2, v1/hybrid and Docker x86-64 v1/v2
  on real runtimes; nested/hidden ancestry, v1 per-thread launcher,
  v2 threaded/memory domain, positive fair-class finite quota
  applicability, and complete enforcement discovery claims. Do not
  discard the deterministic tests, partial actual evidence or existing
  certification blocks (including F-030).
- Dedicated otherwise idle Linux x86-64 host/VM with at least eight
  logical CPUs and 16 GiB RAM, real four-CPU/4 GiB and secondary
  envelopes, isolated generator and independently verified OS
  controls; full native/Compose reference protocol with frozen
  calibration, matched modes, complete H/O/A/T/F and cold/microbenchmark
  evidence, five repeated measurement blocks, raw invalid trials and
  reliable resource/overhead instrumentation. Complete remaining
  runner/orchestration, safety cap handling and reporting work as
  required; retain F-043 and invalid comparator observations (F-045).
  No performance improvement, latency SLO, throughput, overhead or
  production-scale certification claim in v0.1.0.
- Future milestone requires independently verified actual
  environments/instrumentation and measurements against the original
  fixed protocol. Any subsequent different numerical criterion or
  support claim needs its own prior approval and fresh preregistration;
  do not erase previous failures or blocks.

This change does not alter Phase 2–5 criteria, including the P2
six-mode and matched-worker comparisons, fairness and recovery, or
their dependence on original P1 H/O/T/A/F reference definitions and
thresholds. Establish the deferred reference evidence before P2-G
and before using it as a basis for later performance certification;
complete appropriate live resource certification before broadening
support or certifying environments relying on it. The main chat
retains the deferred items and schedules the certification milestone
separately, without treating it as accepted or authorizing
infrastructure provisioning. Subsequent phase implementation remains
subject to its normal scope and approval process.

The later approved [09 amendment](09-shared-functional-release-scope.md)
creates a release-only exception to the requirement to complete the
reference certification before v0.2.0 P2-G; the original reference
protocol and all later gates remain unchanged and unpassed. The
standalone functional requirements of §2 are unchanged.

## 4. Release authorization and status

P1-G remains incomplete until all narrowed MVP checks in §2 and the
independent integration review pass and the main chat records the
verified scope. This approval does not approve version changes,
publishing, tagging a public release, uploads, or release announcements.
D-08 still requires explicit authorization for the **exact version,
commit/artifacts, support statements, release notes and available raw
evidence with all deferred limitations**; until then publication is
blocked. An independently verified local development/release candidate
can be ready for the D-08 decision without implying publication or
the deferred certification PASS.
