# pycompute-guard implementation plan

This plan covers Phase 0 through Phase 5 of the pycompute-guard proposal. [CHECKLIST.md](CHECKLIST.md) tracks execution, approvals, evidence, and new findings. All technical choices in Phase 0 are proposals until reviewed and recorded.

## Scope and sequencing

The product is a Python 3.11+ library with a framework-independent core, a CLI, and an optional FastAPI integration. The standalone release manages CPU-bound workloads for one application process per resource budget. The approved [v0.1.0 MVP scope amendment](docs/design/07-mvp-release-scope.md) limits initial support to the tested native runtime matrix and conservative resource discovery, with limited actual Docker Desktop v2 evidence only (not general Docker or Linux resource certification). The optional single-server coordinator follows as a separate release. It grants admission permits while applications execute their own workloads. Participating applications must honor both local limits and coordinator limits. Hard CPU and memory enforcement belongs to the operating system. Adaptive policies, observability, and ecosystem expansion follow only after the corresponding safety checks pass.

| Phase | Implementation chat | Verification chat | Assignment rationale |
| --- | --- | --- | --- |
| 0. Research and technical design | Sol, high reasoning where available | Sol, high | Evaluate evidence, competing designs, and unresolved semantics |
| 1. Standalone MVP, v0.1.0 | Sol, high | Sol, high for execution, cancellation, and lifecycle. Terra for packaging, CLI, and platform smoke checks | Concurrent state transitions and multiprocessing need deeper reasoning. Compatibility and installation checks suit an independent test pass |
| 2. Shared Coordinator, v0.2.0 | Sol, high | Sol, high. Terra may handle a separate deployment verification chat | Permit accounting, authentication, retries, and crash recovery cross process boundaries |
| 3. Advanced resource sharing, v0.3.0 | Sol, high | Sol, high | Scheduling guarantees, adaptive limits, and failure recovery interact |
| 4. Observability, v0.4.0 | Sol for metrics and CLI. Terra for any approved dashboard | Terra for independent output, operator workflow, and visual checks. Sol for metrics correctness, cardinality, and performance | Telemetry contracts need code review. Operator output benefits from independent inspection |
| 5. Ecosystem expansion | Sol for framework adapters and research. Terra for approved visual or documentation work | Terra for integration smoke tests. Sol for new resource, lifecycle, or coordination behavior | Each new integration has its own verification gate |

The main chat records the actual model for each handoff. Use Sol and Terra as model families and select available variants. If a verification slice spans routine checks and state-machine correctness, assign Sol to that slice. Each slice gets one implementation chat and a fresh verification chat, regardless of model.

## Main-chat workflow

1. **Plan the slice.** The main chat owns the roadmap, phase order, decision log, and checklist. Select one bounded slice with prerequisite IDs complete. Record the baseline revision or snapshot, allowed files, deliverables, known risks, checklist IDs, and acceptance checks. Baseline by file manifest if the workspace has yet to initialize Git. Keep one implementation writer per slice.
2. **Open a separate implementation chat.** Give it the model, workspace or worktree, and handoff below. Phase 0 uses this role to produce research and design. The implementation chat makes only scoped changes, runs relevant checks, and returns a candidate revision or reproducible snapshot with commands, results, and remaining risks. The main chat marks the items `IN_REVIEW` and records the candidate.
3. **Open a separate verification chat.** Use a fresh session after the candidate is ready. Give it the approved requirements, baseline, and candidate. Ask it to derive tests from those requirements before relying on the implementation report. It reviews the diff and runs independent checks on the exact candidate. It may create disposable probes in separate scratch space. The candidate stays fixed during verification.
4. **Resolve findings.** Add each finding or missing check to the checklist. Link it to the affected requirement and mark the requirement `ISSUE` or `BLOCKED`. Send fixes to the implementation chat and commission a fresh verification chat for the revised candidate. Retest the fix and affected behavior. Any change to a verified candidate needs review of the new revision.
5. **Accept and advance.** The main chat owns the final decision. It checks the scope and evidence, records approvals, and marks requirements `COMPLETE` only when the verification verdict is `PASS`. Every required item and gate for the phase must pass before the next phase begins. Optional follow-ups may be deferred only with a recorded decision and a destination phase. Missing verification for a claimed platform is a blocker unless the user approves a narrower support scope.

Use the available separate-task controls when starting authorized work. Where those controls are unavailable, the main chat produces the handoff for a separate chat and resumes from the returned evidence. Record thread IDs or links in the checklist. Public publishing, material scope changes, and architectural decisions listed in the approval table require the corresponding user authorization.

### Parallel work and Git history

- The main chat actively looks for independent, ready slices and creates parallel implementation chats or agents whenever their prerequisites, file ownership, interfaces, and planned changes do not conflict. Independent verification chats may also run concurrently. Use the model assignments above for each slice. Parallel execution must preserve the mandatory two-chat workflow for every slice: one dedicated implementation chat or agent, followed by a new, independent verification chat or agent after the candidate is ready. The implementation chat cannot verify its own work for acceptance, and the main chat cannot bypass this gate. Every revised candidate after a failed verification requires a fresh verification chat before acceptance and integration.
- Before dispatch, record each slice's baseline, exclusive write paths, dependencies, shared interfaces, and assigned chat. Keep shared files such as package configuration, dependency locks, and checklist updates under a single designated writer. If a conflict or new dependency emerges, pause the affected slice and let the main chat sequence the changes.
- Prefer separate branches and worktrees for parallel Git work. Where worktrees are unavailable, use disjoint write scopes and freeze each candidate while it is being verified. Never overwrite another chat's changes or include its unfinished work in a commit.
- Each independently verified slice must produce a meaningful Git commit that includes its implementation, relevant tests and documentation. The main chat integrates accepted commits one at a time, reviews the combined diff, runs affected regression checks, and records commit hashes in the checklist. Resolve integration findings and verify again before advancing.
- Commit subjects, bodies, trailers, and generated attribution must describe project changes only. Exclude references to OpenAI, ChatGPT, or Codex from commits. Use the user's configured Git identity.
- Keep a regular, genuine contribution history for completed work. Use descriptive commit messages referencing checklist IDs, and the user's configured Git identity. Preserve existing history and avoid artificial commits for activity alone. Push verified commits to the user's confirmed GitHub repository when configured and authorized. Track local commits and remote push status separately. If Git or the remote is unavailable, record the blocker and surface it to the user.

### Implementation handoff

```text
Implement only <checklist IDs> on <baseline> in <workspace/worktree>.
Read IMPLEMENTATION_PLAN.md, CHECKLIST.md and approved decisions <links>.
Scope <allowed files and deliverables>. Acceptance <checks and risks>.
Run focused checks and relevant regression tests. Return candidate revision
or snapshot, changed files, commands, results, limitations and new findings.
Leave checklist statuses and phase advancement to the main chat.
```

### Verification handoff

```text
Independently verify <checklist IDs> on <candidate> against <baseline>.
Read IMPLEMENTATION_PLAN.md, CHECKLIST.md and approved decisions <links>.
Derive edge cases from requirements. Review the diff and run independent
checks, including failure and concurrency cases for the slice.
Return PASS, FAIL or BLOCKED, with environment, commands, results,
reproductions, affected IDs, and any required checks you could not run.
Keep the candidate unchanged. The main chat owns status and fixes.
```

## Engineering and release rules

- Keep the library usable without FastAPI, Docker daemon access, Redis, or a coordinator. Add optional dependencies only with a measured or documented need. Keep API and CLI examples runnable against the version they document.
- Document units and sources for every resource value. Distinguish observed usage, estimated per-task costs, logical slot budgets, host resources, and OS-enforced limits. Uncertain measurements need an explicit conservative fallback or a required override.
- Bound every internal queue, including work waiting to be sent to the executor. Serialize ownership transitions or protect them atomically. Admission, cancellation, timeout, completion, and shutdown must account for each reservation exactly once. Track the caller's wait independently from the underlying computation.
- Keep execution capacity allocated until work actually finishes or termination is confirmed. For uncertain worker or coordinator state, retain the reservation and fail closed for new admissions that could exceed the verified budget. Unavailability, timeouts, lost connections, and expired leases are insufficient evidence of termination.
- Use monotonic time for local durations. Validate resource settings and external inputs. Authenticate shared applications, bind project identities to credentials, limit request and diagnostic exposure, and keep executable code and workload payloads out of the coordination protocol.
- Use deterministic tests with barriers, controlled clocks, and explicit failure injection for races. Add real subprocess and process-pool checks alongside test doubles. Record commands, platform, Python version, candidate revision, observed data, and skipped checks. Re-run affected regressions after fixes.
- Set benchmark workloads, repetition counts, fairness and responsiveness criteria, and permissible overhead thresholds before collecting acceptance results. Publish raw measurements and reproduction instructions with approved releases. Maintain release notes and an explicit support matrix.

### Verification matrix

| Check | Required evidence |
| --- | --- |
| Correctness | Run focused tests and related regression suites. For accounting tests, compare recorded queue and slot counts with task or permit events. Require zero oversubscription, double release, or unreconciled capacity leaks in tested transitions |
| Platform compatibility | Record each supported OS and Python combination from CI and document actual verified capabilities. For v0.1.0 use the amended native/fallback scope and limited live Docker cases; retain dedicated Linux native cgroup and Docker certification as a separate pending milestone. Later certified/shared deployments require the original dedicated Linux and real service process checks |
| Reliability under load | Run contention and fault-injection scenarios as well as a sustained run. Compare before and after task counts, process counts, memory use, and recovery behavior against approved bounds |
| Reproducible performance | Keep workload inputs, client arrival rates, worker counts, OS limits, and warm-up/measurement windows comparable across baselines. Report accepted, successful, rejected, and timed-out rates separately. Preserve raw results and versions, and report run-to-run spread. For v0.1.0 local observations are descriptive only; later reference certification retains the original numerical protocol |
| Release readiness | Rebuild and install the candidate artifacts in a clean environment. Run documented examples, verify version and release notes, and record the tested revision and approval for publication |

## Phase 0 — Research and technical design

**Model:** Sol for research and fresh design verification. **Work:** P0-01 through P0-06.

1. Assess the PyPI name and intended GitHub location using dated primary evidence. Record the relevant ownership or naming constraints. Compare the proposal's competitors and dependencies using official documentation, repositories, and licenses. Cover FastAPI limiters, fastapi-balancer, aioresilience, BudgetPool, Loky, AnyIO, Joblib, Ray, Dask, Celery, Uvicorn concurrency limits, Docker and Linux cgroups, systemd controls, and Kubernetes. Record maintenance signals, deployment costs, comparable performance evidence where available, and what can be reused.
2. Establish the smallest supported release and identify speculative claims. Define the platform matrix and a resource detection plan for Linux affinity and cgroups v1/v2, including mounted hierarchy, inherited constraints, fractional quotas, and unavailable data. Specify macOS and Windows fallbacks and how container versus host budgets are represented.
3. Specify task states, scheduling ownership, timeout semantics, worker recovery, shutdown, and FastAPI lifespan and request-disconnect behavior. Evaluate process start methods, callable and argument serialization, importability, and existing executor options. Evaluate how an explicit `guard.run(...)` API would compose with existing lifespan handlers and request body handling.
4. Design the single-host coordinator and threat model. Compare Unix sockets and HTTP/TCP endpoints for native, Docker, and hybrid setups. Define permit identities, project authentication, retries, fairness, local budget composition, crash and restart reconciliation, and operator recovery. Resolve the minimum supported failure semantics before Shared Mode implementation.
5. Propose Python API signatures, deployment and policy options, CLI commands, error types, dependencies, and a minimal repository structure. Define release benchmarks and measurable thresholds, and log decisions requiring approval.

**Exit gate.** All 20 deliverables from the proposal have a documented location. The verifier independently checks key sources and traces cancellation and failure scenarios against the design. Initial API, support matrix, executor, defaults, and benchmark criteria are approved before Phase 1. The coordinator design includes unresolved questions with owners and deadlines, and any decision that affects the standalone API is resolved before that API ships.

## Phase 1 — Standalone MVP (v0.1.0)

**Models:** Sol for implementation. Sol and Terra for the verification responsibilities in the assignment table. **Work:** P1-01 through P1-07.

**2026-12-07 approved scope amendment:** [v0.1.0 MVP release scope](docs/design/07-mvp-release-scope.md) is the controlling Phase 1 release acceptance matrix. The original approved Linux x86-64 production-scale reference protocol and full live Linux resource certification remain a separate future certification track. No correctness or reliability requirements are waived, no reference performance claims are made for the MVP, and no additional infrastructure or publication is authorized by the amendment.

1. Set up the Python package, test and CI tooling, optional FastAPI extra, and supported platform matrix. Implement resource detection and explainable auto defaults with validated manual overrides.
2. Implement the bounded scheduler and CPU process execution. Define start, admit, queue, dispatch, run, terminal result, and shutdown behavior. Handle saturation, queue timeout, response timeout, executor submission or serialization failures, and pool failure conservatively. Exercise cancellation during queue removal, dispatch, and result delivery.
3. Add standalone async lifecycle and a FastAPI adapter. Integrate startup and shutdown with the application lifespan. Map overload to HTTP 503, include `Retry-After` when justified, and handle queued and running disconnects. Avoid stealing request-body messages. Ship `inspect` with human-readable diagnostics and an approved machine-readable format.
4. Verify clean sdist/wheel build and installation, standalone usage, optional integration, and the conservative behavior in the available unprivileged Docker v2 guest without daemon dependency inside the container. Execute the local E13 sustained reliability trials and reproducible exploratory single-app baseline/protected workload reports, including a lightweight endpoint during cold spawn and CPU pressure. Preserve original reference tooling/criteria and blocked results for later certification. Document the native tested matrix, single-process budget, serialization constraints, timeout semantics, limits, and operating instructions; prepare release artifacts without unsupported platform or performance claims.

**Exit gate.** The [amended local MVP checks](docs/design/07-mvp-release-scope.md#2-required-local-mvp-exit-evidence-p1-g) pass independently on the exact candidate. Require all applicable E01–E13 correctness and repeated/sustained reliability evidence, zero violations of configured running/waiting and backend ownership bounds, accurate documented errors, accounting matching real work, drain/cleanup only on confirmed retirement, reservation retention and closed admissions on unknown retirement, correct disconnect/abandonment ordering and continued accounting of running work after the caller has gone. Require the exact native CI matrix, conservative incomplete-detection and limited live Docker checks, clean artifact/install/example checks and a local descriptive workload report. Original production-scale reference and positive live resource certification remain pending, not passed; their numerical performance thresholds do not determine v0.1.0 acceptance. D-08 separate authorization of the exact version/artifacts is mandatory before any public release.

## Phase 2 — Shared Coordinator (v0.2.0)

**Models:** Sol for implementation and correctness verification. Terra may verify deployment examples independently. **Work:** P2-01 through P2-07.

**D-04 approved / P2-01 verified (2026-12-07):** The controlling Phase 2 design is [08 — coordinator state and persistence](docs/design/08-coordinator-state.md), [08 — transport, authentication and API](docs/design/08-coordinator-transport.md), and [08 — local integration and validation](docs/design/08-coordinator-integration.md), accepted at e14feb5 / checklist L-104. These finalize the provisional Phase 0 choices without changing the original certification gates. Implement the bounded slices in the integration design, retaining dedicated implementation and fresh verification agents. The approved design is not evidence of runtime correctness, deployment support or benchmark performance.

**2026-12-09 approved scope amendment:** The [v0.2.0 shared functional release scope](docs/design/09-shared-functional-release-scope.md) controls Phase 2 release acceptance, superseding only the timing of the deferred reference certification prerequisite established by scope 07. The original Phase 1 and Phase 2 reference milestones, applicable live resource certification, six-condition/matched-worker comparisons and performance gates remain unchanged and unpassed, required before reliance for later gates or relevant broader claims. No correctness, authentication, recovery, deployment or packaging gate is waived; no later phase or publication is authorized.

1. Finalize protocol, transport, authentication, operator controls, global budget source, termination evidence, and restart recovery. Choose how admissions remain safe when the coordinator runs inside its own cgroup. Review the approved failure model before coding.
2. Implement registration, instance and permit IDs, global and per-project limits, bounded queues, and simple fair scheduling across eligible projects. Implement idempotent request, grant, completion, and retry behavior. State how the scheduler handles locally saturated clients and how applications balance reservations without starving each other.
3. Integrate local execution and global permits with native, Docker Compose, and hybrid examples. Keep authorized registration and diagnostic access explicit. Ship the initial `serve`, `status`, and `projects` commands with deployment instructions.
4. Inject duplicate and delayed protocol messages, worker and application crashes, network interruption, coordinator outage and restart, stale permits, and delayed completion. Verify safe reconciliation and resumption. Run the shared-server benchmark across uncoordinated, fixed OS limits, OS weights, standalone, shared, and shared plus OS enforcement. Record fairness, recovery, and overhead.

**Exit gate.** The [functional shared release checks](docs/design/09-shared-functional-release-scope.md#2-required-functional-release-exit-evidence-p2-g) pass independently on the exact candidate, including native/Compose/hybrid coordination, local/global/project accounting, controlled fairness, authentication, durable recovery, sustained reliability, descriptive workload evidence, exact CI and clean artifacts. The original quantitative reference benchmark work remains a separate unpassed milestone, not a functional release gate. D-08 separately authorizes the exact version/artifacts and publication channel.

## Phase 3 — Advanced resource sharing (v0.3.0)

**Models:** Sol for implementation and correctness verification. **Work:** P3-01 through P3-05, P3-R and P3-G.

The approved [D-05 design](docs/design/10-advanced-resource-sharing.md)
defines the policies and full qualification criteria. The working
baseline is the published v0.2.0 source at
`6f4ba971fece22add7dad3b8375f3a4d523e3403`. The approved
[P3-R amendment](docs/design/10-advanced-resource-sharing.md#p3-r--v030-functional-release-acceptance)
sets the functional release scope for v0.3.0.

| Work | Depends on | Implementation and checks |
| --- | --- | --- |
| P3-01 | D-05 | Coordinator policy, config, owner and storage. Verify fairness, eligibility, reruns, rollback and recovered selection order in coordinator unit and real-service integration tests. |
| P3-02 | D-05 | Guard config, task options and both local and shared claim lifecycles. Verify byte accounting and queue behavior in Guard unit tests and shared-service integration tests. P3-01 and P3-02 may proceed separately where their changes do not overlap. |
| P3-03 | P3-01 and P3-02 | Linux measurement and coordinator admission. Verify deterministic pressure and churn traces, then witness memory-driven adaptation under the declared cgroup envelope. |
| P3-04 | P3-01 and P3-02, then P3-03 for combined pressure coverage | Native deployment examples and shared lifecycle/recovery tests. Witness two explicitly supervised API processes, retirement, and replacement with independent identities and process/ledger evidence. |
| P3-05 and P3-G | P3-01–P3-04 | Qualify the advanced profiles for a later release. Run the approved native and Compose trials, complete the live cgroup and worker recovery evidence, and independently audit the cumulative evidence. |
| P3-R | Implemented preview policies and established deployment profiles | Verify the exact v0.3.0 functional candidate and installed wheel and source distribution. D-08 governs publication. |

1. Specify measurable weighted fairness, priority, starvation prevention, and idle reservation borrowing. The D-05 proposal gives each eligible project a minimum share of grant turns and uses weight to express priority. Verify behavior under skewed demand and unequal task durations.
2. Add estimated per-task memory admission with documented units, conservative handling of missing estimates, and explicit reporting of OS hard limits. Add external pressure monitoring and adaptive admission with stabilization windows, hysteresis, cooldowns, and bounded changes.
3. Improve worker recovery. Verify multiple API worker processes across restart and contention using shared budgets and unique instance identities. Phase 2 may exercise multiple processes in tests. Official multi-worker support starts after P3-G passes.

**v0.3.0 release gate.** P3-R verifies the established functional profiles, tests the opt-in experimental policies, and requires an independent candidate audit and clean artifact installs.

**Full Phase 3 qualification gate.** At P3-G, sustained demand and mixed weights meet approved fairness and starvation bounds. Admission can shrink below current occupancy while existing reservations stay accounted for. Short spikes and sustained pressure produce the tested policy responses. Concurrency stays within verified budgets through worker churn. Benchmark and release evidence cover the new policies and the proposed multi-worker deployment.

## Phase 4 — Observability (v0.4.0)

**Models:** Sol for telemetry and CLI implementation. Terra for operator-facing verification and any approved dashboard work. Sol independently verifies correctness and overhead. **Work:** P4-01 through P4-04.

The working baseline is `b07885f`, after publication of [v0.3.0](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.3.0). The [approved D-06 design](docs/design/11-observability.md) applies to the established standalone and shared deployment profiles. The experimental Phase 3 options retain their [P3-G qualification requirements](docs/design/10-advanced-resource-sharing.md#p3-r--v030-functional-release-acceptance).

| Work | Depends on | Implementation and checks |
| --- | --- | --- |
| P4-01 | Published P3-R functional baseline | Draft and independently review `docs/design/11-observability.md`. Accept the metric event boundaries, units, series cap, access rules, diagnostic schemas and overhead protocol under D-06 before runtime work starts. |
| P4-02 | P4-01 | Add optional Prometheus collection and project reporting. Own the collector, Guard and shared transition hooks, and any approved coordinator observation changes. Exercise admission, grant, overload, cancellation, fault, restart and retirement fixtures against independently witnessed transitions. Verify bounded exposition, authorized access and clean core and extra installs. Own the optional dependency change in `pyproject.toml`. |
| P4-03 | P4-01 | Add read-only diagnostics and recommendations. Own CLI handlers, schema tests and operator examples. Verify existing command compatibility, strict parsing, sanitized output and unchanged remote role scope. Coordinate shared coordinator surfaces with P4-02 before parallel edits. |
| P4-04 | P4-02 and P4-03 | Own the paired overhead harness, qualification runs and release artifacts. Freeze the candidate, reference rate and arrival inputs before enabled/disabled comparisons. Verify the supported runtime and deployment matrix. Include the approved design and operator docs in the source distribution. Build from clean source, check the wheel and sdist with strict Twine, install each in a fresh environment and record SHA-256 hashes. |
| P4-G | P4-01–P4-04 | A fresh auditor checks the cumulative candidate, the published support claims, access boundaries, exact functional evidence, overhead protocol and artifact provenance. Record D-08 for the exact verified artifacts and channel before publication. |

Use the existing `tests/unit/test_guard_trace.py`, `tests/unit/test_shared_admission.py`, `tests/integration/test_shared_traces_service.py`, `tests/integration/test_coordinator_service.py`, `tests/unit/test_cli.py` and `tests/packaging/` suites as regression checks alongside the new contract fixtures. Run platform-dependent checks on their supported CI or deployment runners. Mac and the two-CPU Linux arm64 VM can support functional checks. The [P4-G reference protocol](docs/design/06-validation-roadmap.md#4-proposed-measurable-phase-gates-19) requires the verified four-CPU application envelope in native and Compose, isolated load generation, and an otherwise idle Linux x86-64 host with at least eight logical CPUs and 16 GiB. No qualifying host has been identified. P4-02, P4-03 and preparation of the paired harness can proceed under the D-06 approval recorded on 2026-12-17 while the host is pending.

The initial proposal covers metrics and CLI diagnostics. Any dashboard requires a separate scope decision after their verification.

**v0.4.0 functional release gate.** P4-R is the approved path for
observability on the established standalone and Linux shared profiles.
Require exact candidate hosted platform and deployment verification,
independent functional acceptance, a clean wheel and source distribution
build, installed-package checks and recorded SHA-256 hashes. P4-04
reference runs and full P4-G qualification remain open. D-08 separately
authorizes the verified source, artifacts and publication channel.
[Approved P4-R scope](docs/design/11-observability.md#p4-r--v040-functional-release-acceptance)

## Phase 5 — Ecosystem expansion

**Models:** Sol for adapters and research. Terra for operator-facing checks, examples, and approved visual work. Sol verifies safety-sensitive changes. **Work:** P5-01 through P5-04 and any newly approved integration rows.

1. Prioritize Django, Flask, and additional async framework adapters as independent slices. Verify each framework's lifecycle, cancellation signals, overload mapping, and installation in a clean environment.
2. Evaluate advanced Docker integration and Kubernetes separately. Any OS-control or privileged integration needs an approved design, explicit opt-in, permission analysis, and platform-specific verification.
3. Research GPU-aware scheduling and multi-server coordination independently. Document existing alternatives, resource and failure models, feasible scope, and criteria for a separate implementation decision.

**Exit gate.** Verify each approved integration or research slice against its own acceptance criteria. Add support claims only after its clean-install, lifecycle, failure, and compatibility checks pass. Advanced features need their own design and acceptance rows before implementation. Close the phase against its approved set of slices.

## Decisions requiring approval

| ID | Decision | Required by |
| --- | --- | --- |
| D-01 | Project and package name, proposed MIT license, and initial platform support; v0.1.0 matrix amended 2026-12-07 (see scope amendment) | Phase 1 start; amended before release |
| D-02 | Public API, dependency and executor choices, lifecycle, serialization, and timeout contracts | Phase 1 start |
| D-03 | Resource detection fallbacks, default budgets, single-process support boundary, CI matrix, and standalone benchmark thresholds; local MVP release scope amended 2026-12-07, original quantitative criteria retained for future certification | Phase 1 start; amended before release |
| D-04 | Coordinator transport, trust model, identity, budget source, durable or conservative restart recovery, and shared benchmark thresholds | Phase 2 implementation |
| D-05 | Fairness targets, adaptive policy bounds, memory estimates, and multi-worker support claims | Phase 3 implementation |
| D-06 | Metrics contract, overhead bounds, and any optional dashboard scope | Phase 4 implementation |
| D-07 | Approved expansion slices and permission boundaries for infrastructure integrations | Each Phase 5 slice |
| D-08 | Public release authorization for each version | Before publication |
