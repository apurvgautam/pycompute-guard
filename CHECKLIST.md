# pycompute-guard development checklist

The main chat maintains this file. See the [implementation plan](IMPLEMENTATION_PLAN.md) for model assignments, handoff prompts, and phase rules. All work is initially pending.

## Status and evidence

| Status | Meaning |
| --- | --- |
| `PENDING` | Ready for planning or waiting for prerequisite work |
| `IN_PROGRESS` | An implementation or research chat is working on the item |
| `IN_REVIEW` | A fixed candidate is ready for independent verification |
| `ISSUE` | Verification found a defect or unmet requirement |
| `BLOCKED` | A required decision, environment, dependency, or check is unavailable |
| `COMPLETE` | The main chat accepted a passing independent verification result for the recorded candidate |
| `DEFERRED` | An optional item was moved by an explicit decision with a destination phase |

During work, update the status and add an evidence or finding reference to the row. Keep IDs stable. When a requirement changes, record the decision and update both the plan and the checklist. Keep failed attempts in the handoff log, and re-open affected items when a later change invalidates their evidence. A gate stays open while any required row lacks verified evidence.

## Current state

| Field | Value |
| --- | --- |
| Current phase | Phase 1 |
| Active slices | Phase 1 independently verified; unpublished 0.1.0 candidate f95f5f7; no active implementation |
| Latest verified commit | b573eeb (hosted raw evidence, L-096) |
| GitHub push status | Verified evidence b573eeb included in main integration and push; evidence branch mvp-evidence/phase1-71a9736 |
| Baseline | c6f33c9 |
| Latest candidate | Unpublished artifact candidate f95f5f7 tree 23c9ebb3; exact CI 47795770516 12/12 PASS; raw repetition 47785143934 12/12, 69,720 passing instances; raw final CI environments/dependencies/skips verified L-096; local sustained and limited Docker PASS; integrated tooling 496+27, mypy14, CI 47799820823 12/12 PASS; P1-G COMPLETE, D-08 pending |
| Next gate | P2-01 (D-04 design decision); D-08 separate approval before publishing v0.1.0 |

## Phase 0 — Research and technical design

Each row lists the numbered deliverables it covers from section 30 of the proposal.

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P0-01 | Dated name availability, primary-source competitor and dependency comparison, and substantiated differentiation. Deliverables 2, 3, 4, 13 | COMPLETE | L-006; commit f5b5e6a; docs/design/01-ecosystem.md |
| P0-02 | Technical feasibility, platform matrix, resource detection and fallback rules, Docker and native strategy. Deliverables 1, 10, 11 | COMPLETE | L-011; commit 3217b0a; docs/design/02-resources.md |
| P0-03 | Architecture, standalone design, task state model, cancellation, lifespan, and timeout contracts. Deliverables 5, 6, 9 | COMPLETE | L-009; commit fa23177; docs/design/03-execution.md |
| P0-04 | Coordinator, resource accounting, scheduling, threat model, and failure/recovery design. Deliverables 7, 8, 12 | COMPLETE | L-013; commit 2ad7d54; docs/design/04-coordinator.md |
| P0-05 | Python API, CLI, and minimal repository structure. Deliverables 14, 15, 16 | COMPLETE | L-024; commit 4643299; docs/design/05-api.md |
| P0-06 | Roadmap, test and benchmark strategy, measurable phase criteria, and approval decisions. Deliverables 17, 18, 19, 20 | COMPLETE | L-021; commit d3ef099; docs/design/06-validation-roadmap.md |
| P0-G | Independent design review covers all 20 deliverables. D-01 through D-03 recorded and Phase 1 criteria approved | COMPLETE | Technical design PASS L-024; user authorized Phase 1 on 2026-12-04, D-01/D-02/D-03 recorded |

## Phase 1 — Standalone MVP

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P1-01 | Package, optional FastAPI extra, CI matrix, clean-wheel install, and runnable examples | COMPLETE | Foundation PASS L-025, 22929fc; integrated clean wheel/base/extra/examples PASS L-043/L-045; 12/12 CI 47317779204 PASS; bounded dependency/build and release artifact audit PASS L-046, 12cdb0c; dev0 audit L-074 and exact 0.1.0 artifact PASS L-086/L-091; final detailed CI environment/dependency/skip review PASS L-096, b573eeb |
| P1-02 | Effective CPU and memory limits and reasoned defaults. Verify affinity, cgroups v1/v2 including inherited limits, fractions, missing or malformed data, Docker without daemon access, and invalid overrides | COMPLETE | Foundation PASS L-031, d1c6f56; 12/12 native CI jobs passed at c6f33c9 (https://github.com/apurvgautam/pycompute-guard/actions/runs/47308087053); worker-context implemented and one-worker Docker smoke passed L-037 (partial verification); L-054 independently verified opt-in Docker tool and local v2 aarch64 evidence: fractional 55/1 blocked, sub-one 55/1 blocked, unlimited 54/54; v1 preflight blocked; x86-64 Docker/v1/hybrid, finite quota applicability and positive completeness explicitly deferred by scope 07; limited source rerun L-081 passed conservative criteria; runtime source identical to final artifact; final candidate native CI passes; narrow resource behavior verified; broader positive/live certification deferred, final CI record gate F-060 outstanding |
| P1-03 | CPU pool and bounded admission. Verify concurrent saturation, zero waiting capacity, queue timeout, submit failures, child exceptions, serialization failures, and supported start methods | COMPLETE | Engine correctness PASS L-036/L-038/L-040, e9b3f48/38163dc/f4942ab; 12/12 final CI passed (https://github.com/apurvgautam/pycompute-guard/actions/runs/47315428415); Docker smoke L-037; E13 quantitative load remains P1-07 |
| P1-04 | Lifecycle and accounting. Verify queued and repeated cancellation, dispatch races, running cancellation, response timeout, normal or failed completion, worker crash, and shutdown with queued and running tasks | COMPLETE | Engine correctness PASS L-036/L-038/L-040, e9b3f48/38163dc/f4942ab; 12/12 final CI passed (https://github.com/apurvgautam/pycompute-guard/actions/runs/47315428415); Docker smoke L-037; E13 quantitative load remains P1-07 |
| P1-05 | Standalone usage and FastAPI adapter. Verify lifespan composition, 503 mapping, eligible `Retry-After`, disconnects while queued and running, and request body compatibility | COMPLETE | E10–E12 PASS L-043; integrated wheel/examples PASS L-045; 12/12 CI PASS (https://github.com/apurvgautam/pycompute-guard/actions/runs/47317779204) |
| P1-06 | CLI inspection and basic diagnostics. Verify output sources, conservative fallback labels, stable approved JSON, and lack of secret material | COMPLETE | CLI PASS L-032; commit c6316ca; 12/12 CI jobs passed (https://github.com/apurvgautam/pycompute-guard/actions/runs/47309363476); integrated regression at P1-G |
| P1-07 | Single-app benchmark, release artifacts, and docs. Record throughput, outcomes, latency percentiles, CPU, peak memory, queue duration, light endpoint latency, abandoned work, and overhead | COMPLETE | Release prep PASS L-046 and exploratory harness PASS L-052; 246 tests +27 subtests and strict mypy integrated; [CI 47760889092](https://github.com/apurvgautam/pycompute-guard/actions/runs/47760889092) 12/12 PASS. Calibration tooling PASS L-053, 09a92a0; HTTP frozen-input integration PASS L-056 and private trace prerequisite PASS L-055/L-058; corrected integrated CI 47766014458 12/12 PASS; trace wiring L-063, plan L-062/L-065, read-only preflight L-064, reporting L-067, standalone/cold tooling L-068 verified. Integrated 425 tests +27 subtests, mypy 14 files and [CI 47770865174](https://github.com/apurvgautam/pycompute-guard/actions/runs/47770865174) 12/12 PASS. Reference quantitative protocol and related tooling/host certification explicitly deferred by approved scope amendment (L-072); local sustained PASS L-084 and hosted results L-085, actual local observational PASS L-090, final artifact PASS L-086/L-091; cold spawn observation PASS L-093; hosted raw/detailed CI evidence PASS L-096 |
| P1-G | Independent verification passes narrowed MVP correctness/reliability, native CI, conservative Docker, observational workload and artifact gates in scope 07; D-08 separate before publication | COMPLETE | L-072 approved scope; L-084, L-086/L-091, L-090/L-093 and L-095 local/artifact PASS; L-096 fresh independent raw evidence PASS, b573eeb; all required narrowed checks accepted, deferred reference certification remains unpassed before P2-G; D-08 pending |

## Phase 2 — Shared Coordinator

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P2-01 | D-04 decision recorded. Verify protocol state model, trust boundaries, identity, host budget source, and restart strategy before coding | PENDING | — |
| P2-02 | Registration, identity-bound authentication, and retry-safe permit lifecycle. Verify duplicate registration, duplicate and reordered messages, unauthorized requests, and project isolation | PENDING | — |
| P2-03 | Global and project limits, fair scheduling, and bounded queues. Verify saturation, idle capacity reuse, project fairness, and local and global limits applied together | PENDING | — |
| P2-04 | Outage and reconciliation. Verify process and worker crashes, missing completion, delayed messages, expired permits, dropped connections, and coordinator restarts without premature slot reuse | PENDING | — |
| P2-05 | Native, Docker Compose, and hybrid examples and coordinator CLI. Verify default exposure, permissions, budgets, and operation without external state infrastructure | PENDING | — |
| P2-06 | Six-condition shared-server benchmark and reproduction instructions, including fairness, recovery, and coordinator overhead | PENDING | — |
| P2-07 | Release artifacts, operator recovery instructions, limitations, and supported deployments | PENDING | — |
| P2-G | Independent verification passes contention, reconciliation, security, deployment, and benchmark gates. D-08 recorded before publication | PENDING | — |

## Phase 3 — Advanced resource sharing

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P3-01 | D-05 decision recorded. Verify weighted fairness, priorities, minimum reservations, idle borrowing, and starvation bounds | PENDING | — |
| P3-02 | Memory estimates and pressure input. Verify missing or invalid estimates, constrained containers, and external pressure | PENDING | — |
| P3-03 | Adaptive admission. Verify hysteresis, stabilization windows, cooldown, step bounds, sustained pressure, noisy samples, and limit reduction below occupancy | PENDING | — |
| P3-04 | Multi-worker support and worker recovery. Verify summed budgets and unique identities during process churn and concurrent failures | PENDING | — |
| P3-05 | Updated load benchmarks, support claims, operator docs, and release artifacts | PENDING | — |
| P3-G | Independent verification passes fairness, pressure, recovery, and multi-worker gates. D-08 recorded before publication | PENDING | — |

## Phase 4 — Observability

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P4-01 | D-06 decision recorded. Verify counter, gauge, and duration semantics, cardinality bounds, and permissions | PENDING | — |
| P4-02 | Optional Prometheus support and project metrics. Verify known task transitions and installations with and without the extra | PENDING | — |
| P4-03 | Diagnostic CLI and configuration recommendations. Verify machine-readable output schema, access scope, and secret filtering | PENDING | — |
| P4-04 | Measure telemetry overhead under representative load and prepare release artifacts. Create a separate item for any approved dashboard | PENDING | — |
| P4-G | Independent verification passes telemetry accuracy, access, compatibility, and overhead gates. D-08 recorded before publication | PENDING | — |

## Phase 5 — Ecosystem expansion

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P5-01 | D-07 decision recorded per approved slice. Add individual rows for Django, Flask, and any other async adapters selected | PENDING | — |
| P5-02 | Evaluate advanced Docker and Kubernetes integrations independently. Document permissions, opt-in behavior, and support boundaries | PENDING | — |
| P5-03 | Produce distinct GPU and distributed coordination research records with supported conclusions and implementation decision points | PENDING | — |
| P5-04 | Verify every approved adapter on its declared matrix, including clean installation, lifecycle, overload, cancellation, and failure behavior | PENDING | — |
| P5-G | Main chat accepts independent evidence for the approved expansion scope. D-08 recorded before any publication | PENDING | — |

## Decisions and approvals

| Decision | Status | Approval record or issue |
| --- | --- | --- |
| D-01 | COMPLETE | User authorized Phase 1 on 2026-12-04; accepted Phase 0 design 4643299. 2026-12-07 user approved MVP release with tested Mac/Docker/CI scope and explicitly documented unsupported certification; accepted scope [07](docs/design/07-mvp-release-scope.md), 3e9d006; L-072 |
| D-02 | COMPLETE | User authorized Phase 1 on 2026-12-04; accepted Phase 0 design 4643299 |
| D-03 | COMPLETE | User authorized Phase 1 on 2026-12-04; accepted Phase 0 design 4643299. 2026-12-07 user approved deferring dedicated production-scale reference benchmarks to later milestone, retaining correctness/reliability; accepted scope [07](docs/design/07-mvp-release-scope.md), 3e9d006; L-072 |
| D-04 | PENDING | — |
| D-05 | PENDING | — |
| D-06 | PENDING | — |
| D-07 | PENDING | — |
| D-08 | PENDING | Record separately for each version |

## Handoff and verification log

Append one row for each candidate and verification attempt. Evidence can live in test or CI results, a benchmark report, a design document, or a chat transcript. Use a durable link or a repository path with the revision where possible.

| Log ID | Date and slice IDs | Baseline and candidate | Implementation chat and model | Verification chat and model | Verdict and evidence |
| --- | --- | --- | --- | --- | --- |
| L-001 | 2026-12-04 P0-02 | b0aacce / b048239e | 01a2403a-793c-7660-841c-6b14cb9210c6 (Sol) | 01a2403d-08bd-7371-bee4-9b933b391e4c (Sol) | BLOCKED — returned without executing checks |
| L-002 | 2026-12-04 P0-03 | b0aacce / 0f148c4b | 01a2403a-79a7-7542-b3a2-e59bdfc47c81 (Sol) | 01a2403d-70ab-7a90-9066-978fc6414d52 (Sol) | FAIL — F-001, F-002 |
| L-003 | 2026-12-04 P0-01 | b0aacce / 73f2ef77 | 01a2403a-78c7-7cc2-8632-c2b44879c58e (Sol) | 01a2403d-c000-78e1-9436-fea7b10882b8 (Sol) | PASS — F-005 improvements recorded |
| L-004 | 2026-12-04 P0-02 | b0aacce / b048239e | 01a2403a-793c-7660-841c-6b14cb9210c6 (Sol) | 01a2403e-264e-7760-8ee6-ca03fe915aea (Sol) | FAIL — F-003, F-004 |
| L-005 | 2026-12-04 P0-03 | b0aacce / f34e7af0 | 01a2403a-79a7-7542-b3a2-e59bdfc47c81 (Sol) | 01a2403f-d7d6-7521-ac5d-cbd5193dae1e (Sol) | BLOCKED — returned without executing checks |
| L-006 | 2026-12-04 P0-01 | b0aacce / e40db940 | 01a2403a-78c7-7cc2-8632-c2b44879c58e (Sol) | 01a24040-2a6f-72c2-b58d-bb7922b6ef8f (Sol) | PASS — hash and all requirements independently verified |
| L-007 | 2026-12-04 P0-02 | b0aacce / 034f4aad | 01a2403a-793c-7660-841c-6b14cb9210c6 (Sol) | 01a24040-74bc-7133-8860-c0107ee4d315 (Sol) | FAIL — F-004 kernel duration bounds and sched_ext |
| L-008 | 2026-12-04 P0-03 | b0aacce / f34e7af0 | 01a2403a-79a7-7542-b3a2-e59bdfc47c81 (Sol) | 01a24040-d091-7932-8c1d-af37ebc3238e (Sol) | BLOCKED — no design verdict |
| L-009 | 2026-12-04 P0-03 | b0aacce / f34e7af0 | 01a2403a-79a7-7542-b3a2-e59bdfc47c81 (Sol) | 01a24041-2390-7721-aa1d-56f29f200401 (Sol) | PASS — F-001/F-002 resolved, candidate hash verified |
| L-010 | 2026-12-04 P0-02 | b0aacce / c8d58a2b | 01a2403a-793c-7660-841c-6b14cb9210c6 (Sol) | 01a24042-cc3c-73f2-826e-b7655e4da886 (Sol) | FAIL — F-004 finite quota bounds |
| L-011 | 2026-12-04 P0-02 | b0aacce / 4505763e | 01a2403a-793c-7660-841c-6b14cb9210c6 (Sol) | 01a24044-989a-70c3-8ab6-21f82b6a4457 (Sol) | PASS — F-003/F-004 resolved; hash verified |
| L-012 | 2026-12-04 P0-04 | fa23177 / f106acf8 | 01a24042-7ea5-7352-9b5d-c096653fb475 (Sol) | 01a24045-bc55-7d32-a0cf-11062b181aaf (Sol) | FAIL — F-006–F-008 |
| L-013 | 2026-12-04 P0-04 | fa23177 / 2551b80e | 01a24042-7ea5-7352-9b5d-c096653fb475 (Sol) | 01a24047-2b5f-7d11-83e1-778c1488b18f (Sol) | PASS — F-006/F-007/F-008 resolved |
| L-014 | 2026-12-04 P0-06 | fa23177 / e5226924 | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | 01a24047-7c95-7810-b4c5-e737154cafcf (Sol) | FAIL — F-009–F-012 |
| L-015 | 2026-12-04 P0-05 | 3217b0a / 90cce2b0 | 01a24046-c10e-7e52-a4fc-a5e1a05a340d (Sol) | 01a24049-bc5d-79e1-85a0-c14a1d2130e9 (Sol) | FAIL — F-013–F-017 |
| L-016 | 2026-12-04 P0-06 | fa23177 / f8c0f3d4 | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | 01a2404a-0b3e-7b70-8568-b75d4e7e889b (Sol) | BLOCKED — no methodology verdict |
| L-017 | 2026-12-04 P0-06 | fa23177 / f8c0f3d4 | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | 01a2404a-60bf-7740-bbc2-a151aab20e5b (Sol) | FAIL — F-012 remaining C11 and fairness alignment |
| L-018 | 2026-12-04 P0-06 | fa23177 / 4c76d1e6 | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | 01a2404b-cc04-7d01-8b4d-f01b48f738d5 (Sol) | FAIL — F-012 grant latency |
| L-019 | 2026-12-04 P0-05 | 3217b0a / a6aaa7dd | 01a24046-c10e-7e52-a4fc-a5e1a05a340d (Sol) | 01a2404c-35a4-75d0-a9f5-e399f62d511c (Sol) | FAIL — F-013/F-016/F-017 |
| L-020 | 2026-12-04 P0-06 | fa23177 / 5d10d86e | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | 01a2404d-0516-75c2-b5b1-7196d1055e97 (Sol) | FAIL — F-012 narrow timing gap |
| L-021 | 2026-12-04 P0-06 | fa23177 / f7b4a499 | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | 01a2404e-3666-7262-b950-5b18ed48cff0 (Sol) | PASS — F-009 through F-012 resolved |
| L-022 | 2026-12-04 P0-05 | 3217b0a / f98620b4 | 01a24046-c10e-7e52-a4fc-a5e1a05a340d (Sol) | 01a2404e-8630-7fe0-848f-1a6a726c842a (Sol) | PASS — F-013 through F-017 resolved |
| L-023 | 2026-12-04 P0-G | 6de7fe0 integrated design | All six slice implementation chats above | 01a2404f-9a1e-7c43-9208-b17598022dd3 (Sol) | FAIL — F-018 cross-design timeout contract |
| L-024 | 2026-12-04 P0-05/P0-G | 6de7fe0 + 42e6a61c | P0-05 original chat and all other accepted slices | 01a24051-7ac6-7e73-a185-65383b5050ca (Sol) | PASS — F-018 resolved, all 20 deliverables, integrated design verified |
| L-025 | 2026-12-04 P1-01 foundation | 95739cd / 35115b05 | 01a24059-5fa7-71a3-94f4-b34aac7168a5 (Sol) | 01a2405c-ba4e-7402-b503-f50740cf1645 (Terra) | PASS — clean wheel/base/extra and mypy independent macOS review; 12/12 CI jobs passed at 22929fc (https://github.com/apurvgautam/pycompute-guard/actions/runs/47306150818) |
| L-026 | 2026-12-04 P1-02 | 95739cd / 9c3e5746 | 01a24059-601e-7420-9124-6413f588f536 (Sol) | 01a2405d-90fa-7732-9787-4930115b4eea (Sol) | FAIL — F-020–F-024; 9 initial tests passed; design gaps |
| L-027 | 2026-12-04 P1-02 | 95739cd / 23a9f1bd | 01a24059-601e-7420-9124-6413f588f536 (Sol) | 01a24061-3b7d-7bc2-87ed-cc91ddabd949 (Sol) | BLOCKED — no resource code verdict |
| L-028 | 2026-12-04 P1-02 | 95739cd / 23a9f1bd | 01a24059-601e-7420-9124-6413f588f536 (Sol) | 01a24061-9596-7050-9c28-595131d47664 (Sol) | BLOCKED — no code verdict |
| L-029 | 2026-12-04 P1-02 | 95739cd / 23a9f1bd | 01a24059-601e-7420-9124-6413f588f536 (Sol) | p102_resource_review (Sol) | FAIL — F-025–F-028; 16 tests passed; platform verification outstanding |
| L-030 | 2026-12-04 P1-02 | 95739cd / 21a28a99 | 01a24059-601e-7420-9124-6413f588f536 (Sol) | p102_resource_review_v2 (Sol) | PASS (behavioral foundation); 21 native and 21 Docker tests; strict mypy subsequently FAIL |
| L-031 | 2026-12-04 P1-02 | 95739cd / 211f4c11 | 01a24059-601e-7420-9124-6413f588f536 (Sol) | p102_type_and_regression_review (Sol) | PASS — strict mypy three targets; 25 integrated tests +27 subtests; 21 Docker tests |
| L-032 | 2026-12-04 P1-06 | c6f33c9 / 414f0479 | 01a2406d-5606-7002-99c8-3057c4696dac (Sol) | 01a2406f-cd12-7a32-92b0-f56f0a9d084e (Terra) | PASS — 66 tests +27 subtests; strict mypy, wheel entrypoints, independent live CLI checks; 12/12 CI jobs passed |
| L-033 | 2026-12-04 P1-03/P1-04 | c6f33c9 / 62be93c1 | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | 01a24075-ec34-7393-8dfa-ca1374f775c0 (Sol) | BLOCKED — returned without running checks |
| L-034 | 2026-12-04 P1-03/P1-04 | c6f33c9 / 62be93c1 | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | p103_engine_review (Sol) | FAIL — F-031–F-034; 31 tests +27 subtests and strict mypy passed |
| L-035 | 2026-12-04 P1-03/P1-04 | c6f33c9 / 5a7e7969 | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | p103_engine_review_v2 (Sol) | FAIL — remaining F-032 concurrent mismatch diagnostics; 46 tests +27 subtests |
| L-036 | 2026-12-04 P1-03/P1-04 | c6f33c9 / 1af11d80 | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | p103_engine_review_v3 (Sol) | PASS — 48+27 on four Python minors; integrated 93+27, strict mypy; no regressions |
| L-037 | 2026-12-04 P1-02/P1-03/P1-04 | d5cbca1 | Integrated engine | p103_docker_certification (Terra) | PASS one-worker Docker smoke, 512MiB exact memory observation, 1.5 CPU quota observed but applicability unknown, conservative one-worker budget, partial child verification, confirmed close no active child |
| L-038 | 2026-12-04 P1-03/P1-04 F-035 | d5cbca1 / 45e2ae2b | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | p103_timer_review (Sol) | PASS — 95 tests +27 subtests, strict mypy, independent early-delivery simulation |
| L-039 | 2026-12-04 P1-03/P1-04 E13 | 38163dc / d7c8808b | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | p103_e13_review (Sol) | FAIL — new ledger logic passes, test waits unbounded under regression; 98 +27 tests passed |
| L-040 | 2026-12-04 P1-03/P1-04 E13 | 38163dc / a2b7cc2a | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | p103_e13_review_v2 (Sol) | PASS — 98 tests +27 subtests; bounded harness, independent retained ledger, 3 spawn drain cycles; 12/12 final CI passed |
| L-041 | 2026-12-04 P1-05 standalone | 307fc19 / 3a247582 | p105_standalone (Terra) | p105_standalone_verify (Terra) | PASS — clean wheel install and example expected outputs, CLI on macOS arm64 Python 3.14.6; full matrix pending |
| L-042 | 2026-12-04 P1-05 adapter | 307fc19 / ae927313 | p105_implementation (Sol) | p105_adapter_verify (Sol) | FAIL — E11 coverage gap F-037; 145 tests +27 subtests and mypy passed; independent ordering experiments passed |
| L-043 | 2026-12-04 P1-05 adapter revised | 307fc19 / e133bd66 | p105_implementation (Sol) | p105_adapter_verify_v2 (Sol) | PASS — 149 tests +27 subtests; mypy 13 files including typed fixture; deterministic E11 regressions and mutation check; F-037 resolved |
| L-044 | 2026-12-04 P1-05 README | 68d49eb / 4f924fdc | p105_standalone (Terra) | p105_readme_verify (Terra) | Conditional on integration with adapter; scope and commands verified; integrated confirmation L-045 |
| L-045 | 2026-12-04 P1-05 integrated | 5a1e0d6 | Both implementation agents | p105_integrated_wheel_verify (Terra) | PASS — clean wheel, standalone outputs 333383335000/332833500, real Uvicorn 200 health and compute, exit 0 and both child PIDs gone, README links valid, macOS arm64 CPython 3.14.6; integrated CI 47317779204 12/12 PASS |
| L-046 | 2026-12-07 P1-07/P1-01 release prep | d4b0d9d / 17f2e39f | p107_release_impl (Sol) | p107_release_verify (Terra) | PASS — independent clean sdist-to-wheel build, strict Twine, pip check and 6 packaging tests; scoped release docs/artifacts only; release slice CI 47756541506 PASS; exact final release artifacts and transitive license re-audit pending |
| L-047 | 2026-12-07 P1-07 benchmark tooling | d4b0d9d / 26db11ea | p107_bench_impl (Sol) | p107_bench_verify (Sol) | FAIL — evidence-integrity errors F-038; 169 tests +27 subtests pass; four-mode smoke, abandonment and cap probes retained at /tmp/p107-benchverify.a4uysn |
| L-048 | 2026-12-07 P1-07 benchmark revised | d4b0d9d / aa764616 | p107_bench_impl (Sol) | p107_bench_verify_v2 (Sol) | FAIL — 201 tests +27 subtests, four-mode smoke and cap/abandonment passed; shadow metric schema, lifecycle and missing mode-event issues F-039 |
| L-049 | 2026-12-07 P1-07 benchmark revised | d4b0d9d / 6eac43f5 | p107_bench_impl (Sol) | p107_bench_verify_v3 (Sol) | FAIL — further contradictory evidence F-040; revised schema/event checks improved |
| L-050 | 2026-12-07 P1-07 benchmark revised | d4b0d9d / 8f33659f | p107_bench_impl (Sol) | p107_bench_verify_v4 (Sol) | FAIL — 233 tests +27 subtests, four-mode smoke and 53 hashes pass; additional lifetime/accounting contradictions F-041 |
| L-051 | 2026-12-07 P1-07 benchmark revised | d4b0d9d / 276e9dcd | p107_bench_impl (Sol) | p107_bench_verify_v5 (Sol) | FAIL — remaining queue-expiry and aggregate worker bound contradictions F-042 |
| L-052 | 2026-12-07 P1-07 benchmark revised | d4b0d9d / be98c1d4 | p107_bench_impl (Sol) | p107_bench_verify_v6 (Sol) | PASS — 245 tests +27 subtests; four modes 240/240 compute, 119/120 light (one expected Uvicorn rejection), 53 hashes, deadline/overlap probes and clean teardown; local only, /tmp/p107-verify6.srv1ZI; integrated 246 tests +27 subtests, mypy 13 files, CI 47760889092 12/12 PASS |
| L-053 | 2026-12-07 P1-07 calibration | 7c903ca / 06d5300e | p107_calibration_impl (Sol) | p107_calibration_verify (Sol) | PASS — 10 focused tests; full 256 +27 subtests, mypy 13 files; independent smoke 25 fresh worker PIDs/6869 calls, 62 hashes, 3-worker mixed 2059 calls cap 9, 100 final samples per profile and cleanup. Local only, /tmp/p107-calibration-verify.DbWhde |
| L-054 | 2026-12-07 P1-02 local certification | 7c903ca / 9737c0c5 | p102_cert_impl (Sol) | p102_cert_verify (Sol) | PASS — fresh Docker v2 aarch64 fractional/sub-one each 55 pass/1 blocked, no quota 54 pass, v1 preflight BLOCKED; worker inheritance, conservative fallback, provenance, sanitization and cleanup match archived evidence; full P1-02 blocked; no core edits; integrated 256 tests +27 subtests, mypy 13 files, [CI 47762506019](https://github.com/apurvgautam/pycompute-guard/actions/runs/47762506019) 12/12 PASS |
| L-055 | 2026-12-07 P1-07 private trace | d3f45e0 / aef23465 | p107_guard_trace_impl (Sol) | p107_guard_trace_verify (Sol) | PASS — 15 focused tests, full 271 +27 subtests, mypy 14 files; independent 10 seeded churn trials 3238 events/608 requests, real spawn timeout + late failure retained until retirement; unchanged public signatures and bounded scalar storage |
| L-056 | 2026-12-07 P1-07 calibrated HTTP inputs | d3f45e0 / 5ff266ee | p107_matrix_inputs_impl (Sol) | p107_matrix_inputs_verify (Sol) | PASS — 112 focused tests, full 262 +27 subtests, mypy 13 files; exact mixed/64 KiB inputs, hashes and per-class outcomes; legacy smoke 240/240; calibrated Uvicorn invalid warmup transport errors retained (F-045); local only, /tmp/p107-matrixverify.4lPo8k |
| L-057 | 2026-12-07 P1-07 integrated | 9829720 | Both implementation agents | Main integrated regression and CI | FAIL — local 277 +27 subtests and mypy 14 files PASS; CI 47764936515 10/12; Windows 3.11/3.12 test steps failed, logs unavailable, F-046 |
| L-058 | 2026-12-07 P1-07 trace-clock correction | 9829720 / 2488ad8c | p107_guard_trace_impl (Sol) | p107_trace_clock_verify (Sol) | PASS — 16 focus normal and quantized, independent baseline same-tick and delayed callback failure repro; full 278 +27 subtests, mypy 14 files; no runtime change; [CI 47766014458](https://github.com/apurvgautam/pycompute-guard/actions/runs/47766014458) 12/12 PASS |
| L-059 | 2026-12-07 P1-07 matrix plan | 1afd95a / 976f69ed | p107_matrix_plan_impl (Sol) | p107_matrix_plan_verify (Sol) | FAIL — 7 tests and independent 210-row plan coverage passed; evidence disagreement permitted continuation F-047 |
| L-060 | 2026-12-07 P1-07 trace wiring | 1afd95a / 941dc39c | p107_trace_wiring_impl (Sol) | p107_trace_wiring_verify (Sol) | FAIL — 127 focused tests and four-mode smoke plus protected pressure replay passed; missing client correlation and timeout/abandonment/deadline consistency F-048 |
| L-061 | 2026-12-07 P1-07 reference preflight | 1afd95a / 42be6fbd | p107_reference_preflight_impl (Sol) | p107_reference_preflight_verify (Sol) | FAIL — 308 tests +27 subtests, mypy and native/docker smoke blocked correctly; malformed quota/type, unverified applicability wording F-049 |
| L-062 | 2026-12-07 P1-07 matrix plan revised | 1afd95a / 9a439cef | p107_matrix_plan_impl (Sol) | p107_matrix_plan_verify_v2 (Sol) | PASS — 15 tests, 210 blocks, independent trace counts on 40 unblocked local-format recipes; projection/cleanup/exit disagreement stops; no reference dispatch |
| L-063 | 2026-12-07 P1-07 trace wiring revised | 1afd95a / cecf1714 | p107_trace_wiring_impl (Sol) | p107_trace_wiring_verify_v2 (Sol) | PASS — 130 focused tests; independent real Guard race probes; protected smoke 502 events/0 drops with abandonment and retirement, invalid Uvicorn comparator preserved; F-048 fixed |
| L-064 | 2026-12-07 P1-07 preflight revised | 1afd95a / e8152b83 | p107_reference_preflight_impl (Sol) | p107_reference_preflight_verify_v2 (Sol) | PASS — 51 focused tests; corrected quota/type/PID fixtures and actual native blocked smoke, exact source/evidence indexes; full reference blocked |
| L-065 | 2026-12-07 P1-07 matrix trace compatibility | a04a458 / 16ee7eb3 | p107_matrix_plan_impl (Sol) | p107_matrix_trace_compat_verify (Sol) | PASS — 39 focused tests, v6/v7 exact schema; integrated v7 matrix smoke 1 valid/1 invalid Uvicorn, cleanup confirmed both, 136 hashes, /tmp/pcg-integrated-matrix.oDFyos/run |
| L-066 | 2026-12-07 P1-07 reporting | 9e1318f / 686a4f98 | p107_report_impl (Sol) | p107_report_verify (Sol) | FAIL — 19 focused tests and offline v6/v7 reporting pass; exact 99% boundary and missing v7 trace evidence F-050 |
| L-067 | 2026-12-07 P1-07 reporting revised | 9e1318f / 864eb3c0 | p107_report_impl (Sol) | p107_report_verify_v2 (Sol) | PASS — 31 tests; exact 99% boundary, 14 additional raw trace consistency probes; actual offline v6/v7 retained 1 valid/1 invalid each and gate blocked; F-050 fixed |
| L-068 | 2026-12-07 P1-07 standalone/cold benchmark | e6c2419 / 2d4e79e6 | p107_standalone_bench_impl (Sol) | p107_standalone_bench_verify (Sol) | PASS — 20 tests, mixed + serialization short fresh process trials, checked work/cleanup/hashes, explicit watchdog invalid; 5 warm/10 cold planned; local only |
| L-069 | 2026-12-07 P1-07 integrated trace/matrix/preflight | 41f45a7 | Multiple implementation agents | Main integrated CI | FAIL — CI 47769580520 8/12 PASS Linux/macOS; all Windows Run tests failed, detailed logs inaccessible; CRLF reproduction F-051 |
| L-070 | 2026-12-07 P1-07 trace-byte portability | 41f45a7 / 56775854 | p107_matrix_plan_impl (Sol) | p107_matrix_newlines_verify (Sol) | PASS — independent baseline CRLF trace mismatch reproduced, canonical identical POSIX bytes, 38 matrix tests and 174 synthetic tests each under forced CRLF 3.12/3.14; corrected CI 47770865174 12/12 PASS |
| L-071 | 2026-12-07 P1-07 report path portability | bb0d601 / 5d46db2b | p107_report_impl (Sol) | p107_report_paths_verify (Sol) | PASS — 20 reporting tests; independent native Windows path simulation baseline invalid, revised v6/v7 valid, 15 missing file cases reject; POSIX matches; corrected CI 47770865174 12/12 PASS and integrated 425 tests +27 subtests, mypy 14 files |
| L-072 | 2026-12-07 MVP scope amendment | 6bf7cb7 / 8eee555c | p1_scope_impl (Sol) | p1_scope_verify (Sol) | PASS — user approval scope only; E01–E13, correctness, reliability and original P2–5 criteria preserved; dedicated reference protocol unpassed and deferred; D-08 separate |
| L-073 | 2026-12-07 local reliability | 6bf7cb7 / 89533270 | p1_reliability_impl (Sol) | p1_reliability_verify (Sol) | PASS — local 5600 deterministic, 70 spawn/HTTP, 100 foreign-loop cases, 10×1000 seeded ownership; 111 targeted; independent repetitions and log hashes; matrix-wide/soak/startup external proof pending |
| L-074 | 2026-12-07 development package audit | 6bf7cb7 / 886abaf6 | p1_audit_impl (Sol) | p1_audit_verify (Terra) | PASS — current/min dependency ranges, 425 tests each, mypy 14, strict Twine, sdist/wheel contents and clean examples/CLI/extra; verifier independently built/installed; dev0 only, final version audit pending |
| L-075 | 2026-12-07 public MVP docs | 3e9d006 / bb464754 | p1_mvp_public_docs_impl (Terra) | p1_mvp_public_docs_verify (Terra) | FAIL — scope file newly linked by public docs points to excluded checkout-only evidence in sdist F-053 |
| L-076 | 2026-12-07 scope link correction | 27852bd / 15115b98 | p1_scope_impl (Sol) | p1_scope_links_verify (Terra) | PASS — actual sdist link audit, explicit checkout-only evidence, no scope changes |
| L-077 | 2026-12-07 integrated public MVP docs | 030da2e / e0eee742 | p1_mvp_public_docs_impl (Terra) | p1_mvp_public_docs_verify_v2 (Terra) | PASS — actual staged sdist with README/changelog/guide/scope relative links all present, checkout-only text explicit; no publication or runtime claims; integrated 437 tests +27 subtests, mypy 14 files, [CI 47781559847](https://github.com/apurvgautam/pycompute-guard/actions/runs/47781559847) 12/12 PASS |
| L-078 | 2026-12-07 E08/E09 real startup faults | 6d7f7d1 / d638df17 | p1_startup_fault_impl (Sol) | p1_startup_fault_verify (Sol) | PASS — ten independent 3-case runs, 30/30 each implementation and verification; real sentinel proof, failed vs confirmed retirement, exact owned child cleanup; other matrix combinations pending |
| L-079 | 2026-12-07 matrix repetition tooling | 81dee2a / a5bb41d3 | p1_matrix_repeat_impl (Sol) | p1_matrix_repeat_verify (Sol) | FAIL — 23 tests/77 smoke pass, exact nodes+12 matrix but candidate provenance gap F-055 |
| L-080 | 2026-12-07 soak tooling | 6d7f7d1 / 665bfceb | p1_soak_impl (Sol) | p1_soak_verify (Sol) | FAIL — all short functional smokes and five tests pass; need comparable memory samples and preserve failing trace/snapshots F-056 |
| L-081 | 2026-12-07 limited resource rerun | 81dee2a / 067df504 | p1_docker_rerun_impl (Terra) | p1_docker_rerun_verify (Terra) | PASS — source digest bound; finite 55+1 blocked each, unlimited 54 PASS; all cleanup; native Mac 10 CPUs/16 GiB fallback and CLI current source observation, not install; full matrix deferred BLOCKED |
| L-082 | 2026-12-07 soak tooling revised | 6d7f7d1 / 27b6192d | p1_soak_impl (Sol) | p1_soak_verify_v2 (Sol) | PASS — 8 tests, independent 3 smoke modes and JSON-only replay; full ps intervals correlated, raw failure preservation; no sustained claim; F-056 fixed |
| L-083 | 2026-12-07 repetitions tooling revised | 81dee2a / 12bea0a7 | p1_matrix_repeat_impl (Sol) | p1_matrix_repeat_verify_v2 (Sol) | PASS — 36 tests, dirty/stale provenance rejected, 77 exact smoke nodes, clean/hidden edit checks, 12 hosted jobs; F-055 fixed; actual matrix pending |
| L-084 | 2026-12-07 actual local sustained reliability | 71a9736 | Main supervised reviewed tool | p1_soak_actual_verify (Sol) | PASS — Q0, 1800.650s healthy 1439 invocations and 1800.315s churn 2872 invocations, each 360 comparable samples, RSS trend PASS, zero drops, clean closure and independent process absence; docs/mvp-actual-validation.md |
| L-085 | 2026-12-07 actual hosted repetition | 71a9736 | Main authorized evidence branch | p1_matrix_actual_verify (Sol) | PASS hosted result — ordinary CI 47785140065 all12 + repetition 47785143934 all12, 69,720 instances exact notices and manifest/archive IDs/hash metadata; raw archive contents BLOCKED HTTP401, not independently recomputed |
| L-086 | 2026-12-07 unpublished 0.1.0 candidate | acc2343 / 23c9ebb3 | p1_v010_candidate_impl (Terra) | p1_v010_candidate_verify (Terra) | PASS exact artifact candidate f95f5f7; six packaging tests, strict Twine, isolated min/latest and real installed one-worker FastAPI/CLI/examples; CI 47795770516 12/12 success; final detailed job logs unavailable; no upload/tag |
| L-087 | 2026-12-07 actual evidence doc | acc2343 / d20ad024 | p1_actual_evidence_impl (Sol) | p1_actual_evidence_verify (Sol) | FAIL — inspection versus startup checks incorrectly conflated F-057; all other counts/hashes match |
| L-088 | 2026-12-07 actual evidence doc revised | acc2343 / 83413fd5 | p1_actual_evidence_impl (Sol) | p1_actual_evidence_verify_v2 (Sol) | PASS — six records distinguished, all hashes and read-only audits reproduced; 47785143934 raw archive blocked |
| L-089 | 2026-12-07 local observational doc | acc2343 / c4101354 | p1_observation_impl (Sol) | p1_observation_verify (Sol) | PASS evidence / required doc correction F-058 — 303 hashes, 12 HTTP and six standalone valid, actual queued/running disconnect, cold readiness ordering mispaired |
| L-090 | 2026-12-07 local observational doc revised | acc2343 / 7552b65e | p1_observation_impl (Sol) | p1_observation_verify_v2 (Terra) | PASS exact direct cold pairing fixed, all principal hashes; pre-ready cold spawn light not observed |
| L-091 | 2026-12-07 exact artifact doc | ddd6f62 / 6ed2e855 | p1_artifact_record_impl (Terra) | p1_artifact_record_verify (Terra) | PASS record; premature implementation-branch push e0bd5ce corrected by independent review before main integration c70782b; exact candidate versions/hashes and limits, no package publication |
| L-092 | 2026-12-07 narrowed overall P1-G review | f95f5f7 and evidence docs | Main | p1_gate_review (Sol) | BLOCKED — local sustained and conservative Docker PASS, artifact candidate PASS. Hosted raw archive/detailed ordinary CI env and skips access required; direct cold-spawn HTTP light observation missing (F-059); D-08 separate |
| L-093 | 2026-12-07 cold-spawn actual HTTP light observation | c70782b / a043dcbe | p1_cold_http_impl (Sol) | p1_cold_http_verify (Sol) | PASS — 42 focused/3 fresh starts raw, qualification sends, timeouts separately and correct post-ready light; SIGTERM tracker warning preserved, SIGINT/normal exit comparison no warning, groups gone |
| L-094 | 2026-12-07 cold observation portability | 5d40177 / efe1323f | p1_cold_http_impl (Sol) | p1_cold_portable_verify (Sol) | PASS — 12 focused; missing killpg and Windows CLI guard simulation; test-only; runtime unchanged; integrated 496 tests +27 subtests, mypy 14, [CI 47799820823](https://github.com/apurvgautam/pycompute-guard/actions/runs/47799820823) 12/12 PASS |
| L-095 | 2026-12-07 revised overall P1-G review | f95f5f7 + evidence through 5d40177 | Main | p1_gate_review (Sol) | BLOCKED solely hosted raw repetition archives + detailed final ordinary CI env/dependency/skip logs; all local narrowed gates and artifact candidate PASS; D-08 pending |
| L-096 | 2026-12-07 hosted raw evidence and final P1-G | 4b31248 / 83e8f22acf9622b0abffa4f796535f587f4375d6 | p1_raw_impl + p1_final_logs_impl (parallel Sol) | p1_raw_gate_verify (fresh Sol) | PASS — independent parser recomputed archive SHA256, 2,736 manifest entries, exact Git provenance, 1,332 reports, 69,720 instances / 209,160 phases, zero skips/failures; exact f95f5f7 ordinary CI all 12, 5,704 passed and 104 inapplicable Windows skips, mypy14, clean install checks. F-060 resolved. Main accepts narrowed P1-G; no deferred reference or publication claim. Evidence b573eeb: [raw repetitions](docs/mvp-hosted-raw-verification.md), [final CI](docs/mvp-final-ci-verification.md) |

## Parallel work and Git history

The main chat records each independent slice before dispatch and updates its status through verification, integration, and commit. Use separate rows for concurrently active slices. Every slice requires a dedicated implementation chat and a different, fresh verification chat for each candidate. Record both chat IDs and models in the handoff and verification log. A slice cannot become COMPLETE or be integrated without independent verification. Record the verified commit hash and whether it has been pushed to the confirmed GitHub remote. If integration or publishing is blocked, record the reason and follow-up.

| Slice IDs | Chat or agent and model | Baseline, branch/worktree | Exclusive write scope and prerequisites | Status and verification | Commit hash | Push status |
| --- | --- | --- | --- | --- | --- | --- |
| P0-01 | 01a2403a-78c7-7cc2-8632-c2b44879c58e (Sol) | b0aacce, shared workspace | docs/design/01-ecosystem.md | COMPLETE, L-006 | f5b5e6a | PUSHED — origin/main 5800bd4 |
| P0-02 | 01a2403a-793c-7660-841c-6b14cb9210c6 (Sol) | b0aacce, shared workspace | docs/design/02-resources.md | COMPLETE, L-011 | 3217b0a | PUSHED — origin/main 5800bd4 |
| P0-03 | 01a2403a-79a7-7542-b3a2-e59bdfc47c81 (Sol) | b0aacce, shared workspace | docs/design/03-execution.md | COMPLETE, L-009 | fa23177 | PUSHED — origin/main 5800bd4 |
| P0-04 | 01a24042-7ea5-7352-9b5d-c096653fb475 (Sol) | fa23177, shared workspace | docs/design/04-coordinator.md; P0-01/P0-03 complete | COMPLETE, L-013 | 2ad7d54 | PUSHED — origin/main 5800bd4 |
| P0-06 | 01a24044-d645-7d60-84bf-1047889d7ca7 (Sol) | fa23177, shared workspace | docs/design/06-validation-roadmap.md; final P0-G alignment pending | COMPLETE, L-021 | d3ef099 | PUSHED — origin/main 5800bd4 |
| P0-05 | 01a24046-c10e-7e52-a4fc-a5e1a05a340d (Sol) | 3217b0a, shared workspace | docs/design/05-api.md; P0-01/02/03 complete | COMPLETE, L-024 | 4643299 | PUSHED — origin/main 5800bd4 |
| P1-01 | 01a24059-5fa7-71a3-94f4-b34aac7168a5 (Sol) | 95739cd, work/p1-01-package, /tmp/pycompute-guard-p1-01 | Packaging, CI, license, README, root marker, packaging tests | Foundation verified; full P1-01 pending | 22929fc | PUSHED |
| P1-02 | 01a24059-601e-7420-9124-6413f588f536 (Sol) | 95739cd, work/p1-02-resources, /tmp/pycompute-guard-p1-02 | Config, errors, resources/platform modules, relevant unit tests | Foundation PASS L-031; full P1-02 pending | d1c6f56 | PUSHED |
| P1-03/P1-04 | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | c6f33c9, work/p1-03-engine, /tmp/pycompute-guard-p1-03 | Engine, lifecycle, root exports, worker context and related tests | Foundation PASS L-036; Docker smoke L-037 | e9b3f48 | PUSHED |
| P1-06 | 01a2406d-5606-7002-99c8-3057c4696dac (Sol) | c6f33c9, work/p1-06-cli, /tmp/pycompute-guard-p1-06 | CLI/module entry, console script, CLI tests | COMPLETE L-032; 12/12 CI jobs passed | c6316ca | PUSHED |
| P1-03/P1-04 follow-up | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | d5cbca1, work/p1-03-timer, /tmp/pycompute-guard-p1-03-timer | Timer callback and engine deadline tests | PASS L-038 | 38163dc | PUSHED |
| P1-03/P1-04 E13 | 01a2406d-5676-7390-b6f2-724cd52698f2 (Sol) | 38163dc, work/p1-03-e13, /tmp/pycompute-guard-p1-03-e13 | Deterministic retained-work and real-spawn abandonment tests | COMPLETE L-040; 12/12 CI jobs passed | f4942ab | PUSHED |
| P1-05 adapter | p105_implementation (Sol) | 307fc19, work/p1-05-fastapi, /tmp/pycompute-guard-p1-05 | Adapter, FastAPI example, adapter tests, optional dependency metadata if justified | COMPLETE L-043; 12/12 CI PASS | f3542f6 | PUSHED |
| P1-05 standalone | p105_standalone (Terra) | 307fc19, work/p1-05-standalone, /tmp/pycompute-guard-p1-05-standalone | README, standalone example and standalone-specific tests | COMPLETE L-041 | 68d49eb | PUSHED |
| P1-05 README integration | p105_standalone (Terra) | 68d49eb, work/p1-05-standalone | README only; depends on accepted adapter | COMPLETE L-044/L-045 | 5a1e0d6 | PUSHED |
| P1-07 benchmark tooling | p107_bench_impl (Sol) | d4b0d9d, work/p1-07-benchmark, /tmp/pycompute-guard-p1-07-benchmark | benchmarks/ and tests/test_benchmark*; P1-03–06 foundation | COMPLETE, L-052 (bounded exploratory tooling only) | d34cde1 | PUSHED |
| P1-07/P1-01 release readiness | p107_release_impl (Sol) | d4b0d9d, work/p1-07-release, /tmp/pycompute-guard-p1-07-release | Release docs and release-specific checks only; no shared config changes | COMPLETE, L-046 (bounded packaging slice) | 12cdb0c | PUSHED |
| P1-07 calibration | p107_calibration_impl (Sol) | 7c903ca, work/p1-07-calibration, /tmp/pycompute-guard-p1-07-calibration | benchmarks/calibrate.py, calibration helpers/README, calibration-specific tests; harness prerequisite L-052 | COMPLETE, L-053 (standalone calibration tooling) | 09a92a0 | PUSHED |
| P1-02 resource certification | p102_cert_impl (Sol) | 7c903ca, work/p1-02-certification, /tmp/pycompute-guard-p1-02-certification | Opt-in certification scripts/tests and docs/resource-certification.md; existing detection and worker engine | COMPLETE, L-054 (local certification tooling only) | 5b906c7 | PUSHED |
| P1-07 calibrated HTTP inputs | p107_matrix_inputs_impl (Sol) | d3f45e0, work/p1-07-matrix-inputs, /tmp/pycompute-guard-p1-07-matrix-inputs | Benchmark files and benchmark-specific tests only; L-052/L-053 | COMPLETE, L-056 (local frozen-input tooling) | 9829720 | PUSHED |
| P1-07 guard trace | p107_guard_trace_impl (Sol) | d3f45e0, work/p1-07-instrumentation, /tmp/pycompute-guard-p1-07-instrumentation | Private core instrumentation and trace tests/docs only; P1-03/04 | COMPLETE, L-055/L-058, corrected CI 12/12 PASS | 2e5159d | PUSHED |
| P1-07 trace-clock correction | p107_guard_trace_impl (Sol) | 9829720, work/p1-07-trace-clock, /tmp/pycompute-guard-p1-07-trace-clock | Trace tests and docs; F-046 | COMPLETE, L-058; CI 47766014458 12/12 PASS | 4e0472e | PUSHED |
| P1-07 trace wiring | p107_trace_wiring_impl (Sol) | 1afd95a, work/p1-07-trace-wiring, /tmp/pycompute-guard-p1-07-trace-wiring | Existing benchmark runner/server/README, trace-specific helper and tests; L-055–058 | COMPLETE, L-063 (protected trace wiring) | e6c2419 | PUSHED
| P1-07 matrix planning | p107_matrix_plan_impl (Sol) | 1afd95a, work/p1-07-matrix-plan, /tmp/pycompute-guard-p1-07-matrix-plan | New matrix module/docs/tests only; L-053/L-056 | COMPLETE, L-062 (bounded plan/local smoke only) | 9e1318f | PUSHED
| P1-07 reference preflight | p107_reference_preflight_impl (Sol) | 1afd95a, work/p1-07-reference-preflight, /tmp/pycompute-guard-p1-07-reference-preflight | New read-only preflight module/docs/tests only; L-054 | COMPLETE, L-064 (read-only preflight, not certification) | a04a458 | PUSHED
| P1-07 matrix trace-schema integration | p107_matrix_plan_impl (Sol) | a04a458, work/p1-07-matrix-trace-compat, /tmp/pycompute-guard-p1-07-matrix-trace-compat | Matrix module/tests/docs only; schema v7 trace integration prerequisite L-063 | COMPLETE, L-065 | 41f45a7 | PUSHED
| P1-07 reporting | p107_report_impl (Sol) | 9e1318f, work/p1-07-reporting, /tmp/pycompute-guard-p1-07-reporting | New report module/docs/tests; L-062 | COMPLETE, L-067 | 605c29f | PUSHED
| P1-07 standalone benchmark | p107_standalone_bench_impl (Sol) | e6c2419, work/p1-07-standalone-bench, /tmp/pycompute-guard-p1-07-standalone-bench | New standalone/cold-start module/docs/tests; L-053/L-063 | COMPLETE, L-068 (local tooling) | e32b67b | PUSHED
| P1-07 trace-byte portability | p107_matrix_plan_impl (Sol) | 41f45a7, work/p1-07-matrix-newlines, /tmp/pycompute-guard-p1-07-matrix-newlines | Runner canonical JSON writer, matrix regression/docs only; F-051 | COMPLETE L-070; corrected CI 12/12 PASS | bb0d601 | PUSHED
| P1-07 report index portability | p107_report_impl (Sol) | bb0d601, work/p1-07-report-paths, /tmp/pycompute-guard-p1-07-report-paths | Report index lookups/tests only; F-052 | COMPLETE L-071; corrected CI 12/12 PASS | 2816da3 | PUSHED

| P1 MVP scope amendment | p1_scope_impl (Sol) | 6bf7cb7, work/p1-mvp-release-scope, /tmp/pycompute-guard-p1-mvp-release-scope | Plan/design scope and gates only; explicit user D-01/D-03 amendment | COMPLETE L-072 | 3e9d006 | PUSHED
| P1-01 current package audit | p1_audit_impl (Sol) | 6bf7cb7, work/p1-mvp-release-audit, /tmp/pycompute-guard-p1-mvp-release-audit | New checkout-only artifact audit evidence and packaging tests only if needed | COMPLETE L-074 (dev0, not final artifact) | 27852bd | PUSHED
| P1 local reliability evidence | p1_reliability_impl (Sol) | 6bf7cb7, work/p1-mvp-reliability, /tmp/pycompute-guard-p1-mvp-reliability | New local evidence and independent deterministic tests if necessary | COMPLETE L-073 (bounded local evidence only) | d2e62da | PUSHED
| P1 public docs | p1_mvp_public_docs_impl (Terra) | 3e9d006, work/p1-mvp-public-docs; integrated verification 030da2e | README, CHANGELOG, FastAPI guide; scope prerequisite L-072 | COMPLETE L-077 | 26b7777 | PUSHED
| P1 scope link correction | p1_scope_impl (Sol) | 27852bd, work/p1-mvp-scope-links | Scope 07 links only | COMPLETE L-076 | 030da2e | PUSHED |
| P1-G local soak | p1_soak_impl (Sol) | 6d7f7d1, work/p1-mvp-soak, /tmp/pycompute-guard-p1-mvp-soak | New local reliability harness/tests/docs; F-054 | COMPLETE L-082/L-084 (actual standalone sustained PASS) | b29b042 | PUSHED
| P1-G matrix repetition | p1_matrix_repeat_impl (Sol) | 6d7f7d1, work/p1-mvp-matrix-repetition, /tmp/pycompute-guard-p1-mvp-matrix-repetition | New dedicated CI workflow, repeat runner/tests/docs; F-054 | COMPLETE L-083/L-085 (actual 12 hosted jobs PASS; raw archive audit PASS L-096) | 71a9736 | PUSHED
| P1-G startup fault | p1_startup_fault_impl (Sol) | 6d7f7d1, work/p1-mvp-startup-fault, /tmp/pycompute-guard-p1-mvp-startup-fault | Real partial-startup fault tests/docs; F-054/E08–09 | COMPLETE L-078 (local) | 81dee2a | PUSHED
| P1-G local resource rerun | p1_docker_rerun_impl (Terra) | 81dee2a, work/p1-mvp-docker-rerun | New sanitized limited resource evidence and docs; scope 07 | COMPLETE L-081 (narrow local observations) | d5a3224 | PUSHED

| P1-G actual soak/hosted evidence | p1_actual_evidence_impl (Sol) | acc2343, work/p1-mvp-actual-evidence | New evidence doc only; L-084/L-085 | COMPLETE L-088, hosted raw access resolved L-096 | ddd6f62 | PUSHED |
| P1-G local observation evidence | p1_observation_impl (Sol) | acc2343, work/p1-mvp-observations | New evidence doc only | COMPLETE L-090, cold-spawn light resolved L-093 | 4506b57 | PUSHED |
| P1 unpublished artifact candidate | p1_v010_candidate_impl (Terra) | acc2343, work/p1-v010-candidate | Version metadata/README/CHANGELOG/packaging assertions only | COMPLETE L-086, D-08 pending | f95f5f7 | PUSHED |
| P1 artifact evidence | p1_artifact_record_impl (Terra) | ddd6f62, work/p1-v010-artifact-record | New artifact record only | COMPLETE L-091 | c70782b | PUSHED |
| P1-G cold HTTP observation | p1_cold_http_impl (Sol) | c70782b, work/p1-mvp-cold-http | New local observation harness/tests/docs only; F-059 | COMPLETE L-093/L-094 | 5d40177/577408a | PUSHED
| P1-G hosted raw evidence | p1_raw_impl + p1_final_logs_impl (parallel Sol) | 4b31248, work/p1-hosted-raw, /tmp/pcg-hosted-raw-review | Two disjoint evidence documents; no runtime changes | COMPLETE L-096; fresh p1_raw_gate_verify PASS | b573eeb | Included in main push |

## New findings and requirements

Append a stable `F-001` style ID for each finding. Include a reproduction or rationale, expected behavior, and a verification method. Add new requirements to the relevant phase table. A finding that invalidates a required check reopens that row and gate. Link the verified fix or approved deferral before closing the finding.

| ID | Type and affected phase or item | Finding and acceptance check | Owner and priority | Status | Verification or decision |
| --- | --- | --- | --- | --- | --- |
| F-001 | Defect, P0-03/P1-03/P1-04 | Successful backend cancellation may leave queued payload retained; demonstrate slots bound internal entries under repeated cancels | Original implementation chat, high | COMPLETE | L-009; fa23177 |
| F-002 | Defect, P0-03/P1-04/P1-05 | Disconnect observation versus scheduler abandonment race; define linearization and deterministic gap test | Original implementation chat, medium | COMPLETE | L-009; fa23177 |
| F-003 | Defect, P0-02/P1-02 | Match CPU cgroups and affinity to worker-launch thread, preserve memory domain, handle or report unsupported threaded hierarchies and test inheritance | Original implementation chat, high | COMPLETE | L-011; 3217b0a |
| F-004 | Design clarification, P0-02/P1-02 | Validate unlimited quota periods, partial Windows masks, high-CPU cap fixture and fair-scheduled quota semantics | Original implementation chat, medium | COMPLETE | L-011; 3217b0a |
| F-005 | Documentation, P0-01 | Improve competitor detail for BudgetPool, aioresilience, fastapi-balancer and Dask distributed | Original implementation chat, low | COMPLETE | L-006; f5b5e6a |
| F-006 | Defect, P0-04/P2-01/P2-04 | Require durable SQLite rollback config and verify effective settings | Original implementation chat, high | COMPLETE | L-013; 2ad7d54 |
| F-007 | Defect, P0-04/P2-03 | Zero-wait local and global admission must reject when no immediate claim | Original implementation chat, medium | COMPLETE | L-013; 2ad7d54 |
| F-008 | Defect, P0-04/P2-02/P2-04 | Reconcile unseen uncommitted sequence via retry or durable cancel; distinguish ledger inconsistency | Original implementation chat, medium | COMPLETE | L-013; 2ad7d54 |
| F-009 | Defect, P0-06/P2-06 | Shared benchmark mode 6 local slot settings violate effective quota validation; align settings and comparators | Original implementation chat, high | COMPLETE | L-021; d3ef099 |
| F-010 | Design, P0-06 | Calibrate offered rate per workload/environment; map each metric gate to exact lane | Original implementation chat, medium | COMPLETE | L-021; d3ef099 |
| F-011 | Design, P0-06 | Separate healthy success, intentional abandonment, overload and recovery | Original implementation chat, medium | COMPLETE | L-021; d3ef099 |
| F-012 | Alignment, P0-06 | Align accepted P0-02 and P0-04; C01–C12 and distinct reconcile vs post-proof grant times | Original implementation chat, medium | COMPLETE | L-021; d3ef099 |
| F-013 | Design, P0-05 | Shared queue timeout and zero-wait remote handshake, capacity/uncertainty errors | Original implementation chat, medium | COMPLETE | L-022; 6de7fe0 |
| F-014 | Design, P0-05 | Reserve basic project CLI in Phase 2; advanced metrics Phase 4 | Original implementation chat, medium | COMPLETE | L-022; 6de7fe0 |
| F-015 | Design, P0-05 | Sanitize parser errors and define JSON syntax vs semantic failures | Original implementation chat, medium | COMPLETE | L-022; 6de7fe0 |
| F-016 | Design, P0-05 | Validate finite representable monotonic deadlines and overflow | Original implementation chat, medium | COMPLETE | L-022; 6de7fe0 |
| F-017 | Design, P0-05 | Typed resource-report verification, worker context, partial budget and error attribute | Original implementation chat, medium | COMPLETE | L-022; 6de7fe0 |
| F-018 | Integration, P0-05/P0-G/P2-03/P2-06 | Q=0 or full local queue requires no waiting but any positive queue timeout still applies through local grant application; align API with coordinator and benchmark design | P0-05 implementation chat, medium | COMPLETE | L-024; 4643299 |
| F-019 | Editorial, P2-01 | Clarify permit receipt wording in coordinator §5 item 3 to mean local scheduler application of matching valid grant; current atomic eligibility checks already define behavior | Phase 2 implementation chat, low | PENDING | L-024; scheduled with D-04 design update |
| F-020 | Defect, P1-02 | Discovery completeness and multiple verified cgroup views, ancestry aggregation | Original implementation chat, high | DEFERRED | L-031; conservative foundation verified; positive live completeness deferred per scope 07, before broader support/P2-G, not certified |
| F-021 | Defect, P1-02 | Version-backed finite quota applicability and CPU-equivalent diagnostics | Original implementation chat, high | COMPLETE | L-031; d1c6f56 (foundation) |
| F-022 | Defect, P1-02 | v1 hierarchical memory limit and inherited cpuset | Original implementation chat, high | COMPLETE | L-031; d1c6f56 (foundation) |
| F-023 | Defect, P1-02 | Retry changing snapshots with raw scheduling/topology inputs; memory usage provenance and Windows warnings | Original implementation chat, medium | COMPLETE | L-031; d1c6f56 (foundation) |
| F-024 | Defect, P1-02 | End-to-end resource discovery fixtures and budget/report assertions | Original implementation chat, medium | COMPLETE | L-031; d1c6f56 (foundation) |
| F-025 | Defect, P1-02 | Handle path permission failures and verify mount filesystem identity | Original implementation chat, medium | COMPLETE | L-031; d1c6f56 (foundation) |
| F-026 | Defect, P1-02 | Report disagreement between v1 hierarchical memory stat and visible limits | Original implementation chat, medium | COMPLETE | L-031; d1c6f56 (foundation) |
| F-027 | Defect, P1-02 | Credible CPU fallback; distinguish overridden count as diagnostic | Original implementation chat, medium | COMPLETE | L-031; d1c6f56 (foundation) |
| F-028 | Defect, P1-02 | Validate membership/topology and ancestry; describe incomplete live discovery support boundary | Original implementation chat, medium | COMPLETE | L-031; d1c6f56 (foundation) |
| F-029 | Defect, P1-02 | Strict mypy integration fails; type all resource modules/platform helpers and preserve typed contracts without weakening configuration | Original implementation chat, high | COMPLETE | L-031; d1c6f56 (foundation) |
| F-030 | Certification, P1-02/P1-04 | Verify worker-context inheritance before user execution and establish positive live resource completeness where reliable; otherwise explicitly document supported one-worker fallback and certify matrix | Resource/engine implementation chats, high | COMPLETE | L-031/L-037/L-054; local fallback/context passed; real positive completeness and x86-64/v1/hybrid deferred per scope 07 (unpassed); local conservative verification L-081 PASS on identical runtime source; deferred positive certification tracked F-020/F-043 |
| F-031 | Defect, P1-03/P1-04 | Startup failure teardown must continue through cancellation of context entry | Original engine chat, high | COMPLETE | L-036; e9b3f48 |
| F-032 | Defect, P1-03/P1-04 | Startup/runtime worker/launcher mismatch reports must invalidate budget and preserve provenance/slot accounting | Original engine chat, medium | COMPLETE | L-036; e9b3f48 |
| F-033 | Defect, P1-03/P1-04 | Lane-constructor failure must sanitize error and leave valid state with safe close | Original engine chat, medium | COMPLETE | L-036; e9b3f48 |
| F-034 | Defect, P1-03/P1-04 | Honor queue/response deadline precedence on graceful close; add deterministic positive/exact expiry, promotion, completion and startup tests | Original engine chat, medium | COMPLETE | L-036; e9b3f48 |
| F-035 | Defect, P1-03/P1-04 | Early asyncio timer callback can retain already-fired handle and lose deadline; deterministic rearm test. Windows 3.11/3.12 CI long-running, root cause unconfirmed | Original engine chat, high | COMPLETE | L-038; 38163dc; corrected CI 47313431958 12/12 PASS |
| F-036 | Test coverage, P1-03/P1-04/E13 | Repeated cancellation and timeout bursts while backend work is retained; independent retained payload ledger and real spawn abandonment checks; quantitative load follows P1-07 | Original engine chat, medium | COMPLETE | L-040; f4942ab; final CI 47315428415 12/12 PASS |
| F-037 | Test coverage, P1-05/E11 | Completed watcher and delivered result/error tie plus ASGI send/disconnect order not captured by regression suite; independent inline checks passed. Add deterministic committed tests. | p105_implementation, medium | COMPLETE | L-043; f3542f6 |
| F-038 | Defect, P1-07 | Reconcile successful measured and warmup IDs to route/worker events and verified checksum; reject foreign/duplicate/contradictory events, record malformed schema/503 safely without aborting evidence | p107_bench_impl, high | COMPLETE | L-047; L-052 verified fix, d34cde1 |
| F-039 | Defect, P1-07 | Reject shadow metric keys and malformed data without throwing, reconcile lifecycle PID/order, comparator events and required mode-specific records | p107_bench_impl, high | COMPLETE | L-048; L-052 verified fix, d34cde1 |
| F-040 | Defect, P1-07 | Reject impossible mode-specific outcomes, impossible client/worker timing, declining cumulative CPU, deadline-inconsistent timeout and queued admission with idle capacity | p107_bench_impl, high | COMPLETE | L-049; L-052 verified fix, d34cde1 |
| F-041 | Defect, P1-07 | Require bounded abandonment event before cancel, disallow bounded success after expiry, disallow overlapping invocations on same synchronous worker PID | p107_bench_impl, high | COMPLETE | L-050; L-052 verified fix, d34cde1 |
| F-042 | Defect, P1-07 | Reject queued reservation after queue deadline and aggregate synchronous worker intervals above configured slots | p107_bench_impl, high | COMPLETE | L-051; L-052 verified fix, d34cde1 |
| F-043 | Deferred reference certification (before P2-G) | Full approved reference protocol (calibration, instrumentation, lanes, matrix, raw evidence) not yet implemented/executed; local exploratory harness cannot certify thresholds. Dedicated Linux x86-64 ≥8 logical CPUs/16 GiB, isolated generator and actual resource envelopes required | Future reference certification, high | DEFERRED | L-052/L-053/L-055–056/L-062–068; user-approved D-01/D-03 scope amendment L-072 defers full reference protocol/host/certificate before P2-G; original design/06 §§2–5 and failures preserved. Local correctness/reliability remains mandatory |
| F-044 | Improvement, P1-07 | Approximate calibration target tolerance conservatively rejects exact lower 15% boundary due to floating-point rounding; verifier confirms cannot falsely qualify or invalidate accepted observations; improve numeric boundary if touching calibrator | Calibration implementation chat, low | COMPLETE | L-056, inclusive bounds regression, 9829720 |
| F-045 | Benchmark observation, P1-07 | Calibrated mixed/serialization local Uvicorn-only comparator retains warmup HTTP transport ReadErrors and correctly invalidates trial; investigate in controlled reference environment, do not relabel as successful or discard invalid raw evidence | Benchmark implementation chat, medium | PENDING | L-056; legacy smoke passed; no core defect established, no reference threshold claim |
| F-046 | Portability, P1-07 | Integrated CI 47764936515 Windows 3.11/3.12 test failures; generic public failure only. Independent local coarse monotonic clock probe reproduces new FIFO trace test strictly requiring distinct timestamps; use sequence and nondecreasing clocks, test equal-tick transitions. exact original CI failure log unavailable | p107_guard_trace_impl, high | COMPLETE | 9829720 10/12 CI; L-058 verified correction 4e0472e, rerun 47766014458 12/12 PASS |
| F-047 | Defect, P1-07 | Matrix smoke comparison/summary mismatch or offered-count inconsistency must prevent continuation; validate all projected fields, corroborate exit status and allow ordinary invalid only after cleanup | p107_matrix_plan_impl, high | COMPLETE | L-059; verified correction L-062, 9e1318f |
| F-048 | Defect, P1-07 | Trace replay must invalidate incomplete client correlation, choose earliest abandonment/timeout for retained interval, enforce cancelled-sentinel delivery and earliest queued deadline | p107_trace_wiring_impl, high | COMPLETE | L-060; verified correction L-063, e6c2419 |
| F-049 | Defect, P1-07 | Reference preflight rejects malformed CPU quota/period and invalid topology, distinguishes raw configured limits from applicable bounds, and requires observed PID roles for disjointness evidence | p107_reference_preflight_impl, high | COMPLETE | L-061; verified correction L-064, a04a458 |
| F-050 | Defect, P1-07 | Reporting exact 99% boundary must use unsuccessful count directly; valid v7 protected summary needs valid replay and indexed raw trace files, comparator null; v6 trace unavailable | p107_report_impl, high | COMPLETE | L-066/L-067 verified correction, 605c29f |
| F-051 | Portability, P1-07 | Windows default text output maps LF to CRLF while preregistered trace hashes canonical LF; 3 matrix tests reproduced failing under translation. Canonical UTF-8 LF writer and exact byte regressions; exact original CI failure details inaccessible; corrected matrix passed | p107_matrix_plan_impl, high | COMPLETE | L-069/L-070; 41f45a7 Windows 0/4; bb0d601 verified correction, CI 47770865174 12/12 PASS |
| F-052 | Portability, P1-07 | Report helper requires raw evidence index names using hard-coded slash separators while verified index uses native relative path strings; use native lookup and reject missing files consistently on Windows | p107_report_impl, high | COMPLETE | Main integration audit; L-071 verified correction 2816da3, CI 47770865174 12/12 PASS |
| F-053 | Documentation, P1 | Scope 07 referenced sdist-excluded resource evidence, newly surfaced via public docs; explicitly mark checkout-only references and verify included document links | p1_scope_impl, medium | COMPLETE | L-075–077, 030da2e/26b7777; actual sdist verified |
| F-054 | Required narrowed MVP reliability, P1-G | Actual local 30-minute healthy and saturated/cancellation churn runs with independent bounded ownership/retirement, cleanup and local memory trend evidence, matrix-wide repeated applicable critical cases and real partial startup external proof; exact candidate observation, Docker and artifact/CI review | P1 implementation and fresh verification chats, high | COMPLETE | L-084 local sustained PASS; L-085 hosted passes but raw archives inaccessible; L-086/L-091 artifact candidate PASS, detailed CI logs pending; L-090/L-093 actual local observations PASS; L-095 historical access blocker resolved by L-096 independently verified raw hosted evidence |
| F-055 | Defect, P1-G | Matrix repetition certifying full mode must bind clean candidate and actual import provenance, not dirty checkout or stale installed package attributed to HEAD | p1_matrix_repeat_impl, high | COMPLETE | L-079/L-083, 71a9736 |
| F-056 | Defect, P1-G | Soak process-memory observation must be bracketed within matching actual worker interval; preserve raw dropped trace and failing owner snapshots before invalidation | p1_soak_impl, high | COMPLETE | L-080/L-082, b29b042 |
| F-057 | Documentation, P1-G | Distinguish inspection resource context not_checked/0 workers from actual startup partial/1 worker | p1_actual_evidence_impl, medium | COMPLETE | L-087/L-088, ddd6f62 |
| F-058 | Documentation, P1-G | Direct cold readiness sample order must match first-correct order | p1_observation_impl, low | COMPLETE | L-089/L-090, 4506b57 |
| F-059 | Evidence, P1-G | Exact protected cold-spawn pre-readiness light endpoint observation required, retain unavailable connections separately from success; no latency guarantee | p1_cold_http_impl, high | COMPLETE | L-092/L-093 verified bounded actual cold-spawn observation, 5d40177; no readiness guarantee |
| F-060 | Evidence access, P1-G | Hosted 12 repetition archives and exact final CI job logs require authenticated download for raw reports, inner hashes, per-job OS/dependency and applicable skip checks; public statuses/notices pass but not raw verification | Main/user, high | COMPLETE | Hosted 47785143934, ordinary final 47795770516; Historical HTTP401 resolved using authenticated GitHub CLI; independent raw archive/detailed CI review PASS L-096, b573eeb |
| F-061 | Portability, P1-G | Cold observer test must support absent POSIX os.killpg in Windows synthetic suite and reject Windows CLI before workload | p1_cold_http_impl, high | COMPLETE | L-094, 577408a; independent missing-method probe PASS |
