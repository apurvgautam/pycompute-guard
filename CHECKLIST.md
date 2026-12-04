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
| Current phase | Phase 0 |
| Active slices | None |
| Latest verified commit | None |
| GitHub push status | Pending repository setup |
| Baseline | Unrecorded |
| Latest candidate | None |
| Next gate | P0-G |

## Phase 0 — Research and technical design

Each row lists the numbered deliverables it covers from section 30 of the proposal.

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P0-01 | Dated name availability, primary-source competitor and dependency comparison, and substantiated differentiation. Deliverables 2, 3, 4, 13 | PENDING | — |
| P0-02 | Technical feasibility, platform matrix, resource detection and fallback rules, Docker and native strategy. Deliverables 1, 10, 11 | PENDING | — |
| P0-03 | Architecture, standalone design, task state model, cancellation, lifespan, and timeout contracts. Deliverables 5, 6, 9 | PENDING | — |
| P0-04 | Coordinator, resource accounting, scheduling, threat model, and failure/recovery design. Deliverables 7, 8, 12 | PENDING | — |
| P0-05 | Python API, CLI, and minimal repository structure. Deliverables 14, 15, 16 | PENDING | — |
| P0-06 | Roadmap, test and benchmark strategy, measurable phase criteria, and approval decisions. Deliverables 17, 18, 19, 20 | PENDING | — |
| P0-G | Independent design review covers all 20 deliverables. D-01 through D-03 recorded and Phase 1 criteria approved | PENDING | — |

## Phase 1 — Standalone MVP

| ID | Required work and evidence | Status | Evidence |
| --- | --- | --- | --- |
| P1-01 | Package, optional FastAPI extra, CI matrix, clean-wheel install, and runnable examples | PENDING | — |
| P1-02 | Effective CPU and memory limits and reasoned defaults. Verify affinity, cgroups v1/v2 including inherited limits, fractions, missing or malformed data, Docker without daemon access, and invalid overrides | PENDING | — |
| P1-03 | CPU pool and bounded admission. Verify concurrent saturation, zero waiting capacity, queue timeout, submit failures, child exceptions, serialization failures, and supported start methods | PENDING | — |
| P1-04 | Lifecycle and accounting. Verify queued and repeated cancellation, dispatch races, running cancellation, response timeout, normal or failed completion, worker crash, and shutdown with queued and running tasks | PENDING | — |
| P1-05 | Standalone usage and FastAPI adapter. Verify lifespan composition, 503 mapping, eligible `Retry-After`, disconnects while queued and running, and request body compatibility | PENDING | — |
| P1-06 | CLI inspection and basic diagnostics. Verify output sources, conservative fallback labels, stable approved JSON, and lack of secret material | PENDING | — |
| P1-07 | Single-app benchmark, release artifacts, and docs. Record throughput, outcomes, latency percentiles, CPU, peak memory, queue duration, light endpoint latency, abandoned work, and overhead | PENDING | — |
| P1-G | Independent verification passes the approved matrix and benchmark gates. Release scope is documented and D-08 is recorded before publication | PENDING | — |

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
| D-01 | PENDING | — |
| D-02 | PENDING | — |
| D-03 | PENDING | — |
| D-04 | PENDING | — |
| D-05 | PENDING | — |
| D-06 | PENDING | — |
| D-07 | PENDING | — |
| D-08 | PENDING | Record separately for each version |

## Handoff and verification log

Append one row for each candidate and verification attempt. Evidence can live in test or CI results, a benchmark report, a design document, or a chat transcript. Use a durable link or a repository path with the revision where possible.

| Log ID | Date and slice IDs | Baseline and candidate | Implementation chat and model | Verification chat and model | Verdict and evidence |
| --- | --- | --- | --- | --- | --- |
| — | — | — | — | — | — |

## Parallel work and Git history

The main chat records each independent slice before dispatch and updates its status through verification, integration, and commit. Use separate rows for concurrently active slices. Every slice requires a dedicated implementation chat and a different, fresh verification chat for each candidate. Record both chat IDs and models in the handoff and verification log. A slice cannot become COMPLETE or be integrated without independent verification. Record the verified commit hash and whether it has been pushed to the confirmed GitHub remote. If integration or publishing is blocked, record the reason and follow-up.

| Slice IDs | Chat or agent and model | Baseline, branch/worktree | Exclusive write scope and prerequisites | Status and verification | Commit hash | Push status |
| --- | --- | --- | --- | --- | --- | --- |
| — | — | — | — | — | — | — |

## New findings and requirements

Append a stable `F-001` style ID for each finding. Include a reproduction or rationale, expected behavior, and a verification method. Add new requirements to the relevant phase table. A finding that invalidates a required check reopens that row and gate. Link the verified fix or approved deferral before closing the finding.

| ID | Type and affected phase or item | Finding and acceptance check | Owner and priority | Status | Verification or decision |
| --- | --- | --- | --- | --- | --- |
| — | — | — | — | — | — |
