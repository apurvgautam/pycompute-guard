# D-05 design for Phase 3

**Status** · Approved engineering design. The amended
[v0.3.0 functional release gate](#p3-r--v030-functional-release-acceptance)
applies to v0.3.0. The original Phase 3 qualification gate remains open.
Baseline
[v0.2.0](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.2.0),
`6f4ba971fece22add7dad3b8375f3a4d523e3403`. The
[implementation plan](../../IMPLEMENTATION_PLAN.md#phase-3--advanced-resource-sharing-v030)
and [checklist](../../CHECKLIST.md#phase-3--advanced-resource-sharing) track
delivery and evidence.

## P3-R · v0.3.0 functional release acceptance

The v0.3.0 release scope retains the established standalone behavior and
the [approved v0.2.0 shared deployment profiles](09-shared-functional-release-scope.md).
Existing configurations keep the Phase 3 options off. The release includes
opt-in experimental previews of weighted grant scheduling, estimated
per-Guard byte budgets and adaptive shared admission. Preview evidence
covers functional behavior in the exercised test configurations.
Production support remains within the established deployment profiles.

Require the following evidence for the frozen v0.3.0 source and artifacts.

| Check | Required evidence |
| --- | --- |
| Existing functional baseline | Pass the supported CI matrix and the Linux x86-64 native, private Compose, hybrid and restricted mixed DNS deployment smoke jobs. Verify policy-off compatibility with a charged v1 ledger. Independently reconcile the earlier operator recovery, reliability and physical DNS evidence against the candidate's affected functionality. |
| Preview policy behavior | Verify weighted selection and retained ledger order, estimated-byte accounting through local and shared attempt retirement, and deterministic adaptive limit changes while running and uncertain grants remain charged. Use focused functional tests and the applicable integration checks. |
| Candidate audit and artifacts | Independently audit the cumulative candidate and these claims. Build the wheel and source distribution from clean source, verify archive provenance and run strict Twine checks, install each archive in its own clean environment, exercise the installed package and record SHA-256 hashes. |
| Publication | Record D-08 authorization for the exact verified source, artifact hashes and publication channel. |

The original P3-G qualification remains required for a later release that
claims measured fairness, verified live native pressure and containment,
live per-Guard resource qualification, or the new multi-process recovery
topology. The four-CPU native and Compose weighted trials, independent
cgroup-backed pressure and worker churn trials, and their original
acceptance criteria remain open.

## Scope of the full Phase 3 qualification

Phase 3 adds opt-in weighted shared admission, per-Guard estimated memory
admission, a shared admission limit that responds to a verified memory
envelope, and a documented multi-process deployment on one Linux host.
Existing configurations retain the v0.2.0 behavior. The hard global,
project and Guard slot caps and the independent waiting bounds still apply.
The operating system enforces resource limits. The coordinator and Guard
keep charging uncertain reservations until the existing completion or
proof-backed recovery path releases them. Preserve the operator trust,
private network, numeric origin and enrollment rules of the relevant
v0.2.0 profiles. The existing single-worker mixed DNS profile keeps its own
[approval and test coverage](09-shared-functional-release-scope.md).

## P3-01 · Weighted grant opportunities

The coordinator owns the policy. The operator selects a positive integer
weight for each project, defaulting to one, with total weight at most 20
when weighted policy is enabled. A higher weight provides proportionally
more grant turns. Every project has at least one turn per complete
rotation while it stays eligible. The weight sets both priority and
the minimum share of grant opportunities. D-05 approval adopts this
definition of priority and minimum reservation for P3-01. Concurrent
work continues under the existing slot caps.
Every project uses FIFO order for its admitted requests. An older
eligible queue takes precedence over a new immediate acquisition.

Use a deterministic cyclic schedule containing one token per unit of
project weight. Spread project `i`'s `w_i` tokens across the cycle by
ordering their fractional positions `(2k + 1)/(2w_i)` for
`k = 0 … w_i - 1`, using project ID for ties. An empty new weighted
ledger starts at the first token of the cycle. Advance to the position
after each selected token. For a direct grant, advance past the
grant recipient's first token at or after the current position. Advance
on committed grants only. With all weights one, FIFO and sorted project
rotation match the v0.2.0 ordering.

Count a project as eligible at a grant decision when it has an unexpired,
locally backed FIFO head that can use the free slot under its project cap
and the current global limit. A request stays protected by the existing
deadline and identity checks. An idle or ineligible project yields its
turn, so another project can use the slot. A returning project joins future
selections without earning credit for the time it was ineligible. Active
grants continue until normal settlement or proof-backed recovery. Count
each committed grant as one opportunity in its transaction order.
Continuously eligible projects get at least one grant in any full cycle
of opportunities. This bound measures grant opportunities while the
project stays eligible, independent of task duration and wall-clock wait.

The scheduler must store its bounded selection state in the same owner
transaction as grant changes. A transaction that promotes older work
before rejecting its new request advances for those committed promotions
only. Reads, duplicate requests and rolled-back transactions leave the
position unchanged. Preserve the position on same-policy restart.
Retained grants stay charged and queued rows follow the v0.2.0 reopen
policy after a restart. Policy configuration is part of the coordinator
semantic digest. Version and validate any new durable state explicitly.
Verify that existing databases can still reopen with their established
policy and that an unsupported state/configuration combination fails
before readiness while keeping the ledger intact. The first opt-in
deployment can use a separately provisioned domain. Existing live
ledgers keep the exact v1 schema, semantic digest and ownership accounting
during a policy-off upgrade. A replacement domain requires the operator
to close and retire the old deployment before sharing its budget.

## P3-02 · Estimated memory admission

Each Guard can opt in to an operator-configured budget in bytes, with a
positive per-Guard default estimate optionally supplied. A trusted
application may provide a positive, bounded integer byte estimate through
`RunOptions` for a specific task. The application supplies the estimate
from trusted code or a vetted task class. A missing estimate uses the
configured default. Report a configuration error before queueing or
creating a remote attempt for a missing estimate without a default, an
invalid or oversized estimate, or an estimate supplied to a Guard
without a configured memory budget. Existing calls and callable
keyword arguments follow their existing path with the policy disabled.

Store the effective estimate with the local attempt. Reserve estimated
bytes alongside the local slot before direct dispatch or shared
`ACQUIRE`. Release them through the same owner-serialized retirement
path. In shared mode that includes the matching terminal acknowledgement
and transport cleanup join when a remote claim exists. Cancellation, a
response timeout, a failed submission with ambiguous ownership, and a
lost reply all follow the
existing proof rules. Waiting tasks retain their existing count limit,
FIFO order and deadlines. When the queue head's estimate cannot fit
current occupancy, it waits or expires according to that contract. A
smaller new request follows the older head. Shared no-wait admission
still requires an immediate local slot, lane and byte reservation.
When local capacity is insufficient, use the existing overload outcome
for a zero or full waiting queue. With room in that queue and an
explicit zero queue timeout, use the existing queue-timeout outcome.
A remote no-wait attempt has no queue fallback.
Shared mode uses an independent configured budget for each Guard.
Estimate metadata stays in the Guard, outside the coordinator protocol
and durable schema. Estimates represent a logical allocation. Record a
separately observed cgroup hard ceiling and its scope where available.

## P3-03 · Admission under memory pressure

Start with one operator-declared, verified, finite Linux cgroup v2 memory
envelope that contains the coordinator and participating application and
executor processes. Use matching `memory.current` and `memory.max`
observations from each applicable finite group, including constraining
ancestors. Use the greatest usage fraction across those verified groups.
Group usage includes external work in a monitored group. Validate
membership, topology, identity and completeness. An unlimited leaf can
use a verified finite ancestor. Absent or incomplete measurements count
as unknown. Reuse the existing Linux discovery provenance and expose the
sample's actual scope. [Linux kernel cgroup v2 documentation](https://docs.kernel.org/admin-guide/cgroup-v2.html#memory-interface-files)

| Setting | Proposed value and behavior |
| --- | --- |
| Sample cadence | Once per second on a monotonic schedule. A sample older than two seconds is unknown. Missed intervals break consecutive runs, and delayed samples cannot be counted as a burst. |
| Reduce admission | Five consecutive valid samples at or above 85% of a finite limit. Reduce by one slot. |
| Restore admission | Five consecutive valid samples at or below 70% across the verified envelope. Restore one slot. |
| Hysteresis and cooldown | Samples in the middle band reset the streaks. Require at least ten seconds between slot changes and five qualifying fresh samples for each change. |
| Unknown input | After verified startup, reset streaks and hold the existing limit during a transient measurement gap. On affirmative loss of enrollment or accounting scope, suspend new grants while settlement continues. Reverify the envelope before resuming at the configured minimum with fresh samples. The hard global cap is the maximum adaptive limit. |
| Shrink below occupancy | Preserve all running and uncertain charges. Admit new work only when the updated limit and all other budgets permit it. Keep settlement and operator recovery usable throughout. |

Collect observations outside the serialized coordinator admission path
and deliver bounded, timestamped samples. Apply limit changes in owner
order before evaluating new grant capacity. A shared check governs both
direct acquisition and all queue promotion paths, including the owner
tick and promotion triggered by completion, cancellation, fencing or
recovery. Evaluate waiting work on the next owner tick after a limit
increase or verified restoration. Under suspension, new requests
receive the existing unavailable outcome. Waiting requests remain
within existing limits and still expire by deadline. Already committed
grants follow the existing grant and settlement rules. On a new owner or
reopen, verify the envelope before granting, start at the configured
positive minimum and retain existing occupancy. Keep settlement and
operator recovery ready after durable reopen validation even if adaptive
admission is suspended. Keep the static hard cap in the durable ledger
and apply the effective admission limit separately.

## P3-04 · Multi-process deployment and recovery

Propose a first support profile on one Linux x86-64 host, with
standard-GIL CPython 3.12, native numeric IPv4 shared coordination and
one local executor worker and one lane in each of two explicitly
launched FastAPI/Uvicorn processes for one project. Multiple projects
still use the same hard global budget.
Give each API process its own Guard, fixed enrollment slot, credentials,
local budget and dedicated cgroup subtree. Provision the pinned subtree
under supervisor control before application import or pool spawn.
Fixed per-slot byte allocations must fit each applicable shared budget
after reserving baseline memory and headroom, including overlapping
envelopes. Peers keep their own allocations when an owner dies. The
old allocation covers unresolved preclaims and charged old-generation
grants until retirement and recovery. Only one incarnation may launch
for a slot. Keep the supervisor and operator outside the recoverable
subtrees and prevent escape, stale launch and re-entry. The operator provisions these
identities before launch, and configures disjoint memory budgets where
memory admission is enabled. Create each Guard after its API process
starts. Use the coordinator's existing slot and generation fencing.

Exercise graceful replacement, abrupt loss of either parent while a
child remains live, loss of both parents, independent settlement by a
healthy peer and return of a replacement after the old generation is
proven retired. Fence the old identity, verify recursive
`cgroup.events` reports `populated 0` in the pinned subtree, and
independently account for its parent, worker and tracker processes.
Recover the exact charged set and confirm closure before launching the
replacement. Include stale replay and coordinator reopen while grants
are retained. Verify actual process identities and worker intervals,
committed grants, and held reservations across each failure. Leave
unproven capacity charged and use the existing operator reconciliation
path. A PID, a timeout or a failed connection alone is insufficient
evidence of executor retirement. Scope the new support claim to the
tested explicit deployment topology. Any wider web-server worker manager,
container topology, DNS expansion or automatic process discovery needs
its own design and verification. [Linux kernel cgroup populated notifications](https://docs.kernel.org/admin-guide/cgroup-v2.html#un-populated-notification)

### Live support and verification matrix

| Profile | Policies and scope | Required live evidence |
| --- | --- | --- |
| Existing v0.2.0 profiles | Phase 3 options off. Keep the released standalone platform and shared native/Compose/hybrid/DNS profiles. | Exact release-source policy-off compatibility, including opening an existing v1 ledger with charges and repeating applicable release regressions. |
| Weighted-only shared | Native and private Docker Compose, Linux x86-64, standard-GIL CPython 3.12, numeric IPv4. | P3-01 ledger replay and the P3-05 four-CPU weighted mode 5 trials in both profiles. Verify backed queue and host resource prerequisites before recording trials. |
| Per-Guard estimates | Standalone and native shared Linux x86-64, standard-GIL CPython 3.12. | Live constrained budget and unknown/invalid resource tests, plus local and shared reservation proofs. |
| Combined native | The P3-04 two-process profile with weighted admission, local estimates and adaptive limits in a verified cgroup v2 envelope. | Live external memory pressure, below-occupancy shrink and concurrent churn. Verify positive resource scope for this profile and prove containment and recovery. Include the new profiles' feature-off comparisons as functional controls. |

## P3-05 and P3-G · Independent acceptance

| Task | Expected evidence |
| --- | --- |
| P3-01 | Independent ledger replay for exact weighted grants, expiry, cancel/complete/retry, rollback and restart. Measure normalized Jain fairness of at least 0.95 for 1:2:4 grants where all three projects are continuously eligible. For every continuously eligible project require one grant in each sliding 20-opportunity window. Include demand shifts, capped projects and unused-share reuse. Verify exact policy-off order with the existing coordinator tests. |
| P3-02 | Deterministic local and shared admission traces covering missing/invalid/oversize estimates, mixed sizes, queue expiry, response timeout, cancellation, submission ambiguity, worker failure and lost acknowledgements. Compare bytes in the local ledger at every transition and independently recheck the observed constrained Linux configuration. |
| P3-03 | Recorded deterministic pressure traces for short spikes, sustained thresholds, middle band, missing/stale data, mismatched cgroups, below-occupancy shrink and restart. Require every limit change to match the policy and run at least ten shrink-below-occupancy trials per claimed configuration. On Linux, reproduce a limit reduction with memory charged by a process outside the Guard in the verified envelope. |
| P3-04 | At least ten concurrent worker-churn trials per claimed configuration, with independent process and ledger witnesses. Zero budget violations, identity collisions, premature reuse, and unexpected live children after verified retirement. |
| P3-05 | Preregister arrival trace, eligible windows, environment, policy settings and expected evidence before trials. Run at least five trials each for equal and mixed task durations, skew and idle borrowing. Run the continuously eligible weighted test in a controlled fixture and the verified native and Compose four-CPU workload at O 2R in shared mode 5, with enough local slots and authenticated lanes for backed queues to contend. Require a contiguous window of 126 qualifying opportunities per weighted fairness trial. Count each project's grants divided by its configured weight before calculating Jain fairness. Record excluded opportunities with their causes and mark a trial with insufficient eligible demand as incomplete. Require independent regression, packaging and clean install checks for the frozen candidate. |
| P3-G | Fresh independent review of cumulative source and raw evidence at the frozen candidate. Each declared support profile requires passing live verification. D-08 separately approves the verified artifacts and publication channel. |

Run numerical fairness in the weighted-only profile with adaptation
and memory estimates disabled and without intentional client
abandonment. For equal- and mixed-duration saturated runs, measure Jain
over contiguous all-project-eligible windows of 126 opportunities.
During skew and deliberate idle phases, check the opportunity floor
for projects that stay eligible and check work conservation and
borrowing. Use Jain only in qualifying all-project-eligible phases.
Freeze deadlines and local queue and lane budgets before trials.

The weighted benchmark uses a bounded opt-in trace of selected projects
and their pre-grant eligibility in committed order, including multiple
grants within a transaction. Verify the trace against the ledger,
queued deadlines and physical local claims. Qualify each project at
each pre-grant decision. A new eligible FIFO head preserves continuity
after a grant. A window ends when a project has no eligible head at a
grant decision, on restart, or when a trace gap interrupts the
independently witnessed sequence. The existing mode 6 reference recipe has three
total authenticated lanes at global cap three and cannot produce
competing backed queues at that cap. Keep its applicable Phase 2
functional and descriptive coverage. The new contention benchmark is
the mode 5 fixture specified above.

### Prior acceptance requirements

The following scope applies to the original D-05 qualification at P3-G.
The [existing functional scope](09-shared-functional-release-scope.md#3-deferred-full-certification-and-later-gates)
identifies the previous deferrals and required functional checks.

| Prior gate | P3-G treatment |
| --- | --- |
| P1/P2 functional evidence | Retain the approved standalone and shared functional regressions. Keep C05 policy-off controlled fairness, C10 deployment/recovery, C11 descriptive smoke, C12 reliability and outage, the exact CI matrix and artifact verification. |
| Positive live resource certification F-020/F-030 | Defer the broad v1/v2/hybrid and Docker/native certification matrix. Require verified cgroup v2 membership, accounting and applicable limits for the new combined native profile. Preserve conservative fallback tests on the established profiles. |
| F-043, P1/P2 reference H/O/T/A/F and original C11 | Keep the original dedicated comparative program, numerical performance thresholds, and six-mode quota-aware and matched-worker matrices as separate unpassed milestones. P3-G requires the new four-CPU weighted mode 5 subset and preserves raw evidence and previous invalid or incomplete runs. |
| F-069 | Keep all actual functional and physical evidence for the approved mixed DNS profile, including cancellation, resolver descriptor and recovery checks. The historical numerical RPC, peak memory and common-envelope overhead comparisons remain deferred. |

The [existing roadmap](06-validation-roadmap.md#4-proposed-measurable-phase-gates-19)
continues to track deferred reference requirements. Use the two-CPU ARM64
VM for local smoke. Run four-CPU weighted trials and the new x86-64
deployment witnesses in their specified qualification environments.
