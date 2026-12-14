# 08 — Phase 2 coordinator state, scheduling and durable accounting

**Status:** P2-01 design contract for D-04 decision and independent review,
baseline `e67aebf`, 2026-12-07. No coordinator code, tests, benchmarks or
deployment support are implied. Refines [04](04-coordinator.md) §§1, 3–4,
6–9; preserves [03](03-execution.md), [05](05-api.md) and the existing
[C01–C12 and P2-G gates](06-validation-roadmap.md).
[Transport and configuration](08-coordinator-transport.md) and
[local client integration](08-coordinator-integration.md) are specified
by the companion Phase 2 design contracts. The coordinator admits **permits**, never workloads.

## 1. Domain, finite configuration and invariants

One explicitly operator-sized, single-host budget domain, one serialized
scheduling/state owner, one durable state directory. A logical permit
occupies one slot independently of CPU equivalence, elapsed time or
observed task execution. The coordinator's own cgroups cannot determine
the common host budget. In particular no implicit G, no sum of advertised
client resources and no automatic adjustment to resource discovery.
Require explicit operator review of the actual common parent constraints,
nonparticipating work and reserve for the coordinator. The existing local
resource/worker checks remain independent; OS containment and quotas remain
necessary.

| Semantic setting | Default and validated range |
| --- | --- |
| Global limit G | Required exact integer 1–16,384. No default. |
| Project cap P_p | Default G; exact integer 1–G. |
| Project count | Provisioned 1–16; no dynamic registration of projects. |
| Enrollment slots per project | Provisioned 1–16; unique globally scoped slot IDs. |
| Lanes per slot L_i | Required exact integer 1–64; lanes numbered inclusively 1 through L_i. |
| Global queue limit B | Default 128; integer 0–16,384. |
| Project queue limit B_p | Default 32; integer 0–1,024. |
| Slot queue limit B_i | Default 8; integer 0–64. |
| Acquire wait policy | Required integer wait_ms, 0–30,000 inclusive, immutable for a sequence; zero is no-wait. |

All limits reject bools, floats, out-of-range numbers, unknown fields
and invalid configurations rather than silently coercing values. The
queue limits are independent upper bounds, not additive budgets or shares:
B=0 is valid with the default child quotas; a child bound above its
parent effectively has fewer usable entries, not permission to exceed
the parent. G may exceed the total provisioned lane count (unused headroom,
not an entitlement to create lanes). Enrollments, lane counts and cap
values are under operator authority; no client may increase them at
registration. Maximum provisioned lanes are 16 × 16 × 64 = 16,384.

Let R be all GRANTED lane rows, including uncertain or undisclosed grants,
and W all QUEUED lane rows. Count by global/project/slot scope. State owner
ensures after **each commit**:

- |R| ≤ G, |R_p| ≤ P_p; |W| ≤ B, |W_p| ≤ B_p, |W_i| ≤ B_i.
- There is exactly one row per provisioned lane, including idle/terminal
  lanes. At most one live request per row. Live means QUEUED or GRANTED;
  only GRANTED consumes a permit. There is no mutable free-permit pool
  independent of the ledger and no per-request historical row allocation.
- Every conforming client's unretired shared backend submission maps
  injectively to one local claim and one charged R row. Acquire needs
  the claim and lane **before** transmission, dispatch needs the matching
  grant applied by its local owner, and local task settlement needs
  definitive execution evidence. Client claims are independently ≤S_i,
  simultaneous used lanes ≤min(S_i,L_i). Local waiting count remains
  ≤Q_i; no remote queue bypasses local count constraints.
- No action other than evidence-backed settlement reduces |R|. A terminal
  row cannot regain a live state for the same sequence. Sequence reuse
  is impossible for a given domain/slot/generation/lane; generation
  reuse is impossible for a given domain and slot. Invalid or stale
  messages cannot mutate accounting.

There is no heartbeat-based or TTL-based grant expiry, no speculative
release, no fail-open standalone downgrade, no preemption or new pool
dispatch simply because the coordinator cannot respond. Liveness may
be lost indefinitely; safety does not depend on timing or successful
delivery.

## 2. Durable identities and registration

Domain identity is a random 128-bit value encoded as 32 lowercase hex
characters and pinned in deployment config. Enrollment is a fixed slot
bound to exactly one project and to an independently authenticated
principal; bounded ASCII IDs (1–32 characters, lowercase letters,
digits, underscore or hyphen, beginning with an alphanumeric character).
IDs are names, not authority. A boot nonce is an independently generated
random 128-bit value encoded identically, generated once by each process
incarnation and never adopted from another. An authoritative request
identity is the tuple (domain_id, slot_id, generation, lane, seq);
the boot nonce is an additional checked registration binding, not
authentication. Server derives the slot from the authenticated principal,
and validates pinned domain, generation and current boot nonce before
looking up any lane. Project is derived, not client-selected.

Generation and sequence are exact JSON integers in [1, 2^53−1] (SQLite
signed INTEGER, no floating conversion). Zero is only the initial
generation or sequence high-water and may appear in status or
expected_generation. Never wrap; exhaustion requires a clean rollover
of the generation (for sequence exhaustion) or whole-domain reprovisioning
(for generation exhaustion). A lane that has exhausted its sequence
cannot begin another request; no silent reset or fresh lane allocation.
Clients treat inability to allocate a claim/lane as unavailable admission,
not permission to bypass the coordinator.

Every slot retains current generation, boot nonce and registration state:

| State | Meaning |
| --- | --- |
| NEVER | Initialized but never registered. Generation 0, null nonce, no live lane. |
| ACTIVE | Registered current incarnation, may acquire and reconcile. |
| FENCED | Acquisition and registration disabled; all previously queued records terminalized. Existing charged grants remain. Authenticated current incarnation may read, cancel, complete or close, unless its credentials have been revoked. |
| CLOSED | Irrevocably sealed current incarnation, no live lane. Same-generation status, observational READ and matching terminal reconciliation only. No new lane sequence or reopen. |

REGISTER(expected_generation, boot_nonce), in one transaction under the
owner:

| Durable condition | Action / result |
| --- | --- |
| Current gen > 0; expected_generation = current−1 and nonce equals current nonce | Exact retry returns current registration and current status (including FENCED or CLOSED), unchanged. |
| NEVER or CLOSED, expected_generation exactly current generation, nonce distinct from last nonce (if any), generation not exhausted, all lanes non-live, enrollment allowed | Advance generation by one, store nonce, set ACTIVE, reset **all** current lane rows to INITIAL/seq=0 for the new generation atomically. |
| Any other case | Conflict or unavailable; no mutation. |

This is compare-and-set, not "register latest" or an upsert on nonce.
A concurrent duplicate returns the one installed generation; a concurrent
distinct process cannot replace it. Delayed register after close returns
CLOSED, even if the original ACTIVE reply was lost. After generation
advance an old expected-generation/nonce pair is stale. Re-reading own
registration status is observational and grants no authority to terminate
or adopt another incarnation. A new process may only register from a
known NEVER/CLOSED state; it must not re-register on ACTIVE/FENCED
even if every lane is terminal. Slot principal is not shareable between
simultaneously live processes.

CLOSE checks exact current identity and zero live records, then
irreversibly sets CLOSED in one transaction. The caller attests local
admissions and submissions are already permanently disabled. Duplicate
matching CLOSE returns CLOSED. A FENCED incarnation with no live records
may close cooperatively; revocation invalidates the old secret, without
deleting any generation state. The operator keeps any replacement
credential under its custody until explicit safe close/recovery and
re-enrollment permission. An old incarnation's
charged records cannot be discarded by registration or credential
changes. Old generation operations are always stale. Retain high-water,
latest nonce and status even after close; do not delete/recreate slot
identity within a domain. Fencing is not proof of backend exit: it
stops future grants, not the use of an already issued grant.

## 3. Lane record and operation semantics

Each preallocated lane row belongs to its slot and current generation
and contains last seq, state and bounded immutable acquisition
parameters. Terminal information is retained only until legal advancement.
INITIAL has seq=0; the other states have seq≥1. Grant identity is not
a separate renewable lease/token; no ACK/START operation is necessary.

| Durable state | Charge | Legal transition for this sequence |
| --- | --- | --- |
| INITIAL / prior terminal row | None | Create next sequence by ACQUIRE only while ACTIVE; CANCEL seal while ACTIVE or FENCED; old row replaced. |
| QUEUED | Waiting quotas | Promotion → GRANTED, cancellation → CANCELLED, age reached → EXPIRED, fence/restart/shutdown → CANCELLED. |
| GRANTED | Global and project permits | COMPLETE → SETTLED or verified admin recovery → SETTLED; uncertainty bit may change without charge change. |
| REJECTED / CANCELLED / EXPIRED / SETTLED | None | Terminal; replay current terminal row, or advance by exactly one via ACQUIRE while ACTIVE or CANCEL seal while ACTIVE or FENCED. |

Every lane operation requires matching identity and valid range.
Responses carry the authoritative operation identity, current
registration_status (ACTIVE/FENCED/CLOSED) and lane snapshot (state,
seq, immutable wait_ms or null, bounded reason or null, uncertainty
flag for grants; terminal completion origin when applicable).
Only a matching GRANTED observation with registration_status ACTIVE
can be considered for local dispatch; FENCE can still occur after
that response's linearization, which is why fencing alone proves no
retirement. Observed
state belongs to its linearization point, not necessarily to receipt.
Client owner compares per-lane identity and monotone state, rejecting
superseded messages. Distinct observations of the same sequence must
form a legal transition history. Within its generation, an observed
registration status never regresses from FENCED/CLOSED to ACTIVE on
a late reply. Uncertainty is a coordinator-known diagnostic flag,
not a new permission, and is not cleared merely by READ or reconnect.
Set it on restart/reopen and FENCE for still-charged grants; no
extra heartbeat or uncertainty-report protocol. A local ambiguous
submission may also be uncertain before the coordinator knows;
all GRANTED rows count equally regardless of this flag.

| Request sequence compared with lane high-water s | ACQUIRE | READ | CANCEL | COMPLETE |
| --- | --- | --- | --- | --- |
| seq < s | STALE; no change | STALE | STALE | STALE |
| seq = s (s>0) | Return current snapshot iff immutable wait_ms equal, except sealed unseen CANCELLED described below. | Current snapshot | QUEUED → CANCELLED; GRANTED reports GRANTED unchanged; terminal returns terminal. | GRANTED → SETTLED with allowed reason; identical client completion retry returns SETTLED; incompatible reason or non-SETTLED terminal conflicts. |
| seq = s+1, previous INITIAL/terminal | ACTIVE only: create request once; decisions in §4. | UNSEEN_NEXT with preceding snapshot, irrespective of registration status for current generation | ACTIVE/FENCED only: seal seq CANCELLED (SEALED_UNSEEN), no acquisition parameters. | Conflict, never anticipate or store completion. |
| seq = s+1 over live row, seq > s+1 or invalid sequence/lane | Conflict | Conflict | Conflict | Conflict |

FENCED and CLOSED may reconcile the same current sequence subject to
role, identity and revocation; neither accepts a new ACQUIRE. READ is
nonmutating; a closed slot's retained terminal rows can be read until
legal generation advance, including UNSEEN_NEXT for a legal next
sequence number as an observational result only. A lane never used in
this generation is inspected via READ(1), returning prior INITIAL/0.
An ACQUIRE replay on a fenced/closed slot is at most a report of the
existing record, not new authority to dispatch. A client learns a fence
through the authenticated error or registration status, disarms
dispatch and reconciles. There is no terminal acknowledgment of a
nonexistent next sequence simply because it is fenced. A next-sequence
CANCEL may be used after FENCE: if preceding row is INITIAL/terminal,
seal it CANCELLED, never create QUEUED/GRANTED. This preserves same-ID
reconciliation of already sent acquisitions without admitting new
work. CLOSED remains immutable: a locally unexplained closed
registration is not a per-claim settlement acknowledgment;
investigate/admin reconcile.

Exact terminal reason vocabulary (all uppercase; no arbitrary strings):

| State | Permitted reason values |
| --- | --- |
| REJECTED | CAPACITY, QUEUE_FULL |
| CANCELLED | SEALED_UNSEEN, CLIENT_CANCELLED, FENCED, RESTART, SHUTDOWN |
| EXPIRED | QUEUE_DEADLINE |
| SETTLED | NOT_SUBMITTED, RETIRED, GENERATION_TERMINATED |
| INITIAL / QUEUED / GRANTED | null |

Origin is CLIENT or ADMIN only for SETTLED, null for all other states;
ADMIN may only use GENERATION_TERMINATED. Uncertainty true only for
GRANTED and otherwise false. The prior snapshot uses identical fields.

An unseen seal stores wait_ms=null and reason SEALED_UNSEEN:
a subsequent same-sequence ACQUIRE with **any valid** wait_ms returns
that sealed terminal snapshot, never compares missing parameters or
resurrects. This is the only exception to identical-parameters retry.
All admitted/rejected ACQUIREs, including no-wait rejections, retain the
request's wait_ms independent of eventual state. READ(UNSEEN_NEXT)
includes the prior sequence and prior state/reason/parameters so a
client can check local history (INITIAL/0 if no acquisition yet). It
is not terminal or proof of no future mutation: an earlier ACQUIRE
may still commit. Retry same immutable request if never observed and
still eligible, or irreversibly disarm and seal with CANCEL. Only
matching terminal acknowledgment or settled grant releases claim/lane.
Previously observed durable QUEUED/GRANTED/terminal becoming unseen,
mismatching preceding history, missing lane or unexpected sequence
gap is an inconsistency, not a normal retry.

Completion carries only a fixed reason, never task values, exceptions
or process claims requiring server execution:

| COMPLETE reason | Local evidence attested by cooperating owner |
| --- | --- |
| NOT_SUBMITTED | Task permanently disarmed; no submit can occur, either before control-lane handoff, after confirmed withdrawal before handoff, or positive evidence that submit never reached backend. Guesses after ambiguous submission are insufficient. |
| RETIRED | Definitive local execution retirement per P0-03 (including trusted-wrapper normal result or error with retirement established). Response/caller completion alone is not retirement; no inference from unexpected cancellation or broken bare Future. |
| GENERATION_TERMINATED | Local owner has stopped admissions and verified teardown/join of the entire affected executor generation, so no ambiguous submission can still execute. Does not follow from parent/process ID disappearance. |

Server authenticates current principal/bindings and validates enum and
GRANTED state; it trusts the conforming client's proof attestation. It
cannot independently certify actual worker termination. The local
owner seals its computation permanently before sending COMPLETE and
retains even a retired claim until matching authoritative terminal
acknowledgment. Capture reason once for retries; never change a reason
to retry an uncertain commit. A SETTLED row stores completion reason
and origin CLIENT or ADMIN. An administrative settlement is reported
authoritatively by READ/reconciliation, not overwritten by a client
completion. Discordant client retry gets conflict/no mutation, followed
by explicit READ; an unexplained history mismatch stops admissions.
No settlement command for unknown, queued or merely rejected/cancelled
entries creates a new request or releases a permit.

## 4. Deterministic scheduling and transaction ordering

The sole state owner serializes all protocol mutations and scheduler
expiry/promotion events. Ring order is lexicographic by configured
ASCII project ID, persisted as a cursor pointing to the next project
to inspect; initial cursor points to the first ID. Within each project
order QUEUED records by owner admission order, never client clock,
network receipt order, PID or lane number. Store a signed SQLite INTEGER FIFO rank in 1..2^63−1;
append one greater than every remaining rank in that project
(or 1 for an empty queue). Check before incrementing; if the maximum
rank is already 2^63−1, re-rank that project's live queue densely
in ascending existing order (new ranks 1..n) before append in the
same transaction. Ascending updates preserve rank uniqueness because
each distinct positive old rank is at least its new dense rank.
There is no unbounded admission counter, tie or retained history. Restart cancels
all queued rows; cursor persists.

A queued row has positive wait_ms and a server-local monotonic deadline
from its original admission, capped at 30 seconds. Use exact integer
nanoseconds: admitted_ns from the server monotonic clock and
deadline_ns = admitted_ns + wait_ms × 1,000,000. Store deadline_ns
as a signed SQLite INTEGER, range −2^63..2^63−1; the clock's
reference point need not be nonnegative. Validate every owner-clock
sample, including admission, expiry ticks, selections, direct grants
(including no-wait), and diagnostic age samples, as an exact integer
in that signed range, nondecreasing relative to the last valid owner
sample within the same service incarnation. Validate deadline addition
for every positive-wait candidate, including an immediate direct grant,
before making the decision. An invalid sample or arithmetic overflow
aborts the enclosing uncommitted scheduling transaction without a
success reply, freezes admissions/promotions, and reports unavailable;
never wrap, round or expire any grant. Do not reuse samples across
incarnations. Compute elapsed ages by checked integer subtraction
and conversion; report null for unavailable/out-of-range diagnostic
age rather than an invented value. Deadline
reached when now ≥ deadline; duplicates, polls and fences never
extend it. Retain only currently queued deadlines (and bounded
one-entry-per-row wake structure or scan); a monotonic absolute
deadline is not valid across coordinator process incarnations. Client queue/response deadlines
are distinct, and positive queue deadlines run until **local owner
application** of a matching valid grant. This cannot be measured by
remote commit or transport receipt alone.

Scheduling pass in the mutation transaction (or autonomous owner tick):

1. Remove due QUEUED rows to EXPIRED, conserving charge. A timer
   proposes an owner event; no extra thread mutates the ledger. Check
   due status at selection on owner clock; never promote a row known
   expired. When eligibility changes during a selected transaction,
   the owner evaluation is its scheduling decision; the client still
   checks applicable local queue/response deadlines at owner
   application of the grant and response deadline before handoff.
   Its queue deadline is disarmed at valid owner application, not
   maintained through the ensuing control-lane wait.
2. While |R| < G and an eligible project exists, scan from cursor
   cyclically, skip projects with |R_p| ≥ P_p or no unexpired ACTIVE
   queued demand. For first eligible project promote its oldest
   request atomically to GRANTED, set uncertainty false, remove
   queue rank/deadline, update computed counts, and advance cursor
   to successor of that project. Repeat. Empty or capped project
   consumes no grant turn; cursor moves only on actual grant.
3. If an ACQUIRE for a **new** sequence is the triggering operation,
   service all existing eligible queued demands first; then consider
   that candidate against verified remaining global and project
   capacity. If positive wait_ms and its deadline from owner
   admission has already elapsed, terminal EXPIRED/QUEUE_DEADLINE.
   Otherwise, if capacity available, direct GRANTED (advance cursor to
   its project's successor), without consuming queue quota. If no
   capacity, no-wait (wait_ms=0) → REJECTED/CAPACITY; positive wait
   attempts append QUEUED only when every queue quota has room,
   otherwise REJECTED/QUEUE_FULL. Terminal admission rejection
   consumes the seq but
   no waiting entry or global charge. No hidden queue. Do not use
   a direct grant ahead of older eligible demand. Capped older
   demand does not block another eligible project.
4. End state has no free verified global capacity with unexpired
   eligible backed queue demand. A queue append is only needed in
   the absence of available capacity for that candidate, so cannot
   bypass the scheduling pass. Complete, cancel, fence and expiry
   events apply their own transition first, then expire/promote
   remaining eligible rows, including eligible queues in the same
   project as a changed slot. Healthy READY admin FENCE and RECOVER
   run this ordinary scheduling pass after their transition; they
   are not readiness recovery. Shutdown, startup/reopen readiness
   recovery and unavailable/unverified state suppress promotions;
   no promotion until ledger readiness reestablished, and none
   while draining shutdown.

A queued task cancellation vs promotion is decided by the serialized
transactions; if cancellation arrives after grant it reports grant
unchanged, if it wins there is no grant. EXPIRED vs CANCELLED is the
first committed terminal outcome, not a retroactive comparison of
clocks. An ACQUIRE response reports the final committed row, not
an intermediate QUEUED snapshot inside its transaction.

With N continuously eligible projects, rotating successor cursor
ensures at most N grant opportunities between a project's grants
(inclusive counting of its next grant), absent newly eligible projects
outside that set; with all three continuously eligible in C05 it is
at most 3, and complete stable rounds differ by at most one grant.
Under changing eligibility the analogous bound is the size of the
configured ring; sample eligibility at decisions. Capped or idle
projects don't count as continuously eligible. No wall-time fairness,
preemption, minimum shares or CPU-time fairness. Within-project FIFO
does not promise instance round robin. Eligible demand is a
cooperating client's backed local claim, not an idle-worker telemetry
message.

## 5. Linearization, authority and failure matrix

Every authenticated, accepted mutation uses one SQLite write transaction
under the exclusive owner. Validate syntax/schema/auth/identity and
operation preconditions before modifying anything; invalid or
conflicting requests return no ledger effect. Deferred expiry ticks
are separate owner operations, not side effects of unauthorized
requests. Budget checks/count derivation and all changed rows/cursor
are in the same transaction; read committed snapshot under owner
serialization. Only report committed results; any return before
successful commit is nonauthoritative failure. No transport worker
can mutate SQLite. No durable FIFO of network requests: in-memory
command ingress is bounded and rejected/backpressured when full,
with completion/cancel/reconciliation service reserved (companion
transport contract).

| Operation / event | Transaction work | Linearization / resulting authority |
| --- | --- | --- |
| REGISTER (new) | CAS and reset slot lanes together | Commit installs generation; absent reply use exact retry/status. |
| REGISTER exact retry, status, READ, PROJECTS, exact no-op replay | Validated committed snapshot | Owner snapshot point; no promotion, sequence creation or renewal. |
| ACQUIRE (new) | Existing queue pass; write new sequence and final decision, cursor/counts as applicable | Commit; GRANTED charged even if no reply or acknowledged delivery; terminal not a grant. |
| CANCEL (current queue/next seal) | Terminalize or seal; pass remaining eligible queue | Commit; never releases GRANTED. |
| COMPLETE | Set matching GRANTED terminal/retain reason; grant eligible next rows | Commit releases exactly once before any reuse; retry only same ID. |
| CLOSE | Check zero live; seal registration | Commit; old incarnation remains sealed. |
| Owner expiry/promotion tick | Terminalize due queue rows / grant eligible FIFO | Commit; no outbound client callback. |
| Admin FENCE (READY only) | Mark ACTIVE slot FENCED; cancel its queues; pass all remaining eligible demand (including other slots of same project) | Commit pauses future grants; retains all previous charged permits. FENCED retry unchanged; CLOSED/NEVER conflict. |
| Admin recovery (READY only) | Compare expected set, settle charged rows, verify no queued rows remain after fencing, seal and audit atomically; pass all eligible demand in all projects | Commit under independent verified evidence on the healthy ledger; retry of same durable recovery no-op, not a release of new permits. |
| Startup/reopen readiness recovery | Validate existing ledger; cancel queues, mark grants uncertain, retain charge/cursor; **no promotions** | Commit before ready; same domain/generation. |
| Shutdown | Stop admission/promotion, cancel queues; bounded completion/read drain without promotion | Commits preserve residual grants. |

A transaction may generate many grants atomically but never exceeds
capacity at any logical intermediate decision or committed boundary.
Read results can be superseded before network delivery. In particular
a client must not release on STALE, an unidentified terminal response
or an unsuccessful HTTP request. Two ordered operations on one lane
cannot release two permits under one seq; if commit outcome is unknown
stop promotions, report unavailable, re-open/recover and inspect
durable record rather than assuming success or repeating under new
identity. The client retains its own claim through that ambiguity.

## 6. SQLite schema and storage authority

Use stdlib SQLite on trusted host-local durable filesystem. One process
holds an exclusive nonblocking lifetime OS lock on a persistent
state-directory lock object throughout bootstrap, recovery, serving
and shutdown. Do not delete/replace lock inode or create another
coordinator DB/endpoint for the same domain; exclude symlinks,
untrusted writers and network/ephemeral storage. Distinct state
directories with duplicate domain identity cannot be detected by a
filesystem lock: operator provisioning and exclusive domain ownership
are required. Do not fork workers inheriting the owner lock.
State/control operations refusing the lock do not open for mutation.

Use fixed schema (schema/format version 1), foreign keys ON and
checked, rollback journal DELETE with synchronous EXTRA (3), read back
effective values at bootstrap, startup and every writer reopen,
before mutations. No fallback to lower sync. Configure bounded busy
handling (no external writer tolerated), disk/free-space checks and
fail closed on storage errors. Assumes filesystem/controller honor
SQLite locking/sync semantics; power-loss and filesystem scope in
[04 §7](04-coordinator.md#7-persistence-and-restart). Do not use
journal_mode=MEMORY, WAL, async replica or backups as live entitlement.
Treat commit exceptions as possible commit, not definitive rollback.
Discard uncertain connection, enter unavailable state and run full
reopen validation before further grants.

Normative logical schema (names illustrative; exact SQL/DDL belongs
to P2-02 implementation):

| Fixed table | Key and bounded contents / constraints |
| --- | --- |
| domain | Singleton PK; schema_version=1, domain_id, canonical semantic config SHA-256 digest, G,B, persisted project cursor FK; expected singleton only. |
| project | project_id PK; P_p, B_p in ranges; 1–16 provisioned rows. |
| slot | slot_id PK, project_id FK, L_i, B_i, credential-principal binding, generation, boot_nonce, registration state; one row per configured slot. NEVER iff generation=0, nonce=null iff NEVER; other statuses require positive generation and valid nonce. NEVER has exclusively INITIAL/seq=0 lanes; CLOSED cannot have live rows; FENCED cannot have queued rows. |
| lane | PK(slot_id,lane); FK to slot; preallocate exactly L_i rows with contiguous lane indices; generation equality to slot (denormalized only if constrained); seq, state, wait_ms nullable, reason nullable, completion_origin nullable, uncertain 0/1, positive FIFO rank and monotonic deadline_ns (signed INTEGER, queued only). INTEGER numeric type/range and bounded enums/ID lengths checked; no payload or arbitrary metadata. |
| latest_admin_recovery | At most one row/slot; generation, canonical request SHA-256 fingerprint, bounded operator ID, bounded evidence reference, audit_time_ms, fixed outcome, original settled_count 0–64. Audit time is exact UTC Unix epoch milliseconds (INTEGER 0..2^53−1), checked before mutation; invalid/out-of-range clock fails recovery closed, never wraps. No arbitrary record per operation. Retained through close; superseded by subsequent verified recovery only. |

Constraints include seq=0 iff INITIAL, positive seq for every other
state; wait_ms and immutable fields present for every ACQUIRE-origin
row, absent for INITIAL or unseen CANCEL seal. Check reason-policy
combinations explicitly (including on startup/reopen):

| State/reason combination | Required wait_ms |
| --- | --- |
| INITIAL, CANCELLED/SEALED_UNSEEN | null |
| QUEUED, REJECTED/QUEUE_FULL, EXPIRED/QUEUE_DEADLINE | 1..30,000 |
| CANCELLED/CLIENT_CANCELLED, CANCELLED/FENCED, CANCELLED/RESTART, CANCELLED/SHUTDOWN | 1..30,000 (only previously queued requests) |
| REJECTED/CAPACITY | 0 |
| GRANTED, SETTLED (allowed enum/origin) | 0..30,000 |

QUEUED requires both rank and deadline_ns, no reason or uncertainty;
GRANTED has acquisition fields and uncertainty 0/1, no queue
rank/deadline or terminal fields. All other states have neither queue
fields nor uncertainty. Terminal reason must match §3 exactly;
settlement origin is required for SETTLED (ADMIN only with
GENERATION_TERMINATED), null otherwise. Validate these combinations
and role/state invariants, including exact INITIAL/seq=0 for every
lane of NEVER registrations, not merely enum membership. ACTIVE cannot
have a CANCELLED/FENCED row (FENCE atomically changes registration
status and no reactivation within that generation); every FENCED
GRANTED row must have uncertainty=true. FENCED cannot have QUEUED
rows, and CLOSED/NEVER cannot have any live rows.
Indexes on (state,slot_id), project binding, and per-project live
FIFO rank (unique among queued rows in scope; explicit joining or
constrained denormalization). No append-only admission/event table.
Cross-row invariants, generation transitions, immutability, exact
configured membership, live counts and caps require owner validation
in addition to CHECK/FK/UNIQUE constraints (SQL CHECK alone cannot
establish aggregate invariants). Store integer types and validate
schema, storage classes and semantic bounds, not just names. Derive
R/W and all scope counts from durable rows; optimization via cached
counts is permitted only if updated by committed owner transition
and verifiable/recomputed on reopen, never a separate entitlement
source. Recompute assertions in correctness tests.

At max cardinality <=16 projects +256 slots +16,384 lanes +256
latest recovery rows +1 domain row, independent of completed
sequence count. Indexes and rank rewrites bounded by that
cardinality. Keep actual file storage bounded too: initialize
4 KiB SQLite page size, read-back 16,384 page maximum (64 MiB main
database) on each writer open, no auto-expansion past cap; budget
for one rollback journal plus bounded SQLite overhead/temp space
on the local volume separately, at least 256 MiB allocated
exclusive state-volume capacity at maximum configuration, excluding
rotated logs/backups. Monitor actual DB/journal size and available
space, refuse new grants if outside declared cap/headroom; disk-full
treatment still applies to completion (never claim uncommitted
release). Verify maximum supported configuration fits including
indexes, worst-case row metadata, recovery/transaction overhead and
long churn; if not, block release rather than silently grow files.
Bound in-memory queues/caches, timers, response pagination and
diagnostic retention per transport; logs use finite retention
(e.g. operator log rotation), no credentials or user payloads. A
fixed in-memory, per-live-lane age cache may track owner-clock
grant commit/queue admission for diagnostics within one service
incarnation; no persisted wall-clock execution durations, null age
where old monotonic observation is unknown after reopen. Clear age
metadata on terminal transition; timestamps never authorize release.
A continually growing log or rollback-copy collection is not bounded
protocol storage. Backups/quarantine are explicit operator actions,
not admission-side snapshots.

## 7. Initialization, config identity and restart

Runtime startup opens an existing state directory and DB only; use
existing-file open mode, never implicit CREATE. Bootstrap is a distinct,
authenticated/restricted maintenance action performed under lock only
after operator proves a clean budget domain: all previous participants,
workers and coordinator copies are stopped, cannot resume, and are
verified absent (or a genuinely new domain with no prior participants).
Provision new random domain identity, immutable slot/project layout and
principal binding, canonical config digest, initialized generation and
lane high-waters, cursor and validated SQLite settings in a durable
initial transaction; ensure state/lock paths persist with restricted
permissions. Bootstrap refuses overwrite/reuse of existing ledger or uncertain
ownership. Create the stable lock object once under restricted
directory ownership before opening for initial mutation; make the
initial DB and containing state directory durably visible before
declaring bootstrap successful. An interrupted/partial bootstrap
must not become ready via runtime creation/repair. Clients pin
identity after provisioning.

Compute SHA-256 digest from canonical exact semantic config (schema version,
domain ID, sorted project/slot membership, cap/queue defaults
materialized, lane counts, principal identity, operator principal
binding and fixed state-contract version; normalized UTF-8 JSON with sorted
keys, no insignificant whitespace, exact integer representations and
sorted identity arrays). Not just file bytes/order,
local CPU observations or transport reachability. Do not store tokens,
private keys or their raw file contents in ledger or diagnostics;
principal-to-file provisioning identity is controlled separately
under operator custody. Include the configured `dns_slot_id` for the
[approved hostname profile](09-shared-functional-release-scope.md#hostname-origins).
Omit this digest member for numeric-only deployments to preserve their
existing digest. Transport/address/TLS changes and credential
rotation require controlled maintenance, not dynamic budget mutation;
no runtime credential mutation command. Revocation replaces the secret
under operator custody during maintenance stop, invalidating the old
token when service reloads credentials. Never discard charged rows or
authorize a fresh incarnation by changing the secret. Fence and verify
safe close/containment as applicable before issuing replacement
credentials to applications. Do not recreate enrollments. During v0.2 runtime
configuration is fixed. For deliberate semantic budget/config changes,
stop admissions, drain and close every enrollment, retain high-water
and identity (for limit-only changes) via explicitly authorized offline
maintenance under lock; validate old identity and no live rows, update
config/digest atomically, and revalidate before serving. Initial v0.2
may use only verified clean-domain reprovision rather than exposing a
limit-change command. Structural identity/slot removal/reuse or lane
layout changes require verified clean-domain reprovision (no stale
message can target a new slot). Never treat a mismatched startup
file as authorization to update digest, delete lanes or increase G.

Startup/reopen procedure, before accepting any grant:

1. Hold lifetime lock, validate pinned domain, semantic config,
   actual existing DB path, schema/version/constraints, effective
   SQLite settings, integrity check, foreign-key check; validate exact
   provisioned layout, generation/nonce/registration and lane state,
   every reason/wait_ms/field combination from §6, rank/queue structure
   and all R/W/count invariants from committed rows. Validate each
   latest-admin-recovery record's identity, bounded fields, timestamp,
   original count and generation in [1,current slot generation].
   If its generation is current, the registration must be CLOSED:
   reconstruct its canonical charged set from current SETTLED/ADMIN
   rows (all same generation), check count and SHA-256 fingerprint
   against saved evidence_ref/operator/domain/slot/generation and the
   canonical set. A current-generation ADMIN row requires a matching
   current recovery marker, and a marker with zero count reconstructs
   the empty set. An older marker is historical only (its rows may
   have advanced), must have a strictly older generation, and can
   never authorize an idempotent success for the current generation.
   Any mismatch fails validation; do not fix it by deleting markers,
   lane rows or grants. Inconsistent or missing state is not zero
   occupancy. If checks
   fail do not mutate/repair grants, do not serve ready.
2. Atomically terminalize every QUEUED row (CANCELLED/restart), retain
   sequence/parameters; mark every GRANTED uncertain without changing
   charge; keep generation, boot nonce, terminal rows, cursor and
   audit marker. Discard runtime monotonic deadlines. Commit with
   validated durability.
3. Recompute verified occupancy, expose readiness and accept new
   requests for residual capacity only. Still allow same-domain,
   same-generation/nonce reconciliation by surviving process. Do
   not issue new epochs/identities invalidating outstanding grants.
   A service incarnation counter may be diagnostic only.

A healthy client whose connectivity returns first freezes admissions
until all its in-flight claims reconcile against authenticated
same-domain current-generation history. Already submitted work can
retire; do not dispatch new work merely from an uncorrelated late
response. Unseen-but-never-observed request: compare preceding history,
retry same ACQUIRE if still eligible, or disarm and seal CANCEL, reconcile
grant if cancellation lost. Matching terminal: release claim only
after local consistency and evidence checks. Matching GRANTED with
no handoff possible: COMPLETE(NOT_SUBMITTED); submitted stays charged
through retirement; ambiguous submit through verified generation join.
Known grant unexpectedly terminal without known settlement or explicit
verified admin recovery, or observed record missing or unseen,
mismatched generation/domain/sequence: freeze and investigate with
claims retained; no spontaneous generation adoption. Restart-cancelled
queues fail/reconcile callers, no transparent re-execution. On lost
client process, local proof metadata may be gone: recovery is
operator-only. Never infer exit on connection loss, old heartbeat,
grant age or worker count at a single instant.

A usable SQLite DB matching the expected identity can still be an
arbitrarily restored *older internally consistent* snapshot; no local
deterministic check can distinguish that world from uninterrupted use.
Generation high-water, client history, integrity/digest and lock detect
specific mismatches, not arbitrary rollback. Acknowledged durable
commit safety assumes intact, non-restored storage and the documented
durability model. If any rollback/restoration/loss or ownership doubt
is known or suspected, stop all grants and perform full-domain recovery
rather than readmit from snapshot or client reports. Client-side
missing-history detection is additional evidence, not a guarantee that
a consistent restored DB will be caught by every client before any
new grant. Do not present checksum, domain ID, app restart or host
clock as independent anti-rollback authority. Backups are diagnostic
only; full-domain verification/reset is the supported remedy.

## 8. Operator recovery and graceful stop

Administrative principals separately authenticated; no access from
application containers by default. Recovery evidence is intentionally
external to coordinator: independently identify current slot/generation
and dedicated workload containment; block new admission and registration
(FENCE), prevent old incarnation resumption/entry, stop affected
service including descendants, verify no old work can execute (e.g.
dedicated Linux cgroup v2 recursively unpopulated after containment
is enforced). A one-time PID, parent disappearance, TCP status,
container name or heartbeat cannot establish this. If escaped work
cannot be excluded, targeted recovery unavailable. Coordinator never
executes a command, kills a worker, accesses runtime sockets, or
infers death.

FENCE is a READY-only operation accepting authenticated admin target
slot and exact current generation; atomically mark ACTIVE → FENCED
and CANCELLED/FENCED its QUEUED rows, mark existing GRANTED rows
uncertain. A matching FENCED retry is unchanged; current CLOSED or
NEVER, stale generation and unknown target are conflicts or denied
as applicable, no mutation. Future grant/registration blocked, current charged set
conservatively persists. Revoked principals receive no authenticated
operations, including completion; admin can still recover after proof.

After containment, RECOVER is a READY-only administrative operation
on the validated healthy ledger, requiring exact slot and current
FENCED generation (never arbitrary task ID), expected set of charged lane/seq
pairs (unique sorted set, ≤64, with domain/slot/gen implicit),
and bounded evidence reference (1–128 characters, ASCII letters,
digits, underscore, hyphen, dot or colon only), recorded operator
identity and timestamp. Server compares actual current set
of all GRANTED rows for that slot to the entire supplied set in owner
transaction. Mismatch: no mutation, operator rereads and re-verifies
scope. Match: settle only those GRANTED rows as SETTLED /
GENERATION_TERMINATED / ADMIN, seal CLOSED, store latest bounded
recovery record (FENCE has already terminalized every queued row;
unexpected queued rows in a fenced slot are a ledger inconsistency,
not an invitation to repair the ledger)
including SHA-256 fingerprint of canonical request plus operator
identity and original settled_count; release and promote all eligible
queued demand in the same healthy-owner transaction, without excluding
the recovered slot's own project (other ACTIVE slots may have eligible
queued requests). This is not
startup/reopen readiness recovery (§7), which never promotes, or
authority to mutate an unverified ledger. Exact replay of
the already recorded recovery for still-current CLOSED generation
returns idempotent success with the original settled_count, even
though charged set is now empty;
different evidence/set/operator or old generation cannot hit a newer
incarnation. Zero charged set is valid only after verified containment
(fence alone cannot prove a dead idle owner). Operator retains
independent durable evidence; ledger contains latest per-slot
reference, not unbounded audit history. A fresh incarnation uses
REGISTER(expected_generation=closed gen) after explicit enrollment
permission/credential checks.

For missing/corrupt/rolled-back state, irreconcilable identity mismatch,
or ambiguous domain ownership, targeted release is unsafe. Stop and
fence **all** participants and all coordinator copies in the budget
domain, prevent old resumes, prove all prior work stopped, quarantine
old state and explicitly bootstrap a new identity, provision credentials
and repin all clients before resuming. No partial reconstruction from
client counts or snapshots. If evidence is incomplete, remain
unavailable as long as necessary.

Graceful coordinator stop: atomically disable admission/promotion,
cancel queues, allow bounded read/completion/reconciliation drain
without granting queued or new work, persist residual grants, then
close transport/storage and release lock only on process exit.
Client orderly close is separate and can wait indefinitely: stop
admissions, disarm queued/unresolved tasks, retire/contain execution
by P0-03 evidence, reconcile all claims, then CLOSE. Timeout on caller
close does not mean clean shutdown.

## 9. Proof obligations and acceptance mapping

The induction invariant is straightforward: initial lane rows are
non-live; the only charge-creating transition tests global/project
capacity before driving one lane GRANTED; queue entry checks all
waiting capacities; settlement requires current GRANTED identity and
approved evidence, and exactly one terminal transition removes its
charge. Generation advance has zero live rows and old identity cannot
mutate; restart never reduces grant charge. The client-side proof is
separate: a distinct local claim precedes ACQUIRE and cannot hand off
before matching owner-applied grant; no claim or grant is recycled
while execution may remain unretired. Thus correct server accounting
alone cannot justify integrating an executor with ambiguous retirement.
Current P1 executor serial control lane, scheduler-owned records and
positive whole-pool join authority are the integration seam; startup
probes are internal bounded setup, not submitted application work.
Any defect in claim dispatch/release or generation teardown blocks
shared support even if coordinator-only tests are perfect.

Exercise adversarial event ordering without assuming reliable transport:
compare-and-set registration duplicates/conflicts, acquire/cancel seal
both orders, promotion/cancel both orders, lost terminal reply,
COMPLETE replay around subsequent sequence advance, stale admin request
around new generation, crash before/after commit, restart with unseen
committed grant and observed-then-missing history. Inspect independent
ledger and local execution evidence after each transition, not merely
final drain. Keep immutable test traces and verify each decision against
its linearization point.

| Existing case | State-contract witness / next implementation verification |
| --- | --- |
| C01 | Explicit G independent of local discovery; validate config before readiness, G=6 caps/instances and bounded independent counters; include zero-queue and S>G. |
| C02 | Durable generation CAS and high-water, same-nonce retries/closed response, immutable ACQUIRE, gaps/stale messages and generation turnover. |
| C03 | Unseen preceding snapshot check, CANCEL durable seal and grant race, known-history disappearance fail closed; barriers around commit/reply/client owner. |
| C04 | One GRANTED→SETTLED per identity, reason conflict, stale replay after lane advance, recovery expected-set and generation mismatch. |
| C05 | Deterministic cursor, FIFO, capped/idle projects excluded, continuously eligible gap/count fixtures, immediate no leap/no idle. Include same-project admin recovery: G=P_A=1, slots A1 and A2 in A, A1 charged and A2 queued, fence and verify containment of A1, then READY RECOVER A1; atomically settle A1 and grant A2 in the same transaction. Repeat with multiple projects and cursor positions to establish ordinary RR selection rather than a special recovery preference. |
| C06 | B/B_p/B_i and finite lanes, local S/Q and no-wait composition, deadlines at owner application, late grant disarm/settlement, bounded request handling. |
| C07 | Ambiguous submit and real child/parent crash, retain every grant until positive local teardown or external containment and targeted recovery. |
| C08 | Lifetime lock, runtime existing-only open, schema/config/integrity and effective DELETE/EXTRA checks, commit ambiguity, restart queue cancel/grant retention and clean-domain reset; distinguish detectable inconsistency from undetectable arbitrary restored snapshot. Inject invalid/overflowing/decreasing monotonic samples at no-wait direct grant, positive-wait admission and queue promotion; no success or unsafe grant/release. Exercise rank exhaustion rebasing, invalid audit time, and impossible startup role/state/recovery-marker combinations. |
| C09 | Per-slot authentication and principal-derived lookups; wrong identity, malformed/out-of-bounds request and unauthorized admin/status have no ledger mutation; real TLS/bind/secret verification. |
| C10 | Identical core state scenarios on native Linux, private Compose and hybrid; durable volume/lock, authorized diagnostics and verified recovery. |
| C11 | Existing six-condition reports and quantitative gates unchanged; independently observed durable commit, client receive and local owner apply timestamps, no cross-clock subtraction without correspondence. |
| C12 | Fixed schema/row cardinality and physical storage/log/wakeup bounds under churn; 60s outage reconciliation/latency targets remain evidence goals, never release timers. |

P2-02 implements identity and lane lifecycle only after design
approval; P2-03 proves accounting/fairness and finite transport
resources; P2-04 proves integration and failure reconciliation
against actual executors. No design-only simulation replaces real
C07/C08/C10/C12, independent correctness verification or the
unchanged C11/P2-G benchmark evidence. Do not advance the checklist
or make a release/support claim solely on this document.
