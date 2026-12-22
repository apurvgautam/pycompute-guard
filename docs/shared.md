# Shared admission

The [GitHub v0.2.0 release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.2.0)
introduced shared admission. The
[functional release scope](design/09-shared-functional-release-scope.md)
records its deployment evidence and the separate reference certification
milestone.

## Choose and provision the deployment

Shared admission uses one logical budget domain on one Linux host,
one authoritative coordinator with a durable local SQLite ledger, and
independent enrolled application processes (one application process per slot).
The functional scope is limited to the native Linux, Compose and hybrid
topologies below. All participants must cooperate with the protocol and submit only trusted finite synchronous CPU callables
with trusted pickleable inputs/results. Use ordinary OS/user/container
isolation for the actual deployment. The coordinator is not a sandbox,
host quota detector, distributed lock across independent ledger copies,
or general HTTP rate limiter.

| Walkthrough | Scope and prerequisites |
| --- | --- |
| [Native Linux](../examples/shared_native/README.md) | Two separate app processes and a coordinator, non-root on Linux with protected files and loopback TLS. The synthetic same-UID fixture does **not** isolate apps from each other. |
| [Compose](../examples/shared_compose/README.md) | One coordinator and two apps on a private project-local Linux bridge with separate receiving mounts, non-root UID, no published ports and verified numeric IP TLS identity. Trusted Docker host, BuildKit, Python 3.11+, OpenSSL and suitable local storage required. |
| [Hybrid](../examples/shared_hybrid/README.md) | Numeric-origin walkthrough with a native Linux coordinator and app plus a Linux container app on the same host, using exact gateway-IP TLS identity. Requires an authorized non-root caller on actual native Linux, local rootful Docker without user-namespace remapping, BuildKit, OpenSSL, Python 3.11+, iproute2 and private namespaces. Docker Desktop, remote/rootless Docker, WSL and nonvalidated networking/storage are outside this example. Hosted synthetic live smoke recorded below. |

Use the matching example's fresh-only provisioning instructions to try the
synthetic walkthrough. Do not reuse fixture credentials or topology for a
real deployment. Keep fixture data outside the checkout and build context.
The library services do not require Docker daemon access or privileged
process control; the Compose/hybrid fixture operators use Docker separately.

The [Kubernetes offline example](../examples/shared_kubernetes/README.md)
renders a disposable single-node fixture for review. It is separate from
the deployed profiles above. The walkthrough uses synthetic inputs and
writes local templates. A live trial needs its own approval and independent
evidence for networking, storage and worker retirement.

For an actual deployment, independently establish exclusive domain ownership,
storage durability, workload containment, parent resource constraints,
credential isolation and intended network exposure. Give each restricted
receiver protected, separately owned copies of just its required files:
each app receives its slot credential, CA and client config; the
coordinator receives its server config, slot/admin credential copies and
TLS certificate/key; only the operator receives a separate admin copy
and its CA/trust configuration. Keep the signing key away from services.
Do not transfer credential text in JSON config, environment, CLI args or
logs. Use explicit canonical absolute paths (not symlinks, dot components,
or unsafe temporary directories). App/service private files must be regular
files owned by the effective receiving UID, modes 0400/0600, with path
ancestors owned by root or that UID and not group/other-writable. Public
certificates can have ordinary read modes; use separately owned receiver
copies. Do not modify or replace checked configuration, credential or
state files during use. Plan expiry/rotation and checked restarts separately.

Configure all three HTTPS origins with the same canonical IPv4 address and
distinct explicit ports, except for the one Guard in the hostname profile
below. The trusted certificate must contain the corresponding IP or DNS SAN.
Keep listener exposure private and use exact configured authorities. See the
[transport contract](design/08-coordinator-transport.md) for the protected
configuration schema and wire boundaries. The operator verifies host
isolation, resolver configuration where applicable, storage and TLS identity.

### Approved hostname profile

The candidate permits a hostname only for one Docker container Guard in the
[mixed Docker/NSS profile](design/09-shared-functional-release-scope.md#hostname-origins).
This is the native Linux x86-64 profile with a local rootful Docker Engine,
one project bridge and exact host loopback publications. The hostname Guard
runs as a non-root container process on standard-GIL CPython 3.12 and the
verified glibc 2.41 image. Its `hosts` lookup order is `files dns`. Its only
nameserver is Docker's embedded `127.0.0.11`, with root-only or absent search
and the resolver options `ndots:0 timeout:5 attempts:1 edns0`.

The operator verifies the host, Docker Engine, image identity, bridge,
listener publications and the sole approved on-bridge DNS upstream before
issuing the protected deployment profile. The file identifies the domain, project, slot,
hostname, bridge subnet and gateway. Set `schema_version` to `1` and `profile`
to `mixed-docker-nss-v1`. Supply `domain_id`, `project_id`, `slot_id`,
`hostname` as the normalized dotted DNS name, `bridge_subnet` as a canonical
private IPv4 CIDR and `bridge_gateway` as the canonical gateway address in
that subnet. The profile is closed-schema JSON, limited to 2048 bytes. The
operator mounts one protected receiving
file read-only and sets `SharedConfig.dns_profile_file` to its absolute path.
The coordinator designates the matching single hostname enrollment via
`dns_slot_id`. The acquisition, observation and settlement listeners use
ports 8743, 8744 and 8745 respectively. Give each listener exactly two authorities at
its port, one for the hostname and one for `127.0.0.1`.
Configure `GuardConfig(max_workers=1)` explicitly and enroll that slot with
one lane. Use the declared hostname on all three Guard origins and a
matching DNS SAN. Give the numeric peers and the operator IP origins with
the corresponding IP SAN. Keep the Docker socket and daemon controls out of
the application container.

The Guard checks the protected profile and its local environment and locks
the verified profile file before DNS startup. A second process using that
same file cannot start another Guard. Keep one enrollment profile and one
Guard process for the deployment. The authenticated enrollment must report
exactly one lane before opening readiness. Each DNS attempt rechecks the
local resolver profile and requires the selected IPv4 address to belong to
the approved bridge subnet before making a TCP connection. The work lane and independent
lifecycle reservation can each hold a resolver until it physically joins.
Neither the caller deadline nor cancellation frees an in-flight reservation
on its own. Preserve the enrollment and outstanding claims whenever physical
cleanup or authenticated closure remains uncertain.

## Install and opt in

From a matching checkout or unpacked candidate sdist with Python 3.11+:

```sh
# Enrolled application environment
python -m pip install '.[shared]'
# Alternatively, in a coordinator or operator environment
python -m pip install '.[coordinator]'
```

The base package remains free of third-party runtime dependencies.
`shared` installs HTTPX (>=0.28,<0.29); `coordinator` installs h11
(>=0.16,<0.17) and HTTPX (>=0.28,<0.29). The latter supports the service
and remote diagnostic/maintenance CLI. The FastAPI adapter is a separate
extra; installing an extra does not itself enable coordination. All shared
runtime paths are Linux-only. Ordinary standalone use continues to select
`ComputeGuard()` or `ComputeGuard(GuardConfig(...))`.

The public configuration is immutable and keyword-only, with eight required
fields, plus `dns_profile_file` for the approved hostname Guard. Provision the
endpoint, credential and enrollment explicitly.
For instance, from a **pre-provisioned** synthetic slot's own config file:

```python
import json
import asyncio
from pathlib import Path

from pycompute_guard import ComputeGuard, GuardConfig, SharedConfig

def compute(n: int) -> int:
    return sum(i * i for i in range(n))

async def main():
    # This protected JSON must be issued to this app by its operator.
    # Fields: acquire_url, observe_url, settlement_url, domain_id,
    # project_id, slot_id, ca_file, credential_file.
    shared = SharedConfig(**json.loads(
        Path("/enrollment/shared.json").read_text(encoding="ascii")
    ))
    local = GuardConfig(max_workers=1, max_queue=1,
                        queue_timeout=25, response_timeout=45)
    async with ComputeGuard(local, shared=shared) as guard:
        print(await guard.run(compute, 50000))

if __name__ == "__main__":
    asyncio.run(main())
```

Use the path supplied for your receiving environment; `/enrollment` is
the sample container convention, not a default. `domain_id` is the
operator-provisioned 32 lowercase hexadecimal characters; `project_id`
and `slot_id` identify the enrolled project and slot, not arbitrary labels
or process IDs. `ca_file` and `credential_file` are distinct absolute
protected file paths, not certificate or token contents. Start only one
live incarnation of each slot; do not reuse its enrollment for independent
processes, overlapping restarts or scaled server workers. Official
multi-server-worker support belongs to a later phase.

## Logical budgets, not OS controls

The coordinator limits charged grants, including uncertain grants, by an
explicit global limit `G`, individual project caps, and fixed registered
lanes. It bounds waiting demand by separate global, project and slot
queue limits. Eligible projects get round-robin opportunities, with FIFO
waiting within each project. No guaranteed CPU time share, weighted
fairness, priority, or deadline for gaining a grant follows from this rule.
The coordinator cannot infer G from its own cgroup, client worker counts,
or local resource discovery. Choose it only after reviewing the common
parent CPU/memory limits, unrelated processes, native threads, worker
startup and coordinator/application overhead.

Local worker/queue capacity is independently selected and revalidated as
in standalone mode, and execution needs both a local slot and a matching
global grant. Remote waits and preclaims remain accounted for locally;
a no-wait acquisition does not join a remote queue. The remote wait
duration is bounded at 30 seconds per acquisition, even for a longer or
unset local queue timeout. A received but unapplied grant does not satisfy
a local queue deadline. Rejection, deadline and cancellation exceptions
describe the caller outcome, not backend retirement. A response timeout
can leave a running callable and permit outstanding. There is no
guaranteed hard cancellation, execution duration or shutdown bound.
Bound input sizes and producers independently, and enforce actual CPU,
memory, process and thread limits via the OS/controllers.

Unknown transport outcomes and coordinator restart do not free charged
grants. A healthy surviving client reconciles matching authoritative
registration/lane state before reopening admissions; queued work canceled
at restart is not automatically resubmitted. A wrong domain, conflicting
incarnation or unverified ledger is not an invitation to register anew or
run standalone. Outage can yield `UnavailableError` even while the guard's
lifecycle state is `ready`. Configure callers to handle failure without
unbounded retries or assuming non-idempotent work never ran.

### Experimental per-Guard memory estimates

This opt-in v0.3.0 preview accounts for logical bytes per Guard. Use
`GuardConfig(memory_budget_bytes=..., default_estimated_bytes=...)`
to supply an operator-selected budget and an optional default estimate.
Trusted application code can specify a per-task estimate with
`guard.run_with(RunOptions(estimated_bytes=...), fn, ...)`. Estimates
are positive integer bytes. An absent estimate uses the default.
An invocation with an invalid or oversized estimate, or with neither
an estimate nor a default while the policy is enabled, fails before
admission. An explicit estimate requires a configured budget.

The Guard reserves bytes alongside its local slot. Shared mode retains
the charge until the existing local retirement, terminal acknowledgement
and transport cleanup checks succeed. Each Guard has its own estimate
and budget accounting. Use resource inspection to examine any separately
observed cgroup memory limit and its scope. See the
[v0.3.0 functional release scope](design/10-advanced-resource-sharing.md#p3-r--v030-functional-release-acceptance)
for the preview evidence and pending live resource qualification.

### Experimental weighted admission and adaptive pressure

These v0.3.0 previews are opt-in. The live weighted fairness, cgroup-backed
pressure and multi-process recovery trials remain open under P3-G.

To enable weighted admission, set `weighted_policy` to `true` in the
coordinator JSON and give each project a positive integer `weight`.
The default is one and the total can be at most 20. A higher weight
gives a project more opportunities while it has eligible waiting work.
Idle turns are available to other projects and every existing slot and
queue cap still applies. Use a fresh weighted domain when activating
the policy. Accounts and charged work in an existing v1 domain follow
its original policy through restart and retirement.

Adaptive admission is configured separately for an operator-verified
native Linux cgroup v2 envelope. Add a `pressure` object to the
protected coordinator config with the logical cgroup names.

```json
{
  "minimum_limit": 1,
  "envelope": "/pcg-workload",
  "participant_groups": ["/pcg-workload/app-a", "/pcg-workload/app-b"]
}
```

The coordinator must start inside the verified envelope. Provision the
listed groups, place the enrolled application processes within them
before starting their Guards, and establish the OS hard ceiling around
their common envelope. The coordinator checks the cgroup hierarchy it can
read and starts adaptive admission at the configured minimum after
positive measurement. Sustained usage at or above 85% reduces the
effective admission limit by one. Sustained usage at or below 70% can
restore one slot. Each change requires five qualifying one-second
samples and at least ten seconds since the previous change. The hard
global permit cap remains authoritative for durable accounting.
Settlement and recovery stay available when adaptive admission is
suspended. See the [adaptive policy design](design/10-advanced-resource-sharing.md#p3-03--admission-under-memory-pressure).

## Coordinator lifecycle and diagnostics

For a genuinely new or independently approved empty state only, after
verifying no other owner or old workload can act in that domain, the
operator explicitly runs:

```sh
pycompute-guard coordinator bootstrap --config "$SERVER_CONFIG"
pycompute-guard coordinator serve --config "$SERVER_CONFIG"
```

The config path must be protected and absolute. The coordinator requires
a protected, trusted host-local durable filesystem; plan exclusive state
storage (at least 256 MiB for maximum configured state, plus separate
bounded logs/backups), trustworthy SQLite locking/sync semantics, and
one owner. Bootstrap is offline, refuses pre-existing state, does not
prove containment and is not a reset. Serve opens existing state only;
a startup message does not prove readiness. Verify authenticated status
before starting workloads.

The CLI accepts explicit options, no implicit credentials. Use the
`coordinator` extra in the operator environment. The shell variables
below denote the operator's provisioned **paths, domain and origins**,
not secret contents. All remote commands accept `--json` for a schema
version 1 envelope; use command exit status and envelope status together.
For read-only inspection:

```sh
pycompute-guard coordinator status --observe-url "$OBSERVE_URL" \
  --domain-id "$DOMAIN_ID" --ca-file "$CA_FILE" \
  --credential-file "$ADMIN_CREDENTIAL_FILE" --json
pycompute-guard coordinator projects --observe-url "$OBSERVE_URL" \
  --domain-id "$DOMAIN_ID" --ca-file "$CA_FILE" \
  --credential-file "$ADMIN_CREDENTIAL_FILE" --json
```

With a slot credential, status is restricted to that slot; with an admin
credential, status defaults to aggregate or targets a particular slot
using `--slot-id ID`. Projects requires admin. Use status
`--after-lane N --limit N` or projects `--after N --limit N` to read
additional pages using `result.next_after` until null (limit at most 8).
Counts are committed snapshots over the selected scope, not continuous
proof or an entitlement to dispatch. `active` includes `uncertain`;
do not add them as independent charges. Never equate ready status,
zero counts or a successful response with independent containment proof.

For orderly shutdown, stop producing work, drain each guard and verify
its registration closed and the domain drained, then stop the coordinator
foreground process (SIGINT/SIGTERM). Keep ledger and credentials, and
restart with the same `serve` command, never bootstrap again. A coordinator
stop cancels queues and persists residual charges, not worker retirement.
App close can wait indefinitely for backend retirement or reconciliation;
timing out a close wait never certifies clean shutdown. If normal drain
fails, retain state and follow the operator recovery requirements below.

### Configuration and doctor recommendations

Use `config` to see the validated budget selected for the current calling
context. Use `doctor` to check that budget and the available CPU context.
Both commands accept the `inspect` flags `--max-workers`, `--max-queue`,
`--queue-timeout`, and `--response-timeout`. Durations are in seconds,
and `none` requests an unlimited deadline.

```sh
pycompute-guard config --max-queue 4 --response-timeout none --json
pycompute-guard doctor --json
```

The `config` result has `context` set to `inspection` and a `budget`
with integer `max_workers` and `max_queue`, `queue_timeout` and
`response_timeout` in seconds or null, and `workers_origin` and
`queue_origin` set to `auto` or `manual`. A null timeout represents an
unlimited deadline. The local `doctor` result has the same `context` and
`checks` for `budget`, `cpu_context`, `launcher`, and `workers`. Each
check is `ok` or `unknown`. CPU context is `ok` when discovery is complete
and an effective ceiling is known. The launcher and worker checks are
`unknown` in the calling inspection context. Both commands include
`recommendations` in this order when applicable.

- `VERIFY_LAUNCH_CONTEXT` asks the operator to verify CPU constraints in
  the launch context when CPU discovery is incomplete or the ceiling is unknown.
- `REVIEW_MANUAL_WORKER_LIMIT` asks the operator to review an explicit worker count.
- `VERIFY_RUNTIME_WORKERS` asks the operator to verify actual worker constraints.

`coordinator doctor` reads one authenticated status snapshot from the
numeric observer HTTPS authority. With no `--slot-id`, an admin credential
reads aggregate status and a slot credential reads its enrolled slot.
Supply `--slot-id ID` to select an enrolled slot as admin or to explicitly
select the caller's own slot with its slot credential.

```sh
pycompute-guard coordinator doctor --observe-url "$OBSERVE_URL" \
  --domain-id "$DOMAIN_ID" --ca-file "$CA_FILE" \
  --credential-file "$ADMIN_CREDENTIAL_FILE" --json
```

The result contains `context` (`aggregate` or `slot`), `readiness`
(`READY`, `DRAINING`, or `UNAVAILABLE`), `counts` (`charged`, `queued`,
and `uncertain`, each an integer or null), and `recovery_hint` with its
corresponding `recommendations`.

| `recovery_hint` | Recommendation |
| --- | --- |
| `NONE` | Empty list |
| `RETAIN_RECONCILE` | `WAIT_FOR_RECONCILIATION` |
| `VERIFY_CONTAINMENT` | `VERIFY_CONTAINMENT` |
| `FULL_DOMAIN_RECOVERY` | `FOLLOW_DOMAIN_RECOVERY_RUNBOOK` |

`charged` includes `uncertain`. Use `coordinator status` and `coordinator
projects` for operational identifiers and pagination. Follow the recovery
procedure below when investigating a containment or recovery recommendation.

Each recommendation command accepts `--json` on both `pycompute-guard`
and `python -m pycompute_guard`. The single stdout object has integer
`schema_version` set to `1`, `command` set to `config`, `doctor`, or
`coordinator_doctor`, `status` set to `ok` or `error`, a `result` object or
null, and `error` set to null or `{"code":"ENUM"}`. Human output renders
null values as `unknown`.

Successful observations exit 0, including local `unknown` checks and
verified `DRAINING`. Verified `UNAVAILABLE` exits 1 and includes the
projected result when available. Denied or failed observations have a null
result. Invalid configuration, a missing dependency, wire validation
errors (`INVALID_REQUEST`, `BODY_TOO_LARGE`, `HEADERS_TOO_LARGE`,
`UNSUPPORTED_MEDIA`), and syntax errors exit 2. Syntax errors use a fixed
stderr message. Other diagnostic and wire errors exit 1.

## Operator-only recovery — not an automatic failover path

The ledger retains capacity for unresolved work. The library never infers death, forcibly terminates user work to release
permits, auto-fences or automatically recovers grants. Example harness
cleanup is best effort for their own synthetic fixture only, not recovery
or containment evidence. An authorized operator must establish
independent containment for the entire affected slot generation (including
all descendants and possible escaped work) **and** its exact current
charged set. Only use targeted recovery with the authoritative validated
healthy ledger. If work cannot be excluded, keep charges indefinitely.

1. Identify the exact budget domain, slot and current generation using
   authenticated committed status. Restrict new workload entry and
   independently identify the affected dedicated workload containment.
   Fence the exact generation using the admin credential at the settlement
   origin (fields below are operator-verified, not values to guess):

   ```sh
   pycompute-guard coordinator fence --settlement-url "$SETTLEMENT_URL" \
     --domain-id "$DOMAIN_ID" --ca-file "$CA_FILE" \
     --credential-file "$ADMIN_CREDENTIAL_FILE" \
     --slot-id "$SLOT_ID" --generation "$GENERATION" --json
   ```

   Fencing is READY-only; it cancels that generation's queued requests and
   blocks further grants/registration, but marks all remaining grants
   uncertain and retains every charge. It is not termination proof.
2. Independently ensure the old incarnation cannot resume or enter again;
   stop and verify the entire affected containment, including descendants.
   For example, a dedicated Linux cgroup v2 verified recursively
   unpopulated after access/resume has been prevented can be part of
   independently established proof, if no escape is possible. A one-time
   PID lookup, vanished parent, missing heartbeat, elapsed time, closed
   socket, removed container or stopped coordinator is insufficient.
   Retain durable independent evidence; if proof is incomplete, do not
   request recovery, even if there appear to be zero grants.
3. After that proof, obtain the fenced generation's status and inspect
   **all** lane pages. Require matching domain/slot/generation and
   `registration_status: FENCED`. Collect every `GRANTED` lane's
   exact `lane` and `seq`, including uncertain grants. Reconcile page
   observations to the same current scope; snapshots are not an atomic
   multisnapshot transaction. Do not proceed on missing/conflicting
   evidence or a changing/unknown charged set. Prepare a protected regular
   request file (mode 0400/0600, owned by the operator) with precisely
   `slot_id`, `generation`, `charged` (array of unique lane/seq objects
   in increasing lane order, at most 64), and `evidence_ref` (1–128
   ASCII letters/digits or underscore, hyphen, dot, colon). The domain is
   supplied separately on the CLI. For clarity, this is an **illustrative
   shape only**, not an authorized request:

   ```json
   {
     "slot_id": "example-slot",
     "generation": 1,
     "charged": [{"lane": 1, "seq": 1}],
     "evidence_ref": "external-record.example"
   }
   ```

   An empty charged array requires the same independent containment proof.
   The reference points to the operator's retained external evidence;
   recording a string does not produce or verify the evidence.
4. Only after independent authorization and proof for that exact scope,
   request exact-match recovery with the admin credential:

   ```sh
   pycompute-guard coordinator recover --settlement-url "$SETTLEMENT_URL" \
     --domain-id "$DOMAIN_ID" --ca-file "$CA_FILE" \
     --credential-file "$ADMIN_CREDENTIAL_FILE" \
     --request-file "$VERIFIED_REQUEST_FILE" --json
   ```

   On the READY validated ledger, recover compares the entire charged set
   within the transaction. Only an exact match settles those grants and
   closes that generation, recording a bounded evidence reference,
   operator identity and recovery outcome. Eligible waiting work elsewhere
   may receive grants immediately. A mismatch does not release any
   charges; reread and independently reverify rather than edit the request
   merely to force it to match. On an unknown reply, inspect current
   status; only identical replay by the same admin of a recorded recovery
   for the still-current CLOSED generation is idempotent. Never target a
   newer generation using stale evidence. Start a fresh incarnation only
   if explicitly permitted by enrollment and verified close/containment.

If the ledger is missing, corrupt, suspect of rollback, or ownership/
identity cannot be reconciled, targeted recovery is unsafe. Remain
unavailable. Independently fence/contain all participants and coordinator
copies, prevent old resumes and prove no prior work can execute anywhere
in the domain, quarantine old state, then use a separately authorized
fresh domain identity, new credentials and repinned clients. Do not
delete, edit, copy over or reconstruct uncertain state from snapshots or
restart under a fresh enrollment to bypass existing charges. These are
operator responsibilities; the coordinator does not discover processes,
kill workers, use Docker sockets or prove containment. See the
[state and recovery contract](design/08-coordinator-state.md#8-operator-recovery-and-graceful-stop).

## Evidence and remaining gates

The published standalone v0.1.0 has its own narrow
[MVP support scope](design/07-mvp-release-scope.md). It is not evidence of
shared admission. Candidate observations separately include:

- Independently run native Linux example in isolated non-root Linux ARM64,
  installed wheel, HTTPX 0.28.0 and 0.28.1: two independent processes with
  spawned workers, G=1 contention/non-overlap, scoped diagnostics and
  durable reopen. Same trusted UID, not production account isolation
  (checklist L-167).
- Independently run Compose smoke in Docker Desktop Linux ARM64:
  verified private bridge, mounts, non-root services, DNS TLS identity,
  G=1 contention snapshots, two results per app, drain and reopen (L-168).
  This earlier smoke predates the numeric-only Compose release walkthrough
  and does not establish native Linux storage durability.
- [Hosted Linux x86-64 functional smoke, run 48258609291](https://github.com/apurvgautam/pycompute-guard/actions/runs/48258609291)
  at source `002c63e`: native example and Compose/engine contention,
  drain/reopen passed on a four-logical-CPU runner. This is a functional
  smoke, not the dedicated reference host or production containment proof.
- [Hosted deployment workflow, run 48259521636](https://github.com/apurvgautam/pycompute-guard/actions/runs/48259521636)
  at source `2e08928`: all three synthetic functional jobs passed,
  including the [native/container x86-64 hybrid job](https://github.com/apurvgautam/pycompute-guard/actions/runs/48259521636/job/148149556577).
  The hybrid fixture requires contention and drain in both directions.
  This is a live finite smoke, not the full C10 deployment/recovery matrix,
  native storage durability or independent containment proof.

No general Docker, cgroup v1/v2 resource applicability, bare-host
containment, arbitrary rollback detection, power-loss durability or
multi-host/multi-server-worker certification follows from these observations.
The original Phase 1 reference and Phase 2 production-scale reference
deployment certification and six-condition benchmark gates remain unpassed.
These reference certification and performance gates are deferred from the
narrow functional-release scope, not replaced by these observations or waived
for later reference certification. Functional correctness, security,
reconciliation, the required C10 actual deployment/operator workflow and
DNS safety verification remain mandatory under the narrowed scope. The
hostname profile still requires actual concurrent work and lifecycle DNS
reservations, direct Docker daemon descriptor accounting, and functional
lifecycle, outage and recovery evidence. The numerical DNS reference
overhead measurements are deferred.
See the [validation roadmap](design/06-validation-roadmap.md) for the original
quantitative protocol. There is no measured reference throughput, latency,
fairness, recovery-duration, overhead, optimality or hard OS resource
enforcement claim here. These observations are not exact-candidate
artifact verification; D-08 approval remains separate.
