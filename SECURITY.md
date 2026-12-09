# Security policy

## Release status

The standalone MVP `v0.1.0` is publicly available as a
[GitHub-only release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.1.0);
PyPI publication is deferred. No security-maintenance SLA is promised.
The unpublished 0.2.0 functional-release candidate contains opt-in Linux
shared admission; it is not part of that published release and is not certified
for production. Its version metadata is not publication authorization: a tag
and publication require separate D-08 approval of the exact verified source
and artifacts.
Do not depend on either mode as a security boundary or an application-level
sandbox.

## Reporting security issues

Please report sensitive findings privately to the project maintainer, using
the repository's private vulnerability reporting feature **if it is
enabled** or an established private maintainer contact. If neither is
available, request a private channel from the maintainer without publishing
vulnerability details or credentials. Include affected revision/version,
OS/Python version, a description of the observed behavior, impact, and
non-sensitive reproduction information. Do not include real user data,
tokens, keys or third-party secrets. No response-time SLA is promised.

## Trust and resource boundaries

- Submit only trusted importable functions and trusted, pickleable values.
  Python serialization and process spawning are not isolation from
  malicious code. Workers run with the application's execution privileges.
- The queue and worker budget bound owned task counts, not bytes, CPU
  consumption, native threads, child processes created by tasks, or
  unbounded upstream producer traffic. Enforce real limits externally and
  bound input/body sizes before submission.
- A caller timeout or disconnect does not necessarily stop computation;
  non-idempotent work may have side effects even after the caller leaves.
  Shutdown drains tracked backend work and can block on a hung worker;
  use an external process supervisor for recovery.
- FastAPI error translation is not authentication, authorization or
  general HTTP rate limiting. Only use proactive disconnect handling
  after the complete request body is consumed and while the adapter owns
  the receive channel exclusively.
- Inspection reads local resource information; review diagnostic output
  before sharing it outside the application environment.

## Unpublished 0.2.0 shared-admission trust boundary

- A deployment is one explicitly provisioned budget domain on one trusted
  Linux host, with one authoritative coordinator and a protected local
  durable ledger and one application process per enrolled slot. The functional
  scope is limited to the provided native Linux, Compose and native/container
  hybrid topologies; multi-host and multi-server-worker use is outside scope.
  Shared admission is for cooperating apps, not mutually
  hostile tenants. The coordinator trusts conforming client retirement
  attestations; authentication does not establish physical containment.
  Configure separate OS service identities or independently verified container
  isolation for the receivers; the same-UID native example is synthetic only.
- Provision each slot's distinct bearer credential and the independent admin
  credential through protected out-of-band channels. Keep only the slot's
  credential and CA/config in its app; keep other slots' credentials,
  operator credentials, TLS private keys and ledger out of app mounts.
  Keep the CA signing key away from services. Use protected regular files
  under trusted non-writable ancestors, verified TLS with exact configured
  origins, private network exposure, and planned expiry/rotation.
  Do not weaken checks or log/share enrollment, private keys, credentials,
  or raw state.
- Global and per-project limits count grants, including uncertain grants;
  local workers and queues have separate bounds. OS/controller limits and
  independent containment must account for all work, native threads, memory,
  worker startup, other processes and coordinator overhead. There is no
  automatic standalone fallback when shared admission is unavailable.
- Only an authorized admin may fence an exact current slot generation and
  request recovery; fencing does not terminate work or release grants.
  Recovery requires separately established containment and an exact match
  of the entire charged lane/sequence set. A vanished parent, disconnected
  socket, expired timeout, zero counter, or removed container is not proof
  of containment. Keep uncertain charges, preserve ledger and independent
  evidence, and remain unavailable if proof or ledger authority is unclear.
  Never reset, edit, delete, or re-bootstrap uncertain state to resume work.
  See the [shared operator guide](docs/shared.md).

The library does not require Docker daemon access or elevated privileges.
The disposable Compose/hybrid example harnesses require an authorized Docker
operator separately; coordinator and application services do not control it.
See the [execution design](docs/design/03-execution.md) and
[FastAPI guide](docs/fastapi.md) for operational constraints.
