# Native Linux coordinator and app + one container app

This is a **finite synthetic hybrid smoke**, not a deployment certification.
The coordinator and one enrolled app run as ordinary, independent **native
Linux processes**, and the second app runs in an independent Docker container
on the same Linux host. Both use the candidate shared-admission API across the
same verified HTTPS origins, backed by the coordinator's local durable ledger.
There is no external database, host port publishing, Docker socket in an app,
host networking/PID namespace in a container, proxy, or insecure TLS fallback.

The fixture tests contention in **both directions**: native leads / container
queues, then container leads / native queues. It requires evidence from the
public authenticated status CLI of `active=1, queued=1` in each direction, and
normal application exits, spawned-worker results, zero active/queued/uncertain
counts and CLOSED registrations after each round. Those are finite committed
snapshots, not continuous proof of admission or physical containment.

## Boundaries and prerequisites

Use an actual native Linux host (including a suitable native Linux hosted
runner), a non-root trusted user with access to its **local rootful Docker
daemon via `/var/run/docker.sock`**, no user-namespace remapping, Docker
supporting private cgroup/PID namespaces, BuildKit, Python 3.11+, OpenSSL
(with `req -addext` and IP SAN verification support), and iproute2 (`ip` and
`ss`). Docker Desktop, a remote daemon, rootless Docker, macOS, and WSL/other
nonvalidated network/storage setups are **not** within this walkthrough.
The scripts reject non-Linux hosts and known WSL markers in the local kernel
release/version or WSL environment. These markers can be absent or altered, so
passing this check does not establish that the host is native Linux or certify
its network, storage, or isolation.
The native coordinator needs a suitable protected local filesystem and at
least 256 MiB reserved for ledger state. Allow enough CPU and memory for
both apps, workers, container overhead, and coordinator. Use a disposable
isolated host, or an isolated trusted test host with authorized bridge creation.
Do not attach other workloads to the synthetic network.

The fixture's **G=1** is a deliberate operator choice, not a resource probe,
quota or automatically derived host CPU budget. Each project's cap is 1;
each project and slot queue cap is 1, each slot has one lane, and the global
queue cap is 2. Each app independently uses the accepted native demonstration's
`GuardConfig(max_workers=1, max_queue=1)` (local **S=1, Q=1**) with finite
timeouts; a shared remote preclaim consumes local queue capacity. The two
apps each submit a single bounded synthetic CPU task per round. The first
task lasts 20 seconds of wall time and the second lasts one second. Only
guarded work participates; these are permit/queue limits, not OS CPU
reservations or limits on unrelated work.

Like the native example, the coordinator, operator and native app run under
one **trusted UID**. The container uses the same numeric non-root UID/GID so
bind-mounted receiving files retain ownership; only its own enrollment is
mounted into its separate mount namespace. The native app receives only its
own config, CA and credential, but Unix ownership and file modes do *not*
isolate it from the other same-UID host processes/files. No untrusted host app,
real credentials, or real budget domain belong in this fixture. For a real
deployment use distinct restricted host service identities, protected receiving
directories, controlled per-slot handoffs and independently validated host
network, firewall, storage and containment policy.

## Build the local candidate image

Run from the matching candidate's repository root in a virtual environment
with the coordinator extra installed. Choose unique directory and image names;
keep generated files outside the checkout and use protected parent directories.
The Docker commands below use the intended local daemon explicitly; **do not**
run against a shared or remote service. Review and approve dependencies and
the base image separately. The example itself never pulls, pushes or builds
images.

```sh
python -m pip install '.[coordinator]'
umask 077
TAG="pcg-hybrid-$(date +%s)-$$"
IMAGE="pcg-hybrid:$TAG"
DEMO="$HOME/.$TAG"
WHEELHOUSE="$(mktemp -d "$HOME/.pcg-hybrid-wheels.XXXXXX")"
chmod 700 "$WHEELHOUSE"
test "$(id -u)" -ne 0 || exit 1
# Unset remote daemon selectors in this disposable shell.
unset DOCKER_HOST DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH
d() { docker --host unix:///var/run/docker.sock "$@"; }

# Dependency acquisition only, requires access to approved registries/index.
# Skip if a compatible approved wheelhouse and local base image already exist.
d pull python:3.12-slim
d run --rm --user "$(id -u):$(id -g)" \
  --mount "type=bind,src=$WHEELHOUSE,dst=/wheelhouse" \
  python:3.12-slim python -m pip download --no-cache-dir --only-binary=:all: \
  --dest /wheelhouse 'setuptools>=77' wheel 'httpx>=0.28,<0.29'

# Pip build is offline; narrow Dockerfile-specific context excludes fixture data.
d build --pull=false --network=none --build-context wheelhouse="$WHEELHOUSE" \
  -f examples/shared_hybrid/Dockerfile -t "$IMAGE" .
```

The image includes the trusted synthetic native app and Compose receiving-mount
preflight reused unchanged. It installs only the shared client extra and runs no coordinator service;
no enrollment provisioner or fixture files are copied into it. The candidate source checkout should remain
unchanged while both image and native package are built and exercised.

## Fresh private bridge and synthetic enrollment

Choose an unused **small RFC1918 IPv4 subnet** and usable gateway, explicitly
approved for this disposable fixture. The sample values below are examples,
not reserved addresses. Inspect existing host routes, Docker networks, and
the authorized environment first to choose non-overlapping addresses. If
the ports are unavailable, pass `--ports ACQUIRE OBSERVE SETTLEMENT` to select
three unused unprivileged ports. Do not loosen security settings or modify
host firewall rules/routes to make this work.

Only after verifying this is an authorized clean isolated fixture with no
other live workload or coordinator against its new domain, run:

```sh
python examples/shared_hybrid/smoke.py --directory "$DEMO" --image "$IMAGE" \
  --subnet 172.29.240.0/28 --gateway 172.29.240.1
```

This is one explicit opt-in fresh-only invocation. It refuses any existing
fixture directory (including partial previous attempts), root or non-Linux
caller, non-private/broadcast/network gateway, host route conflicts, wrong
daemon, and an unexpected bridge/gateway. It creates a uniquely labeled
Docker **internal bridge** with exactly the requested subnet/gateway and
checks that the actual native Linux bridge has that address. No other
host-network changes are made directly; Docker creates/removes its own
bridge fixture. An internal bridge is not a firewall or proof of isolation
from every other host process/routed peer. Independently verify host exposure
and do not route this subnet externally.

The offline enrollment provisioner creates a random fresh domain, distinct
256-bit slot and admin credentials, a two-day synthetic CA/server certificate,
and separate per-receiver copies of credentials, configuration and CA.
Files mode 0600 and directories mode 0700 are owned by the receiving UID.
No credentials are passed in arguments, environment, config JSON or logs.
The CA key is unlinked after signing (not secure erasure). The coordinator
has its own credentials and TLS key, the operator its admin credential,
and each app receives only its own slot credential, trust CA and configuration.
The container's config uses the receiving path `/enrollment`; the native
config uses its actual protected absolute path. The app-specific files are
not links or shared paths between receivers.

Both apps and the operator use the **same exact gateway IP** in their HTTPS
origins (default ports 8743 acquire, 8744 observe, 8745 settlement). The
server certificate has this IP SAN, and the coordinator is bound only to that
address with exact per-listener authorities. The script checks actual native
listening sockets. The [approved hostname profile](../../docs/shared.md#approved-hostname-profile)
is a separate deployment with a container coordinator and native loopback
publications.
It creates/starts the container with `--pull never`, no published ports,
no arbitrary host mounts, read-only root filesystem, dropped capabilities,
no-new-privileges, private cgroup and IPC namespaces, and small temporary
writable storage. It checks runtime config and the receiving container's
entrypoint checks exact enrollment file set, modes, ownership, read-only
mount, and absence of ledger/Docker socket. No operator or coordinator
credential, private CA/server key, peer's token, coordinator JSON or ledger
is mounted into the container.

The script explicitly invokes the offline public
`coordinator bootstrap --config` only after new random enrollment and empty
state verification, before creating any workload. Bootstrap is restricted
to independently authorized clean/new state; it is **not** a recovery path
and does not prove containment. The native foreground serve process uses the
same new config; no automatic bootstrap happens when serve starts.
Read-only status polling checks readiness before submitting anything. The
script then runs both bounded contention rounds, requiring the directional
slot snapshots and verifying successful exits plus final drained status.
An execution or observation failure is a failed smoke, never treated as a
success or automatically retried against uncertain state.

## Cleanup and preserved evidence

Normal completion prints a finite-smoke PASS message. Logs (coordinator,
native app and container app logs for each round), configs, credentials and
the ledger remain in `$DEMO`; protect that directory. Native app logs include
the parent and spawned worker PIDs (numeric values can coincide across PID
namespaces), checksum and normal close. On exit the script only stops
its launched native processes and removes its **own returned Docker container
IDs and network ID**. It does not delete the ledger, fixture, image or
wheelhouse or run broad pruning. If a Docker create times out before the
returned ID is known, the script does not adopt any object; inspect the printed
unique fixture label with the local daemon and review exact object IDs before
manual cleanup.

On failure/interruption any cleanup is best effort, **not** proof of
physical retirement. Preserve the state even if both apps are stopped or
the bridge is removed. If a grant/registration is uncertain, an authorized
operator must establish independently validated containment for the specific
generation and charged work before considering recovery. Never clear state,
re-bootstrap, reset grants automatically, or rerun the failed domain under a
fresh enrollment to evade its budget. A deliberately new synthetic fixture
is not a recovery for an old one.

For a clean smoke, the removed private bridge means the retained config
cannot simply be served on a different address: the same TLS identity and
authorities must match future transport provisioning. This example deliberately
does not provide restart/recovery or migration. Separately verify those
operational procedures in an approved actual deployment.

## Verification scope / hosted Ubuntu smoke

Offline unit/config and certificate checks (not an admission test):

```sh
python -m unittest discover -s examples/shared_hybrid -v
```

A hosted Ubuntu native-Linux runner with local rootful Docker, available
candidate dependency wheels and the prerequisites above can execute the
same build and `smoke.py` commands as an isolated **noncertifying** smoke,
without any external state service. Use a new fixture name and approved
non-overlapping subnet per run, and a job-level deadline (for example five
minutes after dependencies and image build). Inspect the exit code and both
directional contention/drain messages before treating it as a pass. Do not
upload fixture files containing credentials or ledger data to CI artifacts.
The local development machine's macOS/Docker Desktop environment cannot
demonstrate native Linux coordinator networking or storage; no live hybrid
PASS or reference certification is asserted by the offline tests.
