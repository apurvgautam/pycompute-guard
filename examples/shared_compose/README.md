# Two applications on an internal Compose bridge

This is a **synthetic Linux-container example**, not a deployment certificate.
The coordinator enforces an operator-chosen global permit budget `G=1` across
two different projects, each capped at 1. Each independent app has
`GuardConfig(max_workers=1, max_queue=1)` (local `S=1, Q=1`), one authorized
slot and one coordinator lane. Each app submits two finite CPU jobs sequentially;
the apps run concurrently. A positive queue deadline includes remote queuing;
a remote preclaim also occupies local queue capacity until a grant. A lost
coordinator does not switch the app to standalone admission.

These are permit/queue limits, not CPU quotas, host CPU detection, proof of
container isolation, or a guarantee about arbitrary unmanaged processes.
Only the configured guard work participates. Do not scale either app or the
coordinator, share this enrollment with another Compose project, attach other
workloads to this network, or replace provisioned files while in use.

## Prerequisites and image

Use a non-root caller on a trusted Docker host, Docker Compose with BuildKit,
Python 3.11+ and an OpenSSL CLI on the provisioning machine, and a trusted
Linux container image `python:3.12-slim`. Keep the fixture and wheelhouse outside
the checkout. The fixture server and clients require actual Linux semantics; a
Docker Desktop Linux VM can exercise the example but does not certify native
Linux storage or networking. For a real deployment, independently validate
storage, containment, mounts and ownership, network isolation and host
capacity; reserve at least 256 MiB exclusively for coordinator state.

From the repository root, in one shell, choose unique names and create a new
wheelhouse (or substitute an already approved wheelhouse of compatible Linux
wheels):

```sh
export PCG_EXAMPLE_UID="$(id -u)" PCG_EXAMPLE_GID="$(id -g)"
test "$PCG_EXAMPLE_UID" -ne 0 || exit 1
export COMPOSE_PROJECT_NAME="pcg-example-$(date +%s)-$$"
export PCG_EXAMPLE_IMAGE="pcg-example:$COMPOSE_PROJECT_NAME"
export PCG_EXAMPLE_DIR="$HOME/.$COMPOSE_PROJECT_NAME"
WHEELHOUSE="$(mktemp -d "$HOME/.pcg-example-wheels.XXXXXX")"
chmod 700 "$WHEELHOUSE"

# Dependency acquisition only (requires network and a trusted package index).
# Skip this if an approved wheelhouse has already been supplied.
docker run --rm --user "$PCG_EXAMPLE_UID:$PCG_EXAMPLE_GID" \
  --mount "type=bind,src=$WHEELHOUSE,dst=/wheelhouse" \
  python:3.12-slim python -m pip download --no-cache-dir --only-binary=:all: \
  --dest /wheelhouse 'setuptools>=77' wheel 'httpx>=0.28,<0.29' 'h11>=0.16,<0.17'

# Build using local dependency wheels. No enrollment files are in the build context.
docker build --pull=false --network=none --build-context wheelhouse="$WHEELHOUSE" \
  -f examples/shared_compose/Dockerfile -t "$PCG_EXAMPLE_IMAGE" .
```

The image is intentionally local (no Compose push/pull step); review the base
image and dependencies separately for use beyond this example.

## Fresh offline enrollment and explicit bootstrap

Choose an unused private IPv4 `/28` subnet for the disposable project. The
example below uses `172.30.240.0/28` and gives the coordinator `172.30.240.2`.
Inspect existing networks and host routes before choosing the subnet.

```sh
export PCG_EXAMPLE_SUBNET="172.30.240.0/28"
python3 examples/shared_compose/provision.py "$PCG_EXAMPLE_DIR" --subnet "$PCG_EXAMPLE_SUBNET"
pcg() { docker compose -f examples/shared_compose/compose.yaml -f "$PCG_EXAMPLE_DIR/network.json" "$@"; }
pcg config --quiet
```

The provisioner requires a **new** absolute canonical directory under a
caller-owned parent not writable by group/other; it refuses any existing
directory, including an incomplete previous attempt. It creates a fresh random
domain ID, three different 256-bit bearer tokens, a seven-day synthetic CA, and
a server leaf with the coordinator's IPv4 address as an IP SAN. It also writes
per-receiver copies of the files and a project-local Compose network override.
Use both Compose files for every command so the bridge and coordinator address
match the provisioned TLS identity.
It neither opens a listener nor initializes state. It does not print credentials.
The CA signing key is not mounted and is unlinked after signing (not a promise of
secure erasure). Never reuse this disposable CA or credentials for another domain.

Every container runs with the non-root caller's numeric UID/GID, independent
PID and mount namespaces, a read-only root filesystem, dropped capabilities
and a small temporary writable filesystem. This example deliberately uses the
same **numeric** non-root UID across services so bind mounts can preserve the
provisioning caller's ownership; access separation is from the separate
mounts/namespaces, not different host UIDs. The coordinator receives both slot
tokens, its admin token, TLS cert/key and its config; the apps each see just
their own slot token, CA copy and shared config. Only the separate operator
container receives the admin credential and its CA copy for diagnostics. No
app sees the ledger, a peer's secrets, the admin credential or the TLS private
key. No service publishes ports or mounts the Docker socket. Network access
is restricted to a project-local internal bridge; the bootstrap service has
no network.

Inspect the runtime settings, verify the intended project/host/UID and
mount mappings (the Docker host/mount owners are trusted), and verify the
fresh domain is exclusively contained and has no live work or other
coordinator. Do not proceed if any check fails:

```sh
pcg config
pcg run --rm --no-deps bootstrap python -c \
  'import os; from pathlib import Path; print("effective UID:", os.geteuid()); assert not list(Path("/ledger").iterdir())'
```

Each invocation's entrypoint checks the effective UID, exact file sets,
ownership, modes, regular-file types, and actual read-only/read-write mount
flags before starting the command. Do **not** loosen ownership or modes to
work around a bind-mount mismatch; use the intended Linux UID and a suitable
host filesystem. This preflight supplements, not replaces, the package's
protected-file and ledger checks.

When the operator has independently verified clean exclusive containment:

```sh
pcg run --rm --no-deps bootstrap
pcg up -d coordinator
pcg run --rm --no-deps operator
```

The first command invokes the public `coordinator bootstrap --config` CLI and
must only be run for genuinely new/approved empty state. It is not a reset.
Repeated bootstrap refuses existing state. The coordinator uses the existing
`/ledger` bind mount and never bootstraps on startup. Start no apps until the
operator status succeeds with `readiness: READY`, the expected domain ID,
`global_limit: 1`, and zero active/queued/uncertain counts. If startup is still
in progress, retry the read-only status; otherwise investigate the failure
before admitting work.

## Run both applications and observe

```sh
pcg up -d --no-deps app-a app-b
pcg run --rm --no-deps operator                 # status, repeat while jobs run
pcg run --rm --no-deps operator python /example/observe.py projects
pcg ps -a
pcg logs app-a app-b
```

The operator wrapper calls the public `coordinator status` and `projects` CLI
commands with an explicit domain, observe origin, CA and protected credential
file. The HTTPS clients verify the CA and the peer's IP SAN at the provisioned
address. With the subnet above, the origins are `https://172.30.240.2:8743`,
`https://172.30.240.2:8744`, and `https://172.30.240.2:8745` for distinct
acquire, observe and settlement listeners. There's no insecure TLS fallback, host
port mapping, passing tokens in arguments/environment, or application admin
access. The server binds IPv4 wildcard **inside** this internal network only.

Expected: at contention, snapshots may report `active=1, queued=1`
(timing-dependent; snapshots are not a continuous proof). `active` should not
exceed `G=1`. Both apps should exit 0 and each log two results with worker
PIDs different from its parent PID (container PID values can coincide across
namespaces). Wait for both apps to exit and confirm `active=queued=uncertain=0`
with another operator status before stopping the coordinator. A failed or
interrupted app is not success; investigate instead of automatically fencing,
recovering, recreating the ledger or trying a new domain.

For UID/network and mount verification from the Docker host:

```sh
docker network inspect "${COMPOSE_PROJECT_NAME}_budget" --format '{{.Internal}} {{.Driver}}'
for s in coordinator app-a app-b; do
  docker inspect "$(pcg ps -aq "$s")" \
    --format '{{.Config.User}} {{.HostConfig.ReadonlyRootfs}} {{.HostConfig.CapDrop}} {{.HostConfig.PortBindings}} {{range .Mounts}}{{.Destination}}:{{.RW}} {{end}}'
done
```

Expect `true bridge`, the chosen nonzero UID:GID, read-only root filesystem,
all capabilities dropped, no port bindings, and read-only `/enrollment`
everywhere; only the coordinator has the writable persistent `/ledger`.

## Stop and preserve state

After successful app exits and verified drained status:

```sh
pcg stop coordinator
# Optional: verify persisted state can be reopened without bootstrap.
pcg up -d --no-deps coordinator
pcg run --rm --no-deps operator
pcg down
```

These commands are scoped to the uniquely named project and leave the fixture
directory intact. If the jobs were interrupted, stopping/removing containers
does **not** by itself prove retirement of grants. Preserve the durable ledger
and follow the externally verified recovery procedure; do not delete state to
clear charges. For a genuinely disposable, fully stopped and independently
verified clean fixture, review the exact generated path and manually remove only
that fixture directory, the separate wheelhouse and uniquely tagged fixture
image if no longer needed. No broad Docker pruning or deletion is needed.

## Optional Docker CPU and memory limits

This walkthrough targets one native Linux x86-64 host with a local rootful
Docker Engine, Compose, cgroup v2 and the CPython 3.12 example image. Use the
operator's existing access to the local Docker socket. The containers have no
Docker socket and their cgroup mounts are read-only. A Docker Desktop run
reports observations inside its Linux guest and cannot validate the native host
scope.

The optional file sets **one CPU of bandwidth** and a **384 MiB memory ceiling**
on each app and the coordinator. CPU bandwidth is time across eligible CPUs.
The worker's affinity can include several CPUs. The Compose settings do not
change the one-worker app budget or the shared **`G=1`** grant budget. Each
memory ceiling applies to the entire container, including the Guard parent,
spawn overhead and worker. Record the Docker and Compose versions, kernel,
base and fixture image IDs, and fixture dependency versions for each verification.
[Compose service settings](https://docs.docker.com/reference/compose-file/services/)
· [Docker resource constraints](https://docs.docker.com/engine/containers/resource_constraints/)

Start with a fresh, separately named fixture and the image and numeric-IP
provisioning steps above. Select the limits file explicitly for the bounded
project. Use the resulting command for every launch, status and cleanup.

```sh
pcg_limited() { pcg -f examples/shared_compose/compose.limits.yaml "$@"; }
pcg --profile '*' config
pcg_limited --profile '*' config
pcg_limited run --rm --no-deps bootstrap
pcg_limited up -d --no-deps coordinator
pcg_limited run --rm --no-deps operator
```

Confirm the coordinator reports READY in the new domain with `G=1` and zero
active, queued and uncertain grants. Use the existing runtime identity, mount
and network checks. The default rendering has no resource settings. The
bounded rendering adds the CPU, memory and private cgroup namespace settings
to the two apps and coordinator.

The readback command runs one synthetic CPU job per app and holds each worker
at a checkpoint for up to 90 seconds. Launch app A and wait for its logs to
report that the worker is ready for readback.

```sh
a="$COMPOSE_PROJECT_NAME-readback-a"
b="$COMPOSE_PROJECT_NAME-readback-b"
pcg_limited run -d --no-deps --name "$a" app-a python /example/read_limits.py work
docker logs "$a"
python3 examples/shared_compose/read_limits.py check "$a"
```

The operator's `check` command compares the Engine settings with independent
kernel reads from the live worker's PID namespace and the package probe that ran
inside that worker. It checks the worker's PID, parent, start time and cgroup
membership, then reads `cpu.max`, `memory.max`, affinity and the effective cpuset.
On the native host it also maps the worker to its host PID and walks the
host-visible controller ancestry. The output lists tighter ancestor limits
where readable and identifies unavailable ancestor controls. Required live
worker evidence must agree for the command to succeed. The package may report
a finite quota ratio as a diagnostic on a kernel for which its CPU quota
applicability check is incomplete. Preserve that distinction in the readback.
[Linux cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)

After app A's readback succeeds, start app B while app A remains held. Repeat
operator status until you observe one active and one queued grant, then release A.

```sh
pcg_limited run -d --no-deps --name "$b" app-b python /example/read_limits.py work
pcg_limited run --rm --no-deps operator
docker exec "$a" touch /tmp/pcg-limit-readback/release
test "$(docker wait "$a")" = 0
docker logs "$b"
```

After app B logs that its worker is ready, check and release it.

```sh
python3 examples/shared_compose/read_limits.py check "$b" &&
  docker exec "$b" touch /tmp/pcg-limit-readback/release
test "$(docker wait "$b")" = 0
docker logs "$a"
docker logs "$b"
pcg_limited run --rm --no-deps operator
```

Confirm both jobs logged worker checksums and the authenticated status has zero
active, queued and uncertain grants. Remove these two exited app containers with
`docker rm "$a" "$b"`, then run `pcg_limited stop coordinator` and
`pcg_limited down --remove-orphans`. Preserve the ledger if either job or
observation fails and follow the fixture ownership and cleanup steps above.

## Example smoke scope

An earlier Compose configuration with a DNS origin was exercised on Docker Desktop's Linux ARM64 VM, using a locally
available Python image and offline dependency wheelhouse. The observed
synthetic run completed both app containers (two worker results each),
reported `G=1` with `active=1, queued=1` during competition, drained to
zero active/queued/uncertain, and verified the internal bridge and non-root
read-only enrollment mounts. This is a finite Compose smoke, not a native
Linux x86 reference run, performance result, Docker Desktop storage durability
certification, hybrid deployment test, or proof of failure recovery.
The release walkthrough uses the numeric IP configuration above. Hostname
origins are limited to the [separate mixed Docker/NSS profile](../../docs/shared.md#approved-hostname-profile).
