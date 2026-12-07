# Real-resource certification — P1-02 / F-030 (partial)

**Evidence date:** 2026-12-07 UTC. **Runtime source revision:**
`7c903ca37eebb7bd6e5006247fbf52824c932359` (unchanged core).
This is opt-in live test tooling and an implementation evidence record, **not
a complete P1-02/F-030 certification or release approval**. It supplements
rather than replaces [the resource design and acceptance matrix](design/02-resources.md)
and deterministic parser/configuration tests.

## Reproduce the unprivileged Docker cases

Run on an otherwise provisioned Linux Docker daemon (a Docker Desktop guest
also works for exploratory evidence). Use a trusted, already-local
standard-GIL CPython 3.11–3.14 image of the daemon's **native** architecture.
Choose two available logical CPU IDs; do not assume their numbering starts
at zero. The harness needs host-side Docker CLI access, but the candidate
and its workers do not.

```sh
docker info --format '{{.Architecture}} {{.KernelVersion}} {{.CgroupVersion}} {{.DefaultRuntime}}'
docker image inspect python:3.12-slim --format '{{.Id}} {{.Architecture}}'
python3 tests/resource_certification/run_docker.py \
  --image python:3.12-slim --cpuset 0,1 --controller-version v2 \
  --output /tmp/pcg-resource-new-v2.json
```

Substitute actual CPU IDs, local image, v1/v2 controller version and a
**new** output filename for each execution. The runner pins the immutable
local image ID after inspection, never pulls images, and refuses a
non-native-image architecture or wrong daemon cgroup version.

| Case | CPU quota / period (µs) | Requested placement | Hard memory limit |
| --- | ---: | --- | ---: |
| fractional | 150000 / 100000 = 1.5 | two CPU IDs | 536870912 bytes (512 MiB) |
| sub_one | 50000 / 100000 = 0.5 | two CPU IDs | 402653184 bytes (384 MiB) |
| no_quota | unlimited sentinel / 100000 | two CPU IDs | 671088640 bytes (640 MiB) |

Each container is isolated, sequential, uniquely named, labeled, non-root
(UID/GID 65534), no network, all capabilities dropped, no-new-privileges,
read-only root filesystem, bounded temporary filesystem and PID limit.
Only the candidate `src` and the probe script are mounted read-only.
There is no Docker socket, daemon environment, Docker executable,
privileged mode, host cgroup mount, or cgroup/affinity mutation by the
probe. The runner does not change daemon settings, existing containers,
host limits or host cgroups; it provisions only its own disposable
containers and cleans them up even after test failure. Docker API calls
have timeouts, each case has a 90-second start/attach deadline, and
cleanup is label-checked against the exact generated name. SIGINT/SIGTERM
interrupt the runner; SIGKILL, a host crash or a non-responsive daemon
can defeat cleanup. If cleanup cannot be confirmed it stops, marks the
result failed, and starts no more cases. In that situation an operator can
inspect the specifically labeled containers with:

```sh
docker ps -a --filter label=org.pycompute-guard.resource-certification=true
```

Manually remove only the confirmed container from the interrupted run,
not all containers with that label indiscriminately.

### Independent checks and interpretation

The probe determines task affinity via the kernel API and corroborates it
with `/proc/thread-self/status`; parses controller membership and mount
metadata independently of the package; reads actual visible leaf and
ancestor controller files for CPU, cpuset and memory; checks the requested
values against those files; and computes exact rational visible quotas
and byte ceilings. It reads actual scheduling policy and available
sched_ext indicators. It compares this independent readback against
inspection and pre-user-task startup diagnostics, including raw
controller observations, accepted effective bounds, incomplete labels,
and the one-worker/two-waiting fallback. It tests above-affinity manual
override rejection and, where applicable, the difference between an
independently verified quota bound and an unverified diagnostic-only
setting.

After startup, it checks the initial worker-probe count before calling
any user callable. It checks all extant application task contexts against
the initial task context (thus covering the actual control lane without
assuming the calling task creates workers), invokes a real spawned worker
to return its own kernel observations and compares affiliation, affinity,
mount/namespace view and scheduling with the launcher. After closing the
guard it checks the sampled worker process has exited and that there are
no new active multiprocessing pool children. This does not assert that
the separate multiprocessing resource tracker has already exited, or
that dynamic context changes after the test are impossible.

The output contains selected controller raw values and visible depth,
runtime/architecture, source revision and content hashes, container
security settings, public diagnostics, check results and cleanup
confirmation. Private membership/mount paths, namespace identifiers and
PIDs are used only in memory for equality checks and are not serialized.
The runner also records source/harness digests before and after the
cases; it does not need to build or install a wheel for these source
checks. No arbitrary Docker inspect response, environment dump or raw
exception messages are retained. Test the final wheel separately.

- Exit **0**: all checks in this three-case matrix passed, **not** a
  complete platform/matrix certification.
- Exit **1**: at least one case failed (including unconfirmed cleanup or
  deadline expiry after container creation).
- Exit **2**: blocked (e.g. unavailable controller/runtime, incomplete
  independent kernel readback, or insufficient finite-quota applicability
  evidence). Not a green test or a skipped success.

For finite quotas, a raw ratio alone is insufficient to certify it as an
applicable worker upper bound. The design establishes a finite quota
maximum only for specific 64-bit upstream kernel releases and requires a
credible fair-class scheduling snapshot; a vendor-suffixed kernel or
missing sched_ext evidence does not establish either independently.
The harness expects finite quota applicability to remain unverified in
that case and records a blocked check even when all conservative
fallback checks pass. The probe does not assert globally visible
ancestry even if the membership and mount root look like `/`.

## Actual local results

Files are checkout-only raw evidence:

- [Docker Desktop aarch64, v2, CPython 3.12.15](../tests/resource_certification/evidence/docker-desktop-aarch64-v2-cpython312.json)
- [v1 preflight — blocked](../tests/resource_certification/evidence/docker-desktop-v1-preflight.json)

Daemon: Docker Desktop, Docker Server 29.4.3, runc, cgroupfs driver,
Linux `6.12.76-linuxkit`, aarch64, 10 guest logical CPUs,
8321712128 guest memory bytes. Native Linux image ID:
`sha256:dddfd7e07f9d15aeeca61529320492139d21cac7f0070c00609243e51e4e0016`;
CPython 3.12.15. All three actual controller versions were v2 with
domain leaf at visible depth 0. All cases used affinity and effective
cpuset `0-1`.

| Case | Actual `cpu.max` | Actual `memory.max` bytes | Candidate effective CPU / accepted quota | Checks / verdict |
| --- | --- | ---: | --- | --- |
| fractional | `150000 100000` | 536870912 | 2.0 / unknown; raw 1.5 observed | 55 pass, 1 blocked |
| sub_one | `50000 100000` | 402653184 | 2.0 / unknown; raw 0.5 observed | 55 pass, 1 blocked |
| no_quota | `max 100000` | 671088640 | 2.0 / no applicable finite cap observed | 54 pass |

The first two are blocked for **finite quota applicability**:
`6.12.76-linuxkit` is not an independently verified finite quota maximum
mapping, and scheduling policy 0 alone did not establish fair-class
applicability because both task ext.enabled and global sched_ext state
were unavailable. The accepted CPU ceiling of 2.0 is a placement bound
only, not a measured 2-CPU sustained capacity. The candidate appropriately
keeps the raw values as diagnostic observations of unknown applicability
and chooses one running slot / two waiting slots. The no-quota sentinel
is an explicit visible local observation, not proof that hidden
ancestors are unlimited. All three memory limits and effective byte
ceilings matched independent readback exactly; memory and CPU
completeness remained false.

Initial worker check count was 1, launcher verification `verified`,
worker verification `partial`, scheduling applicability `unknown`.
The actual worker and app task context equality, kernel observations,
manual-bound checks, close/child retirement, and container cleanup all
passed. No labeled test containers remained. No detection defect was
observed by these cases. The overall local matrix is **BLOCKED**
(exit 2); this evidence supports the conservative single-worker
fallback in this environment, not positive fair-class or ancestry
completeness, and not a support claim for Linux arm64.

A separate native macOS read-only smoke used Darwin 25.5.0 arm64,
CPython 3.14.6 at the same source revision:

```sh
sysctl -n hw.logicalcpu hw.memsize
PYTHONPATH=src python3 -c 'from pycompute_guard import inspect_resources; r=inspect_resources(); print(r.cpu); print(r.memory); print(r.budget)'
PYTHONPATH=src python3 examples/standalone.py
```

OS API readback and candidate matched: 10 logical CPUs, 17179869184 bytes,
enforcement incomplete, one worker / two queue slots; standalone result
333383335000 and 332833500, exit 0. This is a native fallback/example
smoke on one Python minor only, not a substitute for the native matrix.

## Remaining live matrix and provisioning

| Acceptance environment/check | Status after this run |
| --- | --- |
| Native Linux x86-64 v2, each Python minor | BLOCKED; no native x86-64 Linux runner available locally |
| Docker Linux x86-64 v2 and v1, each required case | BLOCKED; daemon architecture aarch64; emulation does not count |
| Real v1/hybrid controller split, separate per-thread launcher memberships | BLOCKED; local daemon cgroup v2, v1 preflight rejected the mismatch without launching a container |
| Visible/hidden capped parent (CPU and memory), v2 threaded domain, non-leader launch | BLOCKED; no externally provisioned isolated hierarchy available; default Docker leaf-only view is not inherited-parent certification |
| Positive fair-class and fully visible ancestry | BLOCKED; current readback only qualifies visible settings; current code intentionally leaves global completeness false |
| macOS arm64 and Windows x86-64 native | Existing CI and deterministic tests are separate evidence; local macOS 3.14 fallback smoke only; Windows not available here |

To progress the remaining Linux work, have an operator provide a dedicated
native x86-64 VM/runner (not a shared production host), real v2 and real
v1/hybrid installations with the CPU/cpuset/memory controllers exposed
read-only to the unprivileged test process, and a source-verified finite
quota maximum for the tested kernel family. The environment must also
expose credible sched_ext task/global evidence or have independently
verified lack of such support. Record actual source provenance, kernel,
architecture and interpreter per run. Do not change an existing
daemon's/controller boot mode or production hierarchy merely to turn a
blocked check green. On those runtimes rerun the Docker command above
with the appropriate native image/Python minor and controller version.

For native/parent-limit and hybrid tests, the operator must provision an
isolated cgroup hierarchy with an independently recorded tighter parent
CPU quota and memory limit, a looser leaf, and separately visible and
hidden-parent views. Run the same independent `probe.py` from the
externally placed normal-domain non-root task, passing the **leaf**
requested quota/memory and placement; omit `--controller-version` for
mixed v1/v2 controller membership. For example on a provisioned
Linux test machine with GNU timeout/util-linux and no Docker socket:

```sh
# Example inputs only: the operator must have already provisioned this leaf.
PYTHONPATH=src timeout 90s setpriv --no-new-privs \
  python3 tests/resource_certification/probe.py \
  --cpuset 0,1 --quota 150000 --period 100000 --memory 536870912
```

The independent reader compares visible parent minima when available.
Ambiguous mappings, missing controller/files, non-normal v2 topology or
an uncertain v1 accounting hierarchy block this normal-domain probe.
It does not itself create parent cgroups, set affinity, migrate threads,
enable controllers or arrange privileged namespace views, and cannot
verify the separate real v1 non-leader and v2 threaded-domain acceptance
fixtures. Those require dedicated operator-provisioned fixtures observing
the actual launcher and child from the constrained task, not synthetic
membership substitutions.

On each native/macOS/Windows supported Python minor use the project
development install and regression suite:

```sh
python -m pip install ".[dev]"
python -m pytest -ra tests/unit/test_resources.py tests/unit/test_config.py tests/integration/test_spawn_engine.py
```

Compare host-only observations to native OS readings (macOS
`sysctl hw.logicalcpu hw.memsize`; Windows physical-memory and
processor/affinity APIs in a separately constrained native test process).
Report both restrictions and unknown enforcement, run real worker
lifecycle/clean-wheel checks, and record architecture and version.
Access to the missing environments and independent review are still
required; a narrower support scope or fallback claim must be explicitly
approved rather than inferred from these partial results.
