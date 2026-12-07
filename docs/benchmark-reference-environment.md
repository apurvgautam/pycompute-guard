# P1-07 reference-environment preflight (local evidence only)

The [validation roadmap](design/06-validation-roadmap.md#benchmark-reference-environments) fixes the reference requirements; the [resource design](design/02-resources.md) distinguishes visible ceilings, actual effective limits and worker-launch context. This is an independent **read-only snapshot tool** supporting setup investigation, not a replacement for resource certification, an isolation mechanism, a benchmark gate, or a declaration that P1-07/P1-G is complete.

## Operator provisioning criteria

Provision and independently audit a dedicated, otherwise idle Linux **x86-64** host or VM with **at least 8 logical CPUs and 16 GiB OS-visible RAM**. Document the real host/guest relationship, physical topology and SMT, online CPUs, idle/exclusive ownership, governor and frequency policy, kernel and OS, swap policy, background processes, and toolchain/container runtime versions. Frequency, throttling, workload and background resource observations at one instant do not establish stable conditions throughout a run.

Assign the same application-side resources for all compared modes. The following are the approved single-app settings, not general defaults:

| Lane | App effective logical CPU set | App hierarchical CPU quota equivalents | App hierarchical memory hard limit | S/Q |
| --- | ---: | ---: | ---: | ---: |
| Primary | 4 | 4 | 4 GiB | 3/6 |
| Constrained | 2 | 2 | 2 GiB | 1/2 |
| Separate fractional experiment | operator records and validates placement | 1.5 | operator records and validates memory | approved integer slot policy (or independently validated override) |

For example, an operator may choose app logical IDs `0-3` and generator IDs `4-7` on an appropriate topology in the primary lane; or app `0-1` and generator `4-7` in the constrained lane. **These are examples, not portable CPU IDs or sufficient physical isolation**: check physical-core/SMT sibling placement, sibling quotas, other tenants and the actual online IDs. Do not oversize a pool if the launch context cannot support the required slots. Explicitly record the fractional experiment's other resources; it is not a sixth workload profile or an approved calibrator envelope.

### Native deployment

Before invoking either calibration or the HTTP harness, an authorized host operator must provision separate disjoint resources, e.g. dedicated native cgroup v2 scopes. Use the common app scope for the server and **all** worker/tracker descendants. The intended primary controls are a four-CPU effective cpuset, `cpu.max = 400000 100000` (or an exactly equivalent ratio) and `memory.max = 4294967296`; constrained: two CPUs, `200000 100000` and `2147483648`; fractional quota example: `150000 100000`. Ensure applicable ancestors do not impose lower or shared competing caps. Configure single-threaded numeric libraries, ensure no detached work, use one server process and the agreed spawn context. Reserve generator capacity outside the application envelope, either separate dedicated logical/physical cores or a separate dedicated machine (remote evidence orchestration is not implemented here). Actual per-thread affinity, effective cpuset, common parent limits and actual descendants must correspond to these assignments.

The preflight does not create scopes, write controller files, change any process affinity, invoke privileged commands or provision a dedicated machine. An operator must arrange these resources using approved local deployment procedures before collecting evidence; a `taskset` mask alone is not a quota or a memory limit. Record sanitized controller level information and an independently checked ancestry map; do not publish raw paths that reveal host or tenant identifiers.

### Compose deployment

On a dedicated Linux x86-64 host/VM, use independently provisioned app and generator scopes/containers. Record the immutable image/dependency pins, Compose and Engine/runtime versions, cgroup v2 mode, CPU/SMT placement and host-side hierarchy. For example, a **partial resource configuration** in operator-provisioned Compose services applying the primary lane on the example topology above is:

```yaml
services:
  app:
    cpuset: "0-3"
    cpus: 4.0
    mem_limit: 4g
  generator:
    cpuset: "4-7"
```

For constrained use the corresponding two-CPU app cpuset, `cpus: 2.0` and `mem_limit: 2g`; for the distinct fractional experiment use `cpus: 1.5` and record the separately chosen app placement and memory. The snippet is not a complete runnable Compose file: image/build, hardened deployment configuration, network, transport, generator capacity/envelope, common ancestry, verified worker context and sole ownership are operator responsibilities. Validate the effective controls on the host and inside each container; configuration intent is not the same as actual controls. Do not expose the Docker socket to app/generator containers. Docker Desktop Linux guest resource observations do not establish the underlying host's hardware or isolation, and arm64 does not satisfy the x86-64 gate.

A container-visible `/` may actually be a nested controller namespace root, hiding a tighter parent. The module never infers full ancestry from `/`, `max`, or a visible mount. For separate container namespaces it deliberately cannot resolve a role's cgroup using another namespace's paths. Capture paired observations in correctly scoped namespaces and independently reconcile host-side evidence; don't merge them into a fabricated single-host pass. Native and Compose results remain separate. The current runner starts its server as a local subprocess, inherits that runner's affinity/resources, and uses local process-group cleanup; `start_new_session=True` is process-group isolation, **not** CPU, cgroup or memory isolation. Selecting `--deployment compose` for calibration or HTTP inputs is not Compose deployment. A real separately provisioned server/generator orchestration, explicit PID and launch-context binding, independently audited worker membership/affinity at startup and replacement, verified runtime/transport controls, and integration into the reference matrix are still needed. Do not run a reference comparison using this snapshot as authorization to bypass any of those requirements.

## Collect local evidence

From a checkout with benchmark dependencies installed, for explicitly known, already provisioned **local** process IDs visible to the observer:

```sh
python -m benchmarks.reference_env \
  --deployment native --envelope primary \
  --app-pid "$APP_PID" --generator-pid "$GENERATOR_PID" \
  --output evidence/native-preflight-001
```

Use `--deployment compose` for Compose-labeled observations; the tool does not verify the label. Supported envelope choices are `primary`, `constrained` and `fractional`. Omit missing PIDs for host-only evidence; absent roles are explicitly unknown. The tool performs no network contacts, service discovery, container runtime calls or arbitrary process enumeration besides counting visible PIDs. The only explicit process targets are the two local operator-supplied role PIDs. It cannot collect remote peers or prove that role labels identify actual benchmark processes. It reads `/proc` and `/sys` on Linux, and basic OS-visible host information on other platforms if accessible (`psutil` if installed; fixed read-only macOS hardware queries). On non-Linux, PID-specific observations are unsupported.

A new directory contains `preflight.json` and `sha256.json` (SHA-256 of `preflight.json`). Existing outputs are rejected, not overwritten. The **exit status is 1 / BLOCKED even when local observations match**; status 2 denotes invalid invocation or evidence creation failure. A blocked artifact is intentional evidence, not a successful reference run. The report also records the collector source SHA-256 for candidate binding. Hashes protect accidental artifact corruption, not authenticity, host identity or provenance. Retain artifacts with the exact independently verified candidate, deployment, calibration and matrix evidence, not as a standalone certificate.

### Evidence interpretation and safety

- The host section contains OS-visible kernel, architecture, RAM, swap, model/topology, CPU frequency/governor as available and visible PID count; a container may see guest/host-wide information not assigned to its own budget. Missing fields are `null`.
- Explicit role snapshots read each visible existing thread's permitted CPU IDs and membership, check PID identity/start time, process root and namespace stability, and report unions/counts (not raw membership paths). Seeing disjoint union sets is a local point-in-time observation; it is not proof of exclusive cores, stable affinity, descendant isolation or SMT non-contention. PID role identity is operator-supplied. Supplied IDs and successfully observed process IDs are kept separate: two distinct supplied numbers alone do not establish two distinct observed processes. PID reuse/change or unstable thread membership/affinity during collection invalidates that snapshot. These reads are sequential, not an atomic cross-process snapshot.
- For a stable common mount/cgroup/PID namespace and process root, the tool maps a pure v2 membership to one unambiguous cgroup2 mount view and verifies PID membership at the leaf. It walks at most 64 levels, recording controller values by depth; it does not publish paths, mount options, names, raw exceptions, full environment variables or host identifiers. `finite`, `unlimited`, `invalid`, `unavailable` and `unverified` are different observations. For `cpu.max`, both finite and unlimited settings require period 1000–1,000,000 µs, finite amounts require at least 1000 µs and an established applicable finite maximum. The preflight recognizes only the narrow 64-bit upstream 5.15/6.12 release cases and their 17,592,186,044,415 µs maximum from [resource design §4](design/02-resources.md#4-linux-cpu-and-memory-probes); vendor-suffixed or other versions do not establish those bounds. It keeps only validated raw numeric settings for unverified maxima, without deriving a ratio or marking a quota requirement matched. For verified finite settings the minimum exact rational **configured quota ratio** reports a controller observation, not an applicable CPU bandwidth upper bound. The corresponding observation check is unknown with any invalid/unverified/unavailable visible quota file or unsupported topology, even if a valid setting exists at another level. The preflight does not verify role/worker fair scheduling class or sched_ext applicability. Memory minima are visible upper bounds only where the observed domain topology supports the comparison, not discovered actual ceilings. An absent terminal type file at a namespace root is distinct from malformed or unreadable type data, and does not establish global ancestry. In threaded/unknown topology memory-domain comparisons are withheld. v1/hybrid and namespace-relative parent traversal are deliberately unsupported here, not unlimited. Missing limits are never treated as unbounded. Throttle counters and usage are cumulative point observations; no saturation or utilization conclusions follow from one sample.
- The optional safe library report is a **preflight caller** configuration preview (`S=3/Q=6` primary, `S=1/Q=2` otherwise) of CPU, memory, budget and verification fields, not a product report for the supplied PID or proof of actual launch/worker equivalence. In the operators' respective launch scopes, independently run `pycompute-guard inspect --json --max-workers 3 --max-queue 6 --queue-timeout 1 --response-timeout 3` (substitute 1/2 constrained) and retain actual runtime diagnostics and worker-launch verification. Do not treat even a successful inspect as worker-placement proof.
- Observation checks label `observed-match`, `observed-mismatch` or `unknown` only for the explicitly named observed fields. Unknown is not pass. Visible matches do not close any outstanding requirement. In particular, no observation certifies complete ancestry, exact effective capacity, deployment/runtime provenance, process-tree ownership, stable frequency/topology, reservation/exclusivity, generator health or calibration/matrix completeness.

The design also requires actual run-specific generator capacity/arrival-accuracy checks, no client retries, network/loopback and transport disclosure, consistent numeric-library thread settings and measurements for throttling/CPU/memory/PIDs throughout each trial. Those facts (and separate-machine synchronization) are not established by this tool. Collecting preflight snapshots cannot close the reference performance or release gates.
