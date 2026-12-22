# Changelog

All notable changes are recorded here. Distributions are available from
[GitHub Releases](https://github.com/apurvgautam/pycompute-guard/releases).
PyPI publication is deferred.

## 0.7.0 — 2026-12-22

[GitHub release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.7.0).

- Added an opt-in [Docker Compose CPU and memory limits walkthrough](examples/shared_compose/README.md#optional-docker-cpu-and-memory-limits)
  for the existing private example. The source distribution includes the
  Compose override and operator readback tool. The override selects one CPU
  of bandwidth and a 384 MiB memory ceiling for each app and the coordinator.
  Each app uses one worker, and the coordinator uses an explicit shared grant
  budget of one.

The verified example scope is one native Linux x86-64 host with local rootful
Docker Engine, Compose, cgroup v2 and the CPython 3.12 example image. The native
verification observed Engine and live worker kernel controls, retained grants
during caller cancellation and an occupied coordinator restart, recovery and
cleanup. The package's finite CPU quota observation remains diagnostic when
quota applicability is unknown. Existing standalone, Django ASGI, Flask WSGI
and Linux shared admission scopes carry forward.

## 0.6.0 — 2026-12-21

[GitHub release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.6.0).

- Added a [standalone Flask WSGI example](examples/flask_wsgi/README.md) for
  direct HTTP on IPv4 loopback with Flask 3.1.3 and Waitress 3.0.2. Its launcher
  runs one application process with four request threads, one standalone Guard,
  one spawned compute worker, and one waiting slot. The source distribution
  includes the example and its pinned requirements.

The Flask example was verified on standard-GIL CPython 3.11–3.14 on Linux
x86-64, macOS ARM64, and Windows x86-64. The Windows shutdown verification
scope covers a process-local interrupt or explicit shutdown. The release
carries forward standalone usage, the Django ASGI example, and Linux shared
admission within their existing functional scopes.

## 0.5.0 — 2026-12-19

[GitHub release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.5.0).

- Added a [Django ASGI example](examples/django_asgi/README.md) for standalone
  HTTP with Django 5.2 and one Uvicorn worker. The example covers Guard
  startup, shutdown, overload responses and capacity accounting after client
  disconnects. The source distribution includes the example and its pinned
  requirements.

## 0.4.0 — 2026-12-18

[GitHub release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.4.0).

- Optional [Prometheus metrics](docs/observability.md) for Guard calls,
  admission, and reservation lifetime. Operators can separately observe
  committed coordinator and project counts through the private admin listener.
- Read-only `config`, `doctor`, and `coordinator doctor` commands with
  versioned JSON output.

The approved [functional scope](docs/design/11-observability.md#p4-r--v040-functional-release-acceptance)
covers the established standalone and Linux shared deployment profiles.
Phase 3 policies retain their opt-in preview status. P4-04 reference
overhead measurements and full P4-G qualification remain open.

## 0.3.0 — 2026-12-16

[GitHub release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.3.0).

The [functional release scope](docs/design/10-advanced-resource-sharing.md#p3-r--v030-functional-release-acceptance)
retains the established standalone and shared deployment profiles.
The following experimental previews require explicit configuration.

- Weighted shared admission with durable grant-turn order and
  backward compatibility for policy-off v1 ledgers.
- Logical estimated memory budgets for standalone and shared Guards.
- Adaptive shared admission driven by cgroup v2 memory observations.
  Outstanding grants keep their charges through limit changes.

Live fairness measurements, cgroup resource qualification and the new
multi-process recovery profile remain open under P3-G.

## 0.2.0 — 2026-12-14

[GitHub release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.2.0).

- Explicit Linux-only shared configuration for independent enrolled application
  processes (one application process per enrolled slot), with operator-selected
  global permit budget, per-project caps,
  bounded lanes/queues and round-robin opportunities among eligible projects.
  Local budgets and standalone defaults are unchanged.
- Optional `shared` (HTTPX) and `coordinator` (h11 and HTTPX) extras; no
  transport dependency in the base package. Authenticated, CA-verified HTTPS
  with separate acquisition, observation and settlement origins.
- Hostname origins are limited to one container Guard in the approved mixed
  Docker/NSS profile, with one local worker and one authenticated enrollment
  lane. Other application and operator origins use numeric IPv4.
- Durable single-coordinator SQLite ledger, explicit bootstrap/serve and
  scoped status/projects/fence/recover commands. Ambiguous grants stay charged;
  loss of connectivity does not enable standalone work or automatic
  replacement registration. Recovery requires independently verified
  containment of the exact affected generation and charged set.
- Synthetic native Linux, Compose and hybrid examples and an
  [operator guide](docs/shared.md) and
  [functional release scope](docs/design/09-shared-functional-release-scope.md),
  included as reviewed static files in source distributions (not wheels).

**Release limits:** shared mode coordinates only conforming enrolled
work; it neither enforces hard OS resource limits nor guarantees hard
cancellation or bounded shutdown. No automatic force/recovery, multi-host
coordination, adaptive policies, or official multi-server-worker support.
The narrow Linux functional scope covers the provided native Linux, Compose
and native/container hybrid topologies on one trusted host and one budget
domain; scoped smoke observations are described in the operator guide.
Production-scale reference deployment certification and numerical
performance gates, including optimality claims, remain deferred and unpassed.
Required functional deployment (C10) and DNS safety verification remain
mandatory for release acceptance.
Version 0.2.0 identifies this unpublished candidate only; a tag and publication
require separate D-08 approval of the exact verified artifact set. The published
standalone MVP support boundaries below are unchanged; PyPI remains deferred.

## 0.1.0 standalone MVP — GitHub release

- Framework-independent asyncio guard with a spawn-based process pool,
  configurable running and waiting capacity, queue and response deadlines,
  and typed errors.
- Explicit lifecycle, cancellation and retirement accounting: abandoned
  caller waits do not reclaim running backend capacity prematurely.
- Resource inspection and conservative budget selection, including Linux
  affinity and cgroup observations, macOS/Windows fallbacks and the
  `pycompute-guard inspect` CLI.
- Optional FastAPI adapter, including error translation and exclusive
  after-body disconnect monitoring, with standalone and FastAPI examples.
- MIT license, typed package and zero third-party runtime dependencies in
  the base installation.

**Known limitations:** discovery can be incomplete; capacity is local to
one application process; payload sizes and hard CPU/memory limits require
external controls. Cancellation and deadlines are soft; running work can
outlive a request and shutdown can wait indefinitely for a hung task.
Only trusted, finite synchronous CPU callables and pickleable arguments and
results are in scope. Callables must not create detached children or recursively
invoke the guard; detached work has no cleanup guarantee. The exact candidate
passed native standard-GIL CPython 3.11–3.14 ordinary CI on Linux x86-64,
macOS arm64 and Windows x86-64. Docker
Desktop Linux aarch64 cgroup v2 has partial conservative fallback evidence
only, with finite quota applicability and complete ancestry unverified.
General Docker, cgroup v1 and hybrid environments are not certified. The
separate Linux production-scale reference certification and numerical
performance gates are deferred; no throughput, latency, overhead or hard
resource guarantee is claimed. See the [MVP scope](docs/design/07-mvp-release-scope.md).
No shared coordinator, adaptive policies, multi-server-worker coordination
or hard per-call termination is provided.
