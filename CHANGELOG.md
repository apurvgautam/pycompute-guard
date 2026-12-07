# Changelog

All notable changes will be recorded here. Version `0.1.0` is an unpublished
release candidate; the final candidate gate is pending and no public release
is authorized.

## Unreleased — 0.1.0 standalone MVP candidate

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
invoke the guard; detached work has no cleanup guarantee. A prior revision
passed native standard-GIL CPython 3.11–3.14 CI on Linux x86-64, macOS arm64
and Windows x86-64; the final exact-candidate gate remains pending. Docker
Desktop Linux aarch64 cgroup v2 has partial conservative fallback evidence
only, with finite quota applicability and complete ancestry unverified.
General Docker, cgroup v1 and hybrid environments are not certified. The
separate Linux production-scale reference certification and numerical
performance gates are deferred; no throughput, latency, overhead or hard
resource guarantee is claimed. See the [MVP scope](docs/design/07-mvp-release-scope.md).
No shared coordinator, adaptive policies, multi-server-worker coordination
or hard per-call termination is provided.
