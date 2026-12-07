# Changelog

All notable changes will be recorded here. Version `0.1.0.dev0` is a
development snapshot; no public release is authorized.

## Unreleased — standalone MVP (target 0.1.0)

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
Only trusted, pickleable callables/arguments/results are supported. The
approved platform certification and reference benchmark gates remain open.
No shared coordinator, adaptive policies, multi-server-worker coordination
or hard per-call termination is provided.
