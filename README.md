# pycompute-guard

pycompute-guard provides bounded admission of CPU-bound work for asyncio
applications using spawned worker processes. The core guard and resource
inspection CLI are implemented, along with an optional FastAPI adapter. The
standalone MVP is published as a [GitHub-only `0.1.0` release](https://github.com/apurvgautam/pycompute-guard/releases/tag/v0.1.0).
PyPI publication is deferred. See the [publication record](docs/v0.1.0-publication.md)
for the exact v0.1.0 candidate and release status. The current source is an
**unpublished 0.2.0 functional-release candidate**
with opt-in Linux shared admission. It is not part of the published release.
The 0.2.0 version metadata identifies only the candidate; no 0.2.0 tag or
publication is authorized until separate D-08 approval of the exact verified
source and artifacts.

## Installation

Install the `v0.1.0` tagged source with either pip or uv:

```sh
python -m pip install 'pycompute-guard @ git+https://github.com/apurvgautam/pycompute-guard.git@v0.1.0'
# Or, in a uv-managed project:
uv add 'pycompute-guard @ git+https://github.com/apurvgautam/pycompute-guard.git@v0.1.0'
```

For the FastAPI adapter, request the extra using either tool:

```sh
python -m pip install 'pycompute-guard[fastapi] @ git+https://github.com/apurvgautam/pycompute-guard.git@v0.1.0'
uv add 'pycompute-guard[fastapi] @ git+https://github.com/apurvgautam/pycompute-guard.git@v0.1.0'
```

These are alternative packaging tools. Installing from GitHub requires Git and
may require network access to obtain build dependencies and optional packages;
it does not require a PyPI account. The release also provides the retained
wheel and source distribution identified in the publication record.

## Standalone usage

Install the package with Python 3.11 or newer, then run the example from a
checkout or unpacked source distribution:

```sh
python -m pip install .
python examples/standalone.py
```

The example creates one guard for the application lifetime, submits an
importable function with `run`, and uses `run_with` for per-call timeout
options. On success it prints `333383335000` and `332833500`. It must be run as
a script: spawned workers need the `if __name__ == "__main__"` guard. Functions,
arguments and results must be pickleable. Use trusted, finite synchronous CPU
callables that do not create detached children or recursively invoke the guard;
the guard does not guarantee cleanup of detached work. Do not pass connections,
sockets, locks, request objects, lambdas or closures; workers do not inherit usable
application context. Do not mutate inputs while they are queued or being
submitted, and bound payload sizes.

Use one guard per assigned budget in one application process. A guard bounds
its own workers and waiting queue;
it does not share a budget with other application processes. It does not enforce
hard CPU or memory limits: configure those through the OS or container. A
response timeout or cancellation stops the caller waiting, but work already
started may continue; closing the guard waits for tracked work to finish. Bound
the application's producer too: the guard cannot bound arbitrary numbers of
coroutines created before admission. See the [execution design](docs/design/03-execution.md)
for lifecycle and serialization details.

## FastAPI usage

From a checkout or unpacked source distribution, install the FastAPI extra and
an example server, then start one Uvicorn worker per resource budget:

```sh
python -m pip install '.[fastapi]' uvicorn
python -m uvicorn examples.fastapi_app:app --workers 1
```

Each server worker creates its own guard and budget. See the
[FastAPI guide](docs/fastapi.md) for lifecycle setup, request handling and the
example endpoints.

## Shared admission — unpublished 0.2.0 candidate

The published `v0.1.0` tag does **not** implement shared admission. From a
matching 0.2.0 candidate checkout or its unpacked source distribution, use the
`shared` extra for an enrolled Linux app and the `coordinator` extra for
the Linux service and administrative CLI:

```sh
python -m pip install '.[shared]'
# Alternatively, in the coordinator/operator environment:
python -m pip install '.[coordinator]'
```

Shared mode is explicit: pass an enrolled `SharedConfig` to
`ComputeGuard(GuardConfig(...), shared=shared_config)`. The local resource
budget remains independently validated; the coordinator's global budget is
an explicit operator choice. No coordinator is started automatically, and
an unavailable coordinator does not turn shared requests into standalone
work. A shared permit is a logical count, not a CPU reservation or memory
limit. A timeout, process exit, or restart is not proof of task retirement.

See the [shared-admission and operator guide](docs/shared.md) for the exact API,
authenticated CLI, trust boundaries, and recovery requirements. Synthetic
walkthroughs are provided for [two native Linux apps](examples/shared_native/README.md),
[two Compose apps](examples/shared_compose/README.md), and
[native/container hybrid](examples/shared_hybrid/README.md).
The functional shared scope is one trusted Linux host and budget domain,
one coordinator and one application process per enrolled slot, in the
provided native Linux, Compose or native/container hybrid topologies.
Use numeric IPv4 origins except for the single container Guard in the
[approved mixed Docker/NSS profile](docs/shared.md#approved-hostname-profile).
That Guard has one local worker and one authenticated enrollment lane. Its
native peer and the operator use numeric IPv4 origins.
These examples are not production certification. No hard OS resource
enforcement, reference benchmark performance, optimality, multi-host
coordination or multi-server-worker support is claimed.
The guide records the scoped evidence and deferred production-scale
reference certification and performance gates. The
[functional release scope](docs/design/09-shared-functional-release-scope.md)
is included in the candidate source distribution (not the wheel); required
functional deployment (C10) and DNS safety verification are not deferred.

## Resource inspection

```sh
pycompute-guard inspect
pycompute-guard inspect --json
python -m pycompute_guard inspect --max-workers 1 --max-queue 2
```

Inspection reports a snapshot of the current execution context and selected
budget without starting workers. It accepts `--max-workers`, `--max-queue`,
`--queue-timeout` and `--response-timeout`; durations can also be `none`.
Resource discovery can be incomplete, in which case the report explains the
conservative fallback. Observed limits do not establish that a finite CPU quota
applies or that all enforcing ancestors were discovered. Memory information
is diagnostic, not a memory budget.
Inspect in the same environment as the application and let guard startup
revalidate the budget. See the [API design](docs/design/05-api.md) for details.

## Local development

```sh
python -m pip install -e ".[dev,fastapi,shared,coordinator]"
python -m pytest -ra
python -m mypy
python -m build
```

The base distribution has no third-party runtime dependencies. The `fastapi`
extra installs the adapter dependency. The candidate's `shared` and
`coordinator` extras install optional HTTPS transport dependencies; standalone
usage still needs neither. Packaging tests
build and install a wheel in clean environments outside the source tree; build
and extra installation may require network access. The exact published `v0.1.0` candidate passed ordinary CI
on standard-GIL CPython 3.11–3.14 on native Linux
x86-64, macOS arm64 and Windows x86-64. Docker Desktop Linux aarch64 cgroup v2 has only partial live
evidence for conservative fallback, worker invocation and cleanup; finite
quota applicability and complete ancestry remain unverified. This is not
general Docker, cgroup v1 or hybrid certification for the published MVP.
The candidate's separately scoped shared functional observations are described
in the shared guide; the published MVP observations do not certify shared mode.
The separate Linux
production-scale reference certification and numerical performance gates
are deferred; no throughput, latency, overhead or hard resource guarantee is
claimed. See the [MVP scope](docs/design/07-mvp-release-scope.md) and
[implementation plan](IMPLEMENTATION_PLAN.md) for details and remaining work.

Licensed under the [MIT License](LICENSE).
