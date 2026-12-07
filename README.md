# pycompute-guard

pycompute-guard provides bounded admission of CPU-bound work for asyncio
applications using spawned worker processes. The core guard and resource
inspection CLI are implemented, along with an optional FastAPI adapter. This is
development software (`0.1.0.dev0`), not a public release. The approved
[MVP scope](docs/design/07-mvp-release-scope.md) is not release authorization;
the final candidate gate is still pending.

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
python -m pip install -e ".[dev,fastapi]"
python -m pytest -ra
python -m mypy
python -m build
```

The base distribution has no third-party runtime dependencies. The `fastapi`
extra installs the adapter dependency. Packaging tests
build and install a wheel in clean environments outside the source tree; build
and extra installation may require network access. A prior revision passed CI
on standard-GIL CPython 3.11–3.14 on native Linux
x86-64, macOS arm64 and Windows x86-64; the exact candidate must still pass
the final gate. Docker Desktop Linux aarch64 cgroup v2 has only partial live
evidence for conservative fallback, worker invocation and cleanup; finite
quota applicability and complete ancestry remain unverified. This is not
general Docker, cgroup v1 or hybrid certification. The separate Linux
production-scale reference certification and numerical performance gates
are deferred; no throughput, latency, overhead or hard resource guarantee is
claimed. See the [MVP scope](docs/design/07-mvp-release-scope.md) and
[implementation plan](IMPLEMENTATION_PLAN.md) for details and remaining work.

Licensed under the [MIT License](LICENSE).
