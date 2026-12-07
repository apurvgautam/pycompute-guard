# pycompute-guard 0.1.0

First standalone MVP release, distributed through GitHub Releases. This is not a
PyPI upload; PyPI publication is deferred.

## Install

Install one of the attached, verified distribution files with Python 3.11 or
newer. For example, from your download directory:

```sh
python -m pip install ./pycompute_guard-0.1.0-py3-none-any.whl
```

Alternatively, install from the tagged source with pip or uv:

```sh
python -m pip install 'git+https://github.com/apurvgautam/pycompute-guard.git@v0.1.0'
uv add 'pycompute-guard @ git+https://github.com/apurvgautam/pycompute-guard.git@v0.1.0'
```

The base package has no third-party runtime dependencies. The optional
`fastapi` extra installs the adapter dependency.

## What's included

- Bounded asynchronous admission, spawn-based process pools, running and
  waiting capacity, configurable deadlines, and typed errors.
- Explicit lifecycle, cancellation and retirement accounting; abandoned caller
  waits do not release running backend capacity prematurely.
- Conservative CPU resource inspection and the `pycompute-guard inspect` CLI.
- Optional FastAPI adapter, standalone and FastAPI examples, typed package and
  MIT license.

## Scope and limitations

For trusted, finite synchronous CPU callables with pickleable arguments and
results only. Callables must not create detached children or recursively invoke
the guard. Bound submitted payload sizes and producers externally. Capacity is
local to one application process; there is no cross-worker coordination.
Resource discovery may be incomplete. Deadlines and caller cancellation are
soft, and already-running work can continue; shutdown can wait indefinitely
for a hung task. Hard CPU/memory enforcement requires external controls.

The candidate passed ordinary native standard-GIL CPython 3.11–3.14 CI on
Linux x86-64, macOS arm64 and Windows x86-64. Clean wheel installation and a
single-worker FastAPI server smoke test were also verified. Docker Desktop
Linux aarch64 cgroup v2 evidence supports conservative fallback only; finite
quota applicability and complete ancestry remain unverified. No general
Docker, cgroup v1/hybrid, production-scale Linux reference certification, or
numerical performance guarantee is claimed. See the
[MVP scope at the release tag](https://github.com/apurvgautam/pycompute-guard/blob/v0.1.0/docs/design/07-mvp-release-scope.md)
for further details.

## Verified distribution files

The attached files are the exact retained candidate artifacts built from
`f95f5f7611d4b2d4e8e772901954bb86eea3cd59`, not new builds. Their SHA-256
hashes are:

| File | SHA-256 |
| --- | --- |
| `pycompute_guard-0.1.0-py3-none-any.whl` | `32f459362e6ca024523d7c30f96b820cb4bde2cdca2389edcc0d4a48f6792cda` |
| `pycompute_guard-0.1.0.tar.gz` | `92aefa326d5c1db5a3af47cbfb18a2aeca002205c7c93d6ef7991fa16efbb4f2` |

These artifacts preserve the historical README and package description
at the candidate commit, including its pre-publication status text. The
GitHub release and attached files are the publication record; no claim
of a PyPI release or reproducible build is made.
