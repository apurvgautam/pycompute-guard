# pycompute-guard

Development foundation for a Python library intended to provide bounded admission
of CPU-bound work in asyncio applications, with an optional FastAPI integration.
The planned standalone design uses one application process per resource budget;
hard CPU and memory enforcement remains the responsibility of the OS.

**Status:** Packaging foundation only; not a functional guard or a public
release. The runtime, adapter, CLI and runnable examples are not implemented yet.

## Local development

Use Python 3.11 or newer. From a checkout, create and activate a virtual
environment, then run:

```sh
python -m pip install -e ".[dev,fastapi]"
python -m pytest -ra
python -m mypy
python -m build
```

The base distribution declares no third-party runtime dependencies. The
`fastapi` extra installs FastAPI, but the guard adapter is not yet available.
The packaging tests build a wheel and install it in separate clean environments
outside the source tree, including an independent base install and minimum/latest
FastAPI resolution. Build and extra installation may require network access.

The CI target matrix is standard-GIL CPython 3.11–3.14 on Linux x86-64,
macOS arm64 and Windows x86-64. This is a verification target, not a support
claim; successful runs and release evidence must establish actual support.

## Outstanding P1-01 checks

- Verify the approved matrix in CI and record exact environments and dependency
  versions; finalize tested dependency bounds and transitive licenses.
- Once the runtime exists, verify documented public exports and type signatures.
- Once the adapter exists (P1-05), verify its import with the extra and actionable
  missing-extra behavior without it.
- Once the CLI exists (P1-06), add its console script and verify installed CLI
  and module entry parity.
- Run the standalone and FastAPI examples against clean installed wheels once
  their implementations are available (P1-05/06); complete release checks in
  P1-07.

See [the implementation plan](IMPLEMENTATION_PLAN.md) and
[API and packaging design](docs/design/05-api.md) for scope and acceptance
criteria.

Licensed under the [MIT License](LICENSE).
