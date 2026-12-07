# Contributing

This project is in development. Read the [implementation plan](IMPLEMENTATION_PLAN.md)
and design documents before modifying lifecycle, admission or resource
discovery behavior. In a repository checkout, [CHECKLIST.md](CHECKLIST.md)
tracks accepted decisions, open requirements and verification evidence.
The source distribution contains usage and design references, not the
internal checklist, tests or benchmark harness; use the repository for
development.

## Development environment

Use a standard-GIL CPython 3.11–3.14 interpreter on one of the target
platforms. From a checkout:

```sh
python -m venv .venv
# Activate .venv using the command for your shell/OS.
python -m pip install -e ".[dev,fastapi]"
python -m mypy
python -m pytest -ra
python -m build
```

Wheel tests create clean virtual environments and may download packages.
Record the Python patch version, OS/architecture and installed
dependency versions (`python -m pip freeze`) with results. When relevant,
run actual spawned-worker tests; simulated resource observations do not
certify real cgroup or native worker inheritance. Preserve independent
oracles, explicit test timeouts and reproducible fault cases.

## Changes and verification

- Keep changes focused and document semantic changes, limits and new error
  states. Preserve standalone imports without FastAPI.
- Include regression tests that exercise both orderings of ownership races
  when applicable. A canceled caller is not proof that worker work retired.
- Do not record a platform or benchmark as supported merely because other
  test jobs passed. Reference benchmark criteria must be fixed before
  acceptance measurements.
- Follow the project's separate implementation and independent verification
  workflow. Record exact revisions and any unrun checks; update release
  notes for user-visible changes.
- Publication requires the separate per-version D-08 approval. Building
  local artifacts does not authorize publishing.

See [SECURITY.md](SECURITY.md) for sensitive reports and trust boundaries.
