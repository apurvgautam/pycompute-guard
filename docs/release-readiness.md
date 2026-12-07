# Standalone release preparation — local development candidate

**Date:** 2026-12-07 UTC. **Baseline:** `d4b0d9d`. **Package version:**
`0.1.0.dev0` (unchanged). This record covers the packaging, dependency
and release-documentation portion of P1-07/P1-01. It is implementation
evidence for independent review, not a release approval, complete P1-07
benchmark report, or Phase 1 gate PASS. The candidate adds the source
distribution manifest, release notes, contributor/security guidance and
packaging regression checks; it makes no runtime/API changes.

## Artifact inspection

On macOS 26.5.1 (build 25F80), Darwin 25.5.0, arm64, standard-GIL
CPython 3.14.6, the source distribution and the wheel **built from that
source distribution** were created in a fresh virtual environment using
build 1.6.1, setuptools 84.2.1 and wheel 0.48.0. Twine 7.0.0
`check --strict` passed for both. A separate minimum-backend build on
CPython 3.12.14 with build 1.2.0, setuptools 77.0.1 and wheel 0.48.0
also produced both artifacts and passed Twine checks.

SHA-256 of the local, non-published primary artifacts:

| Artifact | SHA-256 |
| --- | --- |
| `pycompute_guard-0.1.0.dev0-py3-none-any.whl` | `7f69a97690cd5979aa9162570a15d7d71b767c626d0819791a59f7f019c9fd64` |
| `pycompute_guard-0.1.0.dev0.tar.gz` | `c1c13335d0eb3dabf2159c10fd00796cd54c1688b6b879a1bef850c115e895bc` |

Minimum-backend build: wheel
`d1ba1cdca0964385d33e681b384ffbdb40f68d97ee4389d761163ff010aa7358`,
sdist `b8f817cc4fc4dcef38e45f369b5f1b9491c78f4739cd8b33a8abb745d6d0eedf`.
These are hashes of these actual builds, not reproducible-build promises.
This record, tests and benchmark results are checkout-only so they do not
self-reference artifact hashes or change the source artifact. Rebuild and
record new hashes from the final publication revision.

The wheel has pure-Python package modules, the adapter, `py.typed`, CLI
entry point and `.dist-info/licenses/LICENSE` byte-for-byte matching the
repository MIT license. The metadata identifies `pycompute-guard`, version
`0.1.0.dev0`, `Requires-Python: >=3.11`, `License-Expression: MIT`,
`License-File: LICENSE`, and only extra-conditional `Requires-Dist`.
No transitive dependency or third-party source is bundled in the wheel.

The sdist contains the package source and typing marker, build metadata,
license, README, contributor/security/changelog documents and example
scripts, FastAPI guide and design references. It deliberately excludes
tests, benchmark harness/results, internal CHECKLIST and this release
evidence record; the wheel excludes documentation and examples. Examples
are usable from a checkout or extracted sdist; references to internal
checklist evidence require the checkout. Packaging regression tests check
contents, licenses and version for both formats.

## Dependency bounds and license inventory

Source of truth: [pyproject.toml](../pyproject.toml) and generated wheel
METADATA. Versions below were actually resolved/installed on 2026-12-07;
licenses and Python requirements were read from the installed distributions'
`METADATA` (`License-Expression`, legacy `License`, or license classifier)
and the corresponding distributed license files. Versioned registry
metadata links identify the package evidence, not a guarantee about
future releases.

| Scope / package | Declared range | Minimum tested | Latest resolved | Declared license | Requires-Python (tested minimum / latest) |
| --- | --- | --- | --- | --- | --- |
| Runtime core | None | — | — | — | Project >=3.11 |
| FastAPI extra [FastAPI](https://pypi.org/project/fastapi/0.165.2/) | >=0.165,<0.166 | 0.165.0 | 0.165.2 | MIT | >=3.11 / >=3.11 |
| Build backend [setuptools](https://pypi.org/project/setuptools/84.2.1/) | >=77 | 77.0.1 | 84.2.1 | MIT | >=3.9 / >=3.10 |
| Build backend [wheel](https://pypi.org/project/wheel/0.48.0/) | Unbounded | 0.48.0 | 0.48.0 | MIT | >=3.9 |
| Dev [build](https://pypi.org/project/build/1.6.1/) | >=1.2,<2 | 1.2.0 | 1.6.1 | MIT | >=3.8 / >=3.10 |
| Dev [pytest](https://pypi.org/project/pytest/9.2.0/) | >=8.3,<10 | 8.3.0 | 9.2.0 | MIT | >=3.8 / >=3.10 |
| Dev [pytest-asyncio](https://pypi.org/project/pytest-asyncio/1.5.0/) | >=0.26,<2 | 0.26.0 | 1.5.0 | Apache-2.0 | >=3.9 / >=3.10 |
| Dev [mypy](https://pypi.org/project/mypy/2.4.1/) | >=1.15,<3 | 1.15.0 | 2.4.1 | MIT | >=3.9 / >=3.10 |
| Dev [httpx](https://pypi.org/project/httpx/0.29.0/) | >=0.28,<1 | 0.28.0 | 0.29.0 | BSD-3-Clause | >=3.8 / >=3.10 |
| Dev / example server [uvicorn](https://pypi.org/project/uvicorn/0.55.0/) | >=0.34,<1 | 0.34.0 | 0.55.0 | BSD-3-Clause | >=3.9 / >=3.11 |

The first available non-yanked setuptools release satisfying `>=77` was
77.0.1. The exact `build==1.2.0` floor pin is
[yanked](https://pypi.org/project/build/1.2.0/) because undetectable terminal
width causes a failure on Python <3.11; it built successfully on our 3.12
floor-testing environment. Normal range resolution skips yanked
candidates. Do not use the floor pin for routine builds. Wheel has no
declared lower version; this audit checks the resolved version, not
every historic wheel release. Optional FastAPI is deliberately bounded
to the 0.165 series; other dev upper bounds are resolver caps, not
assertions about untested future versions. This samples direct floors
and current resolutions, not the full Cartesian product or all
transitive minima on all target platforms.

### Representative dependency lock / license review

The core-only installation had no dependencies (other than its
environment's installer). Both FastAPI-extra resolutions shared the
following exact transitive closure in the macOS environment; Uvicorn
was installed separately for example execution. These are the
versions and license metadata observed, not new direct project
dependencies or a lockfile replacing the package's declared ranges.

| FastAPI extra transitive package | Version | License |
| --- | --- | --- |
| annotated-doc | 0.0.7 | MIT |
| annotated-types | 0.8.0 | MIT |
| anyio | 4.16.0 | MIT |
| idna | 3.21 | BSD-3-Clause |
| opentelemetry-api | 1.46.1 | Apache-2.0 |
| pydantic | 2.14.4 | MIT |
| pydantic-core | 2.50.5 | MIT |
| starlette | 1.10.0 | BSD-3-Clause |
| typing-extensions | 4.16.0 | PSF-2.0 |
| typing-inspection | 0.4.5 | MIT |

The dev/example/build resolutions add the following packages beyond the
direct versions and common FastAPI closure above:

| Package | Version in minimum / latest environment (— = absent) | License |
| --- | --- | --- |
| ast-serialize | — / 0.13.1 | MIT |
| certifi | 2026.11.20 / same | MPL-2.0 |
| click | 8.5.1 / same | BSD-3-Clause |
| h11 | 0.16.0 / same | MIT |
| httpcore | 1.0.9 / same | BSD-3-Clause |
| iniconfig | 2.3.1 / same | MIT |
| librt | — / 0.17.0 | MIT |
| mypy-extensions | 1.2.0 / same | MIT |
| packaging | 26.4 / same | Apache-2.0 OR BSD-2-Clause |
| pathspec | — / 1.1.1 | MPL-2.0 |
| pluggy | 1.7.0 / same | MIT |
| Pygments | — / 2.21.0 | BSD-2-Clause |
| pyproject-hooks | 1.3.3 / same | MIT |

The base package's MIT notices are included in both artifacts. Dependencies
are independently installed distributions with their own licenses; none
are vendored into these artifacts. In particular MPL-2.0 dev transitives
are separately installed, not relicensed as MIT. Keep upstream license
files intact if distributing an environment or container, and re-audit
platform-selected transitives and any changed versions before such
distribution. This is an observed package-license inventory for these
resolutions, not legal advice, a vulnerability scan, or an assertion
about every bundled dependency inside third-party tooling.

## Reproduce / checks actually performed

From a clean checkout of the candidate (shell example, macOS or Linux),
with Python 3.14.6 and package index access:

```sh
work=$(mktemp -d)
python -m venv "$work/build"
"$work/build/bin/python" -m pip install \
  build==1.6.1 setuptools==84.2.1 wheel==0.48.0 twine==7.0.0
"$work/build/bin/python" -m build --no-isolation --outdir "$work/dist"
"$work/build/bin/python" -m twine check --strict "$work"/dist/*
shasum -a 256 "$work"/dist/*
wheel="$work/dist/pycompute_guard-0.1.0.dev0-py3-none-any.whl"
sdist="$work/dist/pycompute_guard-0.1.0.dev0.tar.gz"
tar -xzf "$sdist" -C "$work"
cd "$work/pycompute_guard-0.1.0.dev0"
unset PYTHONPATH PYTHONHOME
python -m venv "$work/base"
"$work/base/bin/python" -m pip install "$wheel"
"$work/base/bin/python" -m pip check
"$work/base/bin/python" examples/standalone.py
"$work/base/bin/pycompute-guard" --version
"$work/base/bin/pycompute-guard" inspect --json
"$work/base/bin/python" -m pycompute_guard inspect --max-workers 1 --max-queue 2

python -m venv "$work/extra"
"$work/extra/bin/python" -m pip install "${wheel}[fastapi]" fastapi==0.165.2 uvicorn==0.55.0
"$work/extra/bin/python" -m pip check
"$work/extra/bin/python" -m uvicorn examples.fastapi_app:app --workers 1
# From another terminal, on loopback:
# curl http://127.0.0.1:8000/health
# curl -X POST http://127.0.0.1:8000/compute -H 'Content-Type: application/json' -d '{"n":1000}'
# Ctrl+C the example server, then check normal shutdown.
```

Repeat extra testing with `fastapi==0.165.0 uvicorn==0.34.0` and
sdist installation in another clean environment (`python -m pip
install "$sdist"`). Compare `pip freeze` with the versions above;
for exact dependency replay constrain the recorded transitive versions
too. Windows uses the venv's `Scripts` directory rather than `bin`.
The documented examples produced `333383335000`, `332833500`,
`{"status":"ok"}` and `{"result":332833500}` respectively. Both actual
one-worker Uvicorn runs returned 200 for health and compute and exited
0 on SIGINT. Both CLI entry paths worked, showed the development
version, and reported the expected incomplete macOS discovery. Verified
installed module paths under each clean venv (isolated Python import)
rather than the repository; `pip check` passed.

In the development checkout, type checking and regression tests:

- Direct minimum pins in CPython 3.12.14: build 1.2.0, pytest 8.3.0,
  pytest-asyncio 0.26.0, mypy 1.15.0, httpx 0.28.0, uvicorn 0.34.0,
  FastAPI 0.165.0. `python -m mypy`: 13 files, no issues.
  `python -m pytest -ra --ignore=tests/packaging`: 144 passed;
  one upstream OpenTelemetry deprecation warning in FastAPI 0.165.0.
  Packaging tests also passed (6).
- Current resolutions in CPython 3.14.6 (latest column above):
  strict mypy 13 files passed; same non-packaging tests 144 passed.
  `python -m pytest -ra tests/packaging`: 6 passed, including
  builds and clean base/minimum/latest wheel installation,
  installed CLI and base standalone example.

The above local tests are distinct from the previous accepted
cross-platform CI result. Full exact-candidate CI and independent
verification must still be recorded.

## Supported scope and unresolved gates

The approved **verification target** is standard-GIL CPython 3.11,
3.12, 3.13 and 3.14 on mainstream 64-bit OS/architecture combinations.
The earlier integrated P1-05 CI workflow
([run 47317779204](https://github.com/apurvgautam/pycompute-guard/actions/runs/47317779204),
CHECKLIST L-045) passed 12/12 jobs; it precedes these release preparation
changes. It is not full environment certification.

| Environment | Evidence to date / limit |
| --- | --- |
| Linux x86-64, native | CI targets all four Python minors; resource certification of real cgroup hierarchy, launcher/worker context and applicability remains open |
| Linux x86-64, Docker | Prior L-037 smoke demonstrated 1.5 CPU quota observation, 512 MiB memory observation and conservative one-worker fallback without daemon dependence; complete enforcement discovery and required real v1/v2/hybrid/matrix checks not certified |
| macOS arm64 | Prior CI targets all four minors; this local audit exercised 3.12.14 and 3.14.6. Host-only fallback; no general quota/affinity discovery |
| Windows x86-64 | Prior CI targets all four minors; job-object/CPU-set/multiple group constraints are not fully discovered. No native run in this audit |

No claims for other interpreters, free-threaded builds, other
architectures, future Python versions, Windows containers or other
deployment topologies. `Requires-Python` permits installation on Python
>=3.11; that metadata does not certify every later interpreter or
platform. Missing required platform evidence blocks the release or needs
explicit user approval of a narrower scope.

Deployment boundary: one application process per resource budget,
spawn-based trusted CPU callables, bounded owned running/waiting task
counts, no process-level sandbox or hard per-call termination. Use
external cgroup/OS limits, payload limits and a process supervisor.
Incomplete discovery defaults to one worker; manual selection is an
operator assertion subject to known ceilings. In running work, timeouts
and disconnects abandon the wait without promising immediate retirement;
a hung task can stall draining. See [README](../README.md),
[FastAPI guide](fastapi.md), [execution design](design/03-execution.md)
and [SECURITY](../SECURITY.md).

**Publication blocked:** P1-02 certification / F-030, the full approved
reference benchmark and E13 quantitative-load gates, integrated
candidate matrix and independent verification, Phase 1 exit gate, and
D-08 explicit authorization for the actual version remain unresolved
unless separately recorded by the main chat. No performance numbers or
improvement claims are inferred from packaging/example smoke. Do not
publish, tag a public release, upload to PyPI, or advance to Phase 2
on the basis of this report. Final candidate version metadata, release
notes, name availability and artifact hashes must be revalidated at
publication time and D-08 recorded separately.
