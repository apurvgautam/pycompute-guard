# MVP development candidate — updated package and dependency audit

**Audit date:** 2026-12-07 UTC. **Source revision:**
`6bf7cb7498a148a623b8868d36bf5f0e095a1f80`. **Version:**
`0.1.0.dev0` (unchanged). This is checkout-only implementation evidence for
independent review of the P1-01/P1-07 package slice, not an authorization
to publish or a verification of the benchmark or environment-certification
gates. It refreshes the artifact/dependency observations in the earlier
[local audit](release-readiness.md) after the private trace implementation
and subsequent integrated tooling changes.

## Observed host and exact artifacts

One Mac: macOS 26.5.1 (25F80), Darwin 25.5.0, arm64, standard-GIL CPython
3.14.6 (current resolution) and 3.12.14 (direct floor sampling). Both
builds began with a separate clean export using `git archive` of the
revision above, not an existing build cache or editable install. In
separate fresh venvs, `python -m build --no-isolation` created an sdist
and then built the wheel from that sdist. Build backend and frontend
versions are recorded below. Both pairs passed Twine 7.0.0
`check --strict`.

| Build / filename | SHA-256 |
| --- | --- |
| Current `pycompute_guard-0.1.0.dev0.tar.gz` | `25a11aa64a59de56e0b890993f0dae44172210337215b993955239458412fcb1` |
| Current `pycompute_guard-0.1.0.dev0-py3-none-any.whl` | `f3b3da0779a055b5302ad1995ac171c4009930eb2b7ede3aec0acb74ab82bcb3` |
| Floor `pycompute_guard-0.1.0.dev0.tar.gz` | `d26ac42b83255afcd38ce067a1d204659c1df9a66a952d465562101f27792640` |
| Floor `pycompute_guard-0.1.0.dev0-py3-none-any.whl` | `466d4a285c63643dbde6e96317bf9a63e18cb1bc156a5e64df77910c1800e625` |

These identify actual local artifacts, not a reproducible-build promise
or hashes for any later revision. The working evidence directory on this
host was `/tmp/pcg-mvp-audit.pFqzcJ` (build/install logs, artifact pairs,
scripts, dependency-license inventory and CLI outputs).

An exact path allowlist and byte comparison to the clean source checkout
passed for **both** builds:

- Each sdist contained 39 regular files, including the complete package
  source, MIT LICENSE, README, CHANGELOG, SECURITY, CONTRIBUTING,
  IMPLEMENTATION_PLAN, FastAPI guide and six design references, two
  runnable example scripts, pyproject/manifest and generated setuptools
  metadata. The artifacts exclude tests, benchmark tools/results, CI
  files, CHECKLIST, release-audit/readiness evidence, other internal
  evidence docs and bytecode.
- Each wheel contained exactly 20 files: 14 package files (including
  `py.typed`, the optional `fastapi.py` adapter, and the private
  `_trace.py` used internally by the guard), plus six dist-info files.
  Every package file in each artifact matched its source bytes; there
  were no bundled dependency modules, benchmark evidence, tests, docs
  or examples. The wheel's `WHEEL` reports purelib and
  `py3-none-any`; the console entry point is
  `pycompute-guard = pycompute_guard.cli:main`.
- Both sdist `PKG-INFO` and wheel `METADATA` identify
  `Name: pycompute-guard`, `Version: 0.1.0.dev0`,
  `Requires-Python: >=3.11`, `License-Expression: MIT`,
  `License-File: LICENSE`, metadata version 2.4, and only the
  extra-conditional requirements from `pyproject.toml`. The core has
  zero third-party runtime requirements. The MIT license bytes in each
  artifact matched the checkout LICENSE.

## Clean install verification

Installed the current wheel in fresh base, FastAPI-floor, FastAPI-current,
dev-floor and dev-current venvs outside the repository, and separately
installed the sdist in a fresh base venv (pip's isolated build).
All six installs passed `pip check`. The base wheel and sdist installs
contained only the package and their preinstalled pip. In isolated
Python (`-I`), the core and private trace module imported from the
corresponding venv, with the typing marker present and without importing
FastAPI. On both base installs FastAPI was absent and attempting the
adapter import produced the expected instruction to install
`pycompute-guard[fastapi]`.

Each of the base, sdist, FastAPI-floor and FastAPI-current installs ran
the standalone example from the extracted sdist (not the repository),
printing `333383335000` then `332833500`. Both CLI entry paths
(`pycompute-guard`, `python -m pycompute_guard`) emitted valid
`status: ok` JSON and the console script printed
`pycompute-guard 0.1.0.dev0`. macOS inspection stayed incomplete, with
one worker selected automatically, rather than treating physical memory
and logical-CPU counts as verified effective limits.

For the two optional-extra installs, the adapter instantiated successfully.
The example ran in actual single-worker Uvicorn processes on loopback with
the respective FastAPI/Uvicorn pairs (0.165.0/0.34.0 on 3.12,
0.165.2/0.55.0 on 3.14). `GET /health` returned 200 and
`{"status":"ok"}`; `POST /compute` with `{"n":1000}` returned 200 and
`{"result":332833500}`. SIGINT led to normal application shutdown and exit
0 in both runs. This only tests correctness and installability, not
latency, overload thresholds or production server configurations.

The six packaging regression tests passed with both direct-dev floor and
current resolution environments (17.61s and 19.71s respectively); strict
mypy found no issues in 14 source files for each. These checks use the
baseline source export, separately from the installation smoke above.
The remaining 419 tests passed in each of two clean detached Git worktrees
of the same baseline: current 19.65s, floor 18.10s (one upstream
OpenTelemetry deprecation warning). The initial attempt to run those
419 tests in the archive export failed in 35 benchmark matrix tests
because the planning tool requires the source Git HEAD. Running them in
actual Git worktrees resolved that test-environment issue without package
or test changes.

## Dependency bounds and observed license metadata

Source of truth: the actual `pyproject.toml`, built artifacts' metadata,
and local installed distributions' `METADATA` / recorded license
files (including legacy license/classifier fallback). Versioned
registry links identify primary package releases; the version/range claims
here are from actual local resolution, not assumptions about newer
versions or cross-platform selections.

| Role / package | Declared range | Direct floor sample | Current resolution | Declared license | Requires-Python floor / current |
| --- | --- | --- | --- | --- | --- |
| FastAPI extra [fastapi](https://pypi.org/project/fastapi/0.165.2/) | >=0.165,<0.166 | 0.165.0 | 0.165.2 | MIT | >=3.11 / >=3.11 |
| Backend [setuptools](https://pypi.org/project/setuptools/84.2.1/) | >=77 | 77.0.1 | 84.2.1 | MIT | >=3.9 / >=3.10 |
| Backend [wheel](https://pypi.org/project/wheel/0.48.0/) | Unbounded | 0.48.0 | 0.48.0 | MIT | >=3.9 |
| Dev [build](https://pypi.org/project/build/1.6.1/) | >=1.2,<2 | 1.2.0 | 1.6.1 | MIT | >=3.8 / >=3.10 |
| Dev [pytest](https://pypi.org/project/pytest/9.2.0/) | >=8.3,<10 | 8.3.0 | 9.2.0 | MIT | >=3.8 / >=3.10 |
| Dev [pytest-asyncio](https://pypi.org/project/pytest-asyncio/1.5.0/) | >=0.26,<2 | 0.26.0 | 1.5.0 | Apache-2.0 | >=3.9 / >=3.10 |
| Dev [mypy](https://pypi.org/project/mypy/2.4.1/) | >=1.15,<3 | 1.15.0 | 2.4.1 | MIT | >=3.9 / >=3.10 |
| Dev [httpx](https://pypi.org/project/httpx/0.29.0/) | >=0.28,<1 | 0.28.0 | 0.29.0 | BSD-3-Clause | >=3.8 / >=3.10 |
| Dev/example server [uvicorn](https://pypi.org/project/uvicorn/0.55.0/) | >=0.34,<1 | 0.34.0 | 0.55.0 | BSD-3-Clause | >=3.9 / >=3.11 |
| Audit-only [twine](https://pypi.org/project/twine/7.0.0/) | Not a project dependency | 7.0.0 | 7.0.0 | Apache-2.0 | >=3.10 |

Core has no runtime third-party requirements. As in the earlier audit,
77.0.1 samples the setuptools version near the declared lower bound
(wheel has no project-declared version floor). Pip reported that the
[exact build 1.2.0 floor pin is yanked](https://pypi.org/project/build/1.2.0/)
for an undetectable-terminal-width error on Python <3.11; the pinned
build here succeeded on 3.12.14. Use ordinary range resolution
for real development, not that floor pin. These checks do not evaluate
every legal combination, untested transitive minima or future versions.

### Exact observed installed dependency closures

Both FastAPI-extra-plus-example-server installs resolved the same
transitive versions below. Click and h11 come from the separately installed
Uvicorn example server, not the project FastAPI extra. Uvicorn was
installed without its own standard extra. License files were present
and nonempty for each listed distribution.

| Scope / package | Version (floor and current) | License metadata |
| --- | --- | --- |
| FastAPI / annotated-doc | 0.0.7 | MIT |
| FastAPI / annotated-types | 0.8.0 | MIT |
| FastAPI / anyio | 4.16.0 | MIT |
| FastAPI / idna | 3.21 | BSD-3-Clause |
| FastAPI / opentelemetry-api | 1.46.1 | Apache-2.0 |
| FastAPI / pydantic | 2.14.4 | MIT |
| FastAPI / pydantic-core | 2.50.5 | MIT |
| FastAPI / starlette | 1.10.0 | BSD-3-Clause |
| FastAPI / typing-extensions | 4.16.0 | PSF-2.0 |
| FastAPI / typing-inspection | 0.4.5 | MIT |
| Example server / click | 8.5.1 | BSD-3-Clause |
| Example server / h11 | 0.16.0 | MIT |

Beyond these and the direct requirements, the dev + FastAPI venvs
contained:

| Package | Floor / current (— absent) | License metadata |
| --- | --- | --- |
| ast-serialize | — / 0.13.1 | MIT |
| certifi | 2026.11.20 / same | MPL-2.0 |
| httpcore | 1.0.9 / same | BSD-3-Clause |
| iniconfig | 2.3.1 / same | MIT |
| librt | — / 0.17.0 | MIT |
| mypy-extensions | 1.2.0 / same | MIT |
| packaging | 26.4 / same | Apache-2.0 OR BSD-2-Clause |
| pathspec | — / 1.1.1 | MPL-2.0 |
| pluggy | 1.7.0 / same | MIT |
| Pygments | — / 2.21.0 | BSD-2-Clause |
| pyproject-hooks | 1.3.3 / same | MIT |

The build/Twine venvs contained the corresponding direct build, setuptools,
wheel and Twine versions, plus certifi (2026.11.20), idna (3.21),
packaging (26.4), Pygments (2.21.0), pyproject-hooks (1.3.3) and the
following distinct transitives, at identical versions across both builds:

| Package | Version | License metadata |
| --- | --- | --- |
| charset-normalizer | 3.5.3 | MIT |
| docutils | 0.23.1 | Public domain with exceptions, BSD/GPL classifiers; see distributed COPYING.rst |
| id | 1.6.1 | Apache-2.0 |
| jaraco.classes | 3.4.0 | MIT |
| jaraco.context | 6.1.2 | MIT |
| jaraco.functools | 4.6.0 | MIT |
| keyring | 25.7.0 | MIT |
| markdown-it-py | 4.3.0 | MIT |
| mdurl | 0.1.2 | MIT |
| more-itertools | 11.2.1 | MIT |
| nh3 | 0.3.8 | MIT |
| readme-renderer | 46.0 | Apache-2.0 |
| requests | 2.34.2 | Apache-2.0 |
| requests-toolbelt | 1.0.0 | Apache 2.0 |
| rfc3986 | 2.0.0 | Apache 2.0 |
| rich | 15.0.0 | MIT |
| urllib3 | 2.8.0 | MIT |

The venvs' own pip installations (not project dependencies) were 25.0.1
on 3.12 and 26.1.2 on 3.14, both MIT metadata. Third-party license file
presence was inspected using installed distribution file records (hashing
and reading license/notice files, not merely relying on project
descriptions). Tool distributions can contain third-party components
with different terms: e.g. setuptools carries multiple license files
including an LGPL notice, and docutils has exceptions described in its
COPYING.rst. The table records **distribution-level declared licenses**,
not a full component/SBOM audit. Nothing in these separate installs is
vendored into our package archives. Preserve their upstream notices and
re-audit components/platform-selected versions before distributing any
bundled environment or container. This is a bounded package-license
inventory, not legal advice, a security scan or a claim that all
dependencies or components are MIT licensed.

## Reproduction commands

On the tested host, from a clean source checkout (requires package-index
access and the named interpreters):

```sh
work=$(mktemp -d)
mkdir "$work/source" "$work/minsource"
git archive 6bf7cb7498a148a623b8868d36bf5f0e095a1f80 | tar -x -C "$work/source"
git archive 6bf7cb7498a148a623b8868d36bf5f0e095a1f80 | tar -x -C "$work/minsource"
git worktree add --detach "$work/full-latest" 6bf7cb7498a148a623b8868d36bf5f0e095a1f80
git worktree add --detach "$work/full-minimum" 6bf7cb7498a148a623b8868d36bf5f0e095a1f80
python3.14 -m venv "$work/buildenv"
python3.12 -m venv "$work/minbuildenv"
"$work/buildenv/bin/python" -m pip install 'build>=1.2,<2' 'setuptools>=77' wheel twine
"$work/minbuildenv/bin/python" -m pip install build==1.2.0 setuptools==77.0.1 wheel twine
(cd "$work/source" && "$work/buildenv/bin/python" -m build --no-isolation --outdir "$work/dist")
(cd "$work/minsource" && "$work/minbuildenv/bin/python" -m build --no-isolation --outdir "$work/mindist")
"$work/buildenv/bin/python" -m twine check --strict "$work"/dist/*
"$work/minbuildenv/bin/python" -m twine check --strict "$work"/mindist/*
shasum -a 256 "$work"/dist/* "$work"/mindist/*
wheel="$work/dist/pycompute_guard-0.1.0.dev0-py3-none-any.whl"
sdist="$work/dist/pycompute_guard-0.1.0.dev0.tar.gz"
tar -tzf "$sdist"; unzip -l "$wheel"
tar -xzf "$sdist" -C "$work"
cd "$work/pycompute_guard-0.1.0.dev0"
unset PYTHONPATH PYTHONHOME
python3.14 -m venv "$work/base"
python3.14 -m venv "$work/sdistenv"
python3.14 -m venv "$work/extra-latest"
python3.12 -m venv "$work/extra-minimum"
python3.14 -m venv "$work/dev-latest"
python3.12 -m venv "$work/dev-minimum"
"$work/base/bin/python" -m pip install "$wheel"
"$work/sdistenv/bin/python" -m pip install "$sdist"
"$work/extra-latest/bin/python" -m pip install "${wheel}[fastapi]" 'uvicorn>=0.34,<1'
"$work/extra-minimum/bin/python" -m pip install "${wheel}[fastapi]" fastapi==0.165.0 uvicorn==0.34.0
"$work/dev-latest/bin/python" -m pip install "${wheel}[dev,fastapi]"
"$work/dev-minimum/bin/python" -m pip install "${wheel}[dev,fastapi]" fastapi==0.165.0 build==1.2.0 pytest==8.3.0 pytest-asyncio==0.26.0 mypy==1.15.0 httpx==0.28.0 uvicorn==0.34.0
for e in base sdistenv extra-latest extra-minimum dev-latest dev-minimum; do
    "$work/$e/bin/python" -m pip check
    "$work/$e/bin/python" -m pip freeze --all
done
for e in base sdistenv extra-latest extra-minimum; do
    "$work/$e/bin/python" examples/standalone.py
    "$work/$e/bin/pycompute-guard" --version
    "$work/$e/bin/pycompute-guard" inspect --json
    "$work/$e/bin/python" -m pycompute_guard inspect --max-workers 1 --max-queue 2 --json
done
# Probe both extra venvs' servers separately from the extracted sdist.
"$work/extra-latest/bin/python" -m uvicorn examples.fastapi_app:app --workers 1 --host 127.0.0.1 --port 8000
# From another terminal:
# curl http://127.0.0.1:8000/health
# curl -X POST http://127.0.0.1:8000/compute -H 'Content-Type: application/json' -d '{"n":1000}'
# SIGINT the server; repeat with extra-minimum.
(cd "$work/source" && "$work/dev-latest/bin/python" -m mypy && "$work/dev-latest/bin/python" -m pytest -ra tests/packaging)
(cd "$work/minsource" && "$work/dev-minimum/bin/python" -m mypy && "$work/dev-minimum/bin/python" -m pytest -ra tests/packaging)
(cd "$work/full-latest" && "$work/dev-latest/bin/python" -m pytest -ra --ignore=tests/packaging)
(cd "$work/full-minimum" && "$work/dev-minimum/bin/python" -m pytest -ra --ignore=tests/packaging)
```

For exact dependency replay, constrain the transitive versions listed
above as well. For exact artifact inspection, compare complete archive
file sets and source bytes (including the license and private trace),
parse both metadata records and compare the normalized Requires-Dist
entries and extras to pyproject, inspect wheel entry points/purelib tag
and check fresh installation paths with isolated interpreter imports.
These checks were performed by `inspect-artifacts.py`,
`uvicorn-smoke.py` and `audit-licenses.py` retained in the local audit
directory. Current-index resolutions may change after this date.

## Scope and outstanding work

This audit is host-local and covers **development-version packaging**
and observed dependency combinations only. It does not transfer native
resource-discovery observations to other environments, certify real
cgroup hierarchies, or support any reference performance claim. The
broader CI matrix and Docker evidence are separate checks; the
[previous 12/12 CI result](https://github.com/apurvgautam/pycompute-guard/actions/runs/47770865174)
precedes the final integration of the user-approved MVP scope.
The approved deferral of dedicated reference performance certification
is not a substitute for that benchmark evidence or a claim of passing
those thresholds.

A later publication candidate must be rebuilt and have its **exact
release-version** metadata, artifact contents, notices, installability,
transitive licenses, release notes and name availability rechecked.
Integrated final revision verification and D-08 explicit publication
authorization remain separate gates. This work did not upload, tag,
publish, or change version metadata.
