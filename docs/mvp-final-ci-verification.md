# MVP final-candidate hosted CI verification

**Reviewed:** 2026-12-07. **Candidate:** `f95f5f7611d4b2d4e8e772901954bb86eea3cd59`.
**Hosted matrix verdict: PASS (12/12).** This is a bounded review of the
candidate's ordinary hosted CI, not P1-G acceptance, the separate repetition
and local evidence gates, Linux live resource certification, or D-08 approval.

## Provenance and review method

The review compared the approved [MVP release scope, §1–2](design/07-mvp-release-scope.md)
with the CI workflow and test sources at the immutable candidate (read using
`git show <candidate>:<path>`), and the authenticated GitHub Actions run
[47795770516, attempt 1](https://github.com/apurvgautam/pycompute-guard/actions/runs/47795770516).
The workflow is CI, branch `main`, and the reviewed workflow blob at that
candidate is `f50deb74ad5989d8ce4780160b6814668d703bf0`
(`.github/workflows/ci.yml`). Review input was the saved authenticated
`gh run view 47795770516 --log` output and jobs API JSON; these are local,
checkout-only evidence, not part of the distributable package:

| Evidence under `dist/evidence/hosted-final-ci/` | SHA-256 |
| --- | --- |
| `pcg-final-ci-47795770516.log` | `06a02a9ea161a7649e673362f0ed8770b295041c53a1d24f883418680a18566a` |
| `jobs.json` | `1970452778bf97c9937c1311b3f5103f3c993d068f730353f833085ab80fa3d4` |

Independently extracted job identity, checkout SHA, step status, runner and
interpreter information, frozen dependencies, pytest collection/summary and
skip lines, type-check output, and packaging outputs from the raw records.
All twelve jobs belong to this run and attempt, have the exact candidate
`head_sha`, and report the same exact candidate SHA in their checkout log.
They completed from 10:00:45 to 10:03:24 UTC on 2026-12-07. All jobs and steps,
including checkout, interpreter setup, environment assertions, dependency
install/record, type check and regression test, concluded successfully.
No raw log content was executed. The summary excludes runner-specific
paths, authentication and other unnecessary environment detail.

## Supported native matrix

The exact expected Cartesian product is Ubuntu 24.04 x86-64, macOS 15 arm64,
and Windows Server 2025 x86-64, each with standard-GIL CPython 3.11–3.14.
Every combination is present exactly once. Each cell collected 484 items;
mypy reported no issues in 14 source files in every cell. The workflow
runs `python -m mypy` under the candidate's strict configuration in
`pyproject.toml`; `python -m pytest -ra -s` runs the full regression
rather than a selected subset.

| CI runner / native architecture | Kernel release / build | CPython patch | Job ID | Pytest passed / skipped | Pytest seconds |
| --- | --- | --- | --- | ---: | ---: |
| Ubuntu 24.04.5 LTS / x86_64 | 7.0.0-1018-aws | 3.11.18 | 146549009118 | 484 / 0 | 48.95 |
| Ubuntu 24.04.5 LTS / x86_64 | 7.0.0-1020-azure | 3.12.16 | 146549009154 | 484 / 0 | 54.53 |
| Ubuntu 24.04.5 LTS / x86_64 | 7.0.0-1020-azure | 3.13.18 | 146549009345 | 484 / 0 | 45.64 |
| Ubuntu 24.04.5 LTS / x86_64 | 7.0.0-1018-aws | 3.14.10 | 146549009365 | 484 / 0 | 46.83 |
| macOS 15.8.2 (24H232) / arm64 | Darwin 24.6.0 | 3.11.9 | 146549008677 | 484 / 0 | 61.39 |
| macOS 15.8.2 (24H232) / arm64 | Darwin 24.6.0 | 3.12.10 | 146549009150 | 484 / 0 | 60.44 |
| macOS 15.8.2 (24H232) / arm64 | Darwin 24.6.0 | 3.13.17 | 146549009358 | 484 / 0 | 63.88 |
| macOS 15.8.2 (24H232) / arm64 | Darwin 24.6.0 | 3.14.10 | 146549009399 | 484 / 0 | 60.55 |
| Windows Server 2025 Datacenter / AMD64 | NT 10.0.26100 | 3.11.9 | 146549009374 | 458 / 26 | 76.35 |
| Windows Server 2025 Datacenter / AMD64 | NT 10.0.26100 | 3.12.10 | 146549009278 | 458 / 26 | 74.29 |
| Windows Server 2025 Datacenter / AMD64 | NT 10.0.26100 | 3.13.17 | 146549009298 | 458 / 26 | 104.09 |
| Windows Server 2025 Datacenter / AMD64 | NT 10.0.26100 | 3.14.10 | 146549009255 | 458 / 26 | 115.85 |

OS and architecture are taken from runner setup and `Record environment`.
Linux reported glibc 2.39. For Windows 3.11, `platform.platform()` calls
the release Windows-10, but the runner setup identifies Server 2025
Datacenter and the identical NT build 10.0.26100; this is not a Windows 10
runner substitution. Mac kernel release is corroborated by the real
`platform.release()` / `platform.version()` fields emitted by the
`tests/test_mvp_repeat.py` regression of `scripts/mvp_repeat.py`
(all four record Darwin 24.6.0, XNU 11417.140.69.713.47.2,
RELEASE_ARM64_VMAPPLE). Some of those test records deliberately alter
OS, revision, Python and GIL fields for fixture purposes; only the
unmodified kernel observations are used here, not their mocked provenance
or outcomes.

All twelve successful environment assertions verify that
`platform.machine()` equals the matrix-specific expected machine,
`platform.python_implementation() == 'CPython'`, and
`not sysconfig.get_config_var('Py_GIL_DISABLED')`. Thus the builds were
standard-GIL CPython as specified; the CI step did not independently print
a runtime GIL-state probe. Interpreter patch is from the actual printed
`sys.version`. The totals are 5,704 passing and 104 platform-inapplicable
skipped instances (5,808 collected across cells), not unique test counts
or evidence of stress repetitions.

## Dependency versions recorded by job

All twelve development freezes installed the candidate checkout as
`pycompute-guard` 0.1.0 from a local file origin. The following exact
30 versioned entries occur in **every** development-environment freeze
(the candidate's `.[dev,fastapi]` install):

```text
annotated-doc==0.0.7
annotated-types==0.8.0
anyio==4.16.0
ast_serialize==0.13.1
build==1.6.1
certifi==2026.11.20
click==8.5.1
fastapi==0.165.2
h11==0.16.0
httpcore==1.0.9
httpx==0.29.0
idna==3.21
iniconfig==2.3.1
librt==0.17.0
mypy==2.4.1
mypy_extensions==1.2.0
opentelemetry-api==1.46.1
packaging==26.4
pathspec==1.1.1
pluggy==1.7.0
pydantic==2.14.4
pydantic_core==2.50.5
Pygments==2.21.0
pyproject_hooks==1.3.3
pytest==9.2.0
pytest-asyncio==1.5.0
starlette==1.10.0
typing-inspection==0.4.5
typing_extensions==4.16.0
uvicorn==0.55.0
```

The following per-job mapping gives every difference from that common
development freeze and the installer versions from the separate clean
wheel-install test's actual `pip list` (a dash means no additional entry
was listed, not an independently asserted missing dependency).

| Runner | CPython minor | Additional development freeze entries | Isolated pip | Isolated setuptools |
| --- | --- | --- | --- | --- |
| Ubuntu | 3.11 | — | 24.0 | 79.0.1 |
| Ubuntu | 3.12 | — | 25.0.1 | — |
| Ubuntu | 3.13 | — | 26.2.2 | — |
| Ubuntu | 3.14 | — | 26.2.2 | — |
| macOS | 3.11 | — | 24.0 | 65.5.0 |
| macOS | 3.12 | — | 25.0.1 | — |
| macOS | 3.13 | — | 26.2.2 | — |
| macOS | 3.14 | — | 26.2.2 | — |
| Windows | 3.11 | colorama 0.4.6 | 24.0 | 65.5.0 |
| Windows | 3.12 | colorama 0.4.6, argcomplete 3.8.0, filelock 4.3.2, pipx 1.19.2, platformdirs 4.14.9, userpath 1.9.2 | 25.0.1 | — |
| Windows | 3.13 | colorama 0.4.6 | 26.2.2 | — |
| Windows | 3.14 | colorama 0.4.6 | 26.2.2 | — |

Actual clean base environments in all cells list only project 0.1.0 and
the installer(s) above. Actual minimum and latest environments in every
cell list respectively FastAPI 0.165.0 and 0.165.2, together with
annotated-doc 0.0.7, annotated-types 0.8.0, anyio 4.16.0, idna 3.21,
opentelemetry-api 1.46.1, pydantic 2.14.4, pydantic_core 2.50.5,
starlette 1.10.0, typing_extensions 4.16.0 and typing-inspection 0.4.5
plus the same project and installer versions. All three `pip check`
outputs per job reported no broken requirements. These are recorded
actual selections, not a full reproducible lockfile or license inventory.

## Skip review and covered behavior

There are zero skips on Ubuntu or macOS. The same 26 skip instances
occur on each Windows job; reviewed at the candidate, every reason is
a POSIX-only fixture or benchmark tool, not unsupported execution of
a Windows guard capability:

| Test file and log line(s) | Instances per Windows cell | Reason and applicability |
| --- | ---: | --- |
| `tests/test_benchmark_calibration.py:83` | 1 | POSIX calibration CLI smoke; local/reference workload tooling, not the guard CLI. |
| `tests/test_benchmark_inputs.py:70,93` | 2 | POSIX local runner CLI argument parsing; not the public guard CLI. |
| `tests/test_benchmark_reference_env.py:69,90,109,120,187,211,261,283` | 18 | POSIX cgroup mount fixture tests of Linux reference-environment observations; parametrized counts 1,1,5,1,1,1,4,4. Windows does not use Linux mount/device/task membership discovery. |
| `tests/test_benchmark_standalone.py:61` | 1 | POSIX-session supervision by the benchmark harness, not the standalone installed guard example. |
| `tests/unit/test_resources.py:163,172,178,186` | 4 | Linux-specific device identity fixtures require `os.major` / `os.minor`; mocked POSIX mount identity tests, not Windows host/affinity detection. |

The skipped benchmark checks use `os.name != "posix"` predicates and
the Linux-only unit fixture skips when POSIX device identity is unavailable.
They ran without skips on all eight applicable Linux/macOS cells. The
Linux fixture class exercises v2 parent limits, v1/hybrid parsing,
threaded/hidden ancestry and invalid membership/device/topology; these
are required deterministic coverage, not certification of an actual
cgroup hierarchy. Windows resource unit tests still passed 14 items
and all 40 public CLI tests. Across the matrix, the raw regression output
shows passing FastAPI adapter (51), partial startup (3), real spawn engine
(4), core, scheduler, and other applicable tests. No supported native
behavior was skipped, and no test failure or unexplained omission was
reported.

All cells built both `pycompute_guard-0.1.0.tar.gz` and
`pycompute_guard-0.1.0-py3-none-any.whl`. The packaging suite's six
tests cover sdist and wheel contents/license/metadata/typing marker, fresh
isolated base/minimum/latest installs and `pip check`, installed-path
import proof and absence of optional FastAPI in the base environment,
standalone example's two expected outputs, and both CLI entry paths in a
clean wheel install outside the checkout. The raw build, install and
three dependency-check outputs per job corroborate the successful
packaging suite; no relevant packaging check skipped.
The adapter integrations in the development environment are separate
from the isolated wheel import/instantiation evidence.

## Verdict against amended §2

| Required hosted portion | Verdict |
| --- | --- |
| 12 exact-candidate native OS/Python cells, architecture/interpreter/GIL build, per-job OS/kernel/patch/dependencies | PASS |
| Strict typing and full applicable regression including real spawn, lifecycle, core/CLI and adapter | PASS |
| Deterministic resource parsing, visible observations and uncertainty fixtures on applicable platforms | PASS |
| Sdist/wheel packaging and isolated base/extra install tests | PASS |
| All reported skips reviewed for applicability; no relevant skip | PASS |

This establishes the ordinary hosted **platform and install matrix** portion
of the gate for the named candidate only. It does not establish the separate
independent Mac OS-reading comparison and CLI audit, Docker Desktop limited
observations and cleanup, E01–E13 adversarial repetition/ledger review,
sustained reliability and workload trials, or complete release-artifact
audit (including strict Twine, release hashes, dependency licenses and
installed real HTTP service); those require their own evidence.
The separate reference certification remains unpassed/deferred; passing
CI is not proof of live finite quota applicability, complete resource
ancestry, dedicated compute envelopes, or latency/throughput claims.
No later revision inherits this exact-candidate CI verdict automatically,
and no gate completion or publication authorization is implied.
