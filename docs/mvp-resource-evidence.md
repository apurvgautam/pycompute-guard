# Local MVP resource evidence

## Frozen plan before live probe

Candidate `81dee2ac2cb7aa192771f2c2cb816cd32bd3dc60`; source and harness digests are recorded by the runner before and after the run. On the available Docker Desktop aarch64 v2 daemon, use the already-local native image `python:3.12-slim`, inspected as `sha256:dddfd7e07f9d15aeeca61529320492139d21cac7f0070c00609243e51e4e0016`. Run sequentially, with two CPUs, at most 90 seconds per Docker operation:

```sh
python3 tests/resource_certification/run_docker.py --image python:3.12-slim --cpuset 0,1 --controller-version v2 --output tests/resource_certification/evidence/mvp-docker-v2-81dee2a.json
```

The runner pins the inspected image ID; creates only its own unprivileged, network-disabled, read-only, capability-dropped containers with no daemon socket; checks and removes each before the next. Cases request quota/period 150000/100000, 50000/100000 and visible unlimited, respectively, with memory 512, 384 and 640 MiB. Compare kernel readback independently to the request, confirm conservative one-running/two-waiting fallback, worker qualification before invocation, rejection, worker observations and retirement, and cleanup. Preserve a BLOCKED full-matrix result if finite applicability remains unknown. Narrow local conservative behavior can pass only when every applicable non-deferred check and cleanup passes. Separately compare Mac OS readings and CLI/API observations, including invalid overrides. This is not full platform certification or a final-candidate release verdict.

## Results — 2026-12-07 UTC

The exact command above exited **2, BLOCKED**. Raw sanitized evidence: [mvp-docker-v2-81dee2a.json](../tests/resource_certification/evidence/mvp-docker-v2-81dee2a.json), SHA-256 `2e7bdb5edf7ab423c0448d917895e19c43e6f7659a0bbbe710759f90cd5abf72`. Runner source digest `6bd78c14fbd0fb9fa7496a112f0b4b9df562da3ca4cd06010ca985bd90c20151`, harness digest `7b89f4f1c2f9668bdc244aeeb356b092e827f37b5ed3a64574012c86be888f53`; both were unchanged during the run, source tree clean for the measured paths. These digests use the runner's sorted relative-path and per-file hash algorithm. Docker Desktop server 29.4.3, cgroupfs/v2, runc, Linux 6.12.76-linuxkit aarch64; guest 10 logical CPUs and 8321712128 bytes; native image as frozen above, CPython 3.12.15. Image selection was locally inspected and runner pinned its ID; no pull.

| Case | Independent visible `cpu.max` | `memory.max` and effective bytes | Checks / original verdict |
| --- | --- | ---: | --- |
| fractional | `150000 100000` | 536870912 | 55 pass, 1 blocked / BLOCKED |
| sub_one | `50000 100000` | 402653184 | 55 pass, 1 blocked / BLOCKED |
| no_quota | `max 100000` | 671088640 | 54 pass / PASS |

All cases independently observed effective cpuset and affinity `0-1`, matching the request, and reported placement ceiling 2.0, unknown applicable quota, incomplete CPU and memory, and one worker/two waiting slots. The finite ratios 1.5 and 0.5 remained unknown-applicability diagnostics. The unlimited sentinel describes the visible leaf, not hidden ancestors. Positive finite applicability is BLOCKED because the vendor kernel's finite maximum is not independently verified and task/global sched_ext evidence is unavailable; policy 0 alone does not establish applicability. No general sustained CPU capacity follows from the placement bound.

**Narrow conservative behavior: PASS for these three observed cases.** All non-deferred probe checks passed, including non-root/no effective capabilities/no standard Docker socket, kernel setting and memory readback, sanitized partial diagnostics, manual override validation, qualification of one initial worker before user work, worker/launcher context and actual invocation, guard close and observed child retirement. Launcher verification was `verified`, worker verification `partial`, initial checked count 1. Container security configuration matched the plan and each runner-owned container reported cleanup true. A subsequent `docker ps -a --filter label=org.pycompute-guard.resource-certification=true --format '{{.Names}}'` returned no names. This narrower verdict does not change the original full-matrix BLOCKED result, prove full ancestry, or certify broader Linux/Docker support.

## Native Mac observation

`python3 --version`, `uname -smr`, and `sysctl -n hw.logicalcpu hw.memsize` returned CPython 3.14.6, Darwin 25.5.0 arm64, 10 logical CPUs, and 17179869184 bytes. `PYTHONPATH=src python3 -c 'from pycompute_guard import inspect_resources; r=inspect_resources(); print(r.cpu); print(r.memory); print(r.budget)'` matched these host values, with unknown process placement/quota and memory limit, incomplete CPU/memory and automatic one worker/two waiting slots. Host effective CPU 10.0 is a host bound, not verified process allocation. Memory is diagnostic only.

For source CLI diagnostics, local distribution metadata was absent: `PYTHONPATH=src python3 -m pycompute_guard --help` exited 1 with `PackageNotFoundError`. A no-dependency/no-build-isolation install attempt also failed because local `setuptools.build_meta` was unavailable. For the bounded CLI observation only, a temporary metadata directory with project name and version from `pyproject.toml` was added to `PYTHONPATH`, while code continued to load from `src`; this is not an installation test. With `PYTHONPATH=src:/tmp/pcg-p1-cli-metadata`, `python3 -m pycompute_guard inspect` and `inspect --json` exited 0 and matched API values. Human output showed source/scope/unit labels, unknown limits and incompleteness; JSON had schema 1, status `ok`, and matching values. JSON invocations with `--max-workers 0`, `--max-workers 11`, `--max-queue -1`, and an invalid sentinel worker token each exited 2 with sanitized `invalid_configuration`, null budget, and no sentinel echoed; the 11-worker case retained the observed 10-CPU host bound. No claim is made here about clean wheel installation or other platform/interpreter combinations.
