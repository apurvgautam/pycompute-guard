# MVP supported-platform repetition evidence

This is the **preregistered runner**, not a report that the repetitions have passed.
It implements the repetition portion of [MVP scope §2](design/07-mvp-release-scope.md)
and uses the controlled test-to-E-case mapping and independent expectations
recorded in [bounded local reliability evidence](mvp-reliability-evidence.md).
The normal CI workflow is unchanged. Full regression, packaging, typing, Docker,
local sustained/load trials, and independent acceptance are separate gates; this
workflow does not certify any live resource limit, benchmark target or release.

## Immutable selection and counts

The authoritative exact node IDs (including each parameterized ordering) are
`RACE_NODES`, `REAL_NODES` and `MODEL_NODES` in
[`scripts/mvp_repeat.py`](../scripts/mvp_repeat.py), emitted to `plan.json`
before execution.

| Group | Test selection | Fresh pytest processes/job | Required passing instances/job |
| --- | --- | ---: | ---: |
| race | The 56 controlled engine, guard trace and FastAPI adapter nodes from the former local `-k` selection, plus the foreign-event-loop ownership node. Includes all four receipt-to-abandonment orders, two result/failure disconnect orders, two ASGI send orders, deadline/timer orderings, uncertain join, startup and shutdown races, backend retained work and failure cases. | 100 | 5,700 (57 × 100) |
| real | Four real spawn lifecycle tests (roundtrip/errors, crash, crash with live peer, repeated abandonment/drain), real spawn trace, raw chunked Uvicorn HTTP/disconnect, real exception/argument/result serialization and closure rejection, and three real partial-startup fault orderings. | 10 | 100 (10 × 10) |
| model | Ten fixed seed nodes (0–9), 1,000 modeled events each, plus final drain. | 1 | 10 (10,000 generated transactions) |
| total | | 111 | 5,810 |

The raw HTTP case uses a real loopback server and fake backend; it is not
evidence of real HTTP + spawn load. The three real partial-startup nodes
(after launch, before manager, initializer crash) are described in
[partial startup fault evidence](mvp-startup-fault.md). Missing or newly
applicable lifecycle cases are not covered by an old plan.

One matrix job per standard-GIL CPython 3.11/3.12/3.13/3.14 combination:

* Linux x86-64: `ubuntu-24.04`, x64.
* macOS arm64: `macos-15`, arm64.
* Windows x86-64: `windows-2025`, x64.

All twelve jobs must independently provide matching revision, actual OS/kernel,
architecture, CPython patch version, standard GIL and dependency versions and
full counts on the same immutable candidate. Do not infer coverage/repetitions
from a green aggregate, from different revisions, from the local smoke or from a
job retried with different dependencies without reviewing raw results.

## Execute deliberately

[`mvp-reliability.yml`](../.github/workflows/mvp-reliability.yml) is triggered
only by an explicit `workflow_dispatch` or a push to a deliberately named
`mvp-evidence/**` branch. It does not run on ordinary pushes or PRs. For an
approved exact candidate a reviewer can dispatch on its selected ref once the workflow exists on the default branch,
or push the immutable candidate SHA to a new evidence branch (if authorized):

```sh
git push origin <candidate-sha>:refs/heads/mvp-evidence/<review-id>
```

Record the run URL, SHA, all twelve job IDs and attempts, constraints and
expected counts **before** accepting evidence. The job verifies the checked-out
SHA against `GITHUB_SHA`. Matrix fail-fast is disabled and at most six jobs
run at once. The job installs the current declared development and FastAPI
extras from the candidate, as does normal CI. The repetition runner explicitly
uses the candidate checkout's source, not the installed wheel (installation
correctness is verified by the separate packaging gate).

Local smoke (one fresh pytest interpreter for each group, still all ten seeds,
not acceptance):

```sh
python -m pip install ".[dev,fastapi]"
python scripts/mvp_repeat.py --smoke --output /path/to/new-smoke-results
```

Full per-platform command (example for the local Mac on Python 3.14; use the
matching OS, machine and minor on the other matrix rows):

```sh
python scripts/mvp_repeat.py --output /path/to/new-full-results \
  --os Darwin --machine arm64 --python 3.14
```

Use an unused directory **outside the checkout** each time. CI uses the
runner's temporary directory for this purpose. The runner records the actual
command for each repetition, removes inherited `PYTEST_ADDOPTS` and
`PYTEST_PLUGINS`, explicitly selects the candidate's pytest configuration and
conftest boundary, sets the checkout as cwd and uses the current interpreter.
It replaces inherited `PYTHONPATH` with the resolved candidate `src`
directory, clears inherited `PYTHONHOME`, and disables/repoints bytecode caching
to a fresh temporary directory. Each pytest process verifies the loaded package
origin, loaded package-module locations, and source digest before/after testing,
as well as actual collected test file paths.

Full mode requires clean checkout status and a Git-normalized blob comparison
of actual tracked files against HEAD (normalization permits platform-specific
line endings); it also detects untracked inputs and ignored extra Python
sources. It records raw SHA-256 for the actual checkout inputs and package
sources before and after, requiring identical snapshots. Any unconfirmed
provenance or mutation fails the run, preserving its records. CI full mode also
requires `GITHUB_ACTIONS=true` and `GITHUB_SHA` matching HEAD. A clean local
full run is explicitly labelled `local-full-noncertifying`; it cannot provide
hosted matrix evidence. Smoke may exercise a staged/dirty candidate, is always
labelled `smoke-noncertifying`, and cannot substitute for a full CI run.
Only complete passing `ci-full` runs are labelled eligible for CI evidence.

## Review raw results, counts and failures

Each repetition runs in a fresh interpreter with explicit node IDs. A pytest
plugin records actual collection and per-node setup, call and teardown reports,
plus session exit. A repetition passes only if:

1. The collection exactly equals the frozen ordered node list and resolved candidate test file paths.
2. There is exactly one unqualified successful report for each of the three
   phases of every node (zero skips, xfails, unexpected passes, failed setup or
   teardown, extra or absent reports).
3. The subprocess and recorded session exits are both zero.
4. Before and after testing, the actual package/module origins and source digest
   match the candidate; the overall pre/post checkout snapshots also match.

Do not treat a pytest exit code of zero as sufficient. A failing or missing
iteration stops that job, preserves its output and counts unstarted repeats as
incomplete. Other matrix jobs continue. No automatic retries or exclusion of
failing seeds/cases.

Every job uploads a separate attempt-numbered artifact, even on a failed
repetition if the runner is still available. It contains:

* `plan.json`: exact ordered node IDs, group counts and bounds.
* `environment.json`: revision, actual OS/kernel, architecture, CPython
  version/GIL build and runtime state, installed distribution names and versions.
* `source-before.json` and `source-after.json`: Git status/HEAD comparison and
  raw SHA-256 maps/digests for checkout files and package sources. A failed
  provenance check is retained and prevents a passing verdict.
* `race-*.log`, `real-*.log`, `model-*.log`: raw stdout and stderr.
* Matching JSONL files: incrementally recorded package/module origin and source
  digest, collection and resolved test paths, node phases and session exit. An abrupt interruption may intentionally leave partial data.
* `progress.json` and `summary.json`: attempted, passing and required
  repetition and test-instance counts per group, actual per-iteration exit,
  elapsed time and data paths. Failure/incompleteness, CI evidence eligibility and noncertifying modes are explicit.
* `manifest.sha256`: SHA-256 of every other evidence file.

Fixed-format sanitized notices/errors in the run logs/check annotations include
the per-job environment and repetition counts plus SHA-256 of
`manifest.sha256`; dependency names/versions are in logs and a separate notice, and the same verdict
and digest are in the job step summary. No workflow credentials or environment
dump are included (checkout does not persist credentials); the raw test output
is from bounded synthetic tests. Download and retain the attempt artifacts in
the independent verifier's evidence collection before their expiration
(configured 90 days, subject to repository retention limits). Verify the
manifest hash against the job annotation and each file hash against the manifest.
For example with the appropriate shell/tool, `sha256sum -c manifest.sha256` on
Linux or `shasum -a 256 -c manifest.sha256` on Mac. Do not splice artifacts from
different attempts, revisions or incomplete jobs to manufacture a pass. Missing
logs, hashes, annotations, jobs, or relevant skipped/failed cases block the
affected gate pending review.

## Safety and limits

Per-process timeout: race 120 s, real/model 180 s. Overall runner watchdog
budget: 45 min, inside the 60-minute hosted job limit. On timeout the runner
attempts best-effort process-tree safety cleanup (POSIX isolated process group
SIGKILL, Windows bounded `taskkill /T /F`, then direct child kill/wait). It **fails**
and stops starting more work; timeout or harness intervention is not proof of
retirement or absence of orphan descendants. Cancellation, hard interruption or
setup failures may leave no final artifact/summary; this is incomplete evidence,
not a passing check.

The test-owned cleanup/PID and active-child witnesses and model/backend ledgers
are those documented in the linked E-case mapping, not an independent OS-wide
orphan census or sustained resource measurement. For acceptance the verifier
must separately establish the actual applicable correctness/cleanup observations
and investigate all failure/uncertainty. This runner does not replace the two
30-minute local reliability trials, the local bounded observational workload or
any deferred positive resource/reference certification.
