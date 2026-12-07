# MVP hosted raw evidence verification

**Recorded 2026-12-07; read-only evidence audit.** This supplements
[actual sustained and matrix validation](mvp-actual-validation.md) and
[preregistered matrix repetitions](mvp-matrix-repetition.md), which
previously recorded an HTTP 401 on unauthenticated artifact download.
It is not an authorization to publish, tag, or extend MVP support.

## Hosted repetition matrix: independent raw evidence PASS

- Executed revision: `71a97360bc677f040c055300dedf7a6841c1321e`
  (development version `0.1.0.dev0`), not the subsequently prepared
  release-version commit.
- [Workflow run 47785143934](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934),
  ref `mvp-evidence/phase1-71a9736`, attempt **1**, 12/12 successful jobs
  (including the raw-evidence upload step). No mixing attempts.
- Authorized authenticated download succeeded for all twelve artifacts
  on December 7. This resolves the historical missing-access blocker
  for these raw repetition archives, not any other MVP gate.

### Integrity and matrix identity

The independent read-only verifier parsed the frozen literal node lists from
the executed commit's Git object for `scripts/mvp_repeat.py` (without
importing or running project code). It independently specified the expected
group counts, order and timeouts from the preregistration. It obtained live
job/check annotation metadata and separately downloaded ZIP byte streams
through the authenticated GitHub API. All twelve byte lengths and archive
SHA-256 digests equal their artifact metadata. Each ZIP member was compared
byte-for-byte with the separately retrieved local extraction. No duplicate,
unexpected, missing or unsafe member names, or extra local files, were
found. Each archive has 229 files: 111 report/log pairs, six metadata files,
and `manifest.sha256`. The verifier recomputed the SHA-256 of each
manifest against its exact job's `MVP reliability repetition` notice, and
all 228 indexed file hashes per archive against the corresponding
manifest entries (2,736 indexed files overall). All 12 passed.

All rows below are independently verified `ci-full`, attempt 1. Each
artifact name is `mvp-repetitions-<runner>-python-<minor>-attempt-1`;
the job IDs link to the producing job, and the artifact IDs index the
downloaded ZIPs. The expiry in metadata is 2027-03-07.

| Runner / architecture | Actual CPython | Kernel release / Windows build | Dependency entries | Job ID | Artifact ID |
| --- | --- | --- | ---: | --- | ---: |
| ubuntu-24.04 / x86_64 | 3.11.18 | 7.0.0-1018-aws | 33 | [146513399473](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399473) | 16044753055 |
| ubuntu-24.04 / x86_64 | 3.12.16 | 7.0.0-1018-aws | 32 | [146513399484](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399484) | 16044666341 |
| ubuntu-24.04 / x86_64 | 3.13.18 | 7.0.0-1018-aws | 32 | [146513399570](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399570) | 16045145379 |
| ubuntu-24.04 / x86_64 | 3.14.10 | 7.0.0-1020-azure | 32 | [146513399544](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399544) | 16045716437 |
| macos-15 / arm64 | 3.11.9 | 24.6.0 | 33 | [146513399453](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399453) | 16044422281 |
| macos-15 / arm64 | 3.12.10 | 24.6.0 | 32 | [146513399378](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399378) | 16045545306 |
| macos-15 / arm64 | 3.13.17 | 24.6.0 | 32 | [146513399406](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399406) | 16045096515 |
| macos-15 / arm64 | 3.14.10 | 24.6.0 | 32 | [146513399548](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399548) | 16046051618 |
| windows-2025 / AMD64 | 3.11.9 | 10 / 10.0.26100 | 34 | [146513399052](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399052) | 16044423147 |
| windows-2025 / AMD64 | 3.12.10 | 2025Server / 10.0.26100 | 38 | [146513399651](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399651) | 16046106487 |
| windows-2025 / AMD64 | 3.13.17 | 2025Server / 10.0.26100 | 33 | [146513399519](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399519) | 16045498787 |
| windows-2025 / AMD64 | 3.14.10 | 2025Server / 10.0.26100 | 33 | [146513399510](https://github.com/apurvgautam/pycompute-guard/actions/runs/47785143934/job/146513399510) | 16045529612 |

Every environment records CPython, a standard GIL build
(`gil_disabled_build=false`) with GIL enabled, the above native architectures,
and exact tested SHA. Linux records glibc 2.39, macOS 15.8.2, and Windows
build 10.0.26100 (the Python 3.11 platform API calls it Windows-10; the other
three call it Windows-2025Server). Full kernel version strings and complete
sorted distribution inventories match the sanitized environment and dependency
notices, not merely the expected OS labels. The common 32 dependency entries
include pytest 9.2.0, pytest-asyncio 1.5.0, FastAPI 0.165.2, Starlette 1.10.0,
Uvicorn 0.55.0, httpx 0.29.0, pydantic 2.14.4, mypy 2.4.1 and the development
package 0.1.0.dev0. Additional entries are setuptools 79.0.1 on Linux 3.11,
setuptools 65.5.0 on macOS and Windows 3.11, colorama 0.4.6 on all Windows
rows, and argcomplete 3.8.0, filelock 4.3.2, pipx 1.19.2, platformdirs
4.14.9 and userpath 1.9.2 on Windows 3.12. These are observed dependency
inventories, not minimum-dependency tests or a lockfile.

| Runner / Python minor | SHA-256 of downloaded ZIP (verified against artifact metadata) | SHA-256 of manifest (verified against job notice) |
| --- | --- | --- |
| ubuntu-24.04 / 3.11 | `0c5ab330c8d5f7f0fc7d6a3ceffa7cdb4d129daba2dcf81641ba80a422989726` | `b8a7b5c0bd9831a9311dc708eec881e5bf8bffe30d52da6eb3d23ebd4619b117` |
| ubuntu-24.04 / 3.12 | `50c491b368ad253eb043306723dc6a1aaabe71d5f60d4d2706592b8544d0655e` | `76924c0ece7e2d974bec14e5178d10e2c51bb537ca6f456f288d6bc051640424` |
| ubuntu-24.04 / 3.13 | `7fe3ec8af2b8c410e9d4af6ba32120e5692c6d7f1151a2a43826e77ccc49adde` | `9b9b61d1e9a2e6c81190c42e6b933b936b1dddcd8c91d6950a97bfdac321f527` |
| ubuntu-24.04 / 3.14 | `2ab244a00b9505a5358e9f0c202b83c31aa0858123dceaea11c4134235503a4b` | `db3275d3f4da9993b844b3f3f1c2076ff340445be1e0f06bc8d59303a93d4962` |
| macos-15 / 3.11 | `c6e48d8de0e4c4a589d3fffa09c6db33e4d939c85445462e0d4e99888ae7024a` | `469b2744e9937da3ebf3ca8f9526794eb65b80c2437b43f804c9579272aaf828` |
| macos-15 / 3.12 | `32c6fc4cdfb576b3e7843589414d780b5b011046bf8d581f10e119149fd4c302` | `45ac8c0b00fcfcfb5a68f2eb08535b8593660f3599cb10cf3a2d4b3ee6069d97` |
| macos-15 / 3.13 | `83262407a3818ba1a71b14ca1c0e4a07c653e0392bc2f80650dd8b3c920e09b0` | `0e97879cf1400654eac73e0cd893ea7741f7d6b0ac1ab6a295b310dfb44994ae` |
| macos-15 / 3.14 | `ac68c9687e64bf07d581c9eaba76269d0b5a49d2c653b3c0aad0a595ccdc6855` | `ffdcbb1aa2b1370eeef39d5e9183cf21283e6cb928bb6af2d2cb50ef097a202d` |
| windows-2025 / 3.11 | `c6a90d0442719ad056f05a70b0c8b2243986dfe5fcbb4879962ac51eefe11c00` | `da922c674bccadbd509043517a7816c8d748b2f28fa7f11a767abc387b377898` |
| windows-2025 / 3.12 | `3a0572af73ded6d978ba54404400a67230d26fa32201059bd45c660bcac6a240` | `5e5260dccf4b58de9d9b8f13a30a5002b5a3b419934612338a3461dc46c06d2d` |
| windows-2025 / 3.13 | `ad2ac3d918b9894413c89e083964954aaa646078b0667b4058f16a4fee9a306b` | `13727fe2dfc4de680d5402716d5d7f11518e41ad89a1000d03c2586763d794eb` |
| windows-2025 / 3.14 | `ec77e49aa1aeca27d7bd58547ad8865b043f1836ce75f64d019b342753858909` | `f01bd4203383459bcced80e891ed6d889f5b680a61217626a206cf4f0009c850` |

### Source binding

All pre/post checkout snapshots are equal, clean, report Git status empty
and `matches_head=true`, and have exactly the 90 tracked files of the
executed revision, including all 14 package files. The verifier took the
candidate's file bytes directly from Git blobs and independently computed
every raw-file hash: Linux and macOS match the Git blobs byte-for-byte;
Windows matches the same blobs with checkout CRLF conversion (89/90 file
hashes differ due to conversion, the remaining file is unchanged). The
entire checkout and package SHA-256 map digests were recomputed using
sorted compact JSON and independently matched on every runner:

| Checkout | Checkout input map digest | Package source map digest |
| --- | --- | --- |
| Linux and macOS | `e7763e64aae2691ae427dd07adb696703480845b3a194563e42f0c51d7b584bf` | `b592e3c5b80b33e18e8ef8fe287548c94661b85341d769a355c14e05a7ad6df9` |
| Windows | `9233a992f9433dfb246bbdef993eabb399743ed4c1dd0891cd20473ca56c5688` | `474ec87905e2cfc924721ea50eedd04840b8174ec1369d32c2a0124946d51b4b` |

Every recorded command names its corresponding candidate runner script,
absolute interpreter, group worker, unique external per-iteration report
path and verified source digest. Both provenance proofs in all 1,332
reports match the appropriate package origin and source digest; every
recorded package-module path corresponds to its member of the independently
verified candidate source map, not to the installed wheel. The exact ordered
test paths also resolve within the corresponding candidate checkout.

The evidence documentation baseline `4b312484fc8c86245ec35fd62b3613c001d0a273`
has the same `src` Git tree (`c2e068d1d92a3533baec60fc7454f4e94401a99b`)
and identical repetition runner, workflow, selected test files and conftest
as `71a9736`; the only pyproject change is development-to-release version.
This supports applicability of these particular repetition observations
to the unchanged runtime/test inputs, not a claim that the final wheel,
additional later tests or later checkout revision ran in this repetition
workflow.

### Every iteration and phase

All twelve `plan.json` documents match the exact ordered node lists and
required counts/limits of the preregistration (57 race nodes x 100, 10
real nodes x 10, ten model seeds x 1; 120/180/180 s respective process
limits and 2,700 s overall watchdog). All progress ledgers equal their
summary rows and have the exact prescribed 111 iteration positions;
there are no missing, duplicate, retried or unattempted iterations.
All 1,332 raw JSONL reports have exactly one before-source proof, one
collection event with the exact expected ordered node IDs and resolved
test-file paths, one unqualified passed setup/call/teardown for each
node in order, a single zero session exit, and one after-source proof.
Every subprocess exit is zero, every stdout/stderr log consists of the
expected passing-node progress and matching count, and all summary
verdicts and group totals reconcile with these independently counted
events. Zero skips, xfails, unexpected passes, failed phases, extra
phases, source errors, watchdog interventions or unexpected log
messages were present. The aggregate is:

| Group | Iterations / job | Instances / job | Iterations / matrix | Passing instances / matrix | Passing phases / matrix |
| --- | ---: | ---: | ---: | ---: | ---: |
| Race | 100 | 5,700 | 1,200 | 68,400 | 205,200 |
| Real | 10 | 100 | 120 | 1,200 | 3,600 |
| Model | 1 | 10 | 12 | 120 | 360 |
| **Total** | **111** | **5,810** | **1,332** | **69,720** | **209,160** |

The model test source at the executed revision explicitly loops through
1,000 generated transactions per seed and drains at the end; all 120
seed instances passed (the 120,000 modeled transactions are derived
from this fixed count, not 120,000 separately logged pytest cases).
All iteration wall times recorded by the runner are positive and
below their corresponding watchdog limits; the sum of subprocess
elapsed times per job ranges from 306.99 to 788.93 seconds, below
the 2,700-second budget. These are runner times, not benchmark data.
The only non-notice check annotations are twelve successful upload
jobs' Node.js 20 deprecation notices; GitHub reports forcing that
action to Node.js 24. No failure annotation appeared.

This audit verifies the frozen supported-platform repetition gate's raw
evidence, including test-owned cleanup/retirement assertions. It does not
independently observe remote OS processes outside the recorded test witnesses,
certify resource quotas or quantitative targets, demonstrate real spawn
HTTP load from the fake-backend loopback test, or establish whole-release
acceptance. Separate local observations, exact installed package/wheel checks,
final hosted CI and acceptance review retain their respective scope.

### Local verifier retention

The successful authenticated extraction is retained under
`dist/evidence/hosted-repeat` in the main review checkout; matching artifact
API metadata is `dist/evidence/hosted-repeat-artifacts.json`. A separate local
scratch audit directory, `/tmp/pcg-repeat-raw-audit`, contains all twelve
authenticated ZIPs named by artifact ID, run/job/artifact metadata JSON,
all twelve check-run annotation JSON files, the independent Python
read-only verifier and log. These local retention locations are not
permanent public links. No downloaded code was executed.

| Audit file | SHA-256 |
| --- | --- |
| `verify.py` | `f71e2264d84d5e82b66d676fbbcf117187b1f246c60c20c1e8e7086127aa2b3c` |
| `verify.log` | `57203f95471fcbe6b717735224b88ae84867c8fbe6c70f6da2f15280651ca723` |
| `jobs.json` | `54800b85017617f7544c7af8a57097647e258183c423c807f73adfc10ac971ea` |
| `artifacts.json` | `c7d759a361a3db728b04a2c72367a89ee3c8baca7059cdd15b0d95acf7acbbc0` |
| `run.json` | `dab45b97efd3c30cb2fdb53df7cdc15ee700ff64d8f4a843c66f804739ffe647` |

The retained verifier command was
`python3 /tmp/pcg-repeat-raw-audit/verify.py`, using the candidate Git
objects accessible in the review worktree and the extracted artifacts
in the main checkout. It produced twelve per-job PASS rows and
`TOTAL PASS` with the independently recomputed 69,720 test instances.
