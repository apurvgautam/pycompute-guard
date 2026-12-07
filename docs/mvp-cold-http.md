# MVP local cold-spawn light HTTP observation

2026-12-07; observation of the existing protected HTTP app on candidate
`c70782b` plus the isolated observer and its tests (no guard/server changes).
This supplements [local workload observations](mvp-local-observations.md):
those HTTP blocks begin only after readiness, so they do not observe light
traffic during initial guard worker-spawn qualification. This is **local,
descriptive E13 evidence**, not reference certification, startup-availability
guarantee, a latency target, or independent approval of P1-G or release.

## Method and reproduction

Run from the checkout, with CPython 3.11+ on Linux or macOS and the benchmark
HTTP dependencies installed (the recorded run below used CPython 3.14.6,
macOS 26.5.1 arm64, FastAPI 0.165.1, Uvicorn 0.55.0, HTTPX 0.29.0).

```sh
export PYTHONPATH="$PWD/src"
python -m pytest -q tests/test_mvp_cold_http.py tests/test_benchmark_guard_trace.py
python -m benchmarks.mvp_cold_http --output /tmp/pcg-cold-http-new
```

Use a new output directory; never overwrite raw evidence. The observer
starts exactly three separate, sequential, fresh instances of the existing
`benchmarks.server` protected app, using one spawned worker and zero queue,
an OS-assigned bound IPv4 localhost port, and no external target, proxy,
redirect or concurrent traffic. It observes the instance's own port file
before readiness, then makes only `GET /light` attempts, at most one at a
time, pausing at least 50 ms after each unsuccessful terminal observation;
there is no catch-up rate. Each attempt has a 100 ms client deadline
(including connection establishment); at most 200 attempts and a 10 s
startup watchdog per instance. Stop at the first HTTP 200 with correct
`{"status":"ok"}`; cleanly request SIGTERM, allow at most 5 s for exit and 2 s
for process group disappearance before escalation, and observe the dedicated
group again with a bounded wait. A denied existence probe is unknown,
not disappearance. Forced cleanup, missing observations, missing readiness
or correct light response, or no send during qualification invalidate the
trial. A timeout is an observation, not itself a failure of the guard.
The exit status is 0 only for three valid observations. All retained raw
files in a completed run, including invalid trials, are indexed by SHA-256.

The launch, bound-port observation, attempt indices, request API invocation
("send") and terminal timestamps, outcomes, status/body and transport-error
type (plus refusal errno if detected) are logged. The clock used is the
process-wide native monotonic clock shared on this host by the client and
server; the existing server explicitly selects CPython's asyncio loop,
whose owner `loop.time()` uses that monotonic clock. The existing server
records `server.jsonl` lifecycle ready/closed and a separate finalized,
zero-drop owner trace whose `starting` → `ready` state events delimit guard
qualification. The owner transition to ready follows the actual initial
worker qualification probes, and `guard-resources.json` confirms exactly
one initial worker checked. No compute workload, synthetic overload, or
startup delay is introduced by this observer. The readiness clock refers
to the guard/server lifecycle, not a signal that a socket is already
accepting requests; a bound port is not yet a listening service.

An attempt is classified by its invocation and terminal clocks relative to
the guard interval and server ready event. A connection refusal,
unavailable connection, HTTP 503 or client timeout is counted separately
from successful response latency. A send API invocation does not imply
that a TCP handshake, HTTP transmission or route invocation actually
occurred during qualification. A correct response crossing the ready
boundary includes time spent waiting for service; it is not pre-ready
successful HTTP service, a post-ready service time, or evidence of
pre-ready availability. All timing observations are same-host descriptive
intervals, not latency percentiles or predictions.

## Actual three-trial observation

Recorded commands (the venv was already available; exact source and
dependency metadata and command arrays are retained):

```sh
cd /tmp/pycompute-guard-p1-mvp-cold-http
export PYTHONPATH="$PWD/src"
P=/tmp/pycompute-guard-verify-G8cZPy-env/bin/python
E=/tmp/pcg-cold-http-final.B8myhl
"$P" -m pytest -q tests/test_mvp_cold_http.py tests/test_benchmark_guard_trace.py
"$P" -m benchmarks.mvp_cold_http --output "$E/run"
"$P" "$E/review-raw.py" "$E/run" "$PWD"
```

Focused tests: **42 passed**. Observation exit 0; all three trials valid
with at least one send API invocation during qualification, correct first
light terminal after server and guard readiness, one initial worker checked,
and cleanly reconciled guard/server lifecycle. No connection refusals,
other connection-unavailable errors or HTTP non-success responses observed.
This macOS run observed timeouts instead of connection refusals; do not
infer that the same transport pattern holds on other hosts.

| Trial | Guard qualification (ms) | Attempts | Sends during qualification | Timeouts (all terminal during qualification) | Correct HTTP 200 | First correct attempt send-to-terminal (ms) |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 329.509 | 3 | 3 | 2 | 1 | 43.135 |
| 2 | 227.642 | 2 | 1 | 1 | 1 | 98.680 |
| 3 | 296.975 | 3 | 2 | 2 | 1 | 56.181 |

Raw clock correlation (ms relative to guard `starting`; a negative send
offset means before that transition). All three correct responses started
as client attempts during qualification and completed after guard and
server lifecycle ready. **No successful response completed before guard
ready.** There are no pre-ready success latency samples; timeout durations
are not success latencies.

| Trial / attempt index | Send (ms) | Terminal (ms) | Outcome |
|---|---:|---:|---|
| 1/0 | 4.336 | 107.242 | client timeout |
| 1/1 | 158.066 | 269.932 | client timeout |
| 1/2 | 326.593 | 369.728 | correct HTTP 200 |
| 2/0 | -12.259 | 89.470 | client timeout |
| 2/1 | 141.078 | 239.758 | correct HTTP 200 |
| 3/0 | -15.589 | 88.977 | client timeout |
| 3/1 | 141.865 | 243.658 | client timeout |
| 3/2 | 294.485 | 350.665 | correct HTTP 200 |

Each guard owner stream contains 5 contiguous events: starting, ready,
closing, shutdown_proven, closed; zero waiting, active and pending
ownership, no application compute attempts, finalized without drops.
Each server records ready then closed, returned -15 on requested SIGTERM
(the existing Uvicorn shutdown behavior), and its own dedicated spawn
process group was explicitly gone. No external forced cleanup in the
three final trials. Each raw server log contains the Python resource
tracker warning about 9 semaphore objects to clean up at shutdown,
also present in the previous protected HTTP blocks. This symptom is
retained: a closed owner trace and disappeared process group are not proof
of absence of leaked OS resources, nor does the warning alone establish
that a semaphore remained after tracker cleanup. It is not a claim of
leak-free shutdown or a completed resource-certification check.

### Supplementary shutdown warning investigation

Two additional isolated, bounded localhost startup probes compared teardown
mechanisms, using the same existing protected server and unchanged guard.
They are separate diagnostic observations, not pooled with the three-trial
result. The first repeated the observer with SIGINT in place of SIGTERM
(the same server CLI, an external probe script substituted only the parent
cleanup routine). The second wrapped only Uvicorn's serve loop with a
watcher for a private stop file in its own fresh evidence directory. After
a correct light response the watcher set `server.should_exit = True`,
allowing ordinary lifespan shutdown and normal interpreter return, without
a signal. The wrapper called the original `benchmarks.server.main()`; no
core/server implementation files were changed.

| Termination method | Fresh trials | Guard/server closed, group gone | Server exit | Resource tracker warning |
|---|---:|---|---:|---|
| Requested SIGTERM (original evidence) | 3 | 3/3 | -15 | 3/3, 9 semaphore objects to clean up each |
| Requested SIGINT | 1 | yes | -2 | none (KeyboardInterrupt traceback retained) |
| Programmatic normal `should_exit` | 1 | yes | 0 | none (empty server stderr/stdout) |

The SIGINT supplemental qualification took 229.928 ms (2 client
timeouts and 1 correct light; 2 sends in qualification); the ordinary
teardown supplemental qualification took 99.269 ms (1 timeout and 1
correct light; 1 send in qualification). Both observer assessments had
no invalid reasons. Independent raw spot checks found the same five
owner events with no drops, lifecycle ready/closed, a qualifying send
and correct response after server ready, and all groups again explicitly
absent. Both supplemental hash indexes verified. No forced cleanup.

The observed warning is associated here with SIGTERM being re-raised
after Uvicorn lifespan shutdown; when Python's SIGINT/KeyboardInterrupt
path or an ordinary interpreter return could complete interpreter
teardown, the warning was absent in the one trial each. This supports a
shutdown-mechanism distinction, not a general guarantee of semaphore
absence (no direct OS semaphore inventory or exhaustive fault test).
The original SIGTERM warning files have not been removed, suppressed or
reclassified as warning-free.

To reproduce the two probes from the same checkout, use the retained
scripts with the same interpreter and `PYTHONPATH="$PWD/src:$PWD"`,
passing a fresh output directory as the sole argument. Evidence paths:

- `/tmp/pcg-cold-http-sigint.RLgOPP/`: `probe.py`, `probe.log`, `run/` and
  `evidence.sha256` digest
  `d0989c805815f3ab63fdebdc1663a3c308cf7f8d104e055e7e63210cdf010f5c`.
- `/tmp/pcg-cold-http-normal.329gGj/`: `probe.py`, `normal-server.py`,
  `probe.log`, `run/` and `evidence.sha256` digest
  `7671a062367ad5b7d1f321033e701dd15b0a2093494b21042f5b03d7ccf12252`.

## Raw retention and independent reproducibility

Complete final raw run: `/tmp/pcg-cold-http-final.B8myhl/run/`.
Its `sha256.json` (35 indexed raw/derived files, excluding itself) digest:
`55a06a3dd4683d40dcf8c63710e038102920421321cfbae608136abe1c8a9257`.
The source manifest within `plan.json` covers 26 benchmark/core files;
observer SHA-256:
`886b1f93d69401d0e922a00a5c13d5f03958c924cf801452ca3ed80d45ae2a49`.

Supplementary raw review (not the separate final candidate verifier) at
`$E/review-raw.py` and its stdout `$E/review-raw.log` imports no guard or
benchmark implementation. It rechecked all raw hashes and source hashes,
every port/attempt clock and outcome against guard and server events,
one-worker startup report, uninterrupted owner sequence/counters/state,
shutdown proof, and all three process-group IDs again with `killpg(pid,0)`
(explicitly absent). Its output provides all clock-correlation values above.

Development observations are preserved separately, not silently discarded
or pooled:

- `/tmp/pcg-cold-http.IIpkvL/run/`: first prototype using a 500 ms deadline;
  exit 1, two of three lacked a send within the guard qualification
  interval (single attempts invoked before starting, crossing readiness).
  Raw summary and hash index preserved. The observation deadline was
  shortened to enable multiple bounded attempts while startup is in
  progress, not to change guard behavior.
- `/tmp/pcg-cold-http.5ixAHO/run/`: 100 ms pilot; three valid observations;
  raw summary and hash index preserved.
- `/tmp/pcg-cold-http-final.mnJY2c/run/`: interrupted hardening run; first
  server recorded ready/closed but a transient macOS PermissionError from
  the existence probe escaped the original cleanup code, so no run
  summary/index. All original partial files preserved. A later explicit
  group probe returned ESRCH. The final observer records unknown
  permission states rather than treating them as gone and retries within
  the bounded group watchdog.

`$E/all-run-index.txt` indexes the original pilot/interrupted files,
the final run's index and raw-review files, digest
`053730e7ec24ce100cf3f66513525b4ac37ae50d2bdf3255d970188cb09cd6ec`.
Keep the full directories together with the actual source; hashes are
integrity aids, not signatures. The final three valid observations are
not a performance sample selected from the earlier prototypes.

**Scoped result:** light attempts during actual protected spawn
qualification were observed, including unavailable time (client timeouts)
and recovery to correct HTTP light responses only after readiness. This
supplies the previously missing local cold-start HTTP observation without
changing the app's readiness contract; it does not assert availability
while starting, cover HTTP under CPU pressure (separate evidence), or
authorize release.
