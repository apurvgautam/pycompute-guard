# Native Linux: two enrolled applications, one shared budget

This is a **synthetic, non-root, same-trusted-UID** walkthrough of the unreleased
shared-admission API and coordinator CLI. It uses independent processes,
independent enrolled project/slot identities and verified TLS on loopback.
It needs no Docker, daemon socket, Redis, external database or proxy. The
coordinator stores its own ledger on a protected local filesystem.

It is **not** a production account-isolation recipe: the demo's processes
share one trusted Unix UID, so OS ownership/mode bits do not isolate them
from one another. Do not use this setup for untrusted apps, real credentials,
or a real budget domain. See the trust boundary below.

## 1. Prepare the fresh demo

Use native Linux, Python 3.11+, OpenSSL (with `req -addext` support), a
checkout of the matching shared-enabled candidate, and a protected home
directory. All path ancestors must be owned by root or the receiving UID,
must not allow group/other writes, and must not be symlinks; `/tmp` is not
suitable. Run the following from the repository root as an ordinary user,
in a shell with the candidate's virtual environment active:

```sh
python -m pip install '.[coordinator]'
umask 077
DEMO="$HOME/pcg-shared-demo"
python examples/shared_native/provision.py --directory "$DEMO" --global-slots 1
pycompute-guard inspect --max-workers 1 --max-queue 1
```

Choose a **new**, nonexistent absolute directory name. The provisioner
refuses reuse and never deletes existing files, even on failure. It generates
an independent synthetic random domain ID, one random credential per
slot and an independent random admin credential, a short-lived local CA,
and a server key and certificate with IP SAN `127.0.0.1`. The CA signing key
stays in the operator directory. Credential copies, private keys and config
are protected by the restrictive umask, and the directories are mode 0700.
Credentials are not placed in environment variables, command arguments or
JSON. The sample uses ports 8743 (acquire), 8744 (observe), 8745
(settlement), with all three listeners explicitly bound to `127.0.0.1`.
If those ports are occupied, choose unused unprivileged ports using
`--ports ACQUIRE OBSERVE SETTLEMENT` before provisioning and substitute them
in the status examples below.

**G=1 is an explicit operator choice for this isolated demo**, not derived
from the coordinator's cgroup or worker count. Each of the two projects has
cap 1, each slot has one lane, each project/slot queue is capped at 1, and
the global queue cap is 2. Each app independently requests one local worker
and one waiting entry. The coordinator grants at most G simultaneous
permits; these are not OS CPU reservation guarantees, and worker startup,
coordinator and application overhead also need CPU and memory headroom.

## 2. Bootstrap and run the coordinator

For this new synthetic domain only, verify that the state directory is
empty and that no processes already own or can execute work against the
domain. Bootstrap is explicit, offline, and does **not** verify exclusive
containment or process death itself. Never bootstrap an existing or uncertain
domain to clear counts.

In terminal 1 (with the same environment and `DEMO` value):

```sh
pycompute-guard coordinator bootstrap --config "$DEMO/server/config.json"
pycompute-guard coordinator serve --config "$DEMO/server/config.json"
```

Leave `serve` running in the foreground. A starting message is not proof of
readiness. In an operator terminal, define a read-only status helper with
the pinned deployment CA and independent admin credential file:

```sh
DEMO="$HOME/pcg-shared-demo"
status() {
  pycompute-guard coordinator status \
    --observe-url https://127.0.0.1:8744 \
    --domain-id "$(cat "$DEMO/operator/domain-id")" \
    --ca-file "$DEMO/operator/ca.pem" \
    --credential-file "$DEMO/operator/credential" "$@"
}
status --json
```

Check for `result.readiness == "READY"`, `active == 0` and `queued == 0`.
This committed snapshot does not guarantee future admission. No TLS
verification override or fallback is used.

## 3. Submit independent workloads

In terminal 2:

```sh
DEMO="$HOME/pcg-shared-demo"
python examples/shared_native/app.py --config "$DEMO/app-a/shared.json" --seconds 12
```

As soon as A prints its worker-start message, in terminal 3:

```sh
DEMO="$HOME/pcg-shared-demo"
python examples/shared_native/app.py --config "$DEMO/app-b/shared.json" --seconds 1
```

The app prints its process ID and the spawned worker's ID; B can start its
guard while A holds the permit but must not start its user callable until a
grant becomes available. While A runs, use the operator terminal to
`status --json`. With sufficient overlap expect `global_limit=1`,
`active=1`, `queued=1`; then B starts after A's grant settles. Each process
drains/closes its guard after printing a synthetic checksum. This is a
time-based CPU demonstration, not a performance benchmark. If you missed
the overlap, rerun the apps only after their previous processes have exited
and their registrations have closed; do not share credentials between live
incarnations.

An app can inspect only its own slot using its credential:

```sh
pycompute-guard coordinator status --observe-url https://127.0.0.1:8744 \
  --domain-id "$(cat "$DEMO/operator/domain-id")" \
  --ca-file "$DEMO/app-a/ca.pem" --credential-file "$DEMO/app-a/credential" --json
```

## 4. Drain, inspect, stop

Let both app commands exit normally. Check the aggregate snapshot with
`status --json` for zero active/queued and inspect slots individually with
`status --slot-id slot-a --json` and `status --slot-id slot-b --json`.
Do not equate a caller's result, timeout or disconnection with settlement,
or a zero count alone with physical containment. Interrupt the coordinator
in its foreground terminal (Ctrl-C) only once the demo apps have drained.
Wait for it to exit and retain the state, config and credential files.
To inspect persistent state after restart, use `serve` again with the same
config, not `bootstrap`. Check status again.

Uncertain or unretired work is not reclaimed by restarting the coordinator,
waiting a fixed time, or removing files. If a run fails, do not reset it,
rerun a provisioner on its state, or treat an app's exit as containment
proof. An authorized operator must establish independent containment for
the affected generation and the exact charged set before considering
fencing/recovery. This example deliberately performs no recovery or
automatic process control.

## Trust boundary for an actual deployment

Use separate pre-existing restricted OS service identities and protected
receiving-side directories for the coordinator, each app, and the operator.
Provision each slot credential by a secure out-of-band handoff to the
coordinator and **only that slot's** app; copy it into separately owned
regular files mode 0400/0600, not links or a globally shared file. Provision
the admin credential only to the coordinator and operator. App processes
receive their own slot identity, explicit domain and HTTPS origins, and a
trusted CA certificate; no admin credential, private signing/server keys,
other app credential, coordinator JSON or SQLite/state access. Protect path
ancestors and verify file ownership/modes on each receiving side. Adjust
absolute config paths to match the receiving identity and verify port and
OS exposure separately. Keep the CA signing key offline from services,
and plan explicit expiry/rotation and checked service restarts. Do not
transport secrets through unprotected environment variables, arguments,
logs or ordinary chat. Actual operating-system isolation, host budgeting,
failure/recovery and reference performance need independent deployment
verification; successful execution of this synthetic demo is not that proof.
