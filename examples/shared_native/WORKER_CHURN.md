# Native two-application churn fixture

This synthetic fixture exercises two separately launched, one-worker Uvicorn
applications. They share one project and a coordinator hard cap of two. Each
app creates its own one-worker Guard and uses one authenticated enrollment
lane. Each slot has a separate credential, fixed estimated byte allocation
and dedicated cgroup v2 leaf. The operator and supervisor run outside both
app leaves.

Use a native Linux x86-64 host with standard-GIL CPython 3.12, an installed
candidate with the FastAPI, shared and coordinator extras, Uvicorn, and
OpenSSL. The fixture runs under an ordinary user. The operator provisions a
bounded cgroup v2 envelope and its dedicated app leaves before starting the
fixture. The coordinator can run in a separate leaf inside that envelope. A
pressure-enabled run requires the coordinator leaf.

Expose the full logical cgroup root at `/sys/fs/cgroup`. Use two empty domain
leaves directly under the envelope. Give the fixture supervisor permission to
move its own children into those leaves. Keep membership and path changes
under the operator's exclusive control throughout the run. The fixture
validates the pinned directory identities, holds their advisory locks, and
checks every witnessed process against its expected cgroup and start identity.
The app and supervisor use the same operator-managed account and execute
trusted fixture code. The application cannot serve as a security boundary
against hostile workloads with the same user's privileges.

Choose fixed per-slot allocations that fit each leaf and the overlapping
finite envelopes after reserving baseline memory and headroom. Keep app and
coordinator resource usage and any external memory producer within the
operator's provisioned limits. The values below are illustrative.

```bash
python scripts/shared_worker_churn.py \
  --envelope /pcg-churn \
  --slots /pcg-churn/app-a /pcg-churn/app-b \
  --coordinator-cgroup /pcg-churn/coordinator \
  --budgets-mib 128 128 \
  --headroom-mib 384 96 96 \
  --trials 10 \
  --report "$HOME/pcg-worker-churn.jsonl"
```

Each trial creates a fresh coordinator domain and enrollment. Both HTTP jobs
enter before the runner rotates through abrupt loss of app A, app B, and both
parents. It records live orphan challenge responses, positive fencing,
retained charges across coordinator reopen, and healthy peer settlement
where one parent survives. It accepts recursive `populated 0` only after
the app and its independently monitored worker and tracker have exited.
It then checks exact-set recovery and a committed CLOSED registration before
permitting a replacement. The healthy peer closes gracefully before its own
replacement. Live replacement grants must survive stale fence and recovery
replays. The report combines process start ticks, pidfd observations, local
Guard reservation samples, authenticated live status, and independent
read-only SQLite queries while the coordinator is stopped.

For the control, omit any coordinator policy file and pass
`--memory-policy-off`. For an adaptive run, supply `--coordinator-policy`
with the candidate-supported `weighted_policy`, `weight`, and `pressure`
fields. Set the pressure envelope and participant groups to the logical
paths used by the coordinator, both apps, and any operator-provisioned
pressure producer. An external producer can use a new private
`--gate-directory` and follow the JSONL `external-barrier` events. The
`both-granted` gate lets the producer witness shrink with two commitments
before the parent failures. A single-loss trial has a `healthy-peer-settled`
gate where the producer can restore capacity for the peer's next admission.
The `coordinator-reopened` gate lets the producer observe startup with
retained occupancy before settlement and recovery continue. Release each
gate by creating the named file after verifying the desired pressure state.
The runner waits up to 18 seconds per gate.
Capture the pressure producer measurements and changes in effective
admission separately.

Keep failure directories private. They may retain synthetic credentials,
coordinator state, logs and evidence. The runner terminates and reaps its
own processes and leaves cgroup provisioning under operator control. Use
`--machine arm64` only for exploratory runs. Record a run as verified only
after the required trials pass on the declared native host configuration.
