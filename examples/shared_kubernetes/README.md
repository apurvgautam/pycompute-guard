# Kubernetes offline proof of concept

Render and inspect the proposed single-node shared-admission fixture
from a checkout or unpacked source distribution. Python 3.11 or newer
suffices for the renderer. It reads the adjacent pin file and writes a
JSON review bundle to standard output. Cluster access, credentials,
image pulls, and a Kubernetes client are unnecessary.

## Render the review bundle

From the checkout or source archive root:

```sh
pcg_review_dir=$(mktemp -d) || exit 1
python -I examples/shared_kubernetes/render.py > "$pcg_review_dir/bundle.json"
python -m json.tool "$pcg_review_dir/bundle.json"
```

The default inputs describe a synthetic run. The bundle is an offline
document with placeholder images and separate phases rather than a
Kubernetes resource list. It describes one Restricted namespace, an
internal numeric IPv4 Service, per-role traffic rules, a static local
volume and one-use bare Pod templates. Two sequential storage rehearsal
templates have no enrollment or traffic permissions. They precede the
separate bootstrap and coordinator phases. Storage rehearsal commands
are placeholders for later qualification. The retained volume
and a ReadWriteOnce claim describe attachment. Exclusive custody and
safe handoff still require independent observation on the intended
platform. [Pod Security Standards](https://kubernetes.io/docs/concepts/security/pod-security-standards/)
· [NetworkPolicy](https://kubernetes.io/docs/concepts/services-networking/network-policies/)
· [Persistent volume access modes](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#access-modes)

For a distinct synthetic run, pass `--run` with the matching
`--namespace pcg-<run>` and `--node pcg-<run>-control-plane` values.
`--coordinator-ip` and `--sink-ip` select separate IPv4 Service
addresses within the review CIDR. `--bridge-cidr` records a private
outer bridge range for review. The renderer rejects malformed or
overlapping choices and records the intended addresses separately
from actual network and TLS observations.

## Verify the offline helpers

OpenSSL is required only for fresh synthetic enrollment. Use a private
directory for the output packets and a separate private receiving
directory. The ClusterIP must match the reviewed Service address. The
output packets contain disposable fixture credentials.

```sh
pcg_fixture_dir=$(mktemp -d "$HOME/.pcg-offline-kube.XXXXXXXX") || exit 1
pcg_fixture_dir=$(cd "$pcg_fixture_dir" && pwd -P) || exit 1
mkdir -m 700 "$pcg_fixture_dir/stage"
python -I examples/shared_kubernetes/provision.py \
  "$pcg_fixture_dir/enrollment" --cluster-ip 10.96.0.20
python -I examples/shared_kubernetes/workload.py receive app-a \
  --offline-stage "$pcg_fixture_dir/stage" \
  < "$pcg_fixture_dir/enrollment/app-a.json"
```

Only the new `stage/material` directory receives the app A file set.
The signing private key and coordinator ledger are absent from the
output packets. Keep the packet directory private and follow the
fixture's custody requirements when disposing of it.

From the repository checkout, replay the supplied synthetic observations.

```sh
python scripts/shared_kubernetes_evidence.py --example > "$pcg_review_dir/evidence.json"
python scripts/shared_kubernetes_evidence.py "$pcg_review_dir/evidence.json"
```

## Files and scope

| File | Use |
| --- | --- |
| [pins.json](pins.json) | Records the proposed kind, Kubernetes, kubectl and Calico versions, and the artifact identities still needed for a live lock. |
| [render.py](render.py) | Produces the synthetic review bundle and checks its exact phase templates. |
| [provision.py](provision.py) and [workload.py](workload.py) | Hold the fixture-local configuration, receiving and workload helpers. Use disposable paths and dummy material for offline testing. |
| [Dockerfile](Dockerfile) | Describes an image built from an explicitly pinned base and verified local wheels. The offline walkthrough runs no image build. |

The repository's checkout-only evidence script can replay normalized
synthetic observations to check ordering, owner and worker identity,
capacity accounting and teardown decisions. It covers one fixed scenario
with normal cleanup. In that trace, the queued B `acquire.at_ms` models
the coordinator's admission instant on the synthetic clock, so the queue
deadline includes any delay before observing the committed queued row.
A passing replay means the observations agree with the synthetic case.
Real Kubernetes, Docker, TLS and backing-storage measurements remain
separate live prerequisites. The Pod command is inert under this
approval. Running any live cluster stage requires a separate decision
covering the exact toolchain, privilege effects, storage and process
witness, network policy enforcement and failure custody.
