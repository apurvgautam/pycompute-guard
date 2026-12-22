"""Print the offline Kubernetes review plan as JSON. No launch or admission authority."""
from __future__ import annotations

import argparse
import hashlib
from ipaddress import IPv4Address, IPv4Network
import json
from pathlib import Path
import re


# Hash the LF form of the proposed lock. Content changes require explicit review.
PINS_SHA256 = "3e76e9fbe446356be12e1c772bb8bc8971a160d247dc6d5a612c866536957844"
UIDS = {"storage": 10001, "bootstrap": 10001, "coordinator": 10001, "app-a": 10002, "app-b": 10003,
        "operator": 10004, "peer": 10005, "sink": 10006}
PORTS = {"acquire": 8743, "observe": 8744, "settlement": 8745}
ALL = tuple(PORTS.values())
CLIENTS = {"app-a": ALL, "app-b": ALL, "operator": ALL[1:]}
COMMAND = ("python", "/fixture/workload.py")
DEFAULTS = dict(run="review", namespace="pcg-review", node="pcg-review-control-plane",
                coordinator_ip="10.96.0.20", sink_ip="10.96.0.21", bridge_cidr="172.30.240.0/28")


def _pins() -> dict:
    data = Path(__file__).with_name("pins.json").read_bytes()
    if b"\r" in data:
        pairs = data.count(b"\r\n")
        if pairs != data.count(b"\n") or pairs != data.count(b"\r"):
            raise ValueError("unreviewed pin file line endings")
        data = data.replace(b"\r\n", b"\n")
    if hashlib.sha256(data).hexdigest() != PINS_SHA256:
        raise ValueError("unreviewed pin file")
    return json.loads(data)


def _validate(inputs: dict, pins: dict) -> None:
    if inputs.keys() != DEFAULTS.keys() or any(type(v) is not str for v in inputs.values()):
        raise ValueError("expected only the reviewed string inputs")
    run = inputs["run"]
    if (not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,30}[a-z0-9])?", run)
            or inputs["namespace"] != f"pcg-{run}" or inputs["node"] != f"pcg-{run}-control-plane"):
        raise ValueError("expected a short run label, pcg-RUN namespace and pcg-RUN-control-plane node")
    pods = IPv4Network(pins["pod_cidr"])
    services = IPv4Network(pins["service_cidr"])
    bridge = IPv4Network(inputs["bridge_cidr"])
    private = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
    if (str(bridge) != inputs["bridge_cidr"] or bridge.prefixlen != 28
            or not any(bridge.subnet_of(IPv4Network(block)) for block in private)
            or bridge.overlaps(pods) or bridge.overlaps(services)):
        raise ValueError("expected a distinct canonical RFC 1918 /28 for outer bridge review")
    if inputs["coordinator_ip"] == inputs["sink_ip"]:
        raise ValueError("coordinator and sink require distinct addresses")
    for key in ("coordinator_ip", "sink_ip"):
        address = IPv4Address(inputs[key])
        if (str(address) != inputs[key] or address not in services
                or address in (services[0], services[1], services[10], services[-1])):
            raise ValueError("expected a canonical, non-reserved IPv4 Service address")


def _resources(large: bool) -> dict:
    if large:
        return {"requests": {"cpu": "250m", "memory": "192Mi"},
                "limits": {"cpu": "1", "memory": "384Mi"}}
    return {"requests": {"cpu": "100m", "memory": "64Mi"},
            "limits": {"cpu": "500m", "memory": "192Mi"}}


class _Templates:
    def __init__(self, inputs: dict, image: str):
        self.run = inputs["run"]
        self.namespace = inputs["namespace"]
        self.node = inputs["node"]
        self.image = image

    def labels(self, role: str, target: str | None = None) -> dict:
        labels = {"pcg.run": self.run, "pcg.role": role}
        if target:
            labels["pcg.target"] = target
        return labels

    def obj(self, kind: str, name: str, *, api="v1", cluster=False, **fields) -> dict:
        metadata = {"name": name, "labels": {"pcg.run": self.run}}
        if not cluster:
            metadata["namespace"] = self.namespace
        return {"apiVersion": api, "kind": kind, "metadata": metadata, **fields}

    def storage(self) -> list:
        name = f"{self.namespace}-ledger"
        claim = {"storageClassName": name, "accessModes": ["ReadWriteOnce"], "volumeMode": "Filesystem"}
        node = {"key": "kubernetes.io/hostname", "operator": "In", "values": [self.node]}
        return [
            self.obj("StorageClass", name, api="storage.k8s.io/v1", cluster=True,
                     provisioner="kubernetes.io/no-provisioner", reclaimPolicy="Retain",
                     volumeBindingMode="WaitForFirstConsumer"),
            self.obj("PersistentVolume", name, cluster=True, spec={
                **claim, "capacity": {"storage": "256Mi"}, "persistentVolumeReclaimPolicy": "Retain",
                "local": {"path": f"/var/{self.namespace}/ext4/ledger"},
                "nodeAffinity": {"required": {"nodeSelectorTerms": [{"matchExpressions": [node]}]}},
                "claimRef": {"name": "ledger", "namespace": self.namespace},
            }),
            self.obj("PersistentVolumeClaim", "ledger", spec={
                **claim, "volumeName": name, "resources": {"requests": {"storage": "256Mi"}},
            }),
        ]

    def service(self, role: str, target: str, ip: str | None = None) -> dict:
        spec = {
            "type": "ClusterIP", "ipFamilyPolicy": "SingleStack", "ipFamilies": ["IPv4"],
            "selector": self.labels(role, target),
            "ports": [{"name": name, "protocol": "TCP", "port": port, "targetPort": port}
                      for name, port in PORTS.items()],
        }
        if ip:
            spec["clusterIP"] = ip
        return self.obj("Service", target, spec=spec)

    def policies(self) -> list:
        def policy(name, labels, **directions):
            return self.obj("NetworkPolicy", name, api="networking.k8s.io/v1", spec={
                "podSelector": {"matchLabels": labels} if labels else {},
                "policyTypes": [key.title() for key in directions], **directions,
            })

        def rule(direction, role, ports=ALL, target=None):
            # An unqualified podSelector is confined to this namespace.
            return {
                direction: [{"podSelector": {"matchLabels": self.labels(role, target)}}],
                "ports": [{"protocol": "TCP", "port": port} for port in ports],
            }

        policies = [
            policy("default-deny", {}, ingress=[], egress=[]),
            policy("coordinator-in", self.labels("coordinator"),
                   ingress=[rule("from", role, ports) for role, ports in CLIENTS.items()]),
            policy("sink-in", self.labels("sink"),
                   ingress=[rule("from", role) for role in UIDS if role not in ("sink", "storage")]),
        ]
        for role, ports in CLIENTS.items():
            policies.append(policy(f"{role}-out", self.labels(role),
                                   egress=[rule("to", "coordinator", ports)]))
        # Peer egress isolates coordinator ingress denial. Only dummy apps allow
        # peer ingress for positive listener controls around app-to-app denials.
        probes = [rule("to", "coordinator"), rule("to", "sink")]
        for role in ("app-a", "app-b"):
            target = f"test-{role}"
            probes.append(rule("to", role, target=target))
            policies.append(policy(f"{target}-in", self.labels(role, target),
                                   ingress=[rule("from", "peer")]))
        policies.append(policy("peer-out", self.labels("peer"), egress=probes))
        return policies

    def container(self, role, name, mounts, *arguments, large=False) -> dict:
        return {
            "name": name, "image": self.image, "imagePullPolicy": "Never",
            "command": [*COMMAND, *arguments], "resources": _resources(large),
            "securityContext": {
                "runAsUser": UIDS[role], "runAsGroup": UIDS[role], "runAsNonRoot": True,
                "readOnlyRootFilesystem": True, "allowPrivilegeEscalation": False,
                "privileged": False, "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"},
            },
            "volumeMounts": mounts,
        }

    def pod(self, role: str, number=1, *, dummy=False, storage_step: str | None = None) -> dict:
        target = f"test-{role}" if dummy else role
        name = f"{target}-{number}"
        spec = {
            "os": {"name": "linux"}, "nodeSelector": {"kubernetes.io/hostname": self.node},
            "serviceAccountName": role, "automountServiceAccountToken": False,
            "enableServiceLinks": False, "restartPolicy": "Never", "terminationGracePeriodSeconds": 40,
            "hostPID": False, "hostIPC": False, "hostNetwork": False, "shareProcessNamespace": False,
            "volumes": [],
        }
        mounts = []
        if storage_step is None:
            spec["volumes"].extend([
                {"name": "scratch", "emptyDir": {"medium": "Memory", "sizeLimit": "16Mi"}},
                {"name": "signals", "configMap": {"name": f"signals-{name}"}},
            ])
            mounts.extend([{"name": "scratch", "mountPath": "/tmp"},
                           {"name": "signals", "mountPath": "/signals", "readOnly": True}])
        if not dummy and role not in ("peer", "sink", "storage"):
            spec["volumes"].append({"name": "stage", "emptyDir": {"medium": "Memory", "sizeLimit": "1Mi"}})
            receiver_mounts = [{"name": "stage", "mountPath": "/stage"}]
            mounts.append({"name": "stage", "mountPath": "/enrollment", "subPath": "material",
                           "readOnly": True})
            if role == "operator":
                spec["volumes"].extend([
                    {"name": "requests", "emptyDir": {"medium": "Memory", "sizeLimit": "1Mi"}},
                    {"name": "authorization", "configMap": {"name": "authorization"}},
                ])
                receiver_mounts.append({"name": "requests", "mountPath": "/request-stage"})
                mounts.extend([{"name": "requests", "mountPath": "/requests", "subPath": "private"},
                               {"name": "authorization", "mountPath": "/authorization", "readOnly": True}])
            spec["initContainers"] = [self.container(role, "receiver", receiver_mounts, "wait", role)]
        if not dummy and role in ("storage", "bootstrap", "coordinator"):
            spec["volumes"].append({"name": "ledger", "persistentVolumeClaim": {"claimName": "ledger"}})
            mounts.append({"name": "ledger", "mountPath": "/ledger"})
        large = not dummy and role in ("app-a", "app-b", "coordinator")
        arguments = ("pod", role) if storage_step is None else ("storage-rehearsal", storage_step)
        spec["containers"] = [self.container(role, "main", mounts, *arguments, large=large)]
        pod = self.obj("Pod", name, spec=spec)
        pod["metadata"]["labels"] = self.labels(role, target)
        return pod

    def phases(self) -> dict:
        def phase(gate, pods, retire=()):
            return {"requires": gate, "create": pods, "retire_before": list(retire)}

        dummy = ["coordinator", "operator", "app-a", "app-b", "bootstrap"]
        return {
            "controls": phase("separate launch approval and verified platform, audit and admission",
                              [self.pod("sink"), self.pod("peer")]),
            "dummy": phase("control listeners ready", [self.pod(r, dummy=True) for r in dummy]),
            "storage-write": phase("dummy network gates, separately qualified storage helper, verified "
                                   "exclusive ext4 export and no claim consumers. Use only a verified temporary "
                                   "child of the export to test competing flock and SQLite writers, file and "
                                   "directory fsync, commit and uncommitted writer loss with DELETE/EXTRA",
                                   [self.pod("storage", storage_step="write")]),
            "storage-reopen": phase("first rehearsal complete, first consumer retired and unmounted, "
                                    "and independent lock release. Reopen the same verified scratch and "
                                    "check integrity and committed state",
                                    [self.pod("storage", 2, storage_step="reopen")], ["storage-1"]),
            "bootstrap": phase("all dummy gates and both rehearsals passed. Verify both consumers retired and "
                               "unmounted, and lock released. Remove only verified scratch, recheck available "
                               "space as UID 10001, and verify the ledger export is empty",
                               [self.pod("bootstrap")],
                               ["storage-2", "test-coordinator-1", "test-operator-1"]),
            "serving": phase("bootstrap exit, unmount and lock release",
                             [self.pod("operator"), self.pod("coordinator")], ["bootstrap-1"]),
            "enrolled": phase("verified READY (0,0,0)", [self.pod("app-a"), self.pod("app-b")]),
            "replacement": phase("old owner retired, endpoint withdrawn, unmount and lock release",
                                 [self.pod("coordinator", 2)], ["coordinator-1"]),
            "loss": phase("both CLOSED and retired after occupied replacement",
                          [self.pod("app-a", 2), self.pod("app-b", 2)],
                          ["app-a-1", "app-b-1", "test-bootstrap-1", "test-app-a-1",
                           "test-app-b-1", "peer-1", "sink-1"]),
            "fresh": phase("independent retirement proof, authorized recovery and explicit reopening",
                           [self.pod("app-a", 3)], ["app-a-2"]),
        }


def render(**overrides: str) -> dict:
    """Render from explicit synthetic inputs only. Never read client or cluster settings."""
    pins = _pins()
    inputs = {**DEFAULTS, **overrides}
    _validate(inputs, pins)
    templates = _Templates(inputs, pins["placeholder_image"])
    phases = templates.phases()
    address = inputs["coordinator_ip"]
    namespace = templates.obj("Namespace", templates.namespace, cluster=True)
    namespace["metadata"]["labels"].update({
        "pod-security.kubernetes.io/enforce": "restricted",
        "pod-security.kubernetes.io/enforce-version": "v1.37",
    })
    foundation = [
        namespace, *templates.policies(),
        *(templates.obj("ServiceAccount", role, automountServiceAccountToken=False) for role in UIDS),
        templates.service("coordinator", "coordinator", address),
        templates.service("sink", "sink", inputs["sink_ip"]),
        *(templates.service(role, f"test-{role}") for role in ("coordinator", "app-a", "app-b")),
        *templates.storage(),
        templates.obj("ConfigMap", "authorization", data={}),
    ]
    receiver_exec = {}
    for phase in phases.values():
        for pod in phase["create"]:
            name = pod["metadata"]["name"]
            if any(volume["name"] == "signals" for volume in pod["spec"]["volumes"]):
                foundation.append(templates.obj("ConfigMap", f"signals-{name}", data={}))
            if "initContainers" in pod["spec"]:
                role = pod["metadata"]["labels"]["pcg.role"]
                receiver_exec[name] = {
                    "container": "receiver", "command": [*COMMAND, "receive", role],
                    "stdin": True, "tty": False, "stdout": False, "stderr": False,
                }

    return {
        "review_only": True, "pins": pins,
        "kind_settings": {
            "name": templates.namespace, "bridge_cidr": inputs["bridge_cidr"],
            "nodes": [{"role": "control-plane", "image": pins["node_image"]}],
            "networking": {
                "ipFamily": "ipv4", "apiServerAddress": "127.0.0.1", "apiServerPort": 0,
                "disableDefaultCNI": True, "kubeProxyMode": "iptables",
                "podSubnet": pins["pod_cidr"], "serviceSubnet": pins["service_cidr"],
            },
            "calico_review": {"pool": pins["pod_cidr"], "dataplane": "Linux iptables"},
        },
        "signing": {
            "subject_alt_name": f"IP:{address}", "bind_host": "0.0.0.0",
            "authorities": {f"{key}_authorities": [f"{address}:{port}"] for key, port in PORTS.items()},
            "origins": {f"{key}_url": f"https://{address}:{port}" for key, port in PORTS.items()},
        },
        "foundation": foundation, "phases": phases, "receiver_exec": receiver_exec,
        "admission": {
            "phase_order": list(phases),
            "required_external_checks": [
                "Verify actual Service UIDs and allocated IPv4 addresses before signing.",
                "The prebound PV may bind before Pod scheduling. Independently verify PV and PVC UIDs, "
                "their binding and node affinity, and mount and filesystem identity at every handoff.",
                "Kubernetes can inject control-plane Service environment variables with Service links "
                "disabled. Verify no workload API credentials or ambient configuration use.",
                "The storage rehearsal command is a review placeholder. Require separate helper "
                "implementation and qualification before live storage checks.",
                "Qualify operator init creation and verification of the UID/GID 10004-owned 0700 "
                "private directory in /request-stage before the main container mounts it at /requests.",
                "Serialize creates by principal and namespace UID. Require exact admitted templates, "
                "unused names, continuous all-consumer census and verified phase prerequisites.",
                "Bind each Pod UID to sandbox and container IDs. Only allow UID-preconditioned "
                "planned deletion. Require independent retirement, unmount and lock evidence.",
                "Permit only one receiver CONNECT via confidential stdin per verified init identity. "
                "Deny other creates, mutations, exec, attach, debug, impersonation, proxy and forwarding.",
                "Permit only UID-pinned named signal updates with recipient, generation, step and "
                "acknowledgement checks. Reserve authorization for the independent operator.",
                "Close creation and exec and reconcile audit, streams and runtime before app loss "
                "through recovery. Require independent permission to reopen.",
            ],
        },
    }


def _exact(actual, expected) -> bool:
    # Python equality alone would accept e.g. 0 in place of false.
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return actual.keys() == expected.keys() and all(_exact(actual[k], v) for k, v in expected.items())
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(_exact(a, b) for a, b in zip(actual, expected))
    return actual == expected


def validate_review(bundle: dict, **inputs: str) -> None:
    """Compare an entire review document with independently supplied inputs."""
    if not _exact(bundle, render(**inputs)):
        raise ValueError("review document differs from the approved templates")


def check_create(phase: str, template: dict, *, active_names: list[str],
                 used_names: list[str], **inputs: str) -> None:
    """Check one synthetic create against an exact prefix of the planned history.

    Names describe an offline scenario. Absence here cannot prove exit, exclusive
    ownership, stream closure, admission, or any other external gate.
    """
    active = set()
    used = []
    for step, spec in render(**inputs)["phases"].items():
        for retired in spec["retire_before"]:
            active.remove(retired)
        for expected in spec["create"]:
            if step == phase and _exact(template, expected):
                if (not _exact(used_names, used) or type(active_names) is not list
                        or any(type(name) is not str for name in active_names)
                        or len(active_names) != len(active) or set(active_names) != active):
                    raise ValueError("inconsistent active Pods or ordered creation history")
                return
            name = expected["metadata"]["name"]
            active.add(name)
            used.append(name)
    raise ValueError("unexpected phase or Pod template")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for key, default in DEFAULTS.items():
        parser.add_argument("--" + key.replace("_", "-"), default=default)
    try:
        bundle = render(**vars(parser.parse_args()))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps(bundle, indent=2))


if __name__ == "__main__":
    main()
