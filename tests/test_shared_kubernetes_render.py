"""Structural tests for the opt-in plan. No client, API server or live credentials."""
import json
from pathlib import Path
import socket
import subprocess

import pytest

from examples.shared_kubernetes import render


@pytest.fixture
def plan():
    return render.render()


def resources(plan, kind):
    return {obj["metadata"]["name"]: obj for obj in plan["foundation"] if obj["kind"] == kind}


def pods(plan):
    for phase in plan["phases"].values():
        yield from phase["create"]


def test_inert_deterministic_review(monkeypatch, tmp_path, capsys):
    def unexpected(*args, **kwargs):
        pytest.fail("attempted external access")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KUBECONFIG", "ignored")
    monkeypatch.setattr(subprocess, "Popen", unexpected)
    monkeypatch.setattr(socket, "socket", unexpected)
    monkeypatch.setattr("sys.argv", ["render.py"])
    render.main()
    first = capsys.readouterr().out
    render.main()
    assert first == capsys.readouterr().out
    assert not list(tmp_path.iterdir())
    plan = json.loads(first)
    render.validate_review(plan)
    assert plan["review_only"] is True and {"kind", "apiVersion", "items"}.isdisjoint(plan)
    pins = plan["pins"]
    assert pins["unresolved"] and pins["status"] == "offline-review-only"
    assert pins["node_image"].startswith("kindest/node:v1.37.0@sha256:")
    settings = plan["kind_settings"]
    assert settings["nodes"] == [{"role": "control-plane", "image": pins["node_image"]}]
    assert settings["networking"] == {
        "apiServerAddress": "127.0.0.1", "apiServerPort": 0, "ipFamily": "ipv4",
        "disableDefaultCNI": True, "kubeProxyMode": "iptables",
        "podSubnet": "10.244.0.0/16", "serviceSubnet": "10.96.0.0/16",
    }
    assert settings["calico_review"] == {"pool": "10.244.0.0/16", "dataplane": "Linux iptables"}


def test_unreadable_or_modified_lock_fails(monkeypatch, tmp_path):
    monkeypatch.setattr(render, "__file__", str(tmp_path / "render.py"))
    with pytest.raises(FileNotFoundError):
        render.render()
    (tmp_path / "pins.json").write_text("{}")
    with pytest.raises(ValueError, match="pin file"):
        render.render()


def test_pin_hash_accepts_lf_and_crlf_only(monkeypatch, tmp_path, plan):
    original = Path(render.__file__).with_name("pins.json").read_bytes().replace(b"\r\n", b"\n")
    monkeypatch.setattr(render, "__file__", str(tmp_path / "render.py"))
    lock = tmp_path / "pins.json"
    crlf = original.replace(b"\n", b"\r\n")
    for data in (original, crlf):
        lock.write_bytes(data)
        assert render.render() == plan

    for data in (crlf.replace(b"\r\n", b"\n", 1), crlf.replace(b"\r\n", b"\r", 1),
                 original + b"\n", crlf + b"\r\n"):
        lock.write_bytes(data)
        with pytest.raises(ValueError, match="pin file"):
            render.render()


@pytest.mark.parametrize("inputs", [
    {"run": "../run"}, {"run": "X"}, {"namespace": "default"}, {"node": "other"},
    {"image": "moving:latest"}, {"service_cidr": "0.0.0.0/0"}, {"bridge_cidr": "10.244.2.0/28"},
    {"bridge_cidr": "10.96.0.0/28"}, {"bridge_cidr": "127.0.0.0/28"}, {"bridge_cidr": "10.5.4.3/28"},
    {"bridge_cidr": "10.0.0.0/16"}, {"bridge_cidr": "10.0.0.0/255.255.255.240"},
    {"coordinator_ip": "10.96.0.21"}, {"sink_ip": "10.96.0.20"},
])
def test_disallowed_overrides(inputs):
    with pytest.raises(ValueError):
        render.render(**inputs)


@pytest.mark.parametrize("value", [
    None, 17, True, "None", "localhost", "::1", "10.96.0.0", "10.96.0.1", "10.96.0.10",
    "10.96.255.255", "10.96.0.020", "10.96.0.20:8743", "10.97.0.2", "10.244.0.4", "10.96.0.3\n",
])
def test_invalid_service_identities(value):
    for field in ("coordinator_ip", "sink_ip"):
        with pytest.raises(ValueError):
            render.render(**{field: value})


def test_signing_service_and_dummy_selectors():
    address = "10.96.1.72"
    inputs = dict(run="case-2", node="pcg-case-2-control-plane", namespace="pcg-case-2",
                  coordinator_ip=address, sink_ip="10.96.1.73", bridge_cidr="192.168.10.0/28")
    plan = render.render(**inputs)
    render.validate_review(plan, **inputs)
    with pytest.raises(ValueError):
        render.validate_review(plan)
    services = resources(plan, "Service")
    assert set(services) == {"coordinator", "sink", "test-coordinator", "test-app-a", "test-app-b"}
    assert services["coordinator"]["spec"]["clusterIP"] == address
    assert services["sink"]["spec"]["clusterIP"] == inputs["sink_ip"]
    routes = {"acquire": 8743, "observe": 8744, "settlement": 8745}
    for target, service in services.items():
        spec = service["spec"]
        assert spec["selector"] == {"pcg.run": "case-2", "pcg.role": target.removeprefix("test-"),
                                    "pcg.target": target}
        assert spec["type"] == "ClusterIP" and spec["ipFamilyPolicy"] == "SingleStack"
        assert spec["ipFamilies"] == ["IPv4"]
        assert spec["ports"] == [{"name": key, "port": p, "targetPort": p, "protocol": "TCP"}
                                 for key, p in routes.items()]
    assert plan["signing"] == {
        "subject_alt_name": f"IP:{address}", "bind_host": "0.0.0.0",
        "authorities": {f"{key}_authorities": [f"{address}:{p}"] for key, p in routes.items()},
        "origins": {f"{key}_url": f"https://{address}:{p}" for key, p in routes.items()},
    }


def test_directional_permissions_are_exact_even_for_replicas(plan):
    policies = resources(plan, "NetworkPolicy")
    assert policies.pop("default-deny")["spec"] == {
        "podSelector": {}, "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": [],
    }
    targets = {pod["metadata"]["labels"]["pcg.target"]: pod["metadata"]["labels"] for pod in pods(plan)}

    def matches(selector):
        assert set(selector) == {"matchLabels"}
        labels = selector["matchLabels"]
        assert labels["pcg.run"] == "review" and labels["pcg.role"]
        selected = {key for key, value in targets.items() if labels.items() <= value.items()}
        assert selected
        return selected

    edges = set()
    for policy in policies.values():
        spec = policy["spec"]
        [direction] = spec["policyTypes"]
        assert set(spec) == {"podSelector", "policyTypes", direction.lower()}
        ingress = direction == "Ingress"
        field = "from" if ingress else "to"
        for rule in spec[direction.lower()]:
            assert set(rule) == {field, "ports"}
            [peer] = rule[field]
            assert set(peer) == {"podSelector"}
            for local in matches(spec["podSelector"]):
                for remote in matches(peer["podSelector"]):
                    src, dst = (remote, local) if ingress else (local, remote)
                    for port in rule["ports"]:
                        assert port == {"port": port["port"], "protocol": "TCP"}
                        edges.add((direction, src, dst, port["port"]))

    expected = set()
    for src in targets:
        role = targets[src]["pcg.role"]
        for port in (8743, 8744, 8745):
            if role not in ("sink", "storage"):
                expected.add(("Ingress", src, "sink", port))
            if role == "peer":
                expected.add(("Egress", src, "sink", port))
                for dst in ("test-app-a", "test-app-b"):
                    expected.update((d, src, dst, port) for d in ("Ingress", "Egress"))
            for dst in ("coordinator", "test-coordinator"):
                if role == "peer":
                    expected.add(("Egress", src, dst, port))
                if role in ("app-a", "app-b") or (role == "operator" and port != 8743):
                    expected.update((d, src, dst, port) for d in ("Ingress", "Egress"))
    assert edges == expected


def test_local_volume_prebinding_and_namespace(plan):
    assert {obj["kind"] for obj in plan["foundation"]} == {
        "Namespace", "NetworkPolicy", "ServiceAccount", "Service", "StorageClass",
        "PersistentVolume", "PersistentVolumeClaim", "ConfigMap",
    }
    namespace = "pcg-review"
    for obj in [*plan["foundation"], *pods(plan)]:
        assert obj["metadata"]["labels"]["pcg.run"] == "review"
        if obj["kind"] not in {"Namespace", "StorageClass", "PersistentVolume"}:
            assert obj["metadata"]["namespace"] == namespace
    assert resources(plan, "Namespace")[namespace]["metadata"]["labels"] == {
        "pcg.run": "review", "pod-security.kubernetes.io/enforce": "restricted",
        "pod-security.kubernetes.io/enforce-version": "v1.37",
    }
    [storage] = resources(plan, "StorageClass").values()
    [volume] = resources(plan, "PersistentVolume").values()
    [claim] = resources(plan, "PersistentVolumeClaim").values()
    assert storage["provisioner"] == "kubernetes.io/no-provisioner"
    assert storage["volumeBindingMode"] == "WaitForFirstConsumer"
    pv, pvc = volume["spec"], claim["spec"]
    assert pv["storageClassName"] == pvc["storageClassName"] == storage["metadata"]["name"]
    assert pv["volumeMode"] == pvc["volumeMode"] == "Filesystem"
    assert pv["accessModes"] == pvc["accessModes"] == ["ReadWriteOnce"]
    assert pv["persistentVolumeReclaimPolicy"] == storage["reclaimPolicy"] == "Retain"
    assert pv["capacity"] == pvc["resources"]["requests"] == {"storage": "256Mi"}
    assert pv["local"] == {"path": "/var/pcg-review/ext4/ledger"}
    assert pv["claimRef"] == {"namespace": namespace, "name": claim["metadata"]["name"]}
    assert pvc["volumeName"] == volume["metadata"]["name"]
    assert pv["nodeAffinity"]["required"]["nodeSelectorTerms"] == [{"matchExpressions": [
        {"key": "kubernetes.io/hostname", "operator": "In", "values": ["pcg-review-control-plane"]},
    ]}]


def test_bare_pod_roles_receivers_and_boundaries(plan):
    uids = {"storage": 10001, "bootstrap": 10001, "coordinator": 10001, "app-a": 10002, "app-b": 10003,
            "operator": 10004, "peer": 10005, "sink": 10006}
    accounts = resources(plan, "ServiceAccount")
    assert set(accounts) == set(uids)
    assert all(account["automountServiceAccountToken"] is False for account in accounts.values())
    signals = resources(plan, "ConfigMap")
    assert all(obj["data"] == {} for obj in signals.values())
    assert set(signals) == {"authorization", *(f"signals-{pod['metadata']['name']}" for pod in pods(plan)
                                             if pod["metadata"]["labels"]["pcg.role"] != "storage")}
    receivers = {}
    for pod in pods(plan):
        assert pod["kind"] == "Pod"
        name = pod["metadata"]["name"]
        role = pod["metadata"]["labels"]["pcg.role"]
        dummy = name.startswith("test-")
        enrolled = not dummy and role not in ("peer", "sink", "storage")
        spec = pod["spec"]
        assert spec["nodeSelector"] == {"kubernetes.io/hostname": "pcg-review-control-plane"}
        assert spec["serviceAccountName"] == role and spec["os"] == {"name": "linux"}
        assert spec["restartPolicy"] == "Never" and spec["terminationGracePeriodSeconds"] == 40
        assert "securityContext" not in spec
        for field in ("automountServiceAccountToken", "enableServiceLinks",
                      "hostPID", "hostIPC", "hostNetwork", "shareProcessNamespace"):
            assert spec[field] is False
        [main] = spec["containers"]
        volumes = {v["name"]: v for v in spec["volumes"]}
        mounts = {m["mountPath"]: m for m in main["volumeMounts"]}
        if role == "storage":
            action = {"storage-1": "write", "storage-2": "reopen"}[name]
            assert main["command"] == ["python", "/fixture/workload.py", "storage-rehearsal", action]
            paths = {"/ledger"}
        else:
            assert main["command"] == ["python", "/fixture/workload.py", "pod", role]
            assert volumes["scratch"]["emptyDir"] == {"medium": "Memory", "sizeLimit": "16Mi"}
            assert volumes["signals"]["configMap"] == {"name": f"signals-{name}"}
            assert mounts["/signals"] == {"name": "signals", "mountPath": "/signals", "readOnly": True}
            paths = {"/signals", "/tmp"}
        if not dummy and role in ("storage", "coordinator", "bootstrap"):
            paths.add("/ledger")
            assert volumes["ledger"] == {"name": "ledger", "persistentVolumeClaim": {"claimName": "ledger"}}
            assert mounts["/ledger"] == {"name": "ledger", "mountPath": "/ledger"}
        if enrolled:
            [init] = spec["initContainers"]
            assert init["command"] == ["python", "/fixture/workload.py", "wait", role]
            receiver_mounts = [{"name": "stage", "mountPath": "/stage"}]
            assert volumes["stage"]["emptyDir"] == {"medium": "Memory", "sizeLimit": "1Mi"}
            paths.add("/enrollment")
            assert mounts["/enrollment"] == {"name": "stage", "mountPath": "/enrollment",
                                             "readOnly": True, "subPath": "material"}
            receivers[name] = {"container": "receiver", "stdin": True, "tty": False,
                               "stdout": False, "stderr": False,
                               "command": ["python", "/fixture/workload.py", "receive", role]}
            if role == "operator":
                paths.update({"/requests", "/authorization"})
                receiver_mounts.append({"name": "requests", "mountPath": "/request-stage"})
                assert mounts["/requests"] == {"name": "requests", "mountPath": "/requests", "subPath": "private"}
                assert mounts["/authorization"]["readOnly"] is True
                assert volumes["authorization"]["configMap"] == {"name": "authorization"}
                assert volumes["requests"]["emptyDir"] == {"medium": "Memory", "sizeLimit": "1Mi"}
            assert init["volumeMounts"] == receiver_mounts
        else:
            assert "initContainers" not in spec
        assert set(mounts) == paths
        assert len(paths) == len(main["volumeMounts"]) == len(spec["volumes"])
        assert {m["name"] for m in mounts.values()} == set(volumes)
        for container in [main, *spec.get("initContainers", [])]:
            assert set(container) == {"name", "image", "imagePullPolicy", "command",
                                      "securityContext", "resources", "volumeMounts"}
            assert container["image"] == "example.invalid/pcg/fixture@sha256:" + "0" * 64
            assert container["imagePullPolicy"] == "Never"
            assert container["securityContext"] == {
                "runAsUser": uids[role], "runAsGroup": uids[role], "runAsNonRoot": True,
                "readOnlyRootFilesystem": True, "allowPrivilegeEscalation": False,
                "privileged": False, "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"},
            }
            large = enrolled and role in ("app-a", "app-b", "coordinator") and container is main
            assert container["resources"] == {
                "requests": {"cpu": "250m" if large else "100m", "memory": "192Mi" if large else "64Mi"},
                "limits": {"cpu": "1" if large else "500m", "memory": "384Mi" if large else "192Mi"},
            }
    assert plan["receiver_exec"] == receivers


def test_phase_history_never_has_two_consumers(plan):
    active = {}
    used = []
    owners = []
    order = ["controls", "dummy", "storage-write", "storage-reopen", "bootstrap", "serving",
             "enrolled", "replacement", "loss", "fresh"]
    assert plan["admission"]["phase_order"] == order
    for phase in order:
        spec = plan["phases"][phase]
        assert spec["requires"]
        for name in spec["retire_before"]:
            del active[name]
        for pod in spec["create"]:
            render.check_create(phase, pod, active_names=list(active), used_names=used)
            name = pod["metadata"]["name"]
            assert name not in used
            used.append(name)
            active[name] = any("persistentVolumeClaim" in v for v in pod["spec"]["volumes"])
            if active[name]:
                owners.append((phase, name))
            assert sum(active.values()) <= 1
    assert owners == [("storage-write", "storage-1"), ("storage-reopen", "storage-2"),
                      ("bootstrap", "bootstrap-1"), ("serving", "coordinator-1"), ("replacement", "coordinator-2")]


def test_storage_rehearsal_requires_both_handoffs(plan):
    phases = plan["phases"]
    dummy = [pod["metadata"]["name"] for step in ("controls", "dummy") for pod in phases[step]["create"]]
    [reopen] = phases["storage-reopen"]["create"]
    [bootstrap] = phases["bootstrap"]["create"]

    with pytest.raises(ValueError, match="ordered creation history"):
        render.check_create("storage-reopen", reopen, active_names=dummy, used_names=dummy)
    with pytest.raises(ValueError, match="inconsistent active Pods"):
        render.check_create("storage-reopen", reopen, active_names=[*dummy, "storage-1"],
                            used_names=[*dummy, "storage-1"])

    before_bootstrap = [name for name in dummy if name not in ("test-coordinator-1", "test-operator-1")]
    with pytest.raises(ValueError, match="ordered creation history"):
        render.check_create("bootstrap", bootstrap, active_names=before_bootstrap, used_names=[*dummy, "storage-1"])
    for lingering in ("storage-1", "storage-2"):
        with pytest.raises(ValueError, match="inconsistent active Pods"):
            render.check_create("bootstrap", bootstrap, active_names=[*before_bootstrap, lingering],
                                used_names=[*dummy, "storage-1", "storage-2"])


def test_unretired_reused_and_out_of_order_templates_fail(plan):
    used = []
    active = []
    for phase in ("controls", "dummy", "storage-write", "storage-reopen", "bootstrap", "serving", "enrolled"):
        spec = plan["phases"][phase]
        for name in spec["retire_before"]:
            active.remove(name)
        for pod in spec["create"]:
            active.append(pod["metadata"]["name"])
            used.append(pod["metadata"]["name"])
    [replacement] = plan["phases"]["replacement"]["create"]
    with pytest.raises(ValueError):
        render.check_create("replacement", replacement, active_names=active, used_names=used)
    active.remove("coordinator-1")
    for names, history in [(active, used[::-1]), (active, used[:-1]), (active, used + ["coordinator-2"]),
                           (active + ["other"], used), (active + active[:1], used)]:
        with pytest.raises(ValueError):
            render.check_create("replacement", replacement, active_names=names, used_names=history)
    with pytest.raises(ValueError):
        render.check_create("serving", replacement, active_names=active, used_names=used)
    replacement["spec"]["volumes"].append({"name": "bypass", "hostPath": {"path": "/var"}})
    with pytest.raises(ValueError):
        render.check_create("replacement", replacement, active_names=active, used_names=used)


@pytest.mark.parametrize("modify", [
    lambda p: p["phases"]["serving"]["retire_before"].clear(),
    lambda p: p["phases"]["enrolled"]["create"][0]["spec"].update(automountServiceAccountToken=0),
    lambda p: p["foundation"].append({"kind": "RoleBinding"}),
    lambda p: p["signing"].update(subject_alt_name="DNS:coordinator"),
    lambda p: p["receiver_exec"]["app-a-1"].update(command=["sh"]),
    lambda p: p["admission"]["required_external_checks"].clear(),
    lambda p: resources(p, "Service")["coordinator"]["spec"].update(externalIPs=["192.168.1.1"]),
    lambda p: resources(p, "NetworkPolicy")["peer-out"]["spec"]["egress"].append({}),
])
def test_drift_fails_closed(plan, modify):
    modify(plan)
    with pytest.raises(ValueError):
        render.validate_review(plan)
