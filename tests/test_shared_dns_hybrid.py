"""Static/unit tests only; actual native Linux engine witness runs separately."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import signal
import sys
from unittest.mock import Mock

import pytest

from scripts.shared_dns_hybrid import (HybridSmoke, check_compose_topology, check_dns_search, check_engine, check_membership,
                                       check_ports, check_private_bridge, cleanup_on_signal, client_source,
                                       provision, published_ports)
from scripts.shared_dns_hybrid_client import Observe, PORTS, hybrid_dns_preflight


def test_ports_only_exact_loopback():
    value = {"HostConfig": {"PortBindings": published_ports(), "PublishAllPorts": False},
             "NetworkSettings": {"Ports": published_ports()}}
    check_ports(value, True)
    with pytest.raises(RuntimeError):
        check_ports(value, False)
    value["HostConfig"]["PortBindings"]["8743/tcp"][0]["HostIp"] = "0.0.0.0"
    with pytest.raises(RuntimeError):
        check_ports(value, True)


@pytest.mark.parametrize("bad", [
    {"OSType": "windows"}, {"Architecture": "aarch64"}, {"KernelVersion": "other"},
    {"OperatingSystem": "Docker Desktop"}, {"SecurityOptions": ["name=rootless"]},
    {"SecurityOptions": ["name=userns"]},
])
def test_host_engine_checks(bad):
    info = {"OSType": "linux", "Architecture": "x86_64", "KernelVersion": "test",
            "OperatingSystem": "Ubuntu", "SecurityOptions": []}
    check_engine(info, "test")
    with pytest.raises(RuntimeError):
        check_engine({**info, **bad}, "test")


@pytest.fixture
def smoke(tmp_path, monkeypatch):
    # Static checks need a receiving identity to construct the Compose model,
    # not a POSIX host. Keep the real identity wherever it is available.
    for name in ("geteuid", "getegid"):
        if not hasattr(os, name):
            monkeypatch.setattr(os, name, lambda: 1000, raising=False)
    return HybridSmoke(tmp_path)


def test_hybrid_override_only_loopback_and_unenrolled_holder(smoke):
    model = json.loads(smoke.override.read_text())
    assert model["networks"] == {"budget": {"internal": False}}
    overrides = model["services"]
    assert overrides["coordinator"] == {"ports": [f"127.0.0.1:{port}:{port}/tcp" for port in PORTS]}
    assert overrides["app-b"] == {"dns_search": ["."]}
    assert set(overrides) == {"coordinator", "app-b", "holder"}
    holder = overrides["holder"]
    assert "volumes" not in holder and "ports" not in holder and holder["networks"] == ["budget"]
    assert holder["read_only"] and holder["cap_drop"] == ["ALL"]


def test_exact_effective_topology():
    project = "fixture"
    model = {"networks": {"budget": {"name": f"{project}_budget", "driver": "bridge", "internal": False}},
             "services": {name: {"networks": {"budget": None}}
                          for name in ("coordinator", "app-a", "app-b", "holder", "operator")}}
    model["services"]["bootstrap"] = {"network_mode": "none"}
    model["services"]["app-b"]["dns_search"] = ["."]
    model["services"]["coordinator"]["ports"] = [
        {"host_ip": "127.0.0.1", "target": port, "published": str(port), "protocol": "tcp"}
        for port in PORTS]
    check_compose_topology(model, project)
    # Compose versions may omit false from their normalized model.
    del model["networks"]["budget"]["internal"]
    check_compose_topology(model, project)
    mutations = [
        lambda m: m["networks"].update(extra={"driver": "bridge"}),
        lambda m: m["networks"]["budget"].update(internal=True),
        lambda m: m["networks"]["budget"].update(external=True),
        lambda m: m["networks"]["budget"].update(enable_ipv6=True),
        lambda m: m["networks"]["budget"].update(driver="host"),
        lambda m: m["networks"]["budget"].update(driver_opts={"example": "custom"}),
        lambda m: m["networks"]["budget"].update(name="borrowed"),
        lambda m: m["services"]["app-b"].pop("dns_search"),
        lambda m: m["services"]["app-b"].update(dns_search=["inherited.example"]),
        lambda m: m["services"]["app-b"].update(dns_search=[".", "inherited.example"]),
        lambda m: m["services"]["app-b"]["networks"].update(extra=None),
        lambda m: m["services"]["app-b"].update(network_mode="host"),
        lambda m: m["services"]["bootstrap"].update(network_mode="host"),
        lambda m: m["services"]["coordinator"]["ports"][0].update(host_ip="0.0.0.0"),
        lambda m: m["services"]["coordinator"]["ports"][0].update(host_ip="::"),
        lambda m: m["services"]["coordinator"]["ports"].append({"host_ip": "127.0.0.1"}),
        lambda m: m["services"]["operator"].update(ports=[{"host_ip": "127.0.0.1"}]),
    ]
    for mutate in mutations:
        candidate = deepcopy(model)
        mutate(candidate)
        with pytest.raises(RuntimeError):
            check_compose_topology(candidate, project)


@pytest.mark.parametrize("search", [None, [], ["inherited.example"], [".", "inherited.example"]])
def test_actual_engine_requires_only_root_search_suffix(search):
    check_dns_search({"DnsSearch": ["."]})
    with pytest.raises(RuntimeError, match="root DNS search suffix"):
        check_dns_search({"DnsSearch": search})


@pytest.mark.parametrize(("search", "accepted"), [
    ("search .", True),
    ("", True),
    ("search inherited.example", False),
    ("search . inherited.example", False),
    ("domain inherited.example", False),
])
def test_hybrid_resolver_rejects_inherited_search_suffix(tmp_path, monkeypatch, search, accepted):
    monkeypatch.delenv("LOCALDOMAIN", raising=False)
    (tmp_path / "hosts").write_text("127.0.0.1 localhost\n")
    (tmp_path / "nsswitch.conf").write_text("hosts: files dns\n")
    (tmp_path / "resolv.conf").write_text(f"nameserver 127.0.0.11\n{search}\noptions ndots:0\n")
    if accepted:
        hybrid_dns_preflight(tmp_path)
        monkeypatch.setenv("LOCALDOMAIN", "inherited.example")
        with pytest.raises(RuntimeError, match="search environment override"):
            hybrid_dns_preflight(tmp_path)
    else:
        with pytest.raises(RuntimeError, match="Unexpected DNS search suffix"):
            hybrid_dns_preflight(tmp_path)


@pytest.fixture
def private_bridge():
    return {"Name": "fixture_budget", "Driver": "bridge", "Scope": "local", "Internal": False,
            "EnableIPv6": False, "EnableIPv4": True, "Ingress": False, "Options": {},
            "Id": "network-id", "Containers": {"coordinator-id": {"EndpointID": "endpoint-id"}},
            "Labels": {"com.docker.compose.project": "fixture", "com.docker.compose.network": "budget"}}


def test_actual_bridge_must_be_owned_ordinary_local_ipv4(private_bridge):
    check_private_bridge(private_bridge, "fixture")
    for change in ({"Internal": True}, {"Driver": "host"}, {"Scope": "global"}, {"EnableIPv6": True},
                   {"EnableIPv4": False}, {"Ingress": True}, {"Options": {"custom": "yes"}},
                   {"Name": "borrowed"}, {"Labels": {"com.docker.compose.project": "fixture"}},
                   {"Labels": {"com.docker.compose.project": "other", "com.docker.compose.network": "budget"}}):
        with pytest.raises(RuntimeError):
            check_private_bridge({**private_bridge, **change}, "fixture")


def test_actual_membership_exact_and_owned(private_bridge):
    value = {"HostConfig": {"NetworkMode": "fixture_budget"},
             "NetworkSettings": {"Networks": {"fixture_budget": {
                 "NetworkID": "network-id", "EndpointID": "endpoint-id"}}}}
    check_membership(value, "coordinator-id", private_bridge)
    mutations = [
        lambda m: m["HostConfig"].update(NetworkMode="host"),
        lambda m: m["NetworkSettings"]["Networks"].update(extra={}),
        lambda m: m["NetworkSettings"]["Networks"]["fixture_budget"].update(NetworkID="other"),
        lambda m: m["NetworkSettings"]["Networks"]["fixture_budget"].update(EndpointID="other"),
    ]
    for mutate in mutations:
        candidate = deepcopy(value)
        mutate(candidate)
        with pytest.raises(RuntimeError):
            check_membership(candidate, "coordinator-id", private_bridge)
    with pytest.raises(RuntimeError):
        check_membership(value, "unowned", private_bridge)


def test_native_final_log_flush_race(smoke):
    smoke.native_log.write_text('{"phase":"first","role":"native"}\n{"phase":')
    final = {"phase": "second", "role": "native"}
    def exit_after_flush():
        with smoke.native_log.open("a") as log:
            log.write('"second","role":"native"}\n')
        return 0
    smoke.native = Mock()
    smoke.native.poll.side_effect = exit_after_flush
    assert smoke.native_phase(1) == final


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_signal_runs_cleanup_and_retains_fixture(tmp_path, sig):
    smoke = Mock()
    previous = signal.getsignal(sig)
    with pytest.raises(SystemExit) as exc:
        with cleanup_on_signal(smoke, tmp_path):
            signal.raise_signal(sig)
    assert exc.value.code == 128 + sig
    smoke.cleanup.assert_called_once()
    assert tmp_path.exists()
    assert signal.getsignal(sig) == previous


def test_container_source_loads_real_helpers_without_running():
    # Execute the source with a non-main globals dict. No transport activity.
    namespace = {"__name__": "synthetic_test", "__package__": None}
    exec(compile(client_source(), "fixture", "exec"), namespace)
    assert namespace["Observe"]("container", "172.28.0.4").host == "coordinator"
    assert namespace["Observe"]("native", "127.0.0.1").host == "127.0.0.1"
    with pytest.raises(RuntimeError):
        Observe("container", "127.0.0.1")
    with pytest.raises(RuntimeError):
        Observe("native", "192.0.2.1")


@pytest.mark.skipif(not hasattr(os, "geteuid") or os.geteuid() == 0,
                    reason="fresh fixture requires POSIX non-root receiving identity")
def test_provision_actual_dual_sans_authorities_and_separate_receivers(tmp_path):
    root = tmp_path.resolve() / "fresh"
    provision(root)
    config = json.loads((root / "coordinator/config.json").read_text())
    native = json.loads((root / "app-a/shared.json").read_text())
    container = json.loads((root / "app-b/shared.json").read_text())
    assert native["domain_id"] == container["domain_id"] == config["domain_id"]
    for listener, port in zip(("acquire", "observe", "settlement"), PORTS):
        assert config["transport"][listener + "_authorities"] == [f"coordinator:{port}", f"127.0.0.1:{port}"]
        assert native[listener + "_url"] == f"https://127.0.0.1:{port}"
        assert container[listener + "_url"] == f"https://coordinator:{port}"
    assert native["ca_file"] == str(root / "app-a/ca.pem")
    assert container["ca_file"] == "/enrollment/ca.pem"
    assert (root / "app-a/ca.pem").read_bytes() == (root / "app-b/ca.pem").read_bytes()
    assert (root / "app-a/slot.token").read_bytes() != (root / "app-b/slot.token").read_bytes()
    assert not list((root / "state").iterdir())
    assert not list(root.rglob("ca.key"))
    for arg, identity in (("-verify_hostname", "coordinator"), ("-verify_ip", "127.0.0.1")):
        subprocess.run(["openssl", "verify", arg, identity, "-CAfile", native["ca_file"],
                        str(root / "coordinator/server.pem")], check=True, timeout=10)


@pytest.mark.skipif(sys.platform == "linux", reason="non-Linux refusal specifically")
def test_native_non_linux_refuses_before_docker(monkeypatch):
    from scripts import shared_dns_hybrid

    def unexpected(*args, **kwargs):
        pytest.fail("Docker must not run off native Linux")

    monkeypatch.setattr(shared_dns_hybrid, "run", unexpected)
    with pytest.raises(RuntimeError, match="actual native Linux"):
        shared_dns_hybrid.preflight()
