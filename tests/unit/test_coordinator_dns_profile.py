"""Profile membership and duplicate enrollment claims without an external resolver."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import replace
import json
import os
from types import SimpleNamespace

import pytest

from pycompute_guard import ConfigurationError, SharedConfig, _coordinator_dns_profile as profile
from pycompute_guard import _coordinator_files as files


def _settings():
    return SharedConfig(
        acquire_url="https://coordinator.example:8743",
        observe_url="https://coordinator.example:8744",
        settlement_url="https://coordinator.example:8745",
        domain_id="a" * 32, project_id="project", slot_id="dns",
        ca_file="/private/ca.pem", credential_file="/private/dns.token",
        dns_profile_file="/private/dns-profile.json",
    )


def _manifest():
    return {
        "schema_version": 1, "profile": "mixed-docker-nss-v1", "domain_id": "a" * 32,
        "project_id": "project", "slot_id": "dns", "hostname": "coordinator.example",
        "bridge_subnet": "172.20.0.0/16", "bridge_gateway": "172.20.0.1",
    }


@pytest.mark.parametrize("change", [
    {"project_id": "other"}, {"slot_id": "other"}, {"schema_version": True},
    {"domain_id": "b" * 32}, {"hostname": "other.example"},
    {"bridge_gateway": "172.21.0.1"}, {"bridge_subnet": "127.0.0.0/8"},
    {"bridge_subnet": "172.20.0.1/16"}, {"bridge_subnet": "172.20.0.0/255.255.0.0"},
    {"unchecked": True},
])
def test_profile_rejects_nonmatching_enrollment_or_invalid_bridge(change):
    with pytest.raises(ConfigurationError):
        profile._parse(json.dumps(_manifest() | change).encode(), _settings())


def test_profile_rejects_out_of_profile_host_port():
    config = replace(_settings(), observe_url="https://coordinator.example:9444")
    with pytest.raises(ConfigurationError):
        profile._parse(json.dumps(_manifest()).encode(), config)


def test_profile_checks_nss_and_exact_routes_and_bounds_connection_targets(monkeypatch):
    values = {
        "nsswitch.conf": [["hosts:", "files", "dns"]],
        "hosts": [["127.0.0.1", "localhost"]],
        "resolv.conf": [["search", "."], ["nameserver", "127.0.0.11"],
                        ["options", "ndots:0", "timeout:5", "attempts:1", "edns0"]],
        "route": [["head"], ["eth0", "00000000", "010014AC", "0003", "0", "0", "0", "00000000", "0", "0", "0"],
                  ["eth0", "000014AC", "00000000", "0001", "0", "0", "0", "0000FFFF", "0", "0", "0"]],
    }
    monkeypatch.setattr(profile, "_check_platform", lambda: None)
    monkeypatch.setattr(profile, "_read_rows", lambda path, **kwargs: values[path.name])
    parsed = profile._parse(json.dumps(_manifest()).encode(), _settings())
    parsed.verify_runtime()
    assert parsed.allows_address("172.20.0.2")
    for address in ("172.20.0.0", "172.20.0.1", "172.20.255.255", "172.21.0.2", "127.0.0.1"):
        assert not parsed.allows_address(address)

    mutations = (
        ("nsswitch.conf", [["hosts:", "files", "mdns", "dns"]]),
        ("hosts", [["127.0.0.1", "COORDINATOR.EXAMPLE."]]),
        ("resolv.conf", [["nameserver", "127.0.0.11"], ["nameserver", "8.8.8.8"], values["resolv.conf"][-1]]),
        ("route", values["route"] + [["eth1", "00000000", "010016AC", "0003", "0", "0", "0", "00000000", "0", "0", "0"]]),
    )
    for name, invalid in mutations:
        original, values[name] = values[name], invalid
        with pytest.raises(ConfigurationError):
            parsed.verify_runtime()
        values[name] = original


def test_public_dns_coordinator_permits_offline_bootstrap_but_requires_bridge_to_serve(monkeypatch):
    identity_checks = []
    monkeypatch.setattr(profile, "_check_container", lambda: identity_checks.append(True))
    monkeypatch.setattr(profile, "_read_rows", lambda path: [["head"]])
    profile.verify_dns_coordinator(serving=False)
    with pytest.raises(ConfigurationError):
        profile.verify_dns_coordinator(serving=True)
    assert identity_checks == [True, True]


@pytest.mark.skipif(os.name != "posix", reason="requires actual file locking")
def test_profile_claim_refuses_writable_mount_and_duplicate_inode(monkeypatch, tmp_path):
    artifact = tmp_path / "manifest"
    artifact.write_bytes(json.dumps(_manifest()).encode())
    readonly = False

    @contextmanager
    def hold(path, kind, policy):
        assert path == _settings().dns_profile_file and kind is files.FileKind.DNS_PROFILE
        with artifact.open("rb") as stream:
            yield SimpleNamespace(fd=stream.fileno(), opened=SimpleNamespace(data=stream.read()))

    monkeypatch.setattr(profile, "_check_platform", lambda: None)
    monkeypatch.setattr(profile.sys, "platform", "linux")
    monkeypatch.setattr(profile._DnsProfile, "verify_runtime", lambda self: None)
    monkeypatch.setattr(files, "_hold_protected_file", hold)
    monkeypatch.setattr(os, "fstatvfs", lambda fd: SimpleNamespace(f_flag=os.ST_RDONLY if readonly else 0))
    with pytest.raises(ConfigurationError):
        profile.claim_dns_profile(_settings())
    readonly = True
    _, fd = profile.claim_dns_profile(_settings())
    try:
        with pytest.raises(ConfigurationError):
            profile.claim_dns_profile(_settings())
    finally:
        os.close(fd)
    _, fd = profile.claim_dns_profile(_settings())
    os.close(fd)
