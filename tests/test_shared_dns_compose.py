"""Unit-level validation of evidence helpers; no Docker or real DNS traffic."""
from pathlib import Path
import os

import pytest

from scripts.shared_dns_compose import address_of, check_change
from scripts.shared_dns_witness import embedded_dns_preflight, resources, Resources


def test_resource_sample_only_counts_live_descriptor_targets(tmp_path, monkeypatch):
    (tmp_path / "fd").mkdir()
    (tmp_path / "task").mkdir()
    (tmp_path / "task/1").mkdir()
    (tmp_path / "task/2").mkdir()
    (tmp_path / "status").write_text("VmRSS:\t123 kB\nVmHWM:\t456 kB\n")
    for fd in ("1", "2", "3"):
        (tmp_path / "fd" / fd).touch()

    def readlink(path):
        if path.name == "3":
            raise FileNotFoundError
        return {"1": "socket:[123]", "2": "/dev/null"}[path.name]

    monkeypatch.setattr(os, "readlink", readlink)
    assert resources(tmp_path) == Resources(2, 2, 1, 123, 456)


@pytest.fixture
def etc(tmp_path):
    (tmp_path / "hosts").write_text("127.0.0.1 localhost\n")
    (tmp_path / "nsswitch.conf").write_text("hosts: files dns\n")
    (tmp_path / "resolv.conf").write_text("nameserver 127.0.0.11\noptions ndots:0\n")
    return tmp_path


def test_embedded_resolver_requires_expected_preflight(etc):
    embedded_dns_preflight(etc)


@pytest.mark.parametrize(("file", "extra"), [
    ("hosts", "127.0.0.1 COORDINATOR.\n"),
    ("resolv.conf", "nameserver 8.8.8.8\n"),
    ("resolv.conf", "search example.test\n"),
    ("nsswitch.conf", "hosts: dns files\n"),
])
def test_embedded_resolver_rejects_unexpected_config(etc, file, extra):
    with (etc / file).open("a") as stream:
        stream.write(extra)
    with pytest.raises(RuntimeError):
        embedded_dns_preflight(etc)


def test_address_checks_reject_unproven_change_and_other_network():
    network = "owned_budget"
    endpoint = {"IPAddress": "192.0.2.5", "Aliases": ["coordinator"]}
    container = {"NetworkSettings": {"Networks": {network: endpoint}}}
    assert address_of(container, network, coordinator=True) == "192.0.2.5"
    with pytest.raises(RuntimeError):
        address_of(container, network, coordinator=False)
    with pytest.raises(RuntimeError):
        address_of(container, "foreign", coordinator=True)
    with pytest.raises(RuntimeError):
        check_change("192.0.2.5", "192.0.2.6", "192.0.2.5")
    with pytest.raises(RuntimeError):
        check_change("192.0.2.5", "192.0.2.6", "192.0.2.6")
    check_change("192.0.2.5", "192.0.2.5", "192.0.2.6")
