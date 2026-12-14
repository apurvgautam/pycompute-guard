"""Unreleased shared opt-in: pure construction, explicit startup and ownership."""
from __future__ import annotations

import asyncio
import builtins
import os
import socket
import subprocess
import sys
from dataclasses import FrozenInstanceError, replace
from typing import get_type_hints

import pytest

from pycompute_guard import (
    ComputeGuard, ConfigurationError, GuardConfig, LifecycleError, SharedConfig,
    UnavailableError,
)
from pycompute_guard import guard as guard_module
from pycompute_guard._coordinator_protocol import Operation

from test_engine import Fake, identity, until
from test_shared_guard_lifecycle import Rpc, close_receipt, enroll, nonce_of, register


def settings() -> SharedConfig:
    return SharedConfig(
        acquire_url="https://127.0.0.1:8743", observe_url="https://127.0.0.1:8744",
        settlement_url="https://127.0.0.1:8745", domain_id="a" * 32, slot_id="slot",
        project_id="project", ca_file="/private/guard/ca", credential_file="/private/guard/slot",
    )


def _unexpected(*args, **kwargs):
    raise AssertionError("Unexpected provisioning")


def _hostname_settings() -> SharedConfig:
    return replace(settings(), acquire_url="https://coordinator.example:8743",
                   observe_url="https://coordinator.example:8744",
                   settlement_url="https://coordinator.example:8745",
                   dns_profile_file="/private/guard/profile.json")


@pytest.mark.asyncio
async def test_hostname_guard_rejects_more_than_one_configured_worker(monkeypatch):
    from pycompute_guard import _coordinator_dns_profile

    monkeypatch.setattr(_coordinator_dns_profile, "claim_dns_profile", _unexpected)
    guard = ComputeGuard(GuardConfig(max_workers=2), shared=_hostname_settings())
    backend = Fake()
    monkeypatch.setattr(guard, "_executor", backend)
    with pytest.raises(ConfigurationError, match="one configured worker"):
        await guard.start()
    assert guard.state == "closed" and backend.report is None


@pytest.mark.asyncio
async def test_hostname_guard_refuses_authenticated_multilane_before_readiness_and_closes(monkeypatch):
    from pycompute_guard import _coordinator_dns_profile

    read_fd, write_fd = os.pipe()
    os.close(write_fd)
    profile = object()
    rpc = Rpc()
    monkeypatch.setattr(_coordinator_dns_profile, "claim_dns_profile", lambda config: (profile, read_fd))

    def provision(config, *, dns_profile):
        assert dns_profile is profile
        return rpc.factory(config)

    monkeypatch.setattr(guard_module, "_provision_shared_rpc", provision)
    guard = ComputeGuard(GuardConfig(max_workers=1), shared=_hostname_settings())
    backend = Fake()
    monkeypatch.setattr(guard, "_executor", backend)
    starting = asyncio.create_task(guard.start())
    attempt = await register(rpc)
    nonce = nonce_of(attempt)
    attempt.registration("ACTIVE", 1, nonce, lanes=2)
    closure = await close_receipt(guard, rpc, nonce)
    assert guard._shared is None and rpc.pins == [] and not backend.submissions
    os.fstat(read_fd)
    closure.registration("CLOSED", 1, nonce, lanes=2)
    with pytest.raises(ConfigurationError, match="one authenticated lane"):
        await asyncio.wait_for(starting, 5)
    with pytest.raises(OSError):
        os.fstat(read_fd)
    assert guard.state == "closed"


def test_public_config_and_construction_are_pure(monkeypatch):
    # These paths need not exist. Construction only performs syntactic
    # validation and neither reads files nor starts network provisioning.
    with monkeypatch.context() as patch:
        patch.setattr(builtins, "open", _unexpected)
        patch.setattr(os, "open", _unexpected)
        patch.setattr(socket.socket, "connect", _unexpected)
        patch.setattr(socket, "getaddrinfo", _unexpected)
        patch.setattr(guard_module, "_provision_shared_rpc", _unexpected)
        shared = replace(
            settings(),
            acquire_url="https://LOCALHOST:08743/",
            observe_url="https://localhost:8744",
            settlement_url="https://LocalHost:8745",
        )
        config = GuardConfig(max_workers=1)
        guard = ComputeGuard(config, shared=shared)
        standalone = ComputeGuard(config)
        explicit_none = ComputeGuard(config, shared=None)

    assert type(shared) is SharedConfig
    assert shared.acquire_url == "https://localhost:8743"
    assert shared.observe_url == "https://localhost:8744"
    assert shared.settlement_url == "https://localhost:8745"
    assert shared.ca_file not in repr(shared) and shared.credential_file not in repr(shared)
    assert guard.shared is shared and guard.config is config
    assert guard.state == standalone.state == explicit_none.state == "new"
    assert standalone.shared is explicit_none.shared is None
    assert get_type_hints(ComputeGuard.__init__)["shared"] == SharedConfig | None
    assert get_type_hints(ComputeGuard.shared.fget)["return"] == SharedConfig | None
    with pytest.raises(FrozenInstanceError):
        shared.domain_id = "b" * 32
    with pytest.raises(AttributeError):
        guard.shared = None
    with pytest.raises(TypeError):
        ComputeGuard(config, shared)
    with pytest.raises(TypeError):
        SharedConfig(
            shared.acquire_url, shared.observe_url, shared.settlement_url,
            shared.domain_id, shared.project_id, shared.slot_id,
            shared.ca_file, shared.credential_file,
        )
    with pytest.raises(TypeError):
        ComputeGuard(shared=shared, rpc_factory=_unexpected)


@pytest.mark.parametrize("invalid", [{}, False, "slot", object()])
def test_guard_rejects_nonconfig_objects(invalid):
    with pytest.raises(ConfigurationError, match="Expected SharedConfig"):
        ComputeGuard(shared=invalid)


@pytest.mark.parametrize("updates", [
    {"acquire_url": "http://127.0.0.1:8743"},
    {"observe_url": "https://127.0.0.1:8743"},
    {"settlement_url": "https://example.invalid:8745"},
    {"domain_id": "private-input"},
    {"project_id": True},
    {"slot_id": "UPPER"},
    {"ca_file": "private-relative-input"},
    {"credential_file": "/private/../input"},
])
def test_public_config_validation(updates):
    with pytest.raises(ConfigurationError) as exc:
        replace(settings(), **updates)
    assert "private" not in str(exc.value)


def test_standalone_import_does_not_load_optional_transport():
    script = """
import sys
from pycompute_guard import ComputeGuard, SharedConfig
from pycompute_guard.cli import main
assert ComputeGuard().shared is None
assert main(["inspect", "--json"]) == 0
for module in (
    "httpx", "httpcore", "h11", "fastapi",
    "pycompute_guard._coordinator_client",
    "pycompute_guard._coordinator_transport",
    "pycompute_guard._shared_rpc",
):
    assert module not in sys.modules, module
"""
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True,
        timeout=10, check=False,
    )
    assert result.returncode == 0, result.stderr.decode()


@pytest.mark.asyncio
async def test_standalone_start_never_calls_shared_provisioner(monkeypatch):
    monkeypatch.setattr(guard_module, "_provision_shared_rpc", _unexpected)
    guard = ComputeGuard(shared=None)
    backend = Fake()
    monkeypatch.setattr(guard, "_executor", backend)
    await guard.start()
    assert guard.shared is None and guard.state == "ready"
    await guard.close()
    assert guard.state == "closed" and backend.shutdown_count == 1


@pytest.mark.asyncio
async def test_public_opt_in_registers_admits_settles_and_closes(monkeypatch):
    config = settings()
    rpc = Rpc()
    # Replace only private production seams, never call _configure_shared.
    monkeypatch.setattr(guard_module, "_provision_shared_rpc", rpc.factory)
    guard = ComputeGuard(GuardConfig(max_workers=1), shared=config)
    backend = Fake()
    monkeypatch.setattr(guard, "_executor", backend)
    assert not rpc.factory_calls and rpc.pending.empty()
    nonce = await enroll(guard, rpc)
    assert guard.shared is config and rpc.factory_calls == [config]

    # Like config/state, shared is bound to the owner while the guard lives.
    with pytest.raises(LifecycleError, match="different process or event loop"):
        await asyncio.to_thread(lambda: guard.shared)

    work = asyncio.create_task(guard.run(identity, 42))
    acquire = await rpc.take(Operation.ACQUIRE)
    assert not backend.submissions
    wait_ms = int(acquire.request.fields["wait_ms"])
    acquire.lane("GRANTED", wait_ms)
    await until(lambda: len(backend.submissions) == 1)
    backend.finish(0)
    assert await asyncio.wait_for(work, 5) == 42
    complete = await rpc.take(Operation.COMPLETE)
    assert complete.request.fields["reason"] == "RETIRED"
    complete.lane("SETTLED", wait_ms, reason="RETIRED")
    closing = asyncio.create_task(guard.close())
    close = await close_receipt(guard, rpc, nonce)
    close.registration("CLOSED", 1, nonce)
    await asyncio.wait_for(closing, 5)
    assert guard.state == "closed" and guard.shared is config
    assert rpc.pending.empty() and not rpc.inflight


@pytest.mark.asyncio
async def test_public_shared_start_rejects_unsupported_platform(monkeypatch):
    guard = ComputeGuard(shared=settings())
    backend = Fake()
    monkeypatch.setattr(guard, "_executor", backend)
    monkeypatch.setattr(guard_module.sys, "platform", "darwin")
    with pytest.raises(ConfigurationError, match="requires Linux"):
        await guard.start()
    assert guard.state == "closed" and backend.report is None


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_name", ["httpx", "unrelated_httpx_dependency"])
async def test_public_shared_start_missing_optional_dependency(monkeypatch, missing_name):
    guard = ComputeGuard(shared=settings())
    backend = Fake()
    monkeypatch.setattr(guard, "_executor", backend)
    monkeypatch.setattr(guard_module.sys, "platform", "linux")
    original_import = builtins.__import__

    def missing_httpx(name, *args, **kwargs):
        if name == "httpx":
            raise ModuleNotFoundError("secret error text", name=missing_name)
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", missing_httpx)
    if missing_name == "httpx":
        with pytest.raises(ImportError, match=r"pycompute-guard\[shared\]") as exc:
            await guard.start()
    else:
        with pytest.raises(UnavailableError, match="Compute capacity unavailable") as exc:
            await guard.start()
    assert "secret" not in str(exc.value) and exc.value.__suppress_context__
    assert guard.state == "closed" and backend.report is None
