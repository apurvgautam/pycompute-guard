"""Strict bounded pure configuration and canonical policy identity."""
from __future__ import annotations

import hashlib
import json
from dataclasses import FrozenInstanceError, replace

import pytest

from pycompute_guard._coordinator_config import (
    CONFIG_MAX_BYTES,
    CoordinatorConfig,
    SharedConfig,
    SlotConfig,
    normalize_authority,
    normalize_origin,
    parse_coordinator_config,
    semantic_digest,
    validate_domain_id,
    validate_id,
    validate_path,
)
from pycompute_guard.errors import ConfigurationError

DOMAIN = "0f" * 16


def _server() -> dict:
    return {
        "schema_version": 1,
        "domain_id": DOMAIN,
        "state_dir": "/var/lib/coordinator",
        "global_limit": 10,
        "projects": [
            {
                "id": "b",
                "slots": [
                    {"id": "z", "lanes": 1, "credential_file": "/secrets/z"},
                    {"id": "y", "lanes": 64, "credential_file": "/secrets/y"},
                ],
            },
            {"id": "a", "slots": [{"id": "x", "lanes": 2, "credential_file": "/secrets/x"}]},
        ],
        "admin": {"id": "operator", "credential_file": "/secrets/admin"},
        "transport": {
            "tls_cert_file": "/tls/cert",
            "tls_key_file": "/tls/key",
            "acquire_authorities": ["127.0.0.1:8743", "COORDINATOR:08743"],
            "observe_authorities": ["coordinator:443"],
            "settlement_authorities": ["coordinator:8745"],
        },
    }


def _parse(obj: dict) -> CoordinatorConfig:
    return parse_coordinator_config(json.dumps(obj).encode("utf-8"))


def _shared() -> dict:
    return {
        "acquire_url": "https://COORDINATOR:08743/",
        "observe_url": "https://coordinator:443",
        "settlement_url": "https://Coordinator:8745",
        "domain_id": DOMAIN,
        "project_id": "a",
        "slot_id": "x",
        "ca_file": "/tls/ca-DO-NOT-ECHO",
        "credential_file": "/secrets/x-DO-NOT-ECHO",
    }


def test_shared_pure_normalization_and_repr() -> None:
    config = SharedConfig(**_shared())
    assert config.acquire_url == "https://coordinator:8743"
    assert config.observe_url == "https://coordinator:443"
    assert config.settlement_url == "https://coordinator:8745"
    assert "DO-NOT-ECHO" not in repr(config)
    with pytest.raises(FrozenInstanceError):
        config.domain_id = DOMAIN  # type: ignore[misc]


@pytest.mark.parametrize(("key", "value"), [
    ("acquire_url", "https://other:8743"),
    ("acquire_url", "https://COORDINATOR:00443"),
    ("acquire_url", "https://coordinator"),
    ("acquire_url", "http://coordinator:8743"),
    ("acquire_url", "https://coordinator:8743//"),
    ("acquire_url", "https://coordinator:8743/?"),
    ("acquire_url", "https://coordinator:8743/#"),
    ("acquire_url", "https://secret@coordinator:8743"),
    ("acquire_url", True),
    ("project_id", "Upper"),
    ("slot_id", ""),
    ("domain_id", "0F" * 16),
    ("ca_file", "/keys/SECRET\n"),
    ("credential_file", "/tls/ca-DO-NOT-ECHO"),
    ("credential_file", "/secrets/../secret"),
])
def test_shared_invalid(key: str, value: object) -> None:
    with pytest.raises(ConfigurationError) as caught:
        SharedConfig(**(_shared() | {key: value}))
    assert "DO-NOT-ECHO" not in str(caught.value)
    assert "SECRET" not in str(caught.value)


@pytest.mark.parametrize("host", [
    "127.1", "127.00.0.1", "256.0.0.1", "0x7f000001", "2130706433",
    "[::1]", "some_name", "label.", "-label", "label-", "foo..bar",
    "a" * 64, "é", "name/other", "x\\y", "x%2e", "x\n",
])
def test_invalid_hosts(host: str) -> None:
    with pytest.raises(ConfigurationError):
        normalize_authority(f"{host}:8743")


@pytest.mark.parametrize("port", ["", "0", "65536", "-1", "+1", "1.0", "١", " 1", "1\t"])
def test_invalid_authority_ports(port: str) -> None:
    with pytest.raises(ConfigurationError):
        normalize_authority(f"host:{port}")


def test_origin_and_authority_boundaries() -> None:
    assert normalize_authority("HOST:00001") == "host:1"
    assert normalize_authority("127.0.0.1:65535") == "127.0.0.1:65535"
    assert normalize_authority("HOST", allow_omitted_port=True) == "host:443"
    assert normalize_authority("HOST:00443", allow_omitted_port=True) == "host:443"
    with pytest.raises(ConfigurationError):
        normalize_authority("HOST")
    with pytest.raises(ConfigurationError):
        normalize_authority("HOST:", allow_omitted_port=True)

    host = ".".join(("a" * 63, "b" * 63, "c" * 63, "d" * 50))
    origin = f"https://{host}:1"
    assert len(origin) == 252
    assert normalize_origin(f"HTTPS://{host.upper()}:00001/") == origin
    assert len(normalize_origin(f"https://{host}d:1")) == 253
    with pytest.raises(ConfigurationError):
        normalize_origin(f"https://{host}dd:1")


class _StringSubclass(str):
    pass


@pytest.mark.parametrize("value", [
    None, 12, True, _StringSubclass("/secret"), "", "rel", "/", "//secret", "/secret/",
    "/a//b", "/a/./b", "/a/../b", "/a\0", "/a\x1f", "/a\x7f", "/a\x85",
    "/a\ud800", "/" + "é" * 512,
])
def test_invalid_paths(value: object) -> None:
    with pytest.raises(ConfigurationError) as caught:
        validate_path(value)
    assert str(caught.value) == "Invalid absolute configuration path"


def test_path_and_id_boundaries() -> None:
    path = "/" + "é" * 511 + "x"
    assert len(path.encode("utf-8")) == 1024
    assert validate_path(path) == path
    assert validate_domain_id(DOMAIN) == DOMAIN
    assert validate_id("0" + "-_" * 15 + "a") == "0" + "-_" * 15 + "a"
    for value in ("_a", "-a", "a." , "a" * 33, "é", "a\n", _StringSubclass("a")):
        with pytest.raises(ConfigurationError):
            validate_id(value)


def test_config_materializes_defaults_and_sorts_identity() -> None:
    config = _parse(_server())
    assert config.global_queue_limit == 128
    assert [p.id for p in config.projects] == ["a", "b"]
    assert config.projects[0].cap == config.global_limit == 10
    assert config.projects[0].queue_limit == 32
    assert [s.id for s in config.projects[1].slots] == ["y", "z"]
    assert config.projects[1].slots[0].queue_limit == 8
    assert config.transport.bind_host == "127.0.0.1"
    assert config.transport.acquire_port == 8743
    assert config.transport.observe_port == 8744
    assert config.transport.settlement_port == 8745
    assert config.transport.acquire_authorities == ("127.0.0.1:8743", "coordinator:8743")
    assert config.transport.observe_authorities == ("coordinator:443",)  # mapped port
    assert "/secrets" not in repr(config)
    assert "/tls" not in repr(config)
    assert "/var/lib" not in repr(config)


def test_weighted_policy_cycle_and_digest() -> None:
    obj = _server()
    obj["projects"][0]["weight"] = 2
    obj["projects"].append({
        "id": "c", "weight": 4,
        "slots": [{"id": "w", "lanes": 1, "credential_file": "/secrets/w"}],
    })
    disabled = _parse(obj)
    assert disabled.weighted_cycle is None
    assert [p.weight for p in disabled.projects] == [1, 2, 4]
    disabled_defaults = replace(disabled, projects=tuple(replace(p, weight=1) for p in disabled.projects))
    assert semantic_digest(disabled) == semantic_digest(disabled_defaults)
    enabled = _parse(obj | {"weighted_policy": True, "dns_slot_id": None, "global_queue_limit": 128})
    assert enabled.weighted_cycle == tuple("cbcacbc")
    obj["projects"].reverse()
    assert semantic_digest(_parse(obj | {"weighted_policy": True})) == semantic_digest(enabled)
    tied = replace(enabled, projects=tuple(replace(p, weight=2) for p in enabled.projects))
    assert tied.weighted_cycle == tuple("abcabc")
    assert len({semantic_digest(c) for c in (disabled, enabled, tied)}) == 3
    bounded = replace(enabled, projects=(replace(enabled.projects[0], weight=14), *enabled.projects[1:]))
    assert len(bounded.weighted_cycle) == 20
    with pytest.raises(ConfigurationError):
        replace(enabled, projects=(replace(enabled.projects[0], weight=15), *enabled.projects[1:]))


@pytest.mark.parametrize(("key", "value"), [
    ("schema_version", 0), ("schema_version", True), ("schema_version", "1"),
    ("schema_version", 1.0), ("domain_id", "1" * 31), ("domain_id", None),
    ("state_dir", "/secret\0"), ("global_limit", 0), ("global_limit", -1),
    ("global_limit", 16385), ("global_limit", True), ("global_limit", 1.0),
    ("global_limit", "5"), ("global_queue_limit", None), ("global_queue_limit", -1),
    ("global_queue_limit", 16385), ("global_queue_limit", False),
    ("weighted_policy", 1), ("weighted_policy", "true"), ("weighted_policy", None),
    ("projects", []), ("projects", [None] * 17), ("projects", {}),
    ("admin", []), ("transport", None), ("unknown-SECRET", None),
])
def test_invalid_top_level_fields(key: str, value: object) -> None:
    with pytest.raises(ConfigurationError) as caught:
        _parse(_server() | {key: value})
    assert "SECRET" not in str(caught.value)
    assert "/secret" not in str(caught.value)


@pytest.mark.parametrize("field", ["schema_version", "domain_id", "state_dir",
                                    "global_limit", "projects", "admin", "transport"])
def test_missing_required_fields(field: str) -> None:
    obj = _server()
    del obj[field]
    with pytest.raises(ConfigurationError):
        _parse(obj)


@pytest.mark.parametrize(("key", "value"), [
    ("id", "bad.id"), ("cap", 11), ("cap", 0), ("cap", False), ("cap", None),
    ("queue_limit", -1), ("queue_limit", 1025), ("queue_limit", 1.5),
    ("weight", 0), ("weight", -1), ("weight", True), ("weight", 2.0), ("weight", "2"),
    ("slots", []), ("slots", [None] * 17), ("slots", "x"), ("wat", 2),
])
def test_invalid_project_fields(key: str, value: object) -> None:
    obj = _server()
    obj["projects"][0][key] = value
    with pytest.raises(ConfigurationError):
        _parse(obj)


@pytest.mark.parametrize(("key", "value"), [
    ("id", "A"), ("id", "y"), ("id", "x"), ("id", "operator"),
    ("lanes", 0), ("lanes", 65), ("lanes", False), ("lanes", 1.0), ("lanes", "2"),
    ("queue_limit", None), ("queue_limit", 65), ("queue_limit", -1), ("queue_limit", True),
    ("credential_file", "/secrets/y"), ("credential_file", "/secrets/admin"),
    ("credential_file", "relative"), ("wat", "extra"),
])
def test_invalid_slot_fields(key: str, value: object) -> None:
    obj = _server()
    obj["projects"][0]["slots"][0][key] = value
    with pytest.raises(ConfigurationError):
        _parse(obj)


@pytest.mark.parametrize(("key", "value"), [
    ("bind_host", "localhost"), ("bind_host", "::1"), ("bind_host", "127.1"),
    ("bind_host", "127.000.0.1"), ("bind_host", 0x7F000001),
    ("acquire_port", 8744), ("acquire_port", 0), ("acquire_port", True),
    ("observe_port", None), ("settlement_port", 65536),
    ("acquire_authorities", []), ("observe_authorities", ["coordinator:443"] * 5),
    ("settlement_authorities", ["coordinator:8745", "COORDINATOR:08745"]),
    ("settlement_authorities", ["CoOrDiNaToR:0443"]),
    ("settlement_authorities", ["coordinator"]),
    ("tls_key_file", None), ("wat", 1),
])
def test_invalid_transport_fields(key: str, value: object) -> None:
    obj = _server()
    obj["transport"][key] = value
    with pytest.raises(ConfigurationError):
        _parse(obj)


def test_invalid_duplicate_project_and_admin() -> None:
    obj = _server()
    obj["projects"][1]["id"] = obj["projects"][0]["id"]
    with pytest.raises(ConfigurationError):
        _parse(obj)
    for admin in (
        {"id": "operator"}, {"id": "a", "credential_file": "/secrets/z"},
        {"id": "x", "credential_file": "/secrets/admin"}, obj["admin"] | {"extra": True},
    ):
        with pytest.raises(ConfigurationError):
            _parse(_server() | {"admin": admin})


@pytest.mark.parametrize("data", [
    b"", b"null", b"[]", b"{}", b"\xef\xbb\xbf{}", b"\xff",
    b'{"unknown-SECRET":}', b'{}{}',
    b'{"domain_id": 1, "domain_id": 2}',
    b'{"projects":[{"id": 1,"id": 2}]}',
    b'{"projects":[{"slots":[{"id":1,"id":2}]}]}',
    b'{"unknown-SECRET": [ [ [ [ {} ] ] ] ] }',
    b'[' * 2000 + b']' * 2000,
    b'{"global_limit":99999999999999999}',
    b'{"global_limit":NaN}', b'{"global_limit": Infinity}', b'{"global_limit": -Infinity}',
    b'{"global_limit":1e0}',
])
def test_strict_json_errors_are_sanitized(data: bytes) -> None:
    with pytest.raises(ConfigurationError) as caught:
        parse_coordinator_config(data)
    assert "SECRET" not in str(caught.value)


def test_config_bound_bytes_and_depth_strings() -> None:
    obj = _server()
    obj["state_dir"] = '/literal-[{/"quoted"}/escaped-\\'
    data = json.dumps(obj).encode("utf-8")
    data += b" " * (CONFIG_MAX_BYTES - len(data))
    assert _parse(obj) == parse_coordinator_config(data)
    with pytest.raises(ConfigurationError):
        parse_coordinator_config(data + b" ")
    with pytest.raises(ConfigurationError):
        parse_coordinator_config(bytearray(data))  # type: ignore[arg-type]


def test_full_cardinality_and_quota_boundaries() -> None:
    obj = _server()
    obj["global_limit"] = 16384
    obj["global_queue_limit"] = 0
    obj["projects"] = [
        {
            "id": f"p{p}", "cap": 16384, "queue_limit": 1024,
            "slots": [
                {"id": f"s{p}_{s}", "lanes": 64, "queue_limit": 64,
                 "credential_file": f"/secret/s{p}_{s}"}
                for s in range(16)
            ],
        }
        for p in range(16)
    ]
    obj["transport"]["bind_host"] = "0.0.0.0"
    obj["transport"]["acquire_port"] = 1
    obj["transport"]["settlement_port"] = 65535
    obj["transport"]["acquire_authorities"] = [f"host{i}:8743" for i in range(4)]
    config = _parse(obj)
    assert sum(s.lanes for p in config.projects for s in p.slots) == 16384
    assert config.global_queue_limit == 0  # independent of child queues
    assert config.transport.acquire_port == 1
    assert config.transport.settlement_port == 65535
    assert config.transport.bind_host == "0.0.0.0"
    assert len(config.transport.acquire_authorities) == 4


def test_digest_stable_across_defaults_order_path_and_tls_changes() -> None:
    obj = _server()
    original = semantic_digest(_parse(obj))
    assert len(original) == 64 and int(original, 16) >= 0
    obj["state_dir"] = "/other/state"
    obj["global_queue_limit"] = 128
    for project in obj["projects"]:
        project["cap"] = 10
        project["queue_limit"] = 32
        for slot in project["slots"]:
            slot["queue_limit"] = 8
            slot["credential_file"] = "/unknown/" + slot["id"]
        project["slots"].reverse()
    obj["projects"].reverse()
    obj["admin"]["credential_file"] = "/other/operator"
    obj["transport"] |= {
        "bind_host": "192.0.2.1", "tls_cert_file": "/other/cert",
        "tls_key_file": "/other/key", "acquire_port": 1,
        "acquire_authorities": ["new-host:65535"],
    }
    assert semantic_digest(_parse(obj)) == original

    # A precise deterministic fixture for the v1 policy encoding.
    expected = {
        "schema_version": 1, "state_contract_version": 1, "domain_id": DOMAIN,
        "global_limit": 10, "global_queue_limit": 128, "admin": {"id": "operator"},
        "projects": [
            {"id": "a", "cap": 10, "queue_limit": 32,
             "slots": [{"id": "x", "principal_id": "x", "lanes": 2, "queue_limit": 8}]},
            {"id": "b", "cap": 10, "queue_limit": 32,
             "slots": [
                 {"id": "y", "principal_id": "y", "lanes": 64, "queue_limit": 8},
                 {"id": "z", "principal_id": "z", "lanes": 1, "queue_limit": 8},
             ]},
        ],
    }
    assert original == hashlib.sha256(json.dumps(
        expected, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")).hexdigest()


def test_digest_covers_admission_identity_changes() -> None:
    original = _parse(_server())
    digest = semantic_digest(original)
    project = original.projects[0]
    slot = project.slots[0]
    changes = (
        replace(original, domain_id="9" * 32),
        replace(original, global_limit=11),
        replace(original, global_queue_limit=1),
        replace(original, admin=replace(original.admin, id="operator2")),
        replace(original, projects=(replace(project, id="new"), original.projects[1])),
        replace(original, projects=(replace(project, cap=1), original.projects[1])),
        replace(original, projects=(replace(project, queue_limit=0), original.projects[1])),
        replace(original, projects=(replace(project, slots=(replace(slot, lanes=3),)),
                                    original.projects[1])),
        replace(original, projects=(replace(project, slots=(replace(slot, id="new"),)),
                                    original.projects[1])),
        replace(original, projects=(replace(project, slots=(replace(slot, queue_limit=0),)),
                                    original.projects[1])),
    )
    assert len({digest, *(semantic_digest(c) for c in changes)}) == len(changes) + 1


def test_dataclass_runtime_types_are_strict_and_nested_config_frozen() -> None:
    config = _parse(_server())
    with pytest.raises(ConfigurationError):
        replace(config, global_limit=True)
    with pytest.raises(ConfigurationError):
        replace(config, projects=list(config.projects))  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        replace(config.transport, acquire_port=1.0)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        SlotConfig(id="a", lanes=False, credential_file="/secret")
    with pytest.raises(FrozenInstanceError):
        config.projects[0].slots[0].lanes = 3  # type: ignore[misc]


def test_pressure_changes_only_the_opt_in_semantic_digest() -> None:
    original = _parse(_server())
    pressure = {"minimum_limit": 1, "envelope": "/harness",
                "participant_groups": ["/harness/b", "/harness/a"]}
    enabled = _parse(_server() | {"pressure": pressure})
    assert enabled.pressure is not None
    assert enabled.pressure.participant_groups == ("/harness/a", "/harness/b")
    reversed_groups = _parse(_server() | {"pressure": pressure | {"participant_groups": ["/harness/a", "/harness/b"]}})
    assert semantic_digest(enabled) == semantic_digest(reversed_groups)
    assert semantic_digest(enabled) != semantic_digest(original)
    assert semantic_digest(_parse(_server() | {"pressure": None})) == semantic_digest(original)


@pytest.mark.parametrize("override", [
    {"minimum_limit": 0}, {"minimum_limit": 11}, {"minimum_limit": True},
    {"envelope": "/"}, {"participant_groups": []}, {"participant_groups": ["/outside"]},
    {"participant_groups": ["/harness/a", "/harness/a"]}, {"unknown": 1},
])
def test_invalid_pressure_configuration_is_rejected(override: dict[str, object]) -> None:
    pressure = {"minimum_limit": 1, "envelope": "/harness", "participant_groups": ["/harness/a"]}
    with pytest.raises(ConfigurationError):
        _parse(_server() | {"pressure": pressure | override})
