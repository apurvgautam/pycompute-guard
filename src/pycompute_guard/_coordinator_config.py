"""Pure, bounded coordinator configuration validation (no I/O or credentials).

SharedConfig is the public opt-in; the remaining types support internal
coordinator configuration. Paths are validated here, not opened or trusted.
"""
from __future__ import annotations

import hashlib
import ipaddress
import json
import re
import unicodedata
from dataclasses import dataclass, field
from fractions import Fraction
from functools import cached_property
from pathlib import PurePosixPath
from typing import cast

from .errors import ConfigurationError

CONFIG_MAX_BYTES = 256 * 1024
STATE_CONTRACT_VERSION = 1
WEIGHTED_STATE_CONTRACT_VERSION = 2
MAX_TOTAL_WEIGHT = 20
_MAX_CONFIG_INTEGER_DIGITS = 16
_MAX_CONFIG_DEPTH = 5
_MIXED_DNS_PORTS = (8743, 8744, 8745)
_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}", re.ASCII)
_DOMAIN_ID = re.compile(r"[a-f0-9]{32}", re.ASCII)
_DNS_LABEL = re.compile(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?", re.ASCII)
_LEGACY_IPV4_COMPONENT = re.compile(r"(?:[0-9]+|0[xX][0-9a-fA-F]+)", re.ASCII)


def validate_domain_id(value: object) -> str:
    if type(value) is not str or _DOMAIN_ID.fullmatch(value) is None:
        raise ConfigurationError("Invalid domain ID")
    return value


def validate_id(value: object) -> str:
    if type(value) is not str or _ID.fullmatch(value) is None:
        raise ConfigurationError("Invalid principal or project ID")
    return value


def validate_path(value: object) -> str:
    """Validate absolute POSIX path syntax without resolving any components."""
    if type(value) is not str or len(value) > 1024 or not value.startswith("/"):
        raise ConfigurationError("Invalid absolute configuration path")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise ConfigurationError("Invalid absolute configuration path") from None
    # Reject rather than normalize dot/empty components: the protected opened
    # file validator must check exactly the components the operator supplied.
    if (len(encoded) > 1024
            or any(unicodedata.category(char) == "Cc" for char in value)
            or any(part in ("", ".", "..") for part in value[1:].split("/"))):
        raise ConfigurationError("Invalid absolute configuration path")
    return value


def _integer(value: object, name: str, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ConfigurationError(f"{name} must be an integer from {minimum} to {maximum}")
    return value


def _host(value: str) -> str:
    if not 1 <= len(value) <= 253 or not value.isascii():
        raise ConfigurationError("Invalid host")
    try:
        return str(ipaddress.IPv4Address(value))
    except ValueError:
        pass
    labels = value.split(".")
    if (not all(_DNS_LABEL.fullmatch(label) for label in labels)
            or all(_LEGACY_IPV4_COMPONENT.fullmatch(label) for label in labels)):
        # Reject non-canonical and legacy IPv4 spellings that system resolvers
        # can interpret as addresses rather than DNS labels.
        raise ConfigurationError("Invalid host")
    return value.lower()


def normalize_authority(value: object, *, allow_omitted_port: bool = False) -> str:
    """Return canonical host:port; only HTTP Host may default its port to 443."""
    if type(value) is not str or len(value) > 1024 or not value.isascii():
        raise ConfigurationError("Invalid authority")
    if ":" not in value and allow_omitted_port:
        return f"{_host(value)}:443"
    host, separator, port_text = value.partition(":")
    if not separator or not port_text or not port_text.isdecimal():
        raise ConfigurationError("Invalid authority")
    digits = port_text.lstrip("0")
    if not digits or len(digits) > 5:
        raise ConfigurationError("Invalid authority port")
    port = _integer(int(digits), "Authority port", 1, 65535)
    return f"{_host(host)}:{port}"


def normalize_origin(value: object) -> str:
    if (type(value) is not str or len(value) > 1033 or not value.isascii()
            or value[:8].lower() != "https://"):
        raise ConfigurationError("Invalid HTTPS origin")
    authority = value[8:].removesuffix("/")
    origin = f"https://{normalize_authority(authority)}"
    if len(origin) > 253:
        raise ConfigurationError("HTTPS origin exceeds the length limit")
    return origin


def hostname_part(authority: str) -> str | None:
    """Return the DNS name from an already canonical authority or origin."""
    host = authority.removeprefix("https://").rsplit(":", 1)[0]
    try:
        ipaddress.IPv4Address(host)
    except ValueError:
        return host
    return None


@dataclass(frozen=True, kw_only=True)
class SharedConfig:
    acquire_url: str
    observe_url: str
    settlement_url: str
    domain_id: str
    project_id: str
    slot_id: str
    ca_file: str = field(repr=False)
    credential_file: str = field(repr=False)
    dns_profile_file: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        origins = tuple(normalize_origin(value) for value in (
            self.acquire_url, self.observe_url, self.settlement_url))
        hosts = {origin.rsplit(":", 1)[0] for origin in origins}
        if len(hosts) != 1 or len(set(origins)) != 3:
            raise ConfigurationError("Shared origins must use one host and distinct ports")
        for key, value in zip(("acquire_url", "observe_url", "settlement_url"), origins):
            object.__setattr__(self, key, value)
        validate_domain_id(self.domain_id)
        validate_id(self.project_id)
        validate_id(self.slot_id)
        validate_path(self.ca_file)
        validate_path(self.credential_file)
        if self.ca_file == self.credential_file:
            raise ConfigurationError("CA and credential paths must differ")
        if self.dns_profile_file is not None:
            validate_path(self.dns_profile_file)
            if (self.dns_profile_file in (self.ca_file, self.credential_file)
                    or hostname_part(origins[0]) is None):
                raise ConfigurationError("Invalid shared DNS profile path")


@dataclass(frozen=True, kw_only=True)
class SlotConfig:
    id: str
    lanes: int
    credential_file: str = field(repr=False)
    queue_limit: int = 8

    def __post_init__(self) -> None:
        validate_id(self.id)
        _integer(self.lanes, "Slot lanes", 1, 64)
        _integer(self.queue_limit, "Slot queue limit", 0, 64)
        validate_path(self.credential_file)


@dataclass(frozen=True, kw_only=True)
class ProjectConfig:
    id: str
    cap: int
    slots: tuple[SlotConfig, ...]
    queue_limit: int = 32
    weight: int = 1

    def __post_init__(self) -> None:
        validate_id(self.id)
        _integer(self.cap, "Project cap", 1, 16384)
        _integer(self.queue_limit, "Project queue limit", 0, 1024)
        _integer(self.weight, "Project weight", 1, 10**_MAX_CONFIG_INTEGER_DIGITS - 1)
        if (type(self.slots) is not tuple or not 1 <= len(self.slots) <= 16
                or any(type(slot) is not SlotConfig for slot in self.slots)):
            raise ConfigurationError("Invalid enrollment slots")
        if len({slot.id for slot in self.slots}) != len(self.slots):
            raise ConfigurationError("Duplicate enrollment slot ID")
        object.__setattr__(self, "slots", tuple(sorted(self.slots, key=lambda slot: slot.id)))


@dataclass(frozen=True, kw_only=True)
class AdminConfig:
    id: str
    credential_file: str = field(repr=False)

    def __post_init__(self) -> None:
        validate_id(self.id)
        validate_path(self.credential_file)


def _authorities(values: tuple[str, ...]) -> tuple[str, ...]:
    if type(values) is not tuple or not 1 <= len(values) <= 4:
        raise ConfigurationError("Invalid listener authorities")
    normalized = tuple(normalize_authority(value) for value in values)
    if len(set(normalized)) != len(normalized):
        raise ConfigurationError("Duplicate listener authority")
    return tuple(sorted(normalized))


@dataclass(frozen=True, kw_only=True)
class TransportConfig:
    tls_cert_file: str = field(repr=False)
    tls_key_file: str = field(repr=False)
    acquire_authorities: tuple[str, ...]
    observe_authorities: tuple[str, ...]
    settlement_authorities: tuple[str, ...]
    bind_host: str = "127.0.0.1"
    acquire_port: int = 8743
    observe_port: int = 8744
    settlement_port: int = 8745

    def __post_init__(self) -> None:
        if type(self.bind_host) is not str or len(self.bind_host) > 15:
            raise ConfigurationError("Invalid IPv4 bind host")
        try:
            host = str(ipaddress.IPv4Address(self.bind_host))
        except ValueError:
            raise ConfigurationError("Invalid IPv4 bind host") from None
        object.__setattr__(self, "bind_host", host)
        ports = tuple(_integer(port, "Listener port", 1, 65535) for port in (
            self.acquire_port, self.observe_port, self.settlement_port))
        if len(set(ports)) != 3:
            raise ConfigurationError("Listener ports must be distinct")
        validate_path(self.tls_cert_file)
        validate_path(self.tls_key_file)
        authorities: list[str] = []
        for key in ("acquire_authorities", "observe_authorities", "settlement_authorities"):
            normalized = _authorities(getattr(self, key))
            object.__setattr__(self, key, normalized)
            authorities.extend(normalized)
        if len(set(authorities)) != len(authorities):
            raise ConfigurationError("Listener authorities must be distinct")


@dataclass(frozen=True, kw_only=True)
class PressureConfig:
    minimum_limit: int
    envelope: str = field(repr=False)
    participant_groups: tuple[str, ...] = field(repr=False)

    def __post_init__(self) -> None:
        _integer(self.minimum_limit, "Minimum adaptive limit", 1, 16384)
        envelope = PurePosixPath(validate_path(self.envelope))
        if type(self.participant_groups) is not tuple or not 1 <= len(self.participant_groups) <= 256:
            raise ConfigurationError("Invalid pressure participant groups")
        groups = tuple(sorted(validate_path(group) for group in self.participant_groups))
        if (len(set(groups)) != len(groups)
                or any(not PurePosixPath(group).is_relative_to(envelope) for group in groups)):
            raise ConfigurationError("Pressure participants must be distinct and inside the envelope")
        object.__setattr__(self, "participant_groups", groups)


@dataclass(frozen=True, kw_only=True)
class CoordinatorConfig:
    schema_version: int
    domain_id: str
    state_dir: str = field(repr=False)
    global_limit: int
    projects: tuple[ProjectConfig, ...]
    admin: AdminConfig
    transport: TransportConfig
    global_queue_limit: int = 128
    dns_slot_id: str | None = None
    weighted_policy: bool = False
    pressure: PressureConfig | None = None

    def __post_init__(self) -> None:
        _integer(self.schema_version, "Schema version", 1, 1)
        validate_domain_id(self.domain_id)
        validate_path(self.state_dir)
        _integer(self.global_limit, "Global limit", 1, 16384)
        _integer(self.global_queue_limit, "Global queue limit", 0, 16384)
        if (type(self.projects) is not tuple or not 1 <= len(self.projects) <= 16
                or any(type(project) is not ProjectConfig for project in self.projects)):
            raise ConfigurationError("Invalid project configuration")
        if type(self.admin) is not AdminConfig or type(self.transport) is not TransportConfig:
            raise ConfigurationError("Invalid admin or transport configuration")
        if len({project.id for project in self.projects}) != len(self.projects):
            raise ConfigurationError("Duplicate project ID")
        if type(self.weighted_policy) is not bool:
            raise ConfigurationError("Invalid weighted policy setting")
        if self.weighted_policy and sum(p.weight for p in self.projects) > MAX_TOTAL_WEIGHT:
            raise ConfigurationError("Total project weight exceeds the weighted policy limit")
        if self.pressure is not None and (
            type(self.pressure) is not PressureConfig or self.pressure.minimum_limit > self.global_limit
        ):
            raise ConfigurationError("Invalid adaptive pressure configuration")
        slot_ids = {self.admin.id}
        paths = {self.admin.credential_file}
        for project in self.projects:
            _integer(project.cap, "Project cap", 1, self.global_limit)
            for slot in project.slots:
                if slot.id in slot_ids:
                    raise ConfigurationError("Duplicate enrollment or principal ID")
                if slot.credential_file in paths:
                    raise ConfigurationError("Duplicate credential path")
                slot_ids.add(slot.id)
                paths.add(slot.credential_file)
        object.__setattr__(self, "projects", tuple(sorted(
            self.projects, key=lambda project: project.id)))
        if self.dns_slot_id is not None:
            validate_id(self.dns_slot_id)
            designated = [slot for project in self.projects for slot in project.slots
                          if slot.id == self.dns_slot_id]
            if len(designated) != 1 or designated[0].lanes != 1:
                raise ConfigurationError("Expected one DNS enrollment with exactly one lane")
            if (self.transport.bind_host != "0.0.0.0" or
                    (self.transport.acquire_port, self.transport.observe_port,
                     self.transport.settlement_port) != _MIXED_DNS_PORTS):
                raise ConfigurationError("Invalid mixed DNS coordinator listener profile")
            names = []
            for kind in ("acquire", "observe", "settlement"):
                port = getattr(self.transport, kind + "_port")
                authorities = getattr(self.transport, kind + "_authorities")
                dns_authorities = [value for value in authorities if hostname_part(value) is not None]
                if (len(authorities) != 2 or len(dns_authorities) != 1
                        or f"127.0.0.1:{port}" not in authorities
                        or not dns_authorities[0].endswith(f":{port}")):
                    raise ConfigurationError("Expected one DNS name and numeric loopback per listener")
                names.append(hostname_part(dns_authorities[0]))
            if len(set(names)) != 1 or any(name is None or "." not in name for name in names):
                raise ConfigurationError("Expected one qualified coordinator DNS hostname")

    @cached_property
    def weighted_cycle(self) -> tuple[str, ...] | None:
        if not self.weighted_policy:
            return None
        tokens = sorted(
            (Fraction(2 * index + 1, 2 * project.weight), project.id)
            for project in self.projects
            for index in range(project.weight)
        )
        return tuple(project_id for _, project_id in tokens)


def require_public_dns_enrollment(config: CoordinatorConfig) -> None:
    if config.dns_slot_id is None and any(
        hostname_part(authority) is not None for authority in (
            *config.transport.acquire_authorities, *config.transport.observe_authorities,
            *config.transport.settlement_authorities,
        )
    ):
        raise ConfigurationError("Hostname authorities require the single-lane mixed DNS enrollment")


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    if len(pairs) > 11:
        raise ConfigurationError("Configuration object has too many fields")
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ConfigurationError("Duplicate configuration field")
        result[key] = value
    return result


def _json_int(value: str) -> int:
    if len(value.removeprefix("-")) > _MAX_CONFIG_INTEGER_DIGITS:
        raise ConfigurationError("Configuration integer exceeds the length limit")
    return int(value)


def _reject_number(value: str) -> None:
    raise ConfigurationError("Configuration requires exact JSON integers")


def _check_depth(value: str) -> None:
    # The deepest valid container is a slot object: root/projects/project/
    # slots/slot. Bound container nesting before invoking the JSON decoder,
    # without interpreting strings, tokens, or JSON grammar ourselves.
    depth = 0
    in_string = False
    escaped = False
    for char in value:
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char in "{[":
            depth += 1
            if depth > _MAX_CONFIG_DEPTH:
                raise ConfigurationError("Configuration is too deeply nested")
        elif char in "}]":
            depth -= 1


def _object(value: object, required: set[str], optional: set[str]) -> dict[str, object]:
    if type(value) is not dict:
        raise ConfigurationError("Expected a configuration object")
    obj = cast(dict[str, object], value)
    if not required <= obj.keys() or not obj.keys() <= required | optional:
        raise ConfigurationError("Missing or unknown configuration field")
    return obj


def _array(value: object, maximum: int) -> list[object]:
    if type(value) is not list or not 1 <= len(value) <= maximum:
        raise ConfigurationError("Invalid configuration array size or type")
    return cast(list[object], value)


def _parse_slot(value: object) -> SlotConfig:
    obj = _object(value, {"id", "lanes", "credential_file"}, {"queue_limit"})
    return SlotConfig(
        id=validate_id(obj["id"]),
        lanes=_integer(obj["lanes"], "Slot lanes", 1, 64),
        credential_file=validate_path(obj["credential_file"]),
        queue_limit=_integer(obj.get("queue_limit", 8), "Slot queue limit", 0, 64),
    )


def _parse_project(value: object, global_limit: int) -> ProjectConfig:
    obj = _object(value, {"id", "slots"}, {"cap", "queue_limit", "weight"})
    return ProjectConfig(
        id=validate_id(obj["id"]),
        cap=_integer(obj.get("cap", global_limit), "Project cap", 1, global_limit),
        queue_limit=_integer(obj.get("queue_limit", 32), "Project queue limit", 0, 1024),
        weight=_integer(obj.get("weight", 1), "Project weight", 1, 10**_MAX_CONFIG_INTEGER_DIGITS - 1),
        slots=tuple(_parse_slot(slot) for slot in _array(obj["slots"], 16)),
    )


def _parse_admin(value: object) -> AdminConfig:
    obj = _object(value, {"id", "credential_file"}, set())
    return AdminConfig(id=validate_id(obj["id"]), credential_file=validate_path(obj["credential_file"]))


def _parse_transport(value: object) -> TransportConfig:
    obj = _object(
        value,
        {"tls_cert_file", "tls_key_file", "acquire_authorities",
         "observe_authorities", "settlement_authorities"},
        {"bind_host", "acquire_port", "observe_port", "settlement_port"},
    )
    bind_host = obj.get("bind_host", "127.0.0.1")
    if type(bind_host) is not str:
        raise ConfigurationError("Invalid IPv4 bind host")
    return TransportConfig(
        tls_cert_file=validate_path(obj["tls_cert_file"]),
        tls_key_file=validate_path(obj["tls_key_file"]),
        bind_host=bind_host,
        acquire_port=_integer(obj.get("acquire_port", 8743), "Listener port", 1, 65535),
        observe_port=_integer(obj.get("observe_port", 8744), "Listener port", 1, 65535),
        settlement_port=_integer(obj.get("settlement_port", 8745), "Listener port", 1, 65535),
        acquire_authorities=tuple(normalize_authority(x) for x in _array(obj["acquire_authorities"], 4)),
        observe_authorities=tuple(normalize_authority(x) for x in _array(obj["observe_authorities"], 4)),
        settlement_authorities=tuple(normalize_authority(x) for x in _array(obj["settlement_authorities"], 4)),
    )


def parse_coordinator_config(data: bytes) -> CoordinatorConfig:
    """Decode one strict UTF-8 JSON configuration, materializing defaults."""
    if type(data) is not bytes or not 1 <= len(data) <= CONFIG_MAX_BYTES:
        raise ConfigurationError("Invalid configuration byte length or type")
    try:
        source = data.decode("utf-8", errors="strict")
        _check_depth(source)
        decoded: object = json.loads(source, object_pairs_hook=_pairs,
                                     parse_int=_json_int, parse_float=_reject_number,
                                     parse_constant=_reject_number)
    except (ValueError, UnicodeError, RecursionError, OverflowError):
        raise ConfigurationError("Invalid configuration JSON") from None
    obj = _object(
        decoded,
        {"schema_version", "domain_id", "state_dir", "global_limit", "projects", "admin", "transport"},
        {"global_queue_limit", "dns_slot_id", "weighted_policy", "pressure"},
    )
    global_limit = _integer(obj["global_limit"], "Global limit", 1, 16384)
    weighted_policy = obj.get("weighted_policy", False)
    if type(weighted_policy) is not bool:
        raise ConfigurationError("Invalid weighted policy setting")
    raw_pressure = obj.get("pressure")
    pressure = None
    if raw_pressure is not None:
        pressure_obj = _object(raw_pressure, {"minimum_limit", "envelope", "participant_groups"}, set())
        pressure = PressureConfig(
            minimum_limit=_integer(pressure_obj["minimum_limit"], "Minimum adaptive limit", 1, global_limit),
            envelope=validate_path(pressure_obj["envelope"]),
            participant_groups=tuple(validate_path(x) for x in _array(pressure_obj["participant_groups"], 256)),
        )
    return CoordinatorConfig(
        schema_version=_integer(obj["schema_version"], "Schema version", 1, 1),
        domain_id=validate_domain_id(obj["domain_id"]),
        state_dir=validate_path(obj["state_dir"]),
        global_limit=global_limit,
        global_queue_limit=_integer(obj.get("global_queue_limit", 128), "Global queue limit", 0, 16384),
        projects=tuple(_parse_project(project, global_limit) for project in _array(obj["projects"], 16)),
        admin=_parse_admin(obj["admin"]),
        transport=_parse_transport(obj["transport"]),
        dns_slot_id=None if obj.get("dns_slot_id") is None else validate_id(obj["dns_slot_id"]),
        weighted_policy=weighted_policy,
        pressure=pressure,
    )


def semantic_digest(config: CoordinatorConfig) -> str:
    """Stable SHA-256 of admission/identity policy, not file or TLS settings."""
    if type(config) is not CoordinatorConfig:
        raise ConfigurationError("Invalid coordinator configuration")
    policy: dict[str, object] = {
        "schema_version": config.schema_version,
        "state_contract_version": (
            WEIGHTED_STATE_CONTRACT_VERSION if config.weighted_policy else STATE_CONTRACT_VERSION
        ),
        "domain_id": config.domain_id,
        "global_limit": config.global_limit,
        "global_queue_limit": config.global_queue_limit,
        "admin": {"id": config.admin.id},
        "projects": [
            {"id": project.id, "cap": project.cap, "queue_limit": project.queue_limit,
             **({"weight": project.weight} if config.weighted_policy else {}),
             "slots": [
                 {"id": slot.id, "principal_id": slot.id,
                  "lanes": slot.lanes, "queue_limit": slot.queue_limit}
                 for slot in project.slots
             ]}
            for project in config.projects
        ],
    }
    if config.weighted_policy:
        policy["weighted_policy"] = True
    if config.dns_slot_id is not None:
        policy["dns_slot_id"] = config.dns_slot_id
    if config.pressure is not None:
        policy["pressure"] = {
            "minimum_limit": config.pressure.minimum_limit,
            "envelope": config.pressure.envelope,
            "participant_groups": config.pressure.participant_groups,
        }
    encoded = json.dumps(policy, sort_keys=True, ensure_ascii=False,
                         separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
