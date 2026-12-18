"""Private registration boundary for the optional Prometheus integration."""

from threading import Lock
from typing import Literal

from prometheus_client import CollectorRegistry, REGISTRY
from prometheus_client.registry import Collector

from .errors import ConfigurationError

_Role = Literal["guard", "coordinator"]
_lock = Lock()
_registry: CollectorRegistry | None = None
_registered: set[_Role] = set()
_REGISTRATION_ERROR = "Cannot register the pycompute-guard metrics collector."


def register_collector(
    registry: CollectorRegistry, collector: Collector, *, role: _Role,
) -> None:
    global _registry
    with _lock:
        if (
            not isinstance(registry, CollectorRegistry)
            or registry is REGISTRY
            or (_registry is not None and registry is not _registry)
            or role in _registered
        ):
            raise ConfigurationError(_REGISTRATION_ERROR)
        try:
            registry.register(collector)
        except ValueError:
            raise ConfigurationError(_REGISTRATION_ERROR) from None
        _registry = registry
        _registered.add(role)
