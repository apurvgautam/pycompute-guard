from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from prometheus_client import CollectorRegistry, REGISTRY
from prometheus_client.core import GaugeMetricFamily
import pytest

from pycompute_guard import ConfigurationError
from pycompute_guard import _prometheus_registry as bindings


class Probe:
    def __init__(self, name: str) -> None:
        self.name = name

    def describe(self):
        yield GaugeMetricFamily(self.name, "Test metric.")

    def collect(self):
        raise AssertionError("Registration must use descriptors")


@pytest.fixture(autouse=True)
def fresh_process_binding(monkeypatch):
    monkeypatch.setattr(bindings, "_registry", None)
    monkeypatch.setattr(bindings, "_registered", set())


@pytest.mark.parametrize("auto_describe", [False, True])
def test_registry_registration_and_collision_are_atomic(auto_describe):
    registry = CollectorRegistry(auto_describe=auto_describe)
    registry.register(Probe("pycompute_guard_metrics_valid"))
    with pytest.raises(ConfigurationError, match=r"^Cannot register the pycompute-guard metrics collector\.$"):
        bindings.register_collector(registry, Probe("pycompute_guard_metrics_valid"), role="guard")

    private = CollectorRegistry(auto_describe=auto_describe)
    bindings.register_collector(private, Probe("pycompute_guard_metrics_valid"), role="guard")
    with pytest.raises(ConfigurationError):
        bindings.register_collector(private, Probe("other_guard_metric"), role="guard")
    with pytest.raises(ConfigurationError):
        bindings.register_collector(registry, Probe("pycompute_guard_coordinator_claims"), role="coordinator")
    bindings.register_collector(private, Probe("pycompute_guard_coordinator_claims"), role="coordinator")


def test_default_registry_rejected_without_consuming_binding():
    with pytest.raises(ConfigurationError):
        bindings.register_collector(REGISTRY, Probe("pycompute_guard_metrics_valid"), role="guard")
    bindings.register_collector(CollectorRegistry(), Probe("pycompute_guard_metrics_valid"), role="guard")


def test_concurrent_registration_publishes_only_one_guard():
    barrier = Barrier(2, timeout=10)
    registry = CollectorRegistry()

    def register() -> bool:
        barrier.wait()
        try:
            bindings.register_collector(registry, Probe("pycompute_guard_metrics_valid"), role="guard")
        except ConfigurationError:
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as workers:
        future = workers.submit(register)
        assert sorted((register(), future.result(timeout=10))) == [False, True]
