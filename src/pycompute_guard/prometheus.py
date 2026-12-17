"""Opt-in metrics for caller-owned Prometheus registries."""

try:
    import prometheus_client as _prometheus_client
except ModuleNotFoundError as exc:
    if exc.name != "prometheus_client":
        raise
    raise ImportError("Install pycompute-guard[prometheus] to collect metrics.") from None

from ._prometheus_coordinator import CoordinatorCollector as CoordinatorCollector
from ._prometheus_guard import GuardCollector as GuardCollector

__all__ = ["CoordinatorCollector", "GuardCollector"]
