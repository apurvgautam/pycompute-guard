# Prometheus metrics

Install the optional integration from the Phase 4 checkout or source
distribution.

```sh
python -m pip install '.[prometheus]'
```

Create a dedicated registry and attach its collector to the Guard before
startup. Use the same Guard instance with the existing FastAPI adapter.

```python
from prometheus_client import CollectorRegistry, generate_latest
from pycompute_guard import ComputeGuard
from pycompute_guard.prometheus import GuardCollector

registry = CollectorRegistry()
collector = GuardCollector(registry)
guard = ComputeGuard(telemetry=collector)

# Call from your private scrape handler.
def collect_metrics() -> bytes:
    return generate_latest(registry)
```

Create the registry and collector in the application process. In a script
using spawned workers, perform that setup under the script's
`if __name__ == "__main__"` guard. The caller provides the scrape handler,
its access controls and its collection schedule. Keep the registry private
and reserve the `pycompute_guard_` prefix for this integration.

The process can instrument one Guard at a time. To reuse the collector,
wait for proven closure and for all recorded calls to finish, then attach
a new Guard of the same mode. Counters and histogram buckets carry over
within that collector. Restarting the process resets them.

Use `pycompute_guard_calls_total` to count outcomes observed by Guard
callers, `pycompute_guard_local_waiting` to track the local queue, and
`pycompute_guard_wait_seconds` to inspect admission timing by phase.
`pycompute_guard_local_reservations{state="charged"}` can stay positive
after a caller times out or cancels while its reservation is still held.
Require `pycompute_guard_metrics_valid` to equal `1` when using these
samples. See the [metric contract](design/11-observability.md#2-guard-metric-contract)
for labels, timing and retirement boundaries.

## Coordinator metrics

Install `.[prometheus,shared]` in a private operator process. Before
collecting, configure its log handlers to suppress the `httpx` and
`httpcore` loggers and their descendants at all destinations, or to redact
their messages to fixed codes. Disable access logging for the operator
scrape. Keep admin credentials and the exposition behind the private
operator boundary.

```python
from prometheus_client import CollectorRegistry, generate_latest
from pycompute_guard.prometheus import CoordinatorCollector

registry = CollectorRegistry()
collector = CoordinatorCollector(
    registry,
    observe_url=observe_url,  # Configured numeric IPv4 HTTPS observer origin
    domain_id=domain_id,
    ca_file=ca_file,
    credential_file=admin_credential_file,
    project_aliases={"project-a": "p01", "project-b": "p02"},
)


def collect_metrics() -> bytes:
    return generate_latest(registry)
```

Use the configured domain and the protected CA and admin credential
files. Assign fixed aliases from `p01` through `p16`. Collect synchronously
outside a running asyncio loop. Each authorized scrape can read aggregate
status and up to two pages of committed project counts. Use the corresponding
`pycompute_guard_coordinator_snapshot_valid{view="aggregate"}` and
`{view="projects"}` gauges to determine which results are available. An
unavailable view omits its counts.

Coordinator counts measure durably committed claims. Local reservations
measure charges against an individual Guard's budget. A single request
can occupy both. A coordinator scrape owns its batch until transport
cleanup finishes and may block past the logical RPC deadline.

See
[coordinator snapshot and access rules](design/11-observability.md#3-shared-authoritative-snapshots-and-privacy)
for page consistency, aliases and failure handling.
