"""Two bounded CPU jobs, executed through the public shared guard API."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import time

from pycompute_guard import ComputeGuard, GuardConfig, SharedConfig


def work() -> dict[str, int]:
    # Synthetic CPU load, not a benchmark. Bound both CPU and wall time.
    cpu = time.process_time() + 2.0
    wall = time.monotonic() + 10.0
    value = 0
    while time.process_time() < cpu and time.monotonic() < wall:
        value = (value * 33 + 1) % 1000003
    return {"worker_pid": os.getpid(), "checksum": value}


async def main() -> None:
    shared = SharedConfig(**json.loads(Path("/enrollment/shared.json").read_text()))
    guard = ComputeGuard(
        GuardConfig(max_workers=1, max_queue=1, queue_timeout=30, response_timeout=30),
        shared=shared,
    )
    # Explicit Q=1 includes a remote preclaim until it has been granted.
    # Submit sequentially within each app; both independent apps run concurrently.
    # A failed registration or RPC is not silently retried in standalone mode.
    async with guard:
        results = [await guard.run(work) for _ in range(2)]
    print(json.dumps({"project": shared.project_id, "parent_pid": os.getpid(),
                      "results": results}), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
