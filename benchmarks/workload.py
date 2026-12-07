"""Importable deterministic workload and worker-side execution observations."""
from __future__ import annotations

import json
import os
import time
from pathlib import Path


def expected_checksum(iterations: int, operand: int, payload_size: int) -> int:
    """Closed form independent of the measured integer-arithmetic loop."""
    n, a = iterations, operand
    return n * a * a + a * n * (n - 1) + n * (n - 1) * (2 * n - 1) // 6 + 7 * payload_size


def checksum(iterations: int, operand: int, payload: bytes) -> int:
    total = 0
    for i in range(iterations):
        total += (i + operand) ** 2
    return total + sum(payload)


def event(path: Path, kind: str, request_id: str, **fields: object) -> None:
    # Each file has a single process writer. The caller supplies synthetic IDs
    # only; close on every line so a failed trial leaves useful evidence.
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({"event": kind, "id": request_id,
                                "monotonic_ns": time.monotonic_ns(),
                                "pid": os.getpid(), **fields}) + "\n")


def observed_work(request_id: str, iterations: int, operand: int, payload: bytes,
                  output: str) -> int:
    path = Path(output) / f"worker-{os.getpid()}.jsonl"
    event(path, "started", request_id)
    cpu_start = time.process_time_ns()
    result = checksum(iterations, operand, payload)
    cpu_ns = time.process_time_ns() - cpu_start
    event(path, "finished", request_id, checksum=result, workload_cpu_ns=cpu_ns)
    return result
