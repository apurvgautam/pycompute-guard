"""Importable deterministic workload and worker-side execution observations."""
from __future__ import annotations

import hashlib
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
                  output: str, *, calibrated: bool = False) -> int:
    path = Path(output) / f"worker-{os.getpid()}.jsonl"
    fields = {"iterations": iterations, "operand": operand, "payload_size": len(payload),
              "payload_sha256": hashlib.sha256(payload).hexdigest()} if calibrated else {}
    event(path, "started", request_id, **fields)
    cpu_start = time.process_time_ns()
    result = checksum(iterations, operand, payload)
    cpu_ns = time.process_time_ns() - cpu_start
    event(path, "finished", request_id, checksum=result, workload_cpu_ns=cpu_ns)
    return result


def observed_calibrated_work(request_id: str, iterations: int, operand: int, payload: bytes, output: str) -> int:
    return observed_work(request_id, iterations, operand, payload, output, calibrated=True)
