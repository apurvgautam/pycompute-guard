"""Run a single trusted synthetic CPU task in one enrolled application process."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import sys
import time

from pycompute_guard import ComputeGuard, GuardConfig, ComputeGuardError, SharedConfig


def compute(seconds: int) -> int:
    """Top-level importable synchronous callable, executed in a spawned worker."""
    print(f"Worker {os.getpid()} started {time.monotonic_ns()}", flush=True)
    end = time.monotonic() + seconds
    checksum = 0
    while time.monotonic() < end:
        checksum = (checksum + sum(i * i for i in range(4096))) % 1000000007
    print(f"Worker {os.getpid()} finished {time.monotonic_ns()}", flush=True)
    return checksum


async def run(config: Path, seconds: int) -> None:
    shared = SharedConfig(**json.loads(config.read_text(encoding="ascii")))
    # Local one-worker budget remains independently validated by ComputeGuard.
    # This is not derived from the coordinator's global admission budget.
    local = GuardConfig(max_workers=1, max_queue=1, queue_timeout=25,
                        response_timeout=45)
    async with ComputeGuard(local, shared=shared) as guard:
        print(f"{shared.slot_id}: app {os.getpid()} ready; submitting", flush=True)
        result = await guard.run(compute, seconds)
        print(f"{shared.slot_id}: checksum {result}", flush=True)
    print(f"{shared.slot_id}: guard closed", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="This app's protected shared.json")
    parser.add_argument("--seconds", type=int, choices=range(1, 21), default=1)
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() == 0:
        parser.error("Run as a non-root Linux user")
    try:
        asyncio.run(run(args.config, args.seconds))
    except (ComputeGuardError, OSError, ValueError, TypeError, ImportError) as exc:
        # Do not dump config, credentials, paths or peer errors.
        print(f"Application did not complete normally ({type(exc).__name__}).", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
