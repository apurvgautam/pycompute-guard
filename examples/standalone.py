"""Run with ``python examples/standalone.py`` after installing the package."""

import asyncio

from pycompute_guard import (
    ComputeGuard,
    GuardConfig,
    OverloadedError,
    QueueTimeoutError,
    ResponseTimeoutError,
    RunOptions,
)


def sum_squares(n: int, *, offset: int = 0) -> int:
    return sum((i + offset) ** 2 for i in range(n))


async def main() -> None:
    config = GuardConfig(max_queue=2, response_timeout=5.0)
    async with ComputeGuard(config) as guard:
        try:
            result = await guard.run(sum_squares, 10_000, offset=1)
            print(result)
            print(await guard.run_with(
                RunOptions(queue_timeout=0, response_timeout=None),
                sum_squares, 1_000,
            ))
        except (OverloadedError, QueueTimeoutError):
            print("No capacity within the queue budget")
        except ResponseTimeoutError:
            print("Stopped waiting; computation may still finish")


if __name__ == "__main__":
    asyncio.run(main())
