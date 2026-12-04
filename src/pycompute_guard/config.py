"""Immutable configuration and finite deadline validation."""
from __future__ import annotations

import math
import sys
from dataclasses import dataclass
from typing import Literal

from .errors import ConfigurationError


def worker_cap(platform: str | None = None) -> int:
    return 61 if (platform or sys.platform).startswith("win") else 1024


def _count(value: int | None, name: str, minimum: int, maximum: int) -> None:
    if value is not None and (type(value) is not int or not minimum <= value <= maximum):
        raise ConfigurationError(f"{name} must be an integer from {minimum} to {maximum}")


def _duration(value: float | None, name: str) -> float | None:
    if value is None:
        return None
    if type(value) not in (int, float):
        raise ConfigurationError(f"{name} must be finite nonnegative seconds or None")
    try:
        seconds = float(value)
    except OverflowError:
        raise ConfigurationError(f"{name} is not representable") from None
    if not math.isfinite(seconds) or seconds < 0:
        raise ConfigurationError(f"{name} must be finite nonnegative seconds or None")
    return seconds


def deadline(now: float, duration: float | None) -> float | None:
    """Validate absolute clock representation before allocating admission capacity."""
    seconds = _duration(duration, "duration")
    if seconds is None:
        return None
    end = now + seconds
    if not math.isfinite(end) or (seconds > 0 and end <= now):
        raise ConfigurationError("Deadline is not representable on the monotonic clock")
    return end


@dataclass(frozen=True, kw_only=True)
class GuardConfig:
    max_workers: int | None = None
    max_queue: int | None = None
    queue_timeout: float | None = 1.0
    response_timeout: float | None = None

    def __post_init__(self) -> None:
        _count(self.max_workers, "max_workers", 1, worker_cap())
        _count(self.max_queue, "max_queue", 0, 65536)
        for name in ("queue_timeout", "response_timeout"):
            object.__setattr__(self, name, _duration(getattr(self, name), name))


@dataclass(frozen=True, kw_only=True)
class RunOptions:
    queue_timeout: float | None | Literal["default"] = "default"
    response_timeout: float | None | Literal["default"] = "default"

    def __post_init__(self) -> None:
        for name in ("queue_timeout", "response_timeout"):
            value = getattr(self, name)
            if type(value) is str and value == "default":
                continue
            object.__setattr__(self, name, _duration(value, name))
