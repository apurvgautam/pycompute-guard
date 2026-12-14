"""Immutable configuration and finite deadline validation."""
from __future__ import annotations

import math
import sys
from dataclasses import dataclass
from typing import Literal

from .errors import ConfigurationError

_MAX_ESTIMATED_BYTES = 2**63 - 1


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
    """Worker and queue limits, with an optional logical byte budget per Guard."""

    max_workers: int | None = None
    max_queue: int | None = None
    queue_timeout: float | None = 1.0
    response_timeout: float | None = None
    memory_budget_bytes: int | None = None
    default_estimated_bytes: int | None = None

    def __post_init__(self) -> None:
        _count(self.max_workers, "max_workers", 1, worker_cap())
        _count(self.max_queue, "max_queue", 0, 65536)
        _count(self.memory_budget_bytes, "memory_budget_bytes", 1, _MAX_ESTIMATED_BYTES)
        _count(self.default_estimated_bytes, "default_estimated_bytes", 1, _MAX_ESTIMATED_BYTES)
        if self.default_estimated_bytes is not None:
            if self.memory_budget_bytes is None:
                raise ConfigurationError("default_estimated_bytes requires memory_budget_bytes")
            if self.default_estimated_bytes > self.memory_budget_bytes:
                raise ConfigurationError("default_estimated_bytes exceeds memory_budget_bytes")
        for name in ("queue_timeout", "response_timeout"):
            object.__setattr__(self, name, _duration(getattr(self, name), name))


@dataclass(frozen=True, kw_only=True)
class RunOptions:
    """Per-call overrides, including an optional byte estimate from trusted code."""

    queue_timeout: float | None | Literal["default"] = "default"
    response_timeout: float | None | Literal["default"] = "default"
    estimated_bytes: int | None = None

    def __post_init__(self) -> None:
        _count(self.estimated_bytes, "estimated_bytes", 1, _MAX_ESTIMATED_BYTES)
        for name in ("queue_timeout", "response_timeout"):
            value = getattr(self, name)
            if type(value) is str and value == "default":
                continue
            object.__setattr__(self, name, _duration(value, name))
