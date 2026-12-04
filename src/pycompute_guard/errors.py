"""Public guard error categories."""
from __future__ import annotations

from typing import TYPE_CHECKING, Literal
if TYPE_CHECKING:
    from .resources import ResourceReport


class ComputeGuardError(Exception):
    code = "guard_error"


class _ReportError(ComputeGuardError):
    def __init__(self, message: str, *, report: ResourceReport | None = None):
        super().__init__(message)
        self._report = report

    @property
    def report(self) -> ResourceReport | None:
        return self._report


class ConfigurationError(_ReportError):
    code = "invalid_configuration"


class LifecycleError(ComputeGuardError):
    code = "invalid_lifecycle"


class UnavailableError(_ReportError):
    code = "unavailable"


class OverloadedError(ComputeGuardError):
    code = "overloaded"


class QueueTimeoutError(ComputeGuardError):
    code = "queue_timeout"


class ResponseTimeoutError(ComputeGuardError):
    code = "response_timeout"


class InvalidCallableError(ComputeGuardError):
    code = "invalid_callable"


class SubmissionError(ComputeGuardError):
    code = "submission_failed"


class SerializationError(ComputeGuardError):
    code = "serialization_failed"

    def __init__(self, message: str, *, stage: Literal["argument", "result", "exception", "unknown"] = "unknown"):
        super().__init__(message)
        self.stage = stage


class WorkerError(ComputeGuardError):
    code = "worker_error"

    def __init__(self, message: str, *, original_exception: Exception | None = None):
        super().__init__(message)
        self.original_exception = original_exception


class ShutdownError(ComputeGuardError):
    code = "shutdown_failed"
