"""Private backend for explicit local coordinator maintenance and service.

Bootstrap is an operator-authorized offline operation. Neither a valid config
nor an empty directory proves that the budget domain is clean. The operator
must separately establish exclusive containment before invoking bootstrap.
There are no implied credentials, recovery, reset, or listener defaults here.
"""
from __future__ import annotations

from contextlib import ExitStack
import os
import signal
import sys
from threading import Event
from types import FrameType

from ._coordinator_config import parse_coordinator_config, require_public_dns_enrollment, validate_path
from ._coordinator_files import FileKind, ProtectedFilePolicy, load_protected_file
from .errors import ConfigurationError


class _MissingServerDependency(Exception):
    pass


def _file_policy() -> ProtectedFilePolicy:
    if sys.platform != "linux" or not callable(getattr(os, "geteuid", None)):
        raise ConfigurationError("Coordinator requires Linux")
    uid = os.geteuid()
    # Trust only the receiving effective UID and root as path owners. Never
    # derive trust from the ownership of a file or its containing directory.
    return ProtectedFilePolicy(uid, tuple(sorted({0, uid})))


def _bootstrap(config_file: str, policy: ProtectedFilePolicy) -> None:
    from ._coordinator_store import bootstrap_store

    config = parse_coordinator_config(load_protected_file(
        config_file, FileKind.CONFIG, policy,
    ).data)
    require_public_dns_enrollment(config)
    if config.dns_slot_id is not None:
        from ._coordinator_dns_profile import verify_dns_coordinator

        verify_dns_coordinator(serving=False)
    # The store owns exclusivity, durable initialization, cleanup, and
    # refusal on any pre-existing state. No network or TLS dependency here.
    bootstrap_store(config, policy)
    print(f"Coordinator bootstrap completed for domain {config.domain_id}.")


def _serve(config_file: str, policy: ProtectedFilePolicy) -> None:
    try:
        from ._coordinator_service import run_coordinator_service
    except ModuleNotFoundError as error:
        if error.name == "h11":
            raise _MissingServerDependency() from None
        raise

    stop = Event()
    ready = Event()
    stop_requested = False

    def request_stop(signum: int, frame: FrameType | None) -> None:
        nonlocal stop_requested
        # A second signal must not enter Event.set() while the first is
        # setting it. No I/O, mutation of durable state or asynchronous
        # interruption of the owner transaction in the signal handler.
        if not stop_requested:
            stop_requested = True
            stop.set()

    with ExitStack() as restore:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous = signal.getsignal(signum)
            if previous is None:
                # Python cannot restore a native handler it cannot describe.
                raise RuntimeError("Coordinator signal handler unavailable")
            signal.signal(signum, request_stop)
            restore.callback(signal.signal, signum, previous)

        print("pycompute-guard: Coordinator service starting.", file=sys.stderr)
        run_coordinator_service(config_file, policy, stop=stop, ready=ready, enforce_dns_profile=True)
    # A normal return certifies controlled cleanup, not retirement of grants.
    print("pycompute-guard: Coordinator service stopped.", file=sys.stderr)


def run_local(command: str, config_file: str) -> int:
    """Run exactly one local command; return only the bounded CLI status."""

    try:
        if command not in ("bootstrap", "serve"):
            raise ConfigurationError("Invalid local coordinator command")
        validate_path(config_file)
        policy = _file_policy()
        if command == "bootstrap":
            _bootstrap(config_file, policy)
        else:
            _serve(config_file, policy)
    except ConfigurationError:
        print("pycompute-guard: INVALID_CONFIGURATION: Invalid coordinator configuration or unsupported platform.",
              file=sys.stderr)
        return 2
    except _MissingServerDependency:
        print("pycompute-guard: DEPENDENCY_MISSING: Install pycompute-guard[coordinator].",
              file=sys.stderr)
        return 2
    except (Exception, KeyboardInterrupt):
        # In particular, uncertain bootstrap/service cleanup must not be
        # reported as success, repaired, retried, or expose raw exceptions.
        print("pycompute-guard: RPC_UNAVAILABLE: Coordinator operation unavailable.",
              file=sys.stderr)
        return 1
    return 0
