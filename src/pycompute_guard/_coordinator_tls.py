"""Internal, explicitly provisioned coordinator TLS contexts.

No ambient trust store, insecure fallback, password prompt, key logging, or
reopen of configured certificate/key paths. The provisioner must keep trusted
files and the Linux descriptor mount stable throughout use.
"""
from __future__ import annotations

import ssl

from ._coordinator_files import (
    FileKind,
    ProtectedFilePolicy,
    _hold_protected_file,
    load_protected_file,
)
from .errors import ConfigurationError


def _tls_error() -> ConfigurationError:
    return ConfigurationError("Invalid or unavailable coordinator TLS configuration")


def _configure_tls(context: ssl.SSLContext) -> None:
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    # The stdlib setter accepts None to disable logging; typeshed models it
    # as str only on some supported versions. Verify the effective value below.
    setattr(context, "keylog_filename", None)
    context.set_alpn_protocols(["http/1.1"])
    if (
        context.minimum_version != ssl.TLSVersion.TLSv1_2
        or context.keylog_filename is not None
    ):
        raise _tls_error()


def build_client_tls_context(
    ca_file: str, policy: ProtectedFilePolicy
) -> ssl.SSLContext:
    """Trust only explicitly provisioned CA PEM; enforce DNS/IP SAN verification."""
    try:
        ca = load_protected_file(ca_file, FileKind.CA, policy)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        # Some older OpenSSL versions expose the property without providing
        # effective SAN-only verification. Never silently accept that fallback.
        if not ssl.HAS_NEVER_CHECK_COMMON_NAME:
            raise _tls_error()
        _configure_tls(context)
        context.verify_mode = ssl.CERT_REQUIRED
        context.check_hostname = True
        context.hostname_checks_common_name = False
        if (
            context.verify_mode != ssl.CERT_REQUIRED
            or not context.check_hostname
            or context.hostname_checks_common_name
            or context.cert_store_stats()["x509"] != 0
        ):
            raise _tls_error()
        # A string selects OpenSSL's PEM decoder, not DER bytes or a file path.
        context.load_verify_locations(cadata=ca.data.decode("ascii", errors="strict"))
        if context.cert_store_stats()["x509_ca"] < 1:
            raise _tls_error()
        return context
    except (ConfigurationError, OSError, ValueError, AttributeError, NotImplementedError, OverflowError):
        pass
    raise _tls_error()


def _reject_password() -> str:
    """Inhibit OpenSSL's interactive password prompt; encrypted keys are unsupported."""
    raise _tls_error()


def build_server_tls_context(
    cert_file: str,
    key_file: str,
    cert_policy: ProtectedFilePolicy,
    key_policy: ProtectedFilePolicy,
) -> ssl.SSLContext:
    """Load PEM chain/key using references to the actual checked descriptors."""
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        _configure_tls(context)
        with (
            _hold_protected_file(cert_file, FileKind.CERTIFICATE, cert_policy) as cert,
            _hold_protected_file(key_file, FileKind.KEY, key_policy) as key,
        ):
            if cert.opened.identity == key.opened.identity:
                raise _tls_error()
            cert_ref = cert.verified_proc_path()
            key_ref = key.verified_proc_path()
            context.load_cert_chain(cert_ref, key_ref, password=_reject_password)
            # Detect changes to held descriptors and their proc references
            # during loading. Access-time changes are expected.
            cert.verified_proc_path()
            key.verified_proc_path()
        return context
    except (ConfigurationError, OSError, ValueError, AttributeError, NotImplementedError, OverflowError):
        pass
    raise _tls_error()
