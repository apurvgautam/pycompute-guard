"""Only synthetic local TLS identities and in-memory handshakes."""
from __future__ import annotations

import os
import shutil
import ssl
import subprocess
import sys
import tempfile
import traceback
import unittest
from pathlib import Path
from unittest.mock import patch

from pycompute_guard._coordinator_files import FileKind, ProtectedFilePolicy, _validate_file
from pycompute_guard._coordinator_tls import (
    _reject_password,
    build_client_tls_context,
    build_server_tls_context,
)
from pycompute_guard.errors import ConfigurationError


def handshake(client_context, server_context, hostname):
    """Drive a bounded real OpenSSL handshake without a listening socket."""
    cin, cout, sin, sout = (ssl.MemoryBIO() for _ in range(4))
    client = client_context.wrap_bio(cin, cout, server_hostname=hostname)
    server = server_context.wrap_bio(sin, sout, server_side=True)
    complete = set()
    for _ in range(100):
        for endpoint, outbox, inbox in ((client, cout, sin), (server, sout, cin)):
            if endpoint not in complete:
                try:
                    endpoint.do_handshake()
                    complete.add(endpoint)
                except (ssl.SSLWantReadError, ssl.SSLWantWriteError):
                    pass
            if outbox.pending:
                inbox.write(outbox.read())
        if len(complete) == 2:
            return client, server
    raise AssertionError("Synthetic TLS handshake did not complete")


@unittest.skipIf(sys.platform == "linux", "non-Linux rejection only")
class NonLinuxTLSContextTests(unittest.TestCase):
    def test_protected_tls_loading_refuses_unsupported_platform(self):
        uid = os.geteuid() if hasattr(os, "geteuid") else 1000
        policy = ProtectedFilePolicy(uid, tuple({0, uid}))
        with self.assertRaises(ConfigurationError):
            build_client_tls_context("/synthetic/ca.pem", policy)
        with self.assertRaises(ConfigurationError):
            build_server_tls_context("/synthetic/cert.pem", "/synthetic/key.pem", policy, policy)


@unittest.skipUnless(sys.platform == "linux", "requires actual Linux descriptor behavior")
@unittest.skipUnless(shutil.which("openssl"), "requires the local OpenSSL fixture tool")
class LinuxTLSContextTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # All fixture files are synthetic and beneath a checked protected home.
        temp = tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-tls-test-")
        cls.addClassCleanup(temp.cleanup)
        cls.directory = Path(temp.name)
        uid = os.geteuid()
        cls.policy = ProtectedFilePolicy(uid, tuple({0, uid}))
        cls.openssl = shutil.which("openssl")
        config = cls.directory / "req.cnf"
        config.write_text("[req]\ndistinguished_name=dn\n[dn]\n", encoding="ascii")
        for name in ("deployment", "other"):
            cls.run_openssl(
                "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes",
                "-config", str(config), "-subj", f"/CN=Synthetic {name} CA",
                "-days", "2",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout", f"{name}.key", "-out", f"{name}.pem",
            )
        for index, (name, extensions) in enumerate((
            ("server", "subjectAltName=DNS:service.invalid,IP:127.0.0.1\n"),
            ("cn-only", ""),
        ), start=1):
            cls.run_openssl(
                "req", "-new", "-newkey", "rsa:2048", "-nodes",
                "-config", str(config), "-subj", "/CN=service.invalid",
                "-keyout", f"{name}.key", "-out", f"{name}.csr",
            )
            extfile = cls.directory / f"{name}.ext"
            extfile.write_text(
                "basicConstraints=critical,CA:FALSE\n"
                "keyUsage=critical,digitalSignature,keyEncipherment\n"
                "extendedKeyUsage=serverAuth\n" + extensions, encoding="ascii"
            )
            cls.run_openssl(
                "x509", "-req", "-in", f"{name}.csr",
                "-CA", "deployment.pem", "-CAkey", "deployment.key",
                "-set_serial", str(index), "-days", "2", "-extfile", str(extfile),
                "-out", f"{name}.pem",
            )
        # Generate an already-expired SAN leaf with the same benign local CA.
        # openssl ca's explicit validity dates also work with older OpenSSL.
        (cls.directory / "index.txt").touch()
        (cls.directory / "serial").write_text("1000\n", encoding="ascii")
        ca_config = cls.directory / "ca.cnf"
        ca_config.write_text(
            "[ca]\ndefault_ca=test\n[test]\ndatabase=index.txt\n"
            "serial=serial\nnew_certs_dir=.\ndefault_md=sha256\npolicy=policy\n"
            "[policy]\ncommonName=supplied\n", encoding="ascii"
        )
        cls.run_openssl(
            "ca", "-batch", "-notext", "-config", str(ca_config),
            "-cert", "deployment.pem", "-keyfile", "deployment.key",
            "-in", "server.csr", "-out", "expired.pem", "-extfile", "server.ext",
            "-startdate", "20200101000000Z", "-enddate", "20200102000000Z",
        )
        cls.run_openssl(
            "pkey", "-in", "server.key", "-aes256", "-passout",
            "pass:synthetic-password", "-out", "encrypted.key",
        )
        for path in cls.directory.glob("*.key"):
            path.chmod(0o600)
        for path in cls.directory.glob("*.pem"):
            path.chmod(0o644)

    @classmethod
    def run_openssl(cls, *args):
        subprocess.run(
            [cls.openssl, *args], cwd=cls.directory, check=True, timeout=30,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            stdin=subprocess.DEVNULL,
        )

    def client(self, name="deployment.pem"):
        return build_client_tls_context(str(self.directory / name), self.policy)

    def server(self, cert="server.pem", key="server.key"):
        return build_server_tls_context(
            str(self.directory / cert), str(self.directory / key),
            self.policy, self.policy,
        )

    def test_context_configuration_ignores_ambient_trust_and_key_logging(self):
        log = self.directory / "unexpected-keylog"
        with patch.dict(os.environ, {
            "SSL_CERT_FILE": str(self.directory / "other.pem"),
            "SSL_CERT_DIR": str(self.directory),
            "SSLKEYLOGFILE": str(log),
        }):
            client = self.client()
            server = self.server()
            self.assertEqual(client.protocol, ssl.PROTOCOL_TLS_CLIENT)
            self.assertEqual(client.verify_mode, ssl.CERT_REQUIRED)
            self.assertTrue(client.check_hostname)
            self.assertFalse(client.hostname_checks_common_name)
            self.assertEqual(client.cert_store_stats()["x509"], 1)
            self.assertEqual(client.cert_store_stats()["x509_ca"], 1)
            self.assertEqual(
                client.get_ca_certs(binary_form=True),
                [ssl.PEM_cert_to_DER_cert((self.directory / "deployment.pem").read_text())],
            )
            self.assertEqual(server.protocol, ssl.PROTOCOL_TLS_SERVER)
            self.assertEqual(server.cert_store_stats()["x509"], 0)
            for context in (client, server):
                self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_2)
                self.assertIsNone(context.keylog_filename)
            for hostname in ("service.invalid", "127.0.0.1"):
                peer, listener = handshake(client, server, hostname)
                self.assertEqual(peer.selected_alpn_protocol(), "http/1.1")
                self.assertEqual(listener.selected_alpn_protocol(), "http/1.1")
                self.assertIn(peer.version(), ("TLSv1.2", "TLSv1.3"))
            client.maximum_version = ssl.TLSVersion.TLSv1_2
            peer, _ = handshake(client, server, "service.invalid")
            self.assertEqual(peer.version(), "TLSv1.2")
        self.assertFalse(log.exists())

    def test_wrong_name_cn_only_other_ca_and_expired_refused(self):
        for client, server, hostname in (
            (self.client(), self.server(), "other.invalid"),
            (self.client(), self.server(), "127.0.0.2"),
            (self.client(), self.server("cn-only.pem", "cn-only.key"), "service.invalid"),
            (self.client("other.pem"), self.server(), "service.invalid"),
            (self.client(), self.server("expired.pem"), "service.invalid"),
        ):
            with self.subTest(hostname=hostname), self.assertRaises(ssl.SSLCertVerificationError):
                handshake(client, server, hostname)

    def test_unsupported_san_verification_fails_closed(self):
        with patch("pycompute_guard._coordinator_tls.ssl.HAS_NEVER_CHECK_COMMON_NAME", False):
            with self.assertRaises(ConfigurationError):
                self.client()

    def test_descriptor_loading_and_cleanup_success_and_failure(self):
        real_load = ssl.SSLContext.load_cert_chain
        for fail in (False, True):
            seen = []

            def check(context, cert, key, password):
                for ref, name in ((cert, "server.pem"), (key, "server.key")):
                    self.assertRegex(ref, r"^/proc/self/fd/\d+$")
                    fd = int(ref.rsplit("/", 1)[-1])
                    seen.append(fd)
                    self.assertFalse(os.get_inheritable(fd))
                    self.assertTrue(os.path.samefile(ref, self.directory / name))
                    self.assertEqual(os.fstat(fd).st_ino, os.stat(ref).st_ino)
                if fail:
                    raise OSError("synthetic-sensitive-path")
                return real_load(context, cert, key, password)

            with patch.object(ssl.SSLContext, "load_cert_chain", check):
                if fail:
                    with self.assertRaises(ConfigurationError) as raised:
                        self.server()
                    self.assertNotIn("synthetic-sensitive-path", "".join(
                        traceback.format_exception(raised.exception)))
                    self.assertIsNone(raised.exception.__context__)
                else:
                    self.server()
            self.assertEqual(len(set(seen)), 2)
            for fd in seen:
                with self.assertRaises(OSError):
                    os.fstat(fd)

    def test_first_descriptor_closed_when_second_open_fails(self):
        seen = set()

        def track(fd, kind, policy):
            if kind is FileKind.CERTIFICATE:
                seen.add(fd)
            return _validate_file(fd, kind, policy)

        with patch("pycompute_guard._coordinator_files._validate_file", side_effect=track):
            with self.assertRaises(ConfigurationError):
                self.server(key="missing-key")
        self.assertEqual(len(seen), 1)
        for fd in seen:
            with self.assertRaises(OSError):
                os.fstat(fd)

    def test_descriptor_metadata_checked_after_load(self):
        real_load = ssl.SSLContext.load_cert_chain

        def change_mode(context, cert, key, password):
            result = real_load(context, cert, key, password)
            (self.directory / "server.key").chmod(0o400)
            return result

        try:
            with patch.object(ssl.SSLContext, "load_cert_chain", change_mode):
                with self.assertRaises(ConfigurationError):
                    self.server()
        finally:
            (self.directory / "server.key").chmod(0o600)

    def test_unavailable_descriptor_reference_has_no_reopen_fallback(self):
        real_stat = os.stat

        def absent(path, *args, **kwargs):
            if str(path).startswith("/proc/self/fd/"):
                raise FileNotFoundError("synthetic-proc-marker")
            return real_stat(path, *args, **kwargs)

        def wrong_identity(path, *args, **kwargs):
            if str(path).startswith("/proc/self/fd/"):
                return real_stat(self.directory / "other.pem")
            return real_stat(path, *args, **kwargs)

        for side_effect in (absent, wrong_identity):
            with patch("pycompute_guard._coordinator_files.os.stat", side_effect=side_effect):
                with patch.object(ssl.SSLContext, "load_cert_chain") as load:
                    with self.assertRaises(ConfigurationError):
                        self.server()
                    load.assert_not_called()

    def test_alias_encrypted_mismatched_and_invalid_files_refused(self):
        alias = self.directory / "alias.pem"
        os.link(self.directory / "server.key", alias)
        symlink = self.directory / "symlink.key"
        symlink.symlink_to(self.directory / "server.key")
        malformed = self.directory / "synthetic-secret-error-marker"
        malformed.write_bytes(b"synthetic-key-material")
        malformed.chmod(0o600)
        oversized = self.directory / "oversized.pem"
        oversized.write_bytes(b"x" * 65537)
        oversized.chmod(0o600)
        # These aliases must be refused on identity, even if SSL were to
        # accept their contents (e.g. a combined chain and key PEM).
        with patch.object(ssl.SSLContext, "load_cert_chain") as load:
            for cert in ("alias.pem", "server.key"):
                with self.assertRaises(ConfigurationError):
                    self.server(cert, "server.key")
            load.assert_not_called()
        with patch("pycompute_guard._coordinator_tls._reject_password",
                   wraps=_reject_password) as password_callback:
            with self.assertRaises(ConfigurationError):
                self.server(key="encrypted.key")
            password_callback.assert_called_once_with()
        for cert, key in (
            ("server.pem", "cn-only.key"),
            ("server.pem", symlink.name), ("server.pem", malformed.name),
            (oversized.name, "server.key"), ("server.pem", oversized.name),
        ):
            with self.subTest(cert=cert, key=key), self.assertRaises(ConfigurationError) as raised:
                self.server(cert, key)
            rendered = "".join(traceback.format_exception(raised.exception))
            self.assertNotIn(str(self.directory), rendered)
            self.assertNotIn("synthetic-key-material", rendered)
            self.assertNotIn(malformed.name, rendered)
        for ca in (malformed.name, oversized.name, "server.pem"):
            with self.subTest(ca=ca), self.assertRaises(ConfigurationError):
                self.client(ca)
        key = self.directory / "server.key"
        key.chmod(0o644)
        try:
            with self.assertRaises(ConfigurationError):
                self.server()
        finally:
            key.chmod(0o600)


if __name__ == "__main__":
    unittest.main()
