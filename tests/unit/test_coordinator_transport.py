"""Local, synthetic Linux TLS transport and fake owner only (no durable state)."""
from __future__ import annotations

import io
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack, redirect_stderr
from pathlib import Path
from unittest.mock import patch

from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_dispatch import DispatchAdmission
from pycompute_guard._coordinator_files import Principal, PrincipalRegistry, ProtectedFilePolicy
from pycompute_guard._coordinator_mailbox import OwnerMailbox
from pycompute_guard._coordinator_protocol import ErrorCode, Listener, Operation, Result
from pycompute_guard._coordinator_tls import build_client_tls_context, build_server_tls_context
from pycompute_guard._coordinator_transport import CoordinatorTransport, _AcceptBucket
from pycompute_guard.errors import ConfigurationError

_DOMAIN = "a" * 32
_NONCE = "b" * 32
_SLOT = Principal("slot", "project", "slot")
_TOKEN = b"b" * 64
_REGISTRY = PrincipalRegistry(((Principal("admin"), b"a" * 64), (_SLOT, _TOKEN)))
_ZERO = dict.fromkeys(Listener, 0)


def _ports():
    # Hold all ephemeral reservations simultaneously for distinct local ports.
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in Listener]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return {kind: sock.getsockname()[1] for kind, sock in zip(Listener, sockets)}


def _config(ports, directory="/synthetic"):
    authorities = {kind: (f"127.0.0.1:{port}",) for kind, port in ports.items()}
    return CoordinatorConfig(
        schema_version=1, domain_id=_DOMAIN, state_dir=f"{directory}/state", global_limit=64,
        projects=(ProjectConfig(id="project", cap=64, slots=(
            SlotConfig(id="slot", lanes=64, credential_file=f"{directory}/slot"),
        )),),
        admin=AdminConfig(id="admin", credential_file=f"{directory}/admin"),
        transport=TransportConfig(
            tls_cert_file=f"{directory}/server.pem", tls_key_file=f"{directory}/server.key",
            acquire_port=ports[Listener.ACQUIRE], observe_port=ports[Listener.OBSERVE],
            settlement_port=ports[Listener.SETTLEMENT],
            acquire_authorities=authorities[Listener.ACQUIRE],
            observe_authorities=authorities[Listener.OBSERVE],
            settlement_authorities=authorities[Listener.SETTLEMENT],
        ),
    )


class BucketTests(unittest.TestCase):
    def test_exact_burst_and_fractional_refill(self):
        for burst in (48, 8):
            with patch("pycompute_guard._coordinator_transport.monotonic_ns", return_value=0) as clock:
                bucket = _AcceptBucket(burst)
                for _ in range(burst):
                    self.assertEqual(bucket.delay(), 0)
                    bucket.consume()
                self.assertEqual(bucket.delay(), 1 / 128)
                clock.return_value = 7_812_499
                self.assertGreater(bucket.delay(), 0)
                clock.return_value = 7_812_500
                self.assertEqual(bucket.delay(), 0)
                bucket.consume()
                self.assertEqual(bucket.delay(), 1 / 128)
                clock.return_value = 10**12
                for _ in range(burst):
                    self.assertEqual(bucket.delay(), 0)
                    bucket.consume()
                self.assertEqual(bucket.delay(), 1 / 128)

    @unittest.skipIf(sys.platform == "linux", "non-Linux refusal only")
    def test_unsupported_platform_does_not_bind(self):
        config = _config(_ports())
        with patch("pycompute_guard._coordinator_transport.socket.socket") as create:
            with self.assertRaises(ConfigurationError):
                CoordinatorTransport(config, ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER),
                                     DispatchAdmission(config, _REGISTRY), OwnerMailbox())
            create.assert_not_called()


@unittest.skipUnless(sys.platform == "linux", "requires actual Linux socket behavior")
@unittest.skipUnless(shutil.which("openssl"), "requires local synthetic TLS fixture tool")
class LinuxTransportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-transport-test-")
        cls.addClassCleanup(temp.cleanup)
        cls.directory = Path(temp.name)
        uid = os.geteuid()
        policy = ProtectedFilePolicy(uid, tuple({0, uid}))
        config = cls.directory / "req.cnf"
        config.write_text("[req]\ndistinguished_name=dn\n[dn]\n", encoding="ascii")
        # A synthetic CA and separate leaf, trusted only in this fixture.
        def openssl(*args):
            subprocess.run(["openssl", *args], cwd=cls.directory, check=True, timeout=30,
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
        openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-config", str(config),
                "-subj", "/CN=Synthetic CA", "-days", "2", "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", "ca.key", "-out", "ca.pem")
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", str(config),
                "-subj", "/CN=Synthetic server", "-keyout", "server.key", "-out", "server.csr")
        (cls.directory / "leaf.ext").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n", encoding="ascii")
        openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-set_serial", "1", "-days", "2", "-extfile", "leaf.ext", "-out", "server.pem")
        (cls.directory / "server.key").chmod(0o600)
        cls.context = build_server_tls_context(str(cls.directory / "server.pem"),
                                               str(cls.directory / "server.key"), policy, policy)
        cls.client_context = build_client_tls_context(str(cls.directory / "ca.pem"), policy)

    def setUp(self):
        self.ports = _ports()
        self.config = _config(self.ports, str(self.directory))
        self.mailbox = OwnerMailbox()
        self.admission = DispatchAdmission(self.config, _REGISTRY)
        self.transport = CoordinatorTransport(self.config, self.context, self.admission, self.mailbox)
        self.addCleanup(self.transport.close)
        self.addCleanup(self.mailbox.close)

    def _raw(self, listener):
        sock = socket.create_connection(("127.0.0.1", self.ports[listener]), timeout=3)
        self.addCleanup(sock.close)
        return sock

    def _tls(self, listener):
        tls = self.client_context.wrap_socket(self._raw(listener), server_hostname="127.0.0.1")
        self.addCleanup(tls.close)
        return tls

    def _request(self, listener, operation, lane=1, *, authorization=_TOKEN, body=None):
        fields = {"domain_id": _DOMAIN, "generation": 1, "boot_nonce": _NONCE, "lane": lane, "seq": 1}
        if operation == Operation.ACQUIRE:
            fields["wait_ms"] = 0
        if operation == Operation.COMPLETE:
            fields["reason"] = "RETIRED"
        if body is None:
            body = json.dumps(fields).encode()
        return (f"POST {operation.value} HTTP/1.1\r\nHost: 127.0.0.1:{self.ports[listener]}\r\n"
                f"Connection: close\r\nContent-Type: application/json\r\nContent-Length: {len(body)}\r\n"
                "Authorization: Bearer ").encode() + authorization + b"\r\n\r\n" + body

    def _reply(self, sock):
        data = bytearray()
        while len(data) <= 12288:
            try:
                chunk = sock.recv(4096)
            except (ConnectionResetError, ssl.SSLEOFError):
                break
            if not chunk:
                break
            data.extend(chunk)
        self.assertLessEqual(len(data), 12288)
        return bytes(data)

    def _wait(self, predicate, timeout=1):
        deadline = time.monotonic() + timeout
        while not predicate():
            self.assertLess(time.monotonic(), deadline, "bounded fixture wait expired")
            time.sleep(.005)

    def _finish(self, command):
        req = command.payload.request
        fields = dict(req.fields)
        fields.pop("reason", None)
        fields.update(slot_id="slot", registration_status="ACTIVE", wait_ms=0,
                      state="GRANTED", reason=None, uncertain=False, origin=None)
        if req.operation == Operation.COMPLETE:
            fields.update(state="SETTLED", reason="RETIRED", origin="CLIENT")
        self.mailbox.finish(command, Result(req.operation, fields))

    def test_all_three_bind_or_none_and_thread_start_failure(self):
        for occupied in Listener:
            with self.subTest(occupied=occupied), socket.socket() as sock:
                sock.bind(("127.0.0.1", self.ports[occupied]))
                sock.listen(1)
                transport = CoordinatorTransport(self.config, self.context, self.admission, self.mailbox)
                with self.assertRaisesRegex(ConfigurationError, "^Coordinator listeners could not start$"):
                    transport.start()
                self.assertEqual(transport.accepted_counts(), _ZERO)
                transport.close()
                for kind in Listener:
                    if kind != occupied:
                        with socket.socket() as probe:
                            probe.bind(("127.0.0.1", self.ports[kind]))
        original = threading.Thread.start
        def fail(thread):
            if thread.name == "pcg-observe-worker-2":
                raise RuntimeError("synthetic-sensitive-marker")
            return original(thread)
        with patch.object(threading.Thread, "start", fail):
            with self.assertRaisesRegex(ConfigurationError, "^Coordinator listeners could not start$"):
                self.transport.start()
        self.assertFalse(any(t.name.startswith("pcg-") for t in threading.enumerate()))

    def test_conforming_saturation_and_independent_settlement(self):
        self.transport.start()
        self.assertEqual(sum(t.name.startswith("pcg-") for t in threading.enumerate()), 67)
        baseline_fds = len(os.listdir("/proc/self/fd"))
        # All clients make well-formed distinct lane requests. Fake owner is
        # intentionally paused until all ordinary mailbox reservations fill.
        # A separate settlement of lane 64 remains independently serviceable.
        clients = []
        errors = []
        barrier = threading.Barrier(57)
        def submit(kind, operation, lane):
            try:
                barrier.wait(timeout=3)
                sock = self._tls(kind)
                sock.sendall(self._request(kind, operation, lane))
                clients.append(sock)
            except Exception as exc:
                errors.append(type(exc).__name__)
        threads = [threading.Thread(target=submit, args=(Listener.ACQUIRE, Operation.ACQUIRE, i))
                   for i in range(1, 49)] + [
            threading.Thread(target=submit, args=(Listener.OBSERVE, Operation.READ, i))
            for i in range(49, 57)]
        for thread in threads:
            thread.start()
        barrier.wait(timeout=3)
        for thread in threads:
            thread.join(timeout=3)
        self.assertFalse(errors)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        full = {Listener.ACQUIRE: 48, Listener.OBSERVE: 8, Listener.SETTLEMENT: 0}
        self._wait(lambda: self.mailbox.owned_counts() == full)
        self.assertEqual(self.transport.accepted_counts(), full)
        # Client + server endpoints, no per-request listener/selector FDs.
        self.assertLessEqual(len(os.listdir("/proc/self/fd")), baseline_fds + 112)
        extra = self._raw(Listener.ACQUIRE)  # may connect into kernel backlog, not accepted
        settle = self._tls(Listener.SETTLEMENT)
        settle.sendall(self._request(Listener.SETTLEMENT, Operation.COMPLETE, 64))
        self._wait(lambda: self.mailbox.owned_counts()[Listener.SETTLEMENT] == 1)
        self.assertEqual(self.transport.accepted_counts()[Listener.ACQUIRE], 48)
        command = self.mailbox.take_next(0)
        self.assertIsNotNone(command)
        self.assertEqual(command.listener, Listener.SETTLEMENT)
        self._finish(command)
        data = self._reply(settle)
        self.assertIn(b"HTTP/1.1 200 OK", data)
        self.assertIn(b'"state":"SETTLED"', data)
        extra.close()
        for _ in range(56):
            command = self.mailbox.take_next(0)
            self.assertIsNotNone(command)
            self._finish(command)
        for sock in clients:
            self.assertIn(b"HTTP/1.1 200 OK", self._reply(sock))
        self.transport.close()
        self.assertEqual(self.mailbox.owned_counts(), _ZERO)
        self.assertEqual(self.transport.accepted_counts(), _ZERO)
        self.assertFalse(self.transport.failed)
        self.assertFalse(any(t.name.startswith("pcg-") for t in threading.enumerate()))

    def test_handshake_and_input_deadlines_and_pretls_bounds(self):
        self.transport.start()
        start = time.monotonic()
        raw = [self._raw(Listener.OBSERVE) for _ in range(9)]
        self._wait(lambda: self.transport.accepted_counts()[Listener.OBSERVE] == 8, .5)
        self.assertEqual(self.mailbox.owned_counts(), _ZERO)
        self.assertEqual(self._reply(raw[0]), b"")
        self.assertGreater(time.monotonic() - start, .55)
        self.assertLess(time.monotonic() - start, 1.05)
        for sock in raw:
            sock.close()
        tls_start = time.monotonic()
        sock = self._tls(Listener.SETTLEMENT)
        packet = self._request(Listener.SETTLEMENT, Operation.COMPLETE)
        sock.sendall(packet[:-1])
        self.assertEqual(self._reply(sock), b"")
        self.assertGreater(time.monotonic() - tls_start, 1.05)
        self.assertLess(time.monotonic() - tls_start, 1.55)
        self.assertEqual(self.mailbox.owned_counts(), _ZERO)

    def test_rpc_deadline_withdraws_queued_but_keeps_taken_after_disconnect(self):
        self.transport.start()
        start = time.monotonic()
        running = self._tls(Listener.SETTLEMENT)
        running.sendall(self._request(Listener.SETTLEMENT, Operation.COMPLETE, 64))
        command = self.mailbox.take_next(1)
        self.assertIsNotNone(command)
        running.close()
        queued = self._tls(Listener.ACQUIRE)
        queued.sendall(self._request(Listener.ACQUIRE, Operation.ACQUIRE))
        self._wait(lambda: self.mailbox.owned_counts()[Listener.ACQUIRE] == 1)
        self.assertEqual(self._reply(queued), b"")
        self.assertGreater(time.monotonic() - start, 1.75)
        self.assertLess(time.monotonic() - start, 2.5)
        self._wait(lambda: self.transport.accepted_counts() == _ZERO)
        self.assertEqual(self.mailbox.owned_counts(), {**_ZERO, Listener.SETTLEMENT: 1})
        self.transport.close()
        self.assertEqual(self.mailbox.owned_counts()[Listener.SETTLEMENT], 1)
        self._finish(command)
        self.assertEqual(self.mailbox.owned_counts(), _ZERO)

    def test_output_pause_retains_transport_capacity_until_real_join(self):
        self.transport.start()
        entered = threading.Event()
        release = threading.Event()
        closed = threading.Event()
        original = ssl.SSLSocket.sendall

        def pause(sock, data, flags=0):
            if sock.server_side and sock.getsockname()[1] == self.ports[Listener.ACQUIRE]:
                entered.set()
                if not release.wait(4):
                    raise RuntimeError("synthetic output fixture did not join")
                # Model an output operation whose cleanup exceeded the logical
                # deadline; do not emit a late reply in this synthetic fixture.
                raise TimeoutError()
            return original(sock, data, flags)

        def close():
            self.transport.close()
            closed.set()

        with patch.object(ssl.SSLSocket, "sendall", pause):
            sock = self._tls(Listener.ACQUIRE)
            sock.sendall(self._request(Listener.ACQUIRE, Operation.ACQUIRE))
            command = self.mailbox.take_next(1)
            self.assertIsNotNone(command)
            self._finish(command)
            self.assertTrue(entered.wait(1))
            closer = threading.Thread(target=close)
            try:
                settlement = self._tls(Listener.SETTLEMENT)
                settlement.sendall(self._request(Listener.SETTLEMENT, Operation.COMPLETE))
                command = self.mailbox.take_next(1)
                self.assertIsNotNone(command)
                self._finish(command)
                self.assertIn(b"200 OK", self._reply(settlement))
                self.assertEqual(self.mailbox.owned_counts(), _ZERO)
                closer.start()
                self.assertFalse(closed.wait(2.05))
                self.assertEqual(self.transport.accepted_counts()[Listener.ACQUIRE], 1)
            finally:
                release.set()
                if closer.ident is not None:
                    closer.join(2)
            self.assertTrue(closed.is_set())
            self.assertEqual(self.transport.accepted_counts(), _ZERO)
            self.assertEqual(self._reply(sock), b"")
            self.assertFalse(self.transport.failed)

    def test_single_reply_exact_budgets_and_clean_framing_failure(self):
        self.transport.start()
        kind = Listener.ACQUIRE
        fields = {"domain_id": _DOMAIN, "generation": 1, "boot_nonce": _NONCE,
                  "lane": 1, "seq": 1, "wait_ms": 0}
        body = json.dumps(fields).encode()
        body += b" " * (4096 - len(body))
        packet = self._request(kind, Operation.ACQUIRE, body=body)
        head, body = packet.split(b"\r\n\r\n", 1)
        head += b"\r\nUser-Agent: "
        head += b"x" * (8192 - len(head) - 4)
        head += b"\r\n\r\n"
        self.assertEqual(len(head), 8192)
        sock = self._tls(kind)
        sock.sendall(head + body)
        command = self.mailbox.take_next(1)
        self.assertIsNotNone(command)
        self._finish(command)
        data = self._reply(sock)
        self.assertIn(b"200 OK", data)
        self.assertEqual(data.count(b"HTTP/1.1"), 1)
        errors = io.StringIO()
        with redirect_stderr(errors):
            sock = self._tls(kind)
            # An ordinary abandoned/truncated request closes without dispatch
            # or an unsafe error echo. Verify closure and no raw log output.
            sock.sendall(b"POST /v1/acquire HTTP/1.1\r\nUser-Agent: synthetic-sensitive-marker")
            self.assertEqual(self._reply(sock), b"")
            self._wait(lambda: self.transport.accepted_counts() == _ZERO)
        self.assertEqual(errors.getvalue(), "")
        self.assertEqual(self.mailbox.owned_counts(), _ZERO)

    def test_auth_failure_wrong_listener_and_stop_acquire(self):
        self.transport.start()
        for operation, authorization, expected in (
            (Operation.READ, b"c" * 64, b"401 Unauthorized"),
            (Operation.ACQUIRE, _TOKEN, b"404 Not Found"),
        ):
            sock = self._tls(Listener.OBSERVE)
            sock.sendall(self._request(Listener.OBSERVE, operation, authorization=authorization))
            data = self._reply(sock)
            self.assertIn(expected, data)
            self.assertNotIn(authorization, data)
        self.assertEqual(self.mailbox.owned_counts(), _ZERO)
        self.transport.stop_acquiring()
        with self.assertRaises(OSError):
            self._raw(Listener.ACQUIRE)
        sock = self._tls(Listener.SETTLEMENT)
        sock.sendall(self._request(Listener.SETTLEMENT, Operation.COMPLETE))
        command = self.mailbox.take_next(1)
        self.assertIsNotNone(command)
        self._finish(command)
        self.assertIn(b"200 OK", self._reply(sock))


if __name__ == "__main__":
    unittest.main()
