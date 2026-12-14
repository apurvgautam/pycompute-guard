"""Private service, actual local Linux SQLite/TLS and independent child owners.

Synthetic credentials, ephemeral loopback listeners only; no external network,
public guard/CLI, real deployment containment, crash consistency or storage
certification. Output faults and uncertain cleanup are injected test faults.
"""
from __future__ import annotations

import asyncio
import json
import multiprocessing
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
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from dataclasses import asdict, replace
from pathlib import Path
from unittest.mock import patch

from pycompute_guard._coordinator_client import AttemptKind, CoordinatorClient
from pycompute_guard._coordinator_config import (
    AdminConfig, CoordinatorConfig, ProjectConfig, SharedConfig, SlotConfig, TransportConfig,
)
from pycompute_guard._coordinator_files import ProtectedFilePolicy, load_credential
from pycompute_guard._coordinator_mailbox import OwnerMailbox
from pycompute_guard._coordinator_owner import CoordinatorOwner
from pycompute_guard._coordinator_protocol import (
    ErrorCode, Listener, Operation, Result, Role, build_request, encode_request, parse_response,
)
from pycompute_guard._coordinator_schema import LedgerError
from pycompute_guard._coordinator_service import ServiceCleanupError, run_coordinator_service
from pycompute_guard._coordinator_store import bootstrap_store, open_store
from pycompute_guard._coordinator_tls import build_client_tls_context
from pycompute_guard._coordinator_trace import CoordinatorTrace
from pycompute_guard._coordinator_transport import CoordinatorTransport

_DOMAIN = "a" * 32
_NONCES = {"slot-a": "b" * 32, "slot-b": "c" * 32}
_TOKENS = {"slot-a": b"1" * 64, "slot-b": b"2" * 64, "admin": b"3" * 64}


def _service_child(config_file, policy, stop, ready, report, fault, port, release, trace_file):
    # Fixture-controlled pauses establish committed-but-unseen and
    # never-started command ordering; fault injection models failed cleanup.
    # Patch only within the independent synthetic child process.
    original = ssl.SSLSocket.sendall
    close_original = CoordinatorTransport.close
    stop_original = CoordinatorTransport.stop_acquiring
    execute_original = CoordinatorOwner.execute
    submit_original = OwnerMailbox.submit
    second_queued = threading.Event()

    def drop(sock, data, flags=0):
        if sock.server_side and sock.getsockname()[1] == port and b'"state":"GRANTED"' in data:
            if fault == "freeze":
                raise RuntimeError("synthetic unexpected transport fault")
        return original(sock, data, flags)

    def close_unconfirmed(transport):
        close_original(transport)
        raise RuntimeError("synthetic unconfirmed cleanup")

    def stop_unconfirmed(transport):
        stop_original(transport)
        # Model failure reported after acquire descriptor detachment. A
        # later close can return successfully without proving this cleanup.
        raise RuntimeError("synthetic unconfirmed acquire stop")

    def fail_owner(owner, admitted):
        result = execute_original(owner, admitted)
        if (admitted.request.operation == Operation.ACQUIRE
                and admitted.principal.slot_id == "slot-a"):
            # The actual SQLite commit precedes this injected service fault.
            # Wait for a second real authenticated request to enter mailbox.
            release.set()
            if not second_queued.wait(3):
                raise RuntimeError("synthetic mailbox fixture timed out")
            if fault == "owner":
                raise RuntimeError("synthetic owner fault after commit")
        return result

    def submit(mailbox, listener, payload, **kwargs):
        ticket = submit_original(mailbox, listener, payload, **kwargs)
        if (ticket is not None and payload.principal.slot_id == "slot-b"
                and payload.request.operation == Operation.ACQUIRE):
            second_queued.set()
        return ticket

    trace = CoordinatorTrace(256) if trace_file is not None else None
    try:
        with (
            patch.object(CoordinatorOwner, "execute", fail_owner)
            if fault in ("owner", "disconnect") else nullcontext(),
            patch.object(OwnerMailbox, "submit", submit)
            if fault in ("owner", "disconnect") else nullcontext(),
            patch.object(ssl.SSLSocket, "sendall", drop),
            patch.object(CoordinatorTransport, "close", close_unconfirmed)
            if fault == "cleanup" else nullcontext(),
            patch.object(CoordinatorTransport, "stop_acquiring", stop_unconfirmed)
            if fault == "stop-cleanup" else nullcontext(),
        ):
            run_coordinator_service(config_file, policy, stop=stop, ready=ready, trace=trace)
    except ServiceCleanupError:
        report.send("cleanup")
        # The process remains live, with its store lock still held.
        release.wait(15)
    except Exception:
        report.send("unavailable")
    else:
        if trace is not None:
            Path(trace_file).write_text(json.dumps({
                "events": [asdict(event) for event in trace.snapshot()], "dropped": trace.dropped,
            }), encoding="ascii")
        report.send("stopped")
    finally:
        report.close()


@unittest.skipUnless(sys.platform == "linux", "requires actual Linux storage and sockets")
@unittest.skipUnless(shutil.which("openssl"), "requires local synthetic TLS fixture tool")
class LinuxCoordinatorServiceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(dir=Path.home(), prefix=".pcg-service-")
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        uid = os.geteuid()
        cls.policy = ProtectedFilePolicy(uid, tuple(sorted({0, uid})))
        # Distinct CA/leaf with an explicit loopback IP SAN.
        cfg = cls.root / "req.cnf"
        cfg.write_text("[req]\ndistinguished_name=dn\n[dn]\n", encoding="ascii")
        def openssl(*args):
            subprocess.run(
                ["openssl", *args], cwd=cls.root, check=True, timeout=30,
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        openssl("req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-config", str(cfg),
                "-subj", "/CN=Synthetic CA", "-days", "2", "-addext", "basicConstraints=critical,CA:TRUE",
                "-addext", "keyUsage=critical,keyCertSign,cRLSign", "-keyout", "ca.key", "-out", "ca.pem")
        openssl("req", "-new", "-newkey", "rsa:2048", "-nodes", "-config", str(cfg),
                "-subj", "/CN=Synthetic server", "-keyout", "server.key", "-out", "server.csr")
        (cls.root / "leaf.ext").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\nsubjectAltName=IP:127.0.0.1\n", encoding="ascii")
        openssl("x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key",
                "-set_serial", "1", "-days", "2", "-extfile", "leaf.ext", "-out", "server.pem")
        (cls.root / "server.key").chmod(0o600)
        cls.ca = cls.root / "ca.pem"
        cls.tls = build_client_tls_context(str(cls.ca), cls.policy)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(dir=self.root)
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)
        state = self.directory / "state"
        state.mkdir(mode=0o700)
        for name, token in _TOKENS.items():
            path = self.directory / name
            path.write_bytes(token + b"\n")
            path.chmod(0o600)
        with ExitStack() as stack:
            sockets = [stack.enter_context(socket.socket()) for _ in Listener]
            for sock in sockets:
                sock.bind(("127.0.0.1", 0))
            self.ports = {kind: sock.getsockname()[1] for kind, sock in zip(Listener, sockets)}
        self.authorities = {kind: f"127.0.0.1:{port}" for kind, port in self.ports.items()}
        self.urls = {kind.value + "_url": f"https://{value}" for kind, value in self.authorities.items()}
        self.config = CoordinatorConfig(
            schema_version=1, domain_id=_DOMAIN, state_dir=str(state), global_limit=1,
            projects=tuple(
                ProjectConfig(id=f"project-{letter}", cap=1, slots=(
                    SlotConfig(id=f"slot-{letter}", lanes=8,
                               credential_file=str(self.directory / f"slot-{letter}")),
                )) for letter in ("a", "b")
            ),
            admin=AdminConfig(id="admin", credential_file=str(self.directory / "admin")),
            transport=TransportConfig(
                tls_cert_file=str(self.root / "server.pem"), tls_key_file=str(self.root / "server.key"),
                acquire_port=self.ports[Listener.ACQUIRE],
                observe_port=self.ports[Listener.OBSERVE],
                settlement_port=self.ports[Listener.SETTLEMENT],
                acquire_authorities=(self.authorities[Listener.ACQUIRE],),
                observe_authorities=(self.authorities[Listener.OBSERVE],),
                settlement_authorities=(self.authorities[Listener.SETTLEMENT],),
            ),
        )
        self.config_file = self.directory / "config.json"
        self.config_file.write_text(json.dumps(asdict(self.config)), encoding="ascii")
        self.config_file.chmod(0o600)
        self.clients = {
            name: CoordinatorClient.from_shared_config(
                SharedConfig(**self.urls, domain_id=_DOMAIN,
                             project_id=f"project-{name[-1]}", slot_id=name,
                             ca_file=str(self.ca), credential_file=str(self.directory / name)),
                self.policy,
            ) for name in _NONCES
        }
        self.clients["admin"] = CoordinatorClient(
            **self.urls, ssl_context=self.tls, domain_id=_DOMAIN, role=Role.ADMIN,
            credential=load_credential(str(self.directory / "admin"), self.policy),
        )

    def _start(self, fault=None, *, expect_ready=True, trace_file=None):
        context = multiprocessing.get_context("spawn")
        stop, ready, release = context.Event(), context.Event(), context.Event()
        receiver, sender = context.Pipe(duplex=False)
        process = context.Process(target=_service_child, args=(
            str(self.config_file), self.policy, stop, ready, sender, fault,
            self.ports[Listener.ACQUIRE], release, trace_file,
        ))
        process.start()
        sender.close()

        def reap(events=(stop, ready, release)):
            # Retain the named multiprocessing semaphores until child exit.
            events[2].set()
            if process.is_alive():
                process.kill()
            process.join(5)
            receiver.close()
            self.assertFalse(process.is_alive())

        self.addCleanup(reap)
        if expect_ready:
            self.assertTrue(ready.wait(5), "service startup never became ready")
            self.assertTrue(process.is_alive())
        return process, stop, ready, receiver, release

    def _report(self, process, receiver, expected):
        self.assertTrue(receiver.poll(9), "service stop exceeded fixture bound")
        self.assertEqual(receiver.recv(), expected)
        process.join(2)
        self.assertFalse(process.is_alive())
        self.assertEqual(process.exitcode, 0)

    def _request(self, name, operation, **fields):
        return build_request(operation, {"domain_id": _DOMAIN, **fields})

    def _attempt(self, name, operation, **fields):
        request = self._request(name, operation, **fields)
        async def run():
            attempt = self.clients[name].attempt(request, lanes=8 if name != "admin" else None)
            outcome = await attempt.run()
            self.assertTrue(attempt.cleanup_joined)
            return outcome
        return asyncio.run(run())

    def _call(self, name, operation, **fields):
        outcome = self._attempt(name, operation, **fields)
        self.assertEqual(outcome.kind, AttemptKind.REPLY)
        return outcome.reply

    def _result(self, name, operation, **fields):
        result = self._call(name, operation, **fields)
        self.assertIsInstance(result, Result)
        return result.fields

    def _status(self, name="admin"):
        return self._result(name, Operation.STATUS, slot_id=None, after_lane=0, limit=8)

    def _session(self, name):
        return {"generation": 1, "boot_nonce": _NONCES[name]}

    def _lane(self, name, operation, *, lane=1, seq=1, **fields):
        return self._result(name, operation, **self._session(name), lane=lane, seq=seq, **fields)

    def _register(self, name):
        return self._result(name, Operation.REGISTER, expected_generation=0, boot_nonce=_NONCES[name])

    def _wait(self, predicate, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(.025)
        self.fail("fixture condition did not become true")

    def _raw(self, kind):
        return socket.create_connection(("127.0.0.1", self.ports[kind]), timeout=2)

    def _packet(self, name, kind, operation, **fields):
        body = encode_request(self._request(name, operation, **fields))
        return (
            f"POST {operation.value} HTTP/1.1\r\nHost: {self.authorities[kind]}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
            "Connection: close\r\nAuthorization: Bearer "
        ).encode("ascii") + _TOKENS[name] + b"\r\n\r\n" + body

    def _raw_reply(self, name, kind, operation, **fields):
        packet = self._packet(name, kind, operation, **fields)
        with self.tls.wrap_socket(self._raw(kind), server_hostname="127.0.0.1") as sock:
            sock.sendall(packet)
            result = bytearray()
            while chunk := sock.recv(4096):
                result.extend(chunk)
        head, body = bytes(result).split(b"\r\n\r\n", 1)
        return parse_response(operation, int(head.split(b" ", 2)[1]), body)

    def test_existing_protected_state_and_all_or_none_start(self):
        process, _, ready, receiver, _ = self._start(expect_ready=False)
        self._report(process, receiver, "unavailable")
        self.assertFalse(ready.is_set())
        self.assertEqual(list(Path(self.config.state_dir).iterdir()), [])
        bootstrap_store(self.config, self.policy)
        # A later bind failing must leave earlier listeners unserved.
        with socket.socket() as occupied:
            occupied.bind(("127.0.0.1", self.ports[Listener.SETTLEMENT]))
            occupied.listen()
            process, _, ready, receiver, _ = self._start(expect_ready=False)
            self._report(process, receiver, "unavailable")
            self.assertFalse(ready.is_set())
            for kind in (Listener.ACQUIRE, Listener.OBSERVE):
                with self.assertRaises(OSError), self._raw(kind):
                    self.fail("partial service listened")
        self.config_file.chmod(0o644)
        process, _, ready, receiver, _ = self._start(expect_ready=False)
        self._report(process, receiver, "unavailable")
        self.assertFalse(ready.is_set())
        with open_store(self.config, self.policy):
            pass

    def test_private_numeric_client_lifecycle_scopes_saturation_and_drain(self):
        bootstrap_store(self.config, self.policy)
        process, stop, ready, receiver, _ = self._start()
        # A different OS process cannot open the live owner ledger.
        with self.assertRaises(LedgerError), open_store(self.config, self.policy):
            self.fail("second owner acquired flock")
        for name in _NONCES:
            registration = self._register(name)
            self.assertEqual(registration["status"], "ACTIVE")
            self.assertEqual(self._register(name), registration)
        a, b = "slot-a", "slot-b"
        self.assertEqual(self._lane(a, Operation.ACQUIRE, wait_ms=0)["state"], "GRANTED")
        self.assertEqual(self._lane(a, Operation.ACQUIRE, wait_ms=0)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.ACQUIRE, wait_ms=30000)["state"], "QUEUED")
        self.assertEqual(self._lane(b, Operation.READ)["state"], "QUEUED")
        self.assertEqual(self._lane(b, Operation.CANCEL)["state"], "CANCELLED")
        self.assertEqual(self._lane(b, Operation.ACQUIRE, seq=2, wait_ms=30000)["state"], "QUEUED")
        self.assertEqual(self._lane(a, Operation.COMPLETE, reason="RETIRED")["state"], "SETTLED")
        self.assertEqual(self._lane(b, Operation.READ, seq=2)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.CANCEL, seq=2)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.COMPLETE, seq=2, reason="RETIRED")["state"], "SETTLED")
        self.assertEqual(self._status(a)["project_id"], "project-a")
        self.assertEqual(self._status(b)["project_id"], "project-b")
        self.assertEqual(self._raw_reply(a, Listener.OBSERVE, Operation.STATUS,
                                        slot_id=b, after_lane=0, limit=8), ErrorCode.DENIED)
        self.assertEqual(self._raw_reply(a, Listener.SETTLEMENT, Operation.FENCE,
                                        slot_id=b, generation=1), ErrorCode.DENIED)
        # Autonomous expiry while no new mutations arrive.
        self.assertEqual(self._lane(a, Operation.ACQUIRE, seq=2, wait_ms=0)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.ACQUIRE, seq=3, wait_ms=200)["state"], "QUEUED")
        time.sleep(.35)
        self.assertEqual(self._lane(b, Operation.READ, seq=3)["state"], "EXPIRED")
        # A bounded pre-TLS saturation on acquire cannot take settlement or
        # observation reservation capacity. Not a network attack: all local
        # sockets are fixture-owned and closed inside this finite block.
        with ExitStack() as sockets:
            for _ in range(48):
                sockets.enter_context(self._raw(Listener.ACQUIRE))
            self.assertEqual(self._lane(a, Operation.COMPLETE, seq=2, reason="RETIRED")["state"], "SETTLED")
            self.assertEqual(self._status()["active"], 0)
        # The synthetic fixture has no application work in b. Fence the
        # incarnation and attest its empty charged set; exact retry is stable.
        fenced = self._result("admin", Operation.FENCE, slot_id=b, generation=1)
        self.assertEqual(fenced["status"], "FENCED")
        recovery = self._result("admin", Operation.RECOVER, slot_id=b, generation=1,
                                charged=[], evidence_ref="synthetic")
        self.assertEqual(recovery["status"], "CLOSED")
        self.assertEqual(recovery["settled_count"], 0)
        self.assertEqual(self._result("admin", Operation.RECOVER, slot_id=b, generation=1,
                                     charged=[], evidence_ref="synthetic"), recovery)
        for name in _NONCES:
            self.assertEqual(self._result(name, Operation.CLOSE, **self._session(name))["status"], "CLOSED")
        # New incarnation, live grant and queue at controlled shutdown.
        next_nonce = "d" * 32
        self._result(a, Operation.REGISTER, expected_generation=1, boot_nonce=next_nonce)
        self._result(b, Operation.REGISTER, expected_generation=1, boot_nonce="e" * 32)
        x = {"generation": 2, "boot_nonce": next_nonce, "lane": 1, "seq": 1}
        y = {"generation": 2, "boot_nonce": "e" * 32, "lane": 1, "seq": 1}
        self.assertEqual(self._result(a, Operation.ACQUIRE, **x, wait_ms=0)["state"], "GRANTED")
        self.assertEqual(self._result(b, Operation.ACQUIRE, **y, wait_ms=30000)["state"], "QUEUED")
        stop.set()
        self._wait(lambda: not ready.is_set())
        self._wait(lambda: self._status()["readiness"] == "DRAINING")
        # Registration replay is also refused during drain.
        self.assertEqual(self._call(a, Operation.REGISTER, expected_generation=1, boot_nonce=next_nonce),
                         ErrorCode.UNAVAILABLE)
        queued = self._result(b, Operation.READ, **y)
        self.assertEqual((queued["state"], queued["reason"]), ("CANCELLED", "SHUTDOWN"))
        self.assertEqual(self._result(a, Operation.COMPLETE, **x, reason="RETIRED")["state"], "SETTLED")
        self.assertEqual(self._result(b, Operation.READ, **y)["state"], "CANCELLED")
        with self.assertRaises(OSError), self._raw(Listener.ACQUIRE):
            self.fail("acquire still listened")
        self._report(process, receiver, "stopped")
        with open_store(self.config, self.policy) as store:
            self.assertEqual({r.state for r in store.snapshot.lanes}, {"INITIAL", "SETTLED", "CANCELLED"})

    def test_unseen_committed_grant_survives_process_death_and_restart(self):
        bootstrap_store(self.config, self.policy)
        process, _, _, _, committed = self._start("disconnect")
        a, b = "slot-a", "slot-b"
        for name in _NONCES:
            self._register(name)
        # Send one real TLS RPC; the child pauses after the durable grant but
        # before publishing the result. Close without reading any reply.
        with self.tls.wrap_socket(self._raw(Listener.ACQUIRE),
                                  server_hostname="127.0.0.1") as sock:
            sock.sendall(self._packet(a, Listener.ACQUIRE, Operation.ACQUIRE,
                                     **self._session(a), lane=1, seq=1, wait_ms=0))
            self.assertTrue(committed.wait(2))
        # This admitted second command releases the synthetic postcommit
        # pause, so the disconnected RPC cannot block owner progress.
        self.assertEqual(self._lane(b, Operation.ACQUIRE, wait_ms=30000)["state"], "QUEUED")
        self.assertEqual(self._status()["active"], 1)
        process.kill()
        process.join(3)
        self.assertFalse(process.is_alive())
        process, stop, ready, receiver, _ = self._start()
        observed = self._lane(a, Operation.READ)
        self.assertEqual((observed["state"], observed["uncertain"]), ("GRANTED", True))
        queued = self._lane(b, Operation.READ)
        self.assertEqual((queued["state"], queued["reason"]), ("CANCELLED", "RESTART"))
        self.assertEqual(self._lane(b, Operation.ACQUIRE, seq=2, wait_ms=0)["state"], "REJECTED")
        stop.set()
        self._wait(lambda: not ready.is_set())
        self._report(process, receiver, "stopped")
        # Shutdown does not settle residual grants.
        with open_store(self.config, self.policy) as store:
            charged = [r for r in store.snapshot.lanes if r.state == "GRANTED"]
            self.assertEqual(len(charged), 1)
            self.assertEqual((charged[0].slot_id, charged[0].seq, charged[0].uncertain), (a, 1, 1))

    def test_weighted_fifo_rotation_and_retained_position_with_real_tls(self):
        a, b = "slot-a", "slot-b"
        legacy = self.config
        weighted = replace(legacy, weighted_policy=True, projects=(
            legacy.projects[0], replace(legacy.projects[1], weight=2),
        ))
        root = Path(legacy.state_dir)
        bootstrap_store(weighted, self.policy)
        originals = {name: (root / name).read_bytes() for name in ("ledger.db", "owner.lock")}
        process, _, ready, receiver, _ = self._start(expect_ready=False)
        self._report(process, receiver, "unavailable")
        self.assertFalse(ready.is_set())
        self.assertEqual({name: (root / name).read_bytes() for name in originals}, originals)
        self.config_file.write_text(json.dumps(asdict(weighted)), encoding="ascii")

        process, _, _, _, _ = self._start()
        for name in (a, b):
            self._register(name)
        self.assertEqual(self._lane(a, Operation.ACQUIRE, wait_ms=0)["state"], "GRANTED")
        for name, lane in ((a, 2), (b, 2), (a, 3), (b, 1)):
            self.assertEqual(self._lane(name, Operation.ACQUIRE, lane=lane, wait_ms=30000)["state"], "QUEUED")
        self._lane(a, Operation.COMPLETE, reason="RETIRED")
        self.assertEqual(self._lane(b, Operation.READ, lane=2)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.READ)["state"], "QUEUED")
        self._lane(b, Operation.COMPLETE, lane=2, reason="RETIRED")
        self.assertEqual(self._lane(b, Operation.READ)["state"], "GRANTED")
        self.assertEqual(self._lane(a, Operation.READ, lane=2)["state"], "QUEUED")
        process.kill()
        process.join(3)
        self.assertFalse(process.is_alive())
        with open_store(weighted, self.policy) as store:
            self.assertEqual(store.snapshot.domain.schema_version, 2)
            self.assertEqual(store.snapshot.domain.weighted_position, 1)
            self.assertEqual([(row.slot_id, row.lane) for row in store.snapshot.lanes
                              if row.state == "GRANTED"], [(b, 1)])

        trace_file = self.directory / "weighted-trace.json"
        process, stop, _, receiver, _ = self._start(trace_file=trace_file)
        self.assertTrue(self._lane(b, Operation.READ)["uncertain"])
        for lane in (2, 3):
            observed = self._lane(a, Operation.READ, lane=lane)
            self.assertEqual((observed["state"], observed["reason"]), ("CANCELLED", "RESTART"))
        for name in (a, b):
            self.assertEqual(self._lane(name, Operation.ACQUIRE, lane=2, seq=2,
                                       wait_ms=30000)["state"], "QUEUED")
        self._lane(b, Operation.COMPLETE, reason="RETIRED")
        self.assertEqual(self._lane(a, Operation.READ, lane=2, seq=2)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.READ, lane=2, seq=2)["state"], "QUEUED")
        self._lane(b, Operation.COMPLETE, reason="RETIRED")  # confirmed completion retry
        self._lane(a, Operation.COMPLETE, lane=2, seq=2, reason="RETIRED")
        self.assertEqual(self._lane(b, Operation.READ, lane=2, seq=2)["state"], "GRANTED")
        self._lane(b, Operation.COMPLETE, lane=2, seq=2, reason="RETIRED")
        stop.set()
        self._report(process, receiver, "stopped")
        captured = json.loads(trace_file.read_text(encoding="ascii"))
        self.assertEqual(captured["dropped"], 0)
        self.assertEqual(captured["events"][0]["operation"], "STARTUP")
        grants = [grant for event in captured["events"] for grant in event["grants"]]
        self.assertEqual(
            [(g["slot_id"], g["lane"], g["seq"], g["token_index"], g["eligible_projects"]) for g in grants],
            [(a, 2, 2, 1, ["project-a", "project-b"]), (b, 2, 2, 2, ["project-b"])],
        )
        with open_store(weighted, self.policy) as store:
            self.assertEqual(store.snapshot.domain.weighted_position, 0)
            self.assertFalse(any(row.state in ("GRANTED", "QUEUED") for row in store.snapshot.lanes))

    def test_unexpected_transport_fault_freezes_without_discarding_grant(self):
        bootstrap_store(self.config, self.policy)
        process, _, ready, receiver, _ = self._start("freeze")
        a = "slot-a"
        self._register(a)
        lost = self._attempt(a, Operation.ACQUIRE, **self._session(a), lane=1, seq=1, wait_ms=0)
        self.assertNotEqual(lost.kind, AttemptKind.REPLY)
        self._report(process, receiver, "unavailable")
        self.assertFalse(ready.is_set())
        with open_store(self.config, self.policy) as store:
            self.assertEqual([r.slot_id for r in store.snapshot.lanes if r.state == "GRANTED"], [a])

    def test_owner_fault_settles_taken_and_never_started_without_success(self):
        bootstrap_store(self.config, self.policy)
        process, _, ready, receiver, committed = self._start("owner")
        a, b = "slot-a", "slot-b"
        for name in _NONCES:
            self._register(name)
        with ThreadPoolExecutor(max_workers=1) as worker:
            first = worker.submit(self._attempt, a, Operation.ACQUIRE,
                                  **self._session(a), lane=1, seq=1, wait_ms=0)
            self.assertTrue(committed.wait(2))
            second = self._attempt(b, Operation.ACQUIRE,
                                   **self._session(b), lane=1, seq=1, wait_ms=30000)
            for outcome in (first.result(timeout=3), second):
                self.assertEqual(outcome.kind, AttemptKind.REPLY)
                self.assertEqual(outcome.reply, ErrorCode.UNAVAILABLE)
        self._report(process, receiver, "unavailable")
        self.assertFalse(ready.is_set())
        with open_store(self.config, self.policy) as store:
            granted = [r.slot_id for r in store.snapshot.lanes if r.state == "GRANTED"]
            self.assertEqual(granted, [a])
            other = next(r for r in store.snapshot.lanes if r.slot_id == b and r.lane == 1)
            self.assertEqual((other.state, other.seq), ("INITIAL", 0))

    def test_unconfirmed_acquire_stop_halts_all_lanes_and_retains_lock(self):
        bootstrap_store(self.config, self.policy)
        process, stop, ready, receiver, release = self._start("stop-cleanup")
        a, b = "slot-a", "slot-b"
        for name in _NONCES:
            self._register(name)
        self.assertEqual(self._lane(a, Operation.ACQUIRE, wait_ms=0)["state"], "GRANTED")
        self.assertEqual(self._lane(b, Operation.ACQUIRE, wait_ms=30000)["state"], "QUEUED")
        stop.set()
        self._wait(lambda: not ready.is_set())
        self.assertTrue(receiver.poll(4))
        self.assertEqual(receiver.recv(), "cleanup")
        self.assertTrue(process.is_alive())
        for kind in Listener:
            with self.assertRaises(OSError), self._raw(kind):
                self.fail("failed acquire stop left another listener serving")
        with self.assertRaises(LedgerError), open_store(self.config, self.policy):
            self.fail("best-effort all-lane close released uncertain flock")
        release.set()
        process.join(3)
        self.assertFalse(process.is_alive())
        with open_store(self.config, self.policy) as store:
            # Failed admission seal is a service fault, not proof of
            # controlled shutdown. No further mutation/settlement occurred.
            self.assertEqual(set(r.state for r in store.snapshot.lanes),
                             {"INITIAL", "QUEUED", "GRANTED"})

    def test_unconfirmed_cleanup_retains_exclusive_lock(self):
        bootstrap_store(self.config, self.policy)
        process, stop, ready, receiver, release = self._start("cleanup")
        stop.set()
        self._wait(lambda: not ready.is_set())
        self.assertTrue(receiver.poll(9))
        self.assertEqual(receiver.recv(), "cleanup")
        self.assertTrue(process.is_alive())
        with self.assertRaises(LedgerError), open_store(self.config, self.policy):
            self.fail("uncertain cleanup released lock")
        release.set()
        process.join(3)
        self.assertFalse(process.is_alive())
        with open_store(self.config, self.policy):
            pass


if __name__ == "__main__":
    unittest.main()
