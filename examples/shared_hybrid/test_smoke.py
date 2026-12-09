"""Offline checks of example provisioning and finite smoke predicates.

Not a test of Linux routing, TLS transport, container isolation, or admission.
Run from this directory or via unittest discovery as described in README.
"""
from pathlib import Path
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

import smoke
from provision import bridge_values, check_directory, provision, require_native_linux
from smoke import object_id, verify_workload


class OfflineTests(unittest.TestCase):
    def test_bridge_values(self):
        self.assertEqual(bridge_values("172.29.240.0/28", "172.29.240.1"),
                         ("172.29.240.0/28", "172.29.240.1"))
        for subnet, gateway in (
            ("127.0.0.0/28", "127.0.0.1"),
            ("8.8.8.0/28", "8.8.8.1"),
            ("100.64.0.0/28", "100.64.0.1"),
            ("192.168.0.0/16", "192.168.1.1"),
            ("10.0.0.0/28", "0.0.0.0"),
            ("10.0.0.0/28", "10.0.0.0"),
            ("10.0.0.0/28", "10.0.0.15"),
            ("10.0.0.0/28", "10.0.1.1"),
            ("10.0.0.1/28", "10.0.0.2"),
        ):
            with self.subTest(subnet=subnet, gateway=gateway):
                with self.assertRaises(ValueError):
                    bridge_values(subnet, gateway)

    def test_docker_id_and_worker_output(self):
        self.assertEqual(object_id("a" * 64 + "\n"), "a" * 64)
        with self.assertRaises(RuntimeError):
            object_id("fixture-name")
        sample = ("slot-native: app 123 ready; submitting\n"
                  "Worker 456 started 12\nWorker 456 finished 15\n"
                  "slot-native: checksum 1\nslot-native: guard closed\n")
        verify_workload(sample, "native")
        for bad in (sample.replace("456", "123"), sample.replace("finished", "started"),
                    sample.replace("checksum", "error"), sample.replace("15", "10")):
            with self.assertRaises(RuntimeError):
                verify_workload(bad, "native")

    def test_platform_refusal_before_side_effects(self):
        native = SimpleNamespace(release="6.1.0", version="#1 Linux")
        cases = (("darwin", native, {}),
                 ("linux", SimpleNamespace(release="5.15.90.1-microsoft-standard-WSL2", version="#1"), {}),
                 ("linux", SimpleNamespace(release="6.1", version="#1 Microsoft"), {}),
                 ("linux", native, {"WSL_INTEROP": "/run/WSL/1_interop"}),
                 ("linux", native, {"WSL_DISTRO_NAME": "Ubuntu"}))
        for platform, kernel, env in cases:
            with self.subTest(platform=platform, kernel=kernel, env=env):
                with mock.patch("sys.platform", platform), mock.patch.dict(os.environ, env, clear=True), \
                     mock.patch("os.uname", return_value=kernel), \
                     mock.patch("os.geteuid", side_effect=AssertionError("geteuid called")), \
                     mock.patch("pathlib.Path.resolve", side_effect=AssertionError("path inspected")), \
                     mock.patch("subprocess.run", side_effect=AssertionError("command run")):
                    for call in (lambda: check_directory(Path("/fixture")),
                                 lambda: provision(Path("/fixture"), "172.29.240.0/28", "172.29.240.1", (8743, 8744, 8745)),
                                 lambda: smoke.preflight("172.29.240.0/28")):
                        with self.assertRaisesRegex(RuntimeError, "native Linux"):
                            call()
        with mock.patch("sys.platform", "linux"), mock.patch.dict(os.environ, {}, clear=True), \
             mock.patch("os.uname", return_value=native):
            require_native_linux()

    @unittest.skipUnless(sys.platform == "linux" and os.geteuid() != 0 and shutil.which("openssl"), "native Linux non-root and OpenSSL required")
    def test_fresh_provisioning(self):
        # The temporary fixture contains *no bootstrapped ledger* and is never
        # served or mounted. Remove it after offline schema/cert checks only.
        with tempfile.TemporaryDirectory(prefix=".pcg-hybrid-offline-", dir=Path.home()) as tmp:
            root = Path(tmp) / "fixture"
            provision(root, "172.29.240.0/28", "172.29.240.1", (8743, 8744, 8745))
            self.assertFalse(list((root / "state").iterdir()))
            self.assertFalse((root / "offline-ca/ca.key").exists())
            cfg = json.loads((root / "coordinator/config.json").read_text())
            self.assertEqual(cfg["global_limit"], 1)
            self.assertEqual(cfg["global_queue_limit"], 2)
            self.assertEqual(cfg["transport"]["bind_host"], "172.29.240.1")
            for name, port in zip(("acquire", "observe", "settlement"), (8743, 8744, 8745)):
                self.assertEqual(cfg["transport"][f"{name}_authorities"], [f"172.29.240.1:{port}"])
            tokens = set()
            for project, role in zip(cfg["projects"], ("native", "container")):
                app = root / role
                self.assertEqual({p.name for p in app.iterdir()}, {"ca.pem", "slot.token", "shared.json"})
                shared = json.loads((app / "shared.json").read_text())
                self.assertEqual(project["id"], shared["project_id"])
                self.assertEqual(project["cap"], 1)
                self.assertEqual(project["queue_limit"], 1)
                self.assertEqual(project["slots"][0]["lanes"], 1)
                self.assertEqual(project["slots"][0]["queue_limit"], 1)
                token = (app / "slot.token").read_bytes()
                other = Path(project["slots"][0]["credential_file"])
                self.assertTrue(other.read_bytes() == token)
                self.assertFalse(other.samefile(app / "slot.token"))
                tokens.add(token)
                receiver = app if role == "native" else Path("/enrollment")
                self.assertEqual(shared["credential_file"], str(receiver / "slot.token"))
                self.assertEqual(shared["ca_file"], str(receiver / "ca.pem"))
                self.assertEqual(shared["domain_id"], cfg["domain_id"])
                for name, port in zip(("acquire", "observe", "settlement"), (8743, 8744, 8745)):
                    self.assertEqual(shared[f"{name}_url"], f"https://172.29.240.1:{port}")
            tokens.add((root / "operator/admin.token").read_bytes())
            self.assertEqual(len(tokens), 3)
            for path in root.rglob("*"):
                info = path.lstat()
                self.assertEqual(info.st_uid, os.geteuid())
                if path.is_dir():
                    self.assertEqual(stat.S_IMODE(info.st_mode), 0o700)
                else:
                    self.assertTrue(stat.S_ISREG(info.st_mode) and info.st_nlink == 1)
                    self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
            verify = ["openssl", "verify", "-CAfile", str(root / "operator/ca.pem"),
                      "-purpose", "sslserver", "-verify_ip"]
            leaf = str(root / "coordinator/server.pem")
            subprocess.run([*verify, "172.29.240.1", leaf], check=True, capture_output=True)
            self.assertNotEqual(subprocess.run([*verify, "127.0.0.1", leaf], capture_output=True).returncode, 0)
            # A synthetic preexisting marker is not live state; verify the
            # fresh-only provisioner refuses rather than deleting it.
            marker = root / "state/synthetic-marker"
            marker.write_text("retain", encoding="ascii")
            with self.assertRaises(ValueError):
                check_directory(root)
            with self.assertRaises(ValueError):
                provision(root, "172.29.240.0/28", "172.29.240.1", (8743, 8744, 8745))
            self.assertEqual(marker.read_text(encoding="ascii"), "retain")


if __name__ == "__main__":
    unittest.main()
