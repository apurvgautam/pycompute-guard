"""Private benchmark coordinator capture, never provisioning or certifying state."""
from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import signal
import stat
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from benchmarks import shared_coordinator as harness
from pycompute_guard._coordinator_cli_local import _file_policy
from pycompute_guard._coordinator_files import ProtectedFilePolicy
from pycompute_guard._coordinator_trace import (
    CoordinatorTrace, LaneTraceChange, LaneTraceState, TraceOutcome, TransactionTrace,
)


@unittest.skipUnless(os.name == "posix", "requires POSIX file descriptors and signals")
class TraceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.fd = os.open(self.path, os.O_RDONLY)
        self.addCleanup(os.close, self.fd)
        uid = os.geteuid()
        self.policy = ProtectedFilePolicy(uid, tuple(sorted({0, uid})))

    def _run(self, trace, serve, capacity=10, *, request_stop=True):
        output = io.StringIO()
        errors = io.StringIO()
        # Send a real signal only once the foreground observer announces safe
        # readiness. The owner's Event.wait then observes the controlled stop.
        def print_marker(*args, **kwargs):
            self.assertEqual(args, (harness.READY_MARKER,))
            if request_stop:
                os.kill(os.getpid(), signal.SIGTERM)

        def print_capture(*args, **kwargs):
            if kwargs.get("file") is sys.stderr:
                errors.write(str(args))
            else:
                output.write(str(args))
                print_marker(*args, **kwargs)

        previous = signal.getsignal(signal.SIGTERM)
        with patch("builtins.print", side_effect=print_capture):
            status = harness._run_service("/ignored-config-path", self.policy, trace,
                                          self.fd, capacity, serve)
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)
        metadata = json.loads((self.path / harness.METADATA).read_text())
        self.assertNotIn("/ignored-config-path", json.dumps(metadata))
        self.assertFalse(metadata["reference_claim"])
        return status, metadata, output.getvalue(), errors.getvalue()

    @staticmethod
    def _clean_service(config, policy, *, stop, ready, trace):
        trace._bind()
        trace._record("STARTUP", None, trace.sample_ns(), TraceOutcome.COMMITTED)
        ready.set()
        assert stop.wait(3)
        ready.clear()
        trace._record("SHUTDOWN", None, trace.sample_ns(), TraceOutcome.COMMITTED)

    def test_clean_join_finalizes_full_trace(self):
        trace = CoordinatorTrace(10)
        real_snapshot = trace.snapshot

        def snapshot():
            # The service's final shutdown record is written before join.
            self.assertEqual(real_snapshot()[-1].operation, "SHUTDOWN")
            return real_snapshot()

        with patch.object(trace, "snapshot", side_effect=snapshot) as observed:
            status, meta, output, _ = self._run(trace, self._clean_service)
        observed.assert_called_once_with()
        self.assertEqual(status, 0)
        self.assertIn(harness.READY_MARKER, output)
        self.assertTrue(meta["collection_finalized"])
        self.assertTrue(meta["service_joined"])
        self.assertTrue(meta["service_succeeded"])
        self.assertEqual(meta["dropped"], 0)
        self.assertEqual(meta["written_events"], 2)
        self.assertEqual(meta["status"], "complete")
        raw = self.path / harness.RAW
        rows = [json.loads(line) for line in raw.read_text().splitlines()]
        self.assertEqual([r["operation"] for r in rows], ["STARTUP", "SHUTDOWN"])
        for filename in (harness.RAW, harness.METADATA):
            self.assertEqual(stat.S_IMODE((self.path / filename).stat().st_mode), 0o600)

    def test_drop_retains_exact_counts_but_invalidates_evidence(self):
        status, meta, _, _ = self._run(CoordinatorTrace(1), self._clean_service, 1)
        self.assertNotEqual(status, 0)
        self.assertTrue(meta["collection_finalized"])
        self.assertEqual(meta["status"], "incomplete")
        self.assertEqual(meta["dropped"], 1)
        self.assertEqual(meta["written_events"], 1)
        self.assertIn("dropped_events", meta["issues"])
        row = json.loads((self.path / harness.RAW).read_text())
        self.assertEqual(row["sequence"], 2)

    def test_service_failure_never_dumps_trace_or_exception(self):
        def fail(*args, **kwargs):
            raise RuntimeError("synthetic-config-secret")
        trace = CoordinatorTrace(10)
        with patch.object(trace, "snapshot", side_effect=AssertionError) as snapshot:
            status, meta, output, stderr = self._run(trace, fail)
        snapshot.assert_not_called()
        self.assertNotEqual(status, 0)
        self.assertTrue(meta["service_joined"])
        self.assertFalse(meta["service_succeeded"])
        self.assertFalse(meta["collection_finalized"])
        self.assertEqual(meta["status"], "incomplete")
        self.assertIsNone(meta["dropped"])
        self.assertIsNone(meta["written_events"])
        self.assertFalse((self.path / harness.RAW).exists())
        self.assertNotIn(harness.READY_MARKER, output)
        self.assertNotIn("synthetic-config-secret", stderr + json.dumps(meta))

    def test_unjoined_owner_never_reads_dropped_or_snapshot(self):
        release = threading.Event()
        finished = threading.Event()

        class NoReadTrace(CoordinatorTrace):
            @property
            def dropped(self):
                raise AssertionError("owner still alive")
            def snapshot(self):
                raise AssertionError("owner still alive")

        def blocked(config, policy, *, stop, ready, trace):
            try:
                ready.set()
                assert stop.wait(2)
                release.wait(3)
            finally:
                finished.set()

        try:
            with patch.object(harness, "JOIN_SECONDS", .05):
                status, meta, _, _ = self._run(NoReadTrace(10), blocked)
        finally:
            release.set()
            self.assertTrue(finished.wait(2))
        self.assertNotEqual(status, 0)
        self.assertFalse(meta["service_joined"])
        self.assertFalse(meta["collection_finalized"])
        self.assertIn("service_join_unconfirmed", meta["issues"])
        self.assertFalse((self.path / harness.RAW).exists())
        self.assertIsNone(meta["dropped"])

    def test_startup_timeout_is_incomplete_even_after_clean_join(self):
        def no_ready(config, policy, *, stop, ready, trace):
            assert stop.wait(2)
        with patch.object(harness, "STARTUP_SECONDS", .01):
            status, meta, _, _ = self._run(CoordinatorTrace(10), no_ready)
        self.assertNotEqual(status, 0)
        self.assertTrue(meta["service_joined"])
        self.assertFalse(meta["collection_finalized"])
        self.assertIn("startup_timeout", meta["issues"])
        self.assertIn("readiness_unobserved", meta["issues"])

    def test_raw_write_failure_cannot_finalize(self):
        real_write = harness._write_jsonl
        def fail_raw(fd, filename, rows):
            if filename == harness.RAW:
                raise OSError("synthetic-disk-secret")
            real_write(fd, filename, rows)
        with patch.object(harness, "_write_jsonl", side_effect=fail_raw):
            status, meta, _, stderr = self._run(CoordinatorTrace(10), self._clean_service)
        self.assertNotEqual(status, 0)
        self.assertFalse(meta["collection_finalized"])
        self.assertIn("trace_write_failed", meta["issues"])
        self.assertNotIn("synthetic-disk-secret", stderr + json.dumps(meta))

    def test_nested_deltas_use_only_fixed_sanitized_fields(self):
        event = TransactionTrace(
            4, "ACQUIRE", "slot-a", 1, None, 1, 2, 9, 10, 11,
            TraceOutcome.COMMITTED,
            (LaneTraceChange("slot-a", "project-a", 1,
                             LaneTraceState(1, 1, "SETTLED", False, None),
                             LaneTraceState(1, 2, "GRANTED", False, None)),),
        )
        row = harness._event_row(event)
        self.assertEqual(set(row), {"sequence", "operation", "slot_id", "generation",
                                    "expected_generation", "lane", "seq", "framed_receipt_ns",
                                    "owner_entry_ns", "commit_confirmed_ns", "outcome", "changes"})
        self.assertEqual(row["outcome"], "COMMITTED")
        self.assertEqual(row["changes"][0]["project_id"], "project-a")
        self.assertEqual(set(row["changes"][0]), {"slot_id", "project_id", "lane", "before", "after"})
        self.assertEqual(set(row["changes"][0]["after"]), {"generation", "seq", "state",
                                                          "uncertain", "rank"})


@unittest.skipUnless(sys.platform == "linux", "requires Linux protected ancestry")
class OutputTests(unittest.TestCase):
    def test_protected_empty_directory_only(self):
        with tempfile.TemporaryDirectory(dir=Path.home()) as directory:
            root = Path(directory)
            target = root / "evidence"
            target.mkdir(mode=0o700)
            policy = _file_policy()
            with harness._output_directory(str(target), policy) as fd:
                harness._write_jsonl(fd, "fixed.json", iter(({"n": 1},)))
                with self.assertRaises(FileExistsError):
                    harness._write_jsonl(fd, "fixed.json", iter(({"n": 2},)))
            with self.assertRaises(ValueError), harness._output_directory(str(target), policy):
                self.fail("nonempty directory accepted")
            (target / "fixed.json").unlink()
            target.chmod(0o755)
            with self.assertRaises(ValueError), harness._output_directory(str(target), policy):
                self.fail("nonprivate directory accepted")
            target.chmod(0o700)
            alias = root / "alias"
            alias.symlink_to(target, target_is_directory=True)
            with self.assertRaises(OSError), harness._output_directory(str(alias), policy):
                self.fail("symlink accepted")
            root.chmod(0o777)
            with self.assertRaises(Exception), harness._output_directory(str(target), policy):
                self.fail("writable ancestor accepted")
            root.chmod(0o700)


class ArgumentTests(unittest.TestCase):
    def test_invalid_capacity_error_is_sanitized(self):
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors):
            status = harness.main(["--config", "/secret/config.json", "--output", "/secret/out",
                                   "--trace-capacity", "0"])
        self.assertNotEqual(status, 0)
        self.assertNotIn("/secret/", errors.getvalue())
