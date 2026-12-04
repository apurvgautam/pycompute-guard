import unittest

from pycompute_guard.config import GuardConfig, RunOptions, deadline, worker_cap
from pycompute_guard.errors import ConfigurationError


class ConfigurationTests(unittest.TestCase):
    def test_counts(self):
        for field, values in {"max_workers": (0, -1, True, 1.0, "1", 1025),
                              "max_queue": (-1, False, 0.0, "0", 65537)}.items():
            for value in values:
                with self.subTest(field=field, value=value), self.assertRaises(ConfigurationError):
                    GuardConfig(**{field: value})
        self.assertEqual(GuardConfig(max_queue=0).max_queue, 0)
        self.assertEqual(worker_cap("win32"), 61)

    def test_durations(self):
        for value in (True, "0", -1, float("nan"), float("inf"), 10**1000):
            with self.subTest(value=type(value)), self.assertRaises(ConfigurationError):
                RunOptions(queue_timeout=value)
        self.assertEqual(RunOptions().queue_timeout, "default")
        self.assertIsNone(RunOptions(queue_timeout=None).queue_timeout)
        self.assertEqual(GuardConfig(queue_timeout=2).queue_timeout, 2.0)

    def test_deadline(self):
        self.assertEqual(deadline(10.0, 0), 10.0)
        self.assertIsNone(deadline(10.0, None))
        for now, duration in [(1e308, 1e308), (1e10, 1e-20)]:
            with self.assertRaises(ConfigurationError):
                deadline(now, duration)
