"""Synthetic schedules test the analysis without privileges or perf access."""

from pathlib import Path
import tempfile
import unittest

import report


class ProfileTests(unittest.TestCase):
    def test_sleep_does_not_count_as_delay(self):
        trace = [(1, "S", 0, 42, 1, 51), (10, "W", 0, 42),
                 (14, "S", 1, 52, 0, 42), (19, "S", 1, 42, 256, 52),
                 (25, "S", 1, 52, 1, 42)]
        blocked = report.runnable(trace, {42})[42]
        self.assertEqual(blocked, [(10, 14, 1), (19, 25, 1)])
        self.assertEqual(report.overlap(blocked, 12, 22), 5)

    def test_only_fully_observed_cpus_count(self):
        trace = [(1, "S", 0, 0, 0, 42), (2, "S", 1, 0, 0, 51),
                 (10, "S", 0, 42, 1, 0), (17, "S", 1, 51, 1, 0)]
        self.assertEqual(report.saturation(trace, {51}, 42, {0, 1, 2}), [])
        self.assertEqual(report.saturation(trace, {51}, 42, {0, 1}),
                         [(2, 10, frozenset({42, 51}))])

    def test_old_parallelism_requires_two_scheduled_owners(self):
        trace = [(1, "S", 0, 0, 0, 42), (2, "S", 1, 0, 0, 51),
                 (6, "S", 2, 0, 0, 55), (10, "S", 0, 42, 1, 0),
                 (17, "S", 1, 51, 1, 0)]
        self.assertEqual(report.old_parallel(trace, {42, 51, 55}, 4, 12),
                         {1: 0, 2: 4, 3: 4})
        self.assertEqual(report.old_parallel(trace, {42, 51}, 4, 12),
                         {1: 2, 2: 6})

    def test_slow_lock_is_distinct_from_unlock(self):
        self.assertEqual(report.category("mutex_unlock,do_epoll_ctl"), "ctl_mutex")
        self.assertEqual(report.category("mutex_spin_on_owner,do_epoll_ctl"), "ctl_slow_lock")
        self.assertEqual(report.category("ep_clear_and_put,__arm64_sys_close"), "ep_clear")

    def test_corrupt_record_counts_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            prefix = str(Path(tmp) / "trace")
            Path(prefix + ".data").write_text("client 7\nS 10 0 7 1 8\nevents S 0 2 176\n")
            with self.assertRaisesRegex(ValueError, "event totals"):
                report.load(prefix, {2: dict(client=7, command_us=1, start_us=3, observed_us=8)})


if __name__ == "__main__":
    unittest.main()
