"""Synthetic monotonic time and host scheduling fixtures."""
import unittest

from host_report import Alignment, host_window, shared_gap, context_windows


class PairTests(unittest.TestCase):
    def test_drift_and_asymmetric_round_trips(self):
        # No common constant offset. The slow middle probe should not
        # widen the confidence interval determined by both fast probes.
        clock = Alignment([(1010, 10, 1020), (1200, 410, 1800), (2030, 1010, 2040)])
        left, right = clock.bounds(510)
        self.assertLessEqual(left, 1520)
        self.assertGreaterEqual(right, 1530)
        self.assertLessEqual(right - left, 22)
        with self.assertRaises(ValueError):
            clock.bounds(1011)

    def test_refuse_unbracketed_or_non_affine_clocks(self):
        for times in ([], [(2, 1, 4)], [(3, 1, 2), (4, 2, 5)],
                      [(10, 1, 11), (12, 2, 13), (30, 3, 31)]):
            with self.assertRaises(ValueError):
                Alignment(times)

    def test_joint_silence_must_intersect_not_just_share_a_window(self):
        clock = Alignment([(0, 0, 1000), (20000001, 20000001, 20001001)])
        rows = [dict(mono_ns=i * 1000, span_ns=100)
                for i in [0, 1000, 2000, 6000, 6500, 7000, 8000, 9000, 10000, 11000]]
        ticks = [1000, 2000, 3000, 4000, 5000, 6000, 9000, 10000]
        split = shared_gap(clock, rows, ticks, 0, 10000)
        self.assertLessEqual(split, 1000)
        same = shared_gap(clock, rows, [1000, 2000, 6000, 8000], 0, 10000)
        self.assertTrue(3985 < same < 4000)
        with self.assertRaises(ValueError):
            shared_gap(clock, rows, [], 0, 12000)

    def test_context_uses_process_deltas_and_skips_missing_edges(self):
        clock = Alignment([(0, 0, 0), (500_000_000, 500_000_000, 500_000_000)])
        rows = [dict(mono_ns=t, task_cpu_ns=t, task_runnable_ns=t*2, skipped=1)
                for t in range(0, 400_000_001, 50_000_000)]
        context = list(context_windows(clock, rows, 250_000))
        self.assertEqual(len(context), 4)
        self.assertEqual(context[2], dict(offset_ms=-50, span_us=100000, cpu_us=100000,
                                          runnable_us=200000, skipped=2))

    def test_only_count_entire_scans_inside_window(self):
        clock = Alignment([(0, 0, 10), (5000, 5000, 5010)])
        rows = [dict(mono_ns=i, span_ns=30, cpu0_state=state, skipped=0)
                for i, state in [(999, 4), (1010, 4), (1500, 1), (3000, 3), (3999, 4)]]
        summary = host_window(clock, rows, 1, 4)
        self.assertEqual(summary["scans"], 2)
        self.assertEqual(summary["states"][0], {1: 1, 3: 1})
        self.assertEqual(summary["gap_us"], 1.5)
        self.assertEqual(host_window(clock, rows, 2, 3)["scans"], 0)
