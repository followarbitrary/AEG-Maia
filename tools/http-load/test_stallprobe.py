import sys
import time
import unittest
from unittest.mock import patch

import stallprobe


class StallTests(unittest.TestCase):
    def test_calibration_discards_preempted_read(self):
        with (
            patch("time.monotonic_ns", side_effect=[0, 9000] + [10000, 10002] * 7),
            patch("time.time_ns", side_effect=[1000] + [11001] * 7),
        ):
            self.assertEqual(stallprobe._offset(), 1000)

    def test_disjoint_late_events_are_not_a_common_pause(self):
        # Both CPUs have late wakeups in the same millisecond.
        peak = stallprobe.peak([(100, 200, 3), (200, 500, 7)])
        self.assertEqual(peak["count"], 1)
        self.assertEqual(peak["ids"], [7])

    def test_peak_uses_longest_common_interval_and_keeps_ids(self):
        spans = [(10, 15, 3), (20, 50, 3), (11, 40, 7), (90, 99, 8)]
        self.assertEqual(stallprobe.peak(spans), dict(count=2, start_us=20, end_us=40, ids=[3, 7]))
        self.assertEqual(stallprobe.peak([]), {"count": 0})

    def test_origin_clip_and_drain(self):
        raw = dict(offset_ns=3000, offset_shift_us=0.1, cpus={
            2: dict(samples=5, cpu_us=10, intervals=[(0, 500), (6000, 20000)]),
            7: dict(samples=6, cpu_us=11, intervals=[(15000, 30000), (40000, 44000)]),
        })
        sample = dict(start_unix_ns=13000, elapsed_s=0.000015)
        report = stallprobe.report(raw, sample)
        self.assertEqual(report["peak_late"], dict(count=2, start_us=5, end_us=10, ids=[2, 7]))
        self.assertEqual(report["events"], [[2, 0, 10], [7, 5, 15]])
        aligned = stallprobe.report(raw, sample, origin_ns=20000)
        self.assertEqual(aligned["events"], [[2, -7, 3], [7, -2, 8]])

    def test_repeated_slow_requests_can_share_a_lane(self):
        raw = dict(offset_ns=0, offset_shift_us=0, cpus={})
        sample = dict(start_unix_ns=0, elapsed_s=0.11, ge_50ms=2, slow_requests=[
            dict(lane=0, start_us=0, end_us=50000),
            dict(lane=0, start_us=50001, end_us=100001),
        ])
        report = stallprobe.report(raw, sample)
        self.assertEqual(report["peak_slow"]["count"], 1)

    @unittest.skipUnless(sys.platform == "linux", "requires Linux affinity")
    def test_workers_live_across_measurement(self):
        import os

        with stallprobe.monitor() as raw:
            begin = time.time_ns()
            time.sleep(0.01)
        self.assertEqual(set(raw["cpus"]), os.sched_getaffinity(0))
        self.assertTrue(all(x["samples"] for x in raw["cpus"].values()))
        self.assertIn("events", stallprobe.report(raw, dict(start_unix_ns=begin, elapsed_s=0.01)))
