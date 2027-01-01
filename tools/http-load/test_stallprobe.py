import sys
import time
import unittest
from unittest.mock import patch

import stallprobe


class StallTests(unittest.TestCase):
    def test_partial_intervals_cannot_establish_the_peak(self):
        raw = dict(offset_ns=0, offset_shift_us=0, cpus={})
        sample = dict(start_unix_ns=1, elapsed_s=1, slow_requests_omitted=1,
                      slow_requests=[dict(lane=1, start_us=0, end_us=50000)])
        report = stallprobe.report(raw, sample)
        self.assertNotIn("peak_slow", report)
        self.assertNotIn("max_request_late", report)

    def test_max_request_overlap_merges_cpu_handoffs_and_clips_in_nanoseconds(self):
        # The two-CPU threshold stays satisfied when 7 hands off to 8 at 6 ms.
        # The second run contains the only all-CPU interval.
        base = 3_000_000_000_000_000

        def probe(*intervals):
            return dict(samples=10, cpu_us=10, first_ns=base, last_ns=base + 20_000_000,
                        intervals=[(base + a * 1_000_000, base + b * 1_000_000)
                                   for a, b in intervals])

        raw = dict(offset_ns=1234, offset_shift_us=0, cpus={
            2: probe((0, 8), (11, 19)),
            7: probe((1, 6), (10, 17)),
            8: probe((6, 9), (12, 18)),
        })
        sample = dict(start_unix_ns=base + 1234, elapsed_s=0.020,
                      max_start_us=2000.001, max_end_us=14000.002)
        expected = dict(at_least_two=dict(total_us=9000.001, longest_us=5999.999),
                        all_cpus=dict(total_us=2000.002, longest_us=2000.002))
        self.assertEqual(stallprobe.report(raw, sample)["max_request_late"], expected)
        # The maximum is independent of the origin and truncated slow detail.
        sample.update(slow_requests=[], slow_requests_omitted=1)
        shifted = stallprobe.report(raw, sample, origin_ns=base + 10000)
        self.assertEqual(shifted["max_request_late"], expected)
        self.assertNotIn("peak_slow", shifted)

    def test_max_request_overlap_distinguishes_zero_from_missing_data(self):
        raw = dict(offset_ns=0, offset_shift_us=0, cpus={})
        sample = dict(start_unix_ns=0, elapsed_s=1, max_start_us=0, max_end_us=3000)

        def late():
            return stallprobe.report(raw, sample)["max_request_late"]

        self.assertIn("unavailable", late())
        raw["cpus"][4] = dict(samples=1, cpu_us=10, first_ns=0, last_ns=3_000_000,
                              intervals=[(1_000_000, 3_000_000)])
        self.assertEqual(late(), dict(all_cpus=dict(total_us=2000, longest_us=2000)))
        raw["cpus"][9] = dict(samples=2, cpu_us=10, first_ns=0, last_ns=5_000_000,
                              intervals=[(3_000_000, 5_000_000)])
        zero = dict(total_us=0, longest_us=0)
        self.assertEqual(late(), dict(at_least_two=zero, all_cpus=zero))
        raw["cpus"][4]["last_ns"] -= 1
        self.assertIn("unavailable", late())
        self.assertNotIn("all_cpus", late())
        self.assertEqual(late()["incomplete_cpus"], [4])
        sample["elapsed_s"] = 0.002
        self.assertEqual(late(), dict(unavailable="request outside measurement"))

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
        report = stallprobe.report(raw, dict(start_unix_ns=begin, elapsed_s=0.01,
                                              max_start_us=0, max_end_us=5000))
        self.assertIn("events", report)
        self.assertIn("all_cpus", report["max_request_late"])
