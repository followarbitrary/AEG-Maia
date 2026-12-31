"""Synthetic perf buffers and timelines. Does not open perf events."""
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
import struct
import tempfile
import unittest
from unittest.mock import patch

import sample
import system_report as system


class ClockTests(unittest.TestCase):
    def test_system_event_is_per_cpu_and_keeps_idle(self):
        with patch.object(sample, "sched", return_value=100), \
             patch.object(sample, "event", return_value=200) as event, \
             patch.object(sample.mmap, "mmap", return_value=None):
            self.assertEqual([row[1] for row in sample.setup(3, 17)], ["S", "W", "P"])
            self.assertEqual(event.call_count, 1)
            rows = sample.setup(3, 17, system=True)
            self.assertEqual([r[1] for r in rows], ["S", "W", "P", "C"])
            cpu, pid, kind, config, period, fields, flags = event.call_args.args
            self.assertEqual((cpu, pid, kind, config, period), (3, -1, 1, 0, 1_003_009))
            self.assertEqual(fields, sample.TIME | sample.TID | sample.CALLCHAIN)
            self.assertTrue(flags & (1 << 22))  # exclude_callchain_user
            self.assertFalse(flags & ((1 << 7) | 2))  # exclude_idle and inherit

    def test_system_output_does_not_mix_with_filtered_trace_or_expose_addresses(self):
        class Ring(bytearray):
            def close(self):
                pass
        ring = Ring(sample.PAGE + 8192)
        frames = ((1 << 64) - 128, (1 << 63) + 42, (1 << 64) - 512, 0x1234567)
        row = struct.pack("=IHHIIQQ4Q", 9, 1, 64, 0, 0, 531234, 4, *frames)
        struct.pack_into("=QQ", ring, 1024, len(row), 0)
        ring[sample.PAGE:sample.PAGE + len(row)] = row
        out, err = StringIO(), StringIO()
        with patch.object(sample.os, "close"), redirect_stdout(out), redirect_stderr(err):
            sample.collect(2, "C", 99, ring, {frames[1]: "cpu_do_idle"}.__getitem__)
        self.assertEqual(out.getvalue(), "")
        self.assertEqual(err.getvalue(), "C 531 2 0 0 idle cpu_do_idle\nevents C 2 1 64\n")

    def test_do_not_treat_lost_or_truncated_rings_as_gaps(self):
        for code, size in [(2, 8), (5, 8), (13, 8), (9, 64)]:
            ring = bytearray(sample.PAGE + 8192)
            struct.pack_into("=QQ", ring, 1024, 8, 0)
            struct.pack_into("=IHH", ring, sample.PAGE, code, 1, size)
            with self.assertRaises(RuntimeError):
                sample.collect(0, "C", 99, ring, str)


class SystemReportTests(unittest.TestCase):
    def test_gap_includes_edges_and_empty_cpu_is_not_idle(self):
        self.assertEqual(system.widest([], 50, 500), (50, 500))
        self.assertEqual(system.widest([60, 400], 50, 500), (60, 400))
        self.assertEqual(system.widest([60, 70], 50, 500), (70, 500))
        self.assertEqual(system.classify("idle", "__do_softirq,net_rx_action"), "softirq")
        self.assertEqual(system.classify("kernel", "do_wp_page,handle_mm_fault"), "cow")
        self.assertEqual(system.classify("kernel", "do_page_fault"), "fault")
        self.assertEqual(system.classify("idle", "cpu_do_idle"), "idle")
        self.assertEqual(system.classify("idle", "default_idle_call"), "idle")
        self.assertEqual(system.classify("kernel", "raise_softirq_irqoff"), "kernel")

    def test_live_after_retirement_and_kernel_only_samples(self):
        with tempfile.TemporaryDirectory() as tmp:
            name = str(Path(tmp) / "run")
            Path(name + ".log").write_text(
                "spawned generation=2 slot=0 pid=11\nspawned generation=2 slot=1 pid=12\n"
                "origin=2 command_us=90 start_us=100 client=7\n"
                "timeline=2 omitted=0 observed_us=5\n"
                "tail=2 batch=9 stage=live start_us=10000 total_us=10000 cpu_us=500\n"
                "new_backend=ok errors=0\n"
                "C 11300 0 99 99 kernel do_wp_page\n"
                "C 13200 0 0 0 idle cpu_do_idle\n"
                "C 18800 0 7 7 user -\nevents C 0 3 156\n")
            data = ("client 7\nS 10200 0 7 256 99\nP 19700 0 7 7 user\n"
                    "W 19701 0 11\nevents S 0 1 84\nevents W 0 1 84\nevents P 0 1 48\n")
            Path(name + ".data").write_text(data)
            output = StringIO()
            with redirect_stdout(output):
                system.report(name)
            text = output.getvalue()
            self.assertIn("stage=live", text)
            self.assertIn("workload_gap_us=9500", text)
            self.assertIn("system_gap_us=5600", text)
            self.assertIn("preempt_outside=1", text)
            self.assertIn("cow", text)
            Path(name + ".data").write_text(data.replace("events P 0 1", "events P 0 2"))
            with self.assertRaisesRegex(ValueError, "totals"):
                system.report(name)


if __name__ == "__main__":
    unittest.main()
