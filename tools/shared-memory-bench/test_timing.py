from contextlib import redirect_stdout
import csv
import io
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest

import timing


class GapTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.run = self.root / "run"
        self.run.mkdir()
        self.manifest = self.root / "manifest.csv"
        self.manifest.write_text(
            "round,version,case,workers,keys,operations,p99_ns,p999_ns,over_1ms,over_2ms\n"
            "1,after,proxy,1,hot,128,10000000,10000000,128,64\n")

    def traces(self, invalid=False):
        # One connection finishes before its Worker returns from flush, then
        # sits between requests. The others span both gaps on the same request.
        with (self.run / "client-001-1-hot-proxy").open("wb") as client, \
                (self.run / "worker-1").open("wb") as worker:
            for port in range(1, 65):
                if port == 1:
                    samples, first, second = (10, 13, 20, 22), (11, 12, 13, 14), (20, 21, 22, 22)
                else:
                    samples, second = (10, 20, 20, 22), (20, 21, 22, 22)
                    first = (11, 12, 17, 18) if not invalid else (11, 17, 12, 18)
                ms = 1_000_000
                client.write(struct.pack("<HI4Q", port, 2, *(t * ms for t in samples)))
                worker.write(struct.pack("<HI4Q8Q", port, 3, 1, 2, 3, 4,
                                         *(t * ms for t in first + second)))

    def test_gap_boundaries_idle_port_ties_and_unique_coverage(self):
        self.traces()
        outputs = []
        for details in (None, self.root):
            gaps = io.StringIO()
            with redirect_stdout(io.StringIO()) as stages:
                timing.report(self.root, self.manifest, csv.writer(gaps), details)
            outputs.append((stages.getvalue(), gaps.getvalue()))
        self.assertEqual(outputs[0], outputs[1])
        with (self.root / "gap-events.csv").open() as stream:
            events = list(csv.DictReader(stream))
        self.assertEqual([int(e["gap_ns"]) for e in events], [3_000_000, 2_000_000])
        self.assertEqual(events[0]["write_to_head"], "63")
        self.assertEqual(events[1]["marks_since_previous"], "126")
        self.assertEqual(events[1]["flush_to_end"], "63")
        self.assertEqual(events[1]["between_requests"], "1")
        with (self.root / "gap-runs.csv").open() as stream:
            row, = csv.DictReader(stream)
        self.assertEqual(row["covered_requests"], "63")
        self.assertEqual(row["covered_tail"], "63")
        self.assertEqual(row["tail_gap_ns"], str(63 * 5_000_000))

    def test_details_reject_invalid_stage_order(self):
        self.traces(invalid=True)
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "timestamp mismatch"):
            timing.report(self.root, self.manifest, details=self.root)

    def test_details_require_unambiguous_event_labels(self):
        self.traces()
        (self.run / "client-002-1-hot-proxy").write_bytes(
            (self.run / "client-001-1-hot-proxy").read_bytes())
        data = self.manifest.read_text()
        self.manifest.write_text(data + data.splitlines(keepends=True)[1])
        with redirect_stdout(io.StringIO()), self.assertRaisesRegex(ValueError, "duplicate run"):
            timing.report(self.root, self.manifest, details=self.root)
        self.assertFalse((self.root / "gap-events.csv").exists())

    def test_delayed_warmup_flush_is_not_a_measurement_mark(self):
        self.manifest.write_text(
            "round,version,case,workers,keys,operations,p99_ns,p999_ns,over_1ms,over_2ms\n"
            "1,after,http,1,hot,64,4000000,4000000,64,64\n")
        with (self.run / "client-001-1-hot-http").open("wb") as client, \
                (self.run / "worker-1").open("wb") as worker:
            for port in range(1, 65):
                client.write(struct.pack("<HI2Q", port, 1, 10, 4_000_010))
                worker.write(struct.pack("<HI8Q", port, 2, 1, 0, 0, 2_000_010,
                                         4_000_010, 0, 0, 4_000_010))
        with redirect_stdout(io.StringIO()):
            timing.report(self.root, self.manifest, details=self.root)
        with (self.root / "gap-events.csv").open() as stream:
            event, = csv.DictReader(stream)
        self.assertEqual(event["gap_ns"], "4000000")
        self.assertEqual(event["to_admit"], "64")
        with (self.root / "gap-workers.csv").open() as stream:
            worker, = csv.DictReader(stream)
        self.assertEqual([worker[k] for k in ("before", "before_ns", "after", "after_ns", "same_request")],
                         ["", "", "tie", "4000000", ""])

    def test_static_and_zero_gap_runs(self):
        self.manifest.write_text(
            "round,version,case,workers,keys,operations,p99_ns,p999_ns,over_1ms,over_2ms\n"
            "1,after,http,1,hot,64,3000000,3000000,64,64\n"
            "2,after,http,1,hot,64,1000000,1000000,0,0\n")
        for index, span in enumerate((3_000_000, 1_000_000), 1):
            folder = self.root / str(index)
            folder.mkdir()
            with (folder / f"client-{index}-1-hot-http").open("wb") as client, \
                    (folder / "worker-1").open("wb") as worker:
                for port in range(1, 65):
                    client.write(struct.pack("<HI2Q", port, 1, 10, 10 + span))
                    worker.write(struct.pack("<HI8Q", port, 2, 1, 0, 0, 2, 10, 0, 0, 10 + span))
        with redirect_stdout(io.StringIO()):
            timing.report(self.root, self.manifest, details=self.root)
        with (self.root / "gap-events.csv").open() as stream:
            event, = csv.DictReader(stream)
        self.assertEqual(event["static_admit_to_flush"], "64")
        with (self.root / "gap-runs.csv").open() as stream:
            first, second = csv.DictReader(stream)
        self.assertEqual(first["covered_requests"], "64")
        self.assertEqual(second["covered_requests"], "0")


class WorkerGapTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.manifest = self.root / "runs.csv"
        self.manifest.write_text(
            "round,version,case,workers,keys,operations,p99_ns,p999_ns,over_1ms,over_2ms\n"
            "1,after,proxy,2,hot,128,7000000,7000000,128,128\n")
        run = self.root / "run"
        run.mkdir()
        with (run / "client-001-2-hot-proxy").open("wb") as client:
            for wid in range(2):
                with (run / f"worker-{wid}").open("wb") as worker:
                    for port in range(1 + 32 * wid, 33 + 32 * wid):
                        # Units of 0.5 ms. Port 1 starts a new request at the left
                        # edge and its previous flush lands on the right edge.
                        times = (20, 25, 26, 40) if port == 1 else (20, 34, 34, 40)
                        first = (22, 24, 25, 34) if port == 1 else (22, 23, 24, 36)
                        second = (36, 36, 38, 40)
                        client.write(struct.pack("<HI4Q", port, 2, *(t * 500_000 for t in times)))
                        worker.write(struct.pack("<HI12Q", port, 3, 1, 2, 3, 4,
                                                 *(t * 500_000 for t in first + second)))

    def test_previous_flush_and_tied_worker_marks(self):
        with redirect_stdout(io.StringIO()):
            timing.report(self.root, self.manifest, details=self.root)
        with (self.root / "gap-workers.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 2)
        a, b = rows
        self.assertEqual((a["worker"], a["gap_ns"]), ("1", "4000000"))
        self.assertEqual((a["before"], a["after"], a["same_request"]), ("head", "flush", "1"))
        self.assertEqual((a["before_ns"], a["after_ns"]), ("-500000", "4000000"))
        self.assertEqual((a["client_end_ns"], a["next_start_ns"]), ("-500000", "0"))
        self.assertEqual((b["before"], b["after"], b["same_request"]), ("tie", "tie", ""))
