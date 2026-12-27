from pathlib import Path
import tempfile
import unittest

import timing


class HeapTests(unittest.TestCase):
    def test_only_instruments_a_fresh_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(__file__).resolve().parents[2]
            root = Path(tmp)
            source = Path("modules/http/src/lib.rs")
            lib = root / source
            lib.parent.mkdir(parents=True)
            original = repo / source
            lib.symlink_to(original)
            with self.assertRaisesRegex(ValueError, "independent source"):
                timing.heap(root)
            lib.unlink()
            lib.write_bytes(original.read_bytes())
            helper = lib.with_name("bench_heap.rs")
            helper.write_text("occupied")
            with self.assertRaises(FileExistsError):
                timing.heap(root)
            self.assertEqual(lib.read_bytes(), original.read_bytes())
            self.assertEqual(helper.read_text(), "occupied")
            helper.unlink()
            timing.heap(root)
            self.assertEqual(lib.read_text().count("bench_heap::start();"), 1)
            self.assertEqual(lib.read_text().count("bench_heap::stop();"), 1)
            self.assertIn("#[global_allocator]", helper.read_text())


class SamplingTests(unittest.TestCase):
    def test_plain_server_rejects_unrequested_allocation_probe_and_incomplete_profile(self):
        import sampling
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            (work / "allocs-34").write_text("9,3,0,0,2\n")
            with self.assertRaisesRegex(RuntimeError, "heap-dir"):
                sampling.collect(work, ["34"], None)
            with self.assertRaisesRegex(RuntimeError, "worker"):
                sampling.collect(work, ["34", "35"], work / "missing")
            (work / "allocs-35").touch()
            with self.assertRaisesRegex(RuntimeError, "worker"):
                sampling.collect(work, ["34", "35"], work / "empty")
            (work / "allocs-35").unlink()
            output = work / "all"
            sampling.collect(work, ["34"], output)
            self.assertEqual((output / "allocs-34").read_text(), "9,3,0,0,2\n")
            with self.assertRaises(FileExistsError):
                sampling.collect(work, ["34"], output)

    def test_recorder_stops_if_load_fails(self):
        import sampling
        from unittest.mock import patch
        import signal
        with tempfile.TemporaryDirectory() as tmp, patch("subprocess.Popen") as popen:
            proc = popen.return_value
            proc.poll.return_value = None
            proc.wait.return_value = -signal.SIGINT
            with self.assertRaisesRegex(ValueError, "failed client"):
                with sampling.perf(Path(tmp) / "out", ["34", "35"]):
                    raise ValueError("failed client")
            proc.send_signal.assert_called_once_with(signal.SIGINT)
            proc.wait.assert_called_once()

    def test_header_without_samples_is_rejected(self):
        import sampling
        from unittest.mock import patch
        with tempfile.TemporaryDirectory() as tmp, patch("subprocess.Popen") as popen, \
                patch("subprocess.check_output", return_value=b""):
            proc = popen.return_value
            proc.poll.return_value = None
            proc.wait.return_value = 0
            output = Path(tmp) / "out"
            with self.assertRaisesRegex(RuntimeError, "samples"):
                with sampling.perf(output, ["34"]):
                    (output / "perf.data").write_bytes(b"header")
