from pathlib import Path
import signal
import tempfile
import unittest
from unittest.mock import patch

import split_rx


class SplitRxTests(unittest.TestCase):
    def put(self, name, value):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value + "\n")

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.args = ["eth0", "14", "eth1", "15"]
        for name in ("present", "online"):
            self.put("sys/devices/system/cpu/" + name, "0-3")
        self.put("proc/interrupts", "14: 23 0 0 0 Level virtio0\n15: 0 8 0 0 Level virtio1")
        driver = self.root / "virtio_net"
        driver.mkdir()
        for n in range(2):
            device = self.root / f"virtio{n}"
            device.mkdir()
            (device / "driver").symlink_to(driver)
            nic = self.root / f"sys/class/net/eth{n}"
            self.put(nic / "queues/rx-0/rps_cpus", "00000000,00000000")
            (nic / "queues/tx-0").mkdir()
            (nic / "device").symlink_to(device)
            self.put(f"proc/irq/{14+n}/smp_affinity_list", "0-3")
            self.put(f"proc/irq/{14+n}/effective_affinity_list", str(n))
        for p in (patch("sys.platform", "linux"), patch("sys.stderr")):
            p.start()
            self.addCleanup(p.stop)
        self.changes = split_rx.plan(self.root, ("eth0", 14), ("eth1", 15))

    def restored(self):
        for path, old, _ in self.changes:
            self.assertEqual(split_rx.read(path), old)

    @patch("split_rx.subprocess.run")
    def test_explicit_separator_and_status(self, command):
        self.assertEqual(split_rx.main(self.args, self.root), 0)
        self.restored()
        for extra in (["--"], ["sleep", "1"]):
            with self.assertRaises(SystemExit):
                split_rx.main(self.args + extra, self.root)
        command.assert_not_called()

        def child(args):
            self.assertEqual(args, ["sleep", "1"])
            self.assertEqual([split_rx.read(p) for p, _, _ in self.changes], ["0", "c", "1", "c"])
            return split_rx.subprocess.CompletedProcess(args, 7)

        command.side_effect = child
        self.assertEqual(split_rx.main(self.args + ["--", "sleep", "1"], self.root), 7)
        self.restored()

    @patch("split_rx.subprocess.run")
    def test_per_interface_rps_keeps_irqs_and_restores_both_masks(self, command):
        args = ["--per-interface-rps", *self.args]
        self.assertEqual(split_rx.main(args, self.root), 0)
        command.assert_not_called()
        self.restored()

        def child(argv):
            self.assertEqual(argv, ["child"])
            self.assertEqual([split_rx.read(p) for p, _, _ in self.changes], ["0", "4", "1", "8"])
            return split_rx.subprocess.CompletedProcess(argv, 37)

        command.side_effect = child
        self.assertEqual(split_rx.main(args + ["--", "child"], self.root), 37)
        self.restored()

    def napi_defaults(self):
        paths = {}
        for n in range(2):
            net = self.root / f"sys/class/net/eth{n}"
            for key, value in (("gro_flush_timeout", 10000 * n), ("napi_defer_hard_irqs", n)):
                self.put(net / key, str(value))
                paths[net / key] = str(value)
        return paths

    @patch("split_rx.subprocess.run")
    def test_deferred_irqs_are_opt_in_and_restored(self, command):
        paths = self.napi_defaults()
        args = ["--defer-irqs", *self.args]
        self.assertEqual(split_rx.main(args, self.root), 0)
        command.assert_not_called()
        self.assertEqual({p: split_rx.read(p) for p in paths}, paths)

        def child(argv):
            self.assertEqual([split_rx.read(p) for p, _, _ in self.changes], ["0", "c", "1", "c"])
            self.assertEqual([split_rx.read(p) for p in paths], ["150000", "2"] * 2)
            return split_rx.subprocess.CompletedProcess(argv, 37)

        command.side_effect = child
        self.assertEqual(split_rx.main(args + ["--", "child"], self.root), 37)
        self.assertEqual({p: split_rx.read(p) for p in paths}, paths)
        self.restored()

    @patch("split_rx.subprocess.run")
    def test_deferred_irqs_roll_back_both_interfaces_on_last_write_failure(self, command):
        paths = self.napi_defaults()
        changes = split_rx.plan(self.root, ("eth0", 14), ("eth1", 15), defer_irqs=True)
        write = Path.write_text

        def fail(path, value):
            if path == self.root / "sys/class/net/eth1/napi_defer_hard_irqs" and value == "2\n":
                self.assertEqual([split_rx.read(p) for p in paths], ["150000", "2", "150000", "1"])
                raise OSError("cannot defer IRQs")
            return write(path, value)

        with patch.object(Path, "write_text", fail), self.assertRaisesRegex(OSError, "cannot defer"):
            split_rx.run(changes, ["child"])
        command.assert_not_called()
        self.assertEqual({p: split_rx.read(p) for p in paths}, paths)
        self.restored()

    @patch("split_rx.subprocess.run")
    def test_deferred_irqs_fail_before_writing_on_unsupported_kernel(self, command):
        args = ["--defer-irqs", *self.args, "--", "child"]
        with patch.object(Path, "write_text") as write, self.assertRaises(SystemExit):
            split_rx.main(args, self.root)
        write.assert_not_called()
        command.assert_not_called()
        self.restored()

    @patch("split_rx.subprocess.run")
    def test_interruption_and_child_error(self, command):
        for sig in (signal.SIGTERM, signal.SIGINT):
            handler = signal.getsignal(sig)
            command.side_effect = lambda args: signal.getsignal(sig)(sig, None)
            with self.assertRaises(SystemExit) as result:
                split_rx.run(self.changes, ["child"])
            self.assertEqual(result.exception.code, 128 + sig)
            self.assertEqual(signal.getsignal(sig), handler)
            self.restored()
        command.side_effect = FileNotFoundError()
        with self.assertRaises(FileNotFoundError):
            split_rx.run(self.changes, ["child"])
        self.restored()

    @patch("split_rx.subprocess.run")
    def test_partial_write_and_effective_mismatch(self, command):
        write = Path.write_text

        def fail(path, value):
            if value == "1\n":
                raise OSError("read-only IRQ")
            return write(path, value)

        with patch.object(Path, "write_text", fail), self.assertRaises(OSError):
            split_rx.run(self.changes, ["child"])
        self.restored()
        self.put("proc/irq/15/effective_affinity_list", "0")
        with self.assertRaises(OSError):
            split_rx.run(self.changes, ["child"])
        self.restored()
        command.assert_not_called()

    def test_reject_unsupported(self):
        for irq in (14, 16):
            with self.assertRaises(ValueError):
                split_rx.plan(self.root, ("eth0", 14), ("eth1", irq))
        with self.assertRaises(ValueError):
            split_rx.plan(self.root, ("eth0", 15), ("eth1", 14))
        for path, value in (("proc/interrupts", "14: 5 other, virtio0"),
                            ("sys/devices/system/cpu/online", "0-2")):
            old = split_rx.read(self.root / path)
            self.put(path, value)
            with self.assertRaises(ValueError):
                split_rx.plan(self.root, ("eth0", 14), ("eth1", 15))
            self.put(path, old)
        (self.root / "sys/class/net/eth0/queues/rx-1").mkdir()
        with self.assertRaises(ValueError):
            split_rx.plan(self.root, ("eth0", 14), ("eth1", 15))
        self.restored()

    @patch("split_rx.subprocess.run")
    def test_rps_drift_and_padded_mask(self, command):
        path = self.changes[-1][0]

        def child(args):
            self.put(path, "00000000,0000000c")
            split_rx.check(self.changes)
            self.put(path, "00000003")
            return split_rx.subprocess.CompletedProcess(args, 0)

        command.side_effect = child
        with self.assertRaisesRegex(OSError, "rps_cpus"):
            split_rx.run(self.changes, ["child"])
        self.restored()
