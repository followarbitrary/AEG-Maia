import contextlib
import io
import json
import subprocess
import unittest
from unittest.mock import patch

import curl_probe
import run


class LoadConfigTests(unittest.TestCase):
    def test_inline_uses_plain_http_without_proxy(self):
        for size, body in [(2, "ok"), (5, "xxxxx")]:
            with self.subTest(size=size):
                binary, text = run.config("inline", False, size, workers=2)
                self.assertEqual(binary, "load-default")
                self.assertIn("workers = 2\n", text)
                self.assertIn('version = "v1"', text)
                self.assertIn('path = "/bench"', text)
                self.assertIn(f'body = "{body}"', text)
                self.assertNotIn("proxy_", text)
                self.assertNotIn("tls", text)

    def test_h1_worker_pool(self):
        binary, text = run.config("h1", False, 1025, workers=4, pool=96)
        self.assertEqual(binary, "load-default")
        self.assertIn("workers = 4\n", text)
        self.assertIn("proxy_pool_max_idle = 96\n", text)
        self.assertIn('proxy_pass = "127.0.0.1:9844"', text)

    def test_tls_modes(self):
        for mode, version in [("tls", "v1"), ("h2", "v2"), ("on", "v3"), ("off", "v3")]:
            with self.subTest(mode=mode):
                binary, text = run.config(mode, True, 3)
                self.assertEqual(binary, "load-https")
                self.assertIn(f'version = "{version}"', text)
                self.assertIn('body = "xxx"', text)
                self.assertNotIn("max_streams_per_sec", text)

    def test_rate_override_applies_to_both_multiplexed_protocols(self):
        for mode in ("h2", "on", "off"):
            self.assertIn("max_streams_per_sec = 1000000", run.config(mode, False, 2)[1])

    @patch("sys.argv", ["probe", "--requests", "3", "--warmup", "2"])
    @patch("curl_probe.run_curl")
    def test_curl_early_exit_separates_missing_samples(self, proc):
        proc.return_value = subprocess.CompletedProcess([], 1, b" 0 000 0 0.02 7\n", b"reset")
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(curl_probe.main(), 1)
        row = json.loads(out.getvalue())
        self.assertEqual((row["errors"], row["missing"]), (0, 3))
        self.assertEqual((row["warmup_errors"], row["warmup_missing"]), (1, 1))

    def test_invalid_runners_rejected_before_starting(self):
        for flags in [
            ["--workers", "0"],
            ["--client-procs", "0"],
            ["--client-cpus", "1"],
            ["--isolate-cpus", "--client-cpus", "0"],
            ["--isolate-cpus", "--client-cpus", "3"],
            ["--origin-procs", "-1"],
            ["--client-procs", "1", "--curl-requests", "3", "--modes", "on"],
            ["--modes", "h2", "--streams", "65"],
            ["--pool", "1025"],
            ["--rate", "-1"],
            ["--stall-probe"],
            ["--rate", "1", "--stall-probe", "--modes", "on", "--curl-requests", "1"],
            ["--no-shaping", "--rtt", "0", "10"],
            ["--no-shaping", "--loss", "0.1"],
            ["--no-shaping", "--modes", "off", "--curl-requests", "1"],
            ["--rate", "1", "--curl-requests", "1", "--modes", "on"],
            ["--isolate-cpus", "--modes", "on", "--curl-requests", "1"],
            ["--origin-cpus", "1"],
            ["--isolate-cpus", "--origin-cpus", "0"],
            ["--h1-parser", "unknown"],
            ["--h1-head-bytes", "128"],
            ["--modes", "tls", "h2", "--h1-parser", "stdlib"],
            ["--modes", "off", "--h1-head-bytes", "1024"],
        ]:
            with self.subTest(flags=flags), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as exc:
                    run.parse_args(flags)
                self.assertEqual(exc.exception.code, 2)


class LoopbackTests(unittest.TestCase):
    @patch("stallprobe.monitor")
    @patch("run.counters", return_value={})
    @patch("run.sp.Popen")
    @patch("run.Path.read_text", return_value="VmRSS: 100 KiB")
    def test_probe_uses_go_start_and_includes_drain(self, read_text, popen, counters, monitor):
        client = popen.return_value.__enter__.return_value
        client.stdout.readline.side_effect = ["ready", "done"]
        client.returncode = 0
        client.communicate.return_value = (json.dumps(dict(
            errors=0, ok=1, start_unix_ns=1000000, elapsed_s=1.005,
            ge_50ms=0, slow_requests=[],
        )), "")
        monitor.return_value = contextlib.nullcontext(dict(
            offset_ns=0, offset_shift_us=0, cpus={
                2: dict(samples=10, cpu_us=5, intervals=[(1001000000, 1003000000)])
            },
        ))
        row = run.measure([9], "h1", 1, 1, 1000, 2, 1, shaping=False, stall_probe=True)
        self.assertIn("-stall-probe", popen.call_args.args[0])
        self.assertEqual(row["stall_probe"]["events"], [[2, 1000000, 1002000]])
        self.assertNotIn("failure", row)

    @patch("run.os.sched_getaffinity", return_value={2, 5, 7}, create=True)
    @patch("run.pin_process")
    @patch("run.counters", return_value={})
    @patch("run.server")
    @patch("run.sp.Popen")
    @patch("run.Path.read_text", return_value="VmRSS: 100 KiB")
    def test_inline_pins_only_two_roles_and_sends_h1_options(
        self, read_text, popen, server, counters, pin, affinity
    ):
        args = run.parse_args([
            "--no-shaping", "--modes", "inline", "--concurrency", "32", "--rounds", "1",
            "--h1-parser", "stdlib", "--h1-head-bytes", "1024", "--isolate-cpus",
        ])
        server.return_value = contextlib.nullcontext([9])
        client = popen.return_value.__enter__.return_value
        client.pid = 12
        client.stdout.readline.side_effect = ["ready", "done"]
        client.returncode = 0
        client.communicate.return_value = (
            '{"errors": 0, "ok": 5, "h1_parser": "stdlib", "h1_head_bytes": 1024}', ""
        )
        with contextlib.redirect_stdout(io.StringIO()) as out:
            run.run(args)
        row = json.loads(out.getvalue())
        self.assertEqual((row["mode"], row["streams"]), ("inline", 1))
        self.assertIsNone(row["pool"])
        self.assertIsNone(row["max_streams_per_sec"])
        self.assertIsNone(row["origin_procs"])
        self.assertEqual((row["h1_parser"], row["h1_head_bytes"]), ("stdlib", 1024))
        self.assertEqual(row["cpu_affinity"], {"workers": [2], "client": [5, 7], "origin": []})
        popen.assert_called_once()
        command = popen.call_args.args[0]
        self.assertEqual(command[command.index("-proto") + 1], "h1")
        self.assertEqual(command[command.index("-h1-parser") + 1], "stdlib")
        self.assertEqual(command[command.index("-h1-head-bytes") + 1], "1024")
        pin.assert_any_call(9, [2])
        pin.assert_any_call(12, [5, 7])

    @patch("run.sp.Popen")
    def test_mixed_modes_keep_h1_options_out_of_other_protocols(self, popen):
        args = run.parse_args([
            "--modes", "h1", "tls", "h2", "on", "--h1-parser", "stdlib", "--h1-head-bytes", "1024",
        ])
        popen.return_value.__enter__.return_value.stdout.readline.return_value = ""
        for proto in ("h1", "tls", "h2", "h3"):
            with self.subTest(proto=proto):
                run.measure([9], proto, 1, 1, 1000, 2, 0, h1_parser=args.h1_parser,
                            h1_head_bytes=args.h1_head_bytes)
                command = popen.call_args.args[0]
                self.assertEqual("-h1-parser" in command, proto == "h1")
                self.assertEqual("-h1-head-bytes" in command, proto == "h1")

    @patch("run.os.sched_getaffinity", return_value={2, 3, 4, 5, 6}, create=True)
    @patch("run.pin_process")
    @patch("run.counters", return_value={})
    @patch("run.sp.Popen")
    def test_early_eof_restores_shared_origin(self, popen, counters, pin, affinity):
        client = popen.return_value.__enter__.return_value
        client.stdout.readline.side_effect = ["ready", ""]
        plan = run.cpu_plan(1, affinity.return_value)
        sample = run.measure([9], "h1", 32, 1, 1000, 2, 0, plan=plan, origin_pid=17)
        self.assertEqual(sample, {"failure": "measurement"})
        pin.assert_any_call(17, [5, 6])
        pin.assert_called_with(17, affinity.return_value)

    def test_isolate_cpus_uses_allowed_ids_and_keeps_go_roles_separate(self):
        args = run.parse_args(["--no-shaping", "--isolate-cpus", "--workers", "2"])
        self.assertTrue(args.isolate_cpus)
        self.assertEqual((args.client_procs, args.origin_procs), (2, 2))
        self.assertFalse(run.parse_args([]).isolate_cpus)
        self.assertEqual(
            run.cpu_plan(args.workers, {9, 2, 8, 11, 7, 5}),
            {"workers": [2, 5], "client": [7, 8], "origin": [9, 11]},
        )
        with self.assertRaisesRegex(ValueError, "at least 6"):
            run.cpu_plan(2, range(5))

    def test_four_cpu_proxy_isolation_keeps_two_cpus_for_client(self):
        args = run.parse_args(["--no-shaping", "--isolate-cpus", "--origin-cpus", "1"])
        self.assertEqual(
            run.cpu_plan(1, {8, 3, 10, 4}, args.origin_cpus),
            {"workers": [3], "client": [4, 8], "origin": [10]},
        )
        with self.assertRaisesRegex(ValueError, "at least 5"):
            run.cpu_plan(2, range(4), args.origin_cpus)

    def test_single_p_affinity_and_explicit_two_cpu_control(self):
        flags = ["--isolate-cpus", "--client-procs", "1"]
        args = run.parse_args(flags)
        self.assertEqual(args.client_cpus, 1)
        self.assertEqual(
            run.cpu_plan(1, {4, 8}, 0, args.client_cpus),
            {"workers": [4], "client": [8], "origin": []},
        )
        self.assertEqual(
            run.cpu_plan(1, {3, 7, 9}, 1, args.client_cpus),
            {"workers": [3], "client": [7], "origin": [9]},
        )
        with self.assertRaisesRegex(ValueError, "at least 3"):
            run.cpu_plan(1, {3, 9}, 1, args.client_cpus)
        control = run.parse_args(flags + ["--client-cpus", "2"])
        self.assertEqual((control.client_procs, control.client_cpus), (1, 2))
        self.assertEqual(
            run.cpu_plan(1, {4, 8, 12}, 0, control.client_cpus),
            {"workers": [4], "client": [8, 12], "origin": []},
        )
        self.assertEqual(run.parse_args(["--isolate-cpus", "--client-procs", "4"]).client_cpus, 2)

    @patch("run.os.sched_getaffinity", create=True)
    @patch("run.os.sched_setaffinity", create=True)
    @patch("run.os.listdir", return_value=["17", "23"])
    def test_pin_process_checks_every_thread(self, tasks, set_mask, get_mask):
        get_mask.return_value = {3, 5}
        run.pin_process(17, [3, 5])
        self.assertEqual({call.args[0] for call in set_mask.call_args_list}, {17, 23})
        self.assertEqual({call.args[0] for call in get_mask.call_args_list}, {17, 23})
        tasks.assert_called_with("/proc/17/task")
        get_mask.return_value = {3}
        with self.assertRaisesRegex(RuntimeError, "affinity"):
            run.pin_process(17, [3, 5])

    def test_default_shaping_unchanged(self):
        args = run.parse_args([])
        self.assertFalse(args.no_shaping)
        self.assertEqual(args.rtt, [0, 10, 50])
        self.assertEqual(args.loss, [0, 0.1, 1])

    def test_no_shaping_defaults_and_explicit_zero(self):
        for flags in [[], ["--rtt", "0"], ["--loss", "0"], ["--rtt", "0", "--loss", "0"]]:
            with self.subTest(flags=flags):
                args = run.parse_args(["--no-shaping", *flags])
                self.assertEqual((args.rtt, args.loss), ([0], [0]))

    @patch("run.shape")
    @patch("run.sp.check_output")
    @patch("run.server")
    @patch("run.sp.Popen")
    @patch("run.Path.read_text")
    def test_loopback_preserves_snmp_without_qdisc(self, read_text, popen, server, tc, shape):
        args = run.parse_args(
            [
                "--no-shaping", "--modes", "h1", "--concurrency", "1", "--rounds", "1",
                "--client-procs", "1", "--origin-procs", "2",
            ]
        )
        server.return_value = contextlib.nullcontext([1])
        popen.return_value.stdout.readline.return_value = b"ready\n"
        client = popen.return_value.__enter__.return_value
        client.stdout.readline.side_effect = ["ready", "done"]
        client.returncode = 0
        client.communicate.return_value = ('{"errors": 0, "ok": 1}', "")
        read_text.side_effect = [
            "Tcp: ActiveOpens\nTcp: 10", "100", "0 " * 16,
            "Tcp: ActiveOpens\nTcp: 17", "112", "0 " * 16,
            "VmRSS: 100 KiB",
        ]
        with (
            patch("run.os.sysconf", return_value=100, create=True),
            contextlib.redirect_stdout(io.StringIO()) as output,
        ):
            run.run(args)
        row = json.loads(output.getvalue())
        self.assertIs(row["shaping"], False)
        self.assertNotIn("cpu_affinity", row)
        self.assertEqual((row["client_procs"], row["origin_procs"]), (1, 2))
        # The original client accepts neither new flag and reports neither field.
        self.assertNotIn("-h1-parser", popen.call_args.args[0])
        self.assertNotIn("-h1-head-bytes", popen.call_args.args[0])
        self.assertNotIn("-stall-probe", popen.call_args.args[0])
        self.assertNotIn("stall_probe", row)
        self.assertEqual((row["h1_parser"], row["h1_head_bytes"]), ("stdlib", 40))
        origin_env, client_env = (call.kwargs["env"] for call in popen.call_args_list)
        self.assertEqual(origin_env["GOMAXPROCS"], "2")
        self.assertEqual(client_env["GOMAXPROCS"], "1")
        self.assertEqual(row["TcpActiveOpens"], 7)
        self.assertEqual(row["cpu_ns"], 12)
        self.assertNotIn("failure", row)
        self.assertNotIn("up_packets", row)
        shape.assert_not_called()
        tc.assert_not_called()
