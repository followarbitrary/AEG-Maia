import tomllib
import unittest
from unittest.mock import patch

import h3_workers
import run


class WorkerComparisonTests(unittest.TestCase):
    def test_duration_override_applies_to_closed_and_fixed_rate_pairs(self):
        for override, expected in [(None, {0: 1950, 8000: 2750}), (6000, {0: 6000, 8000: 6000})]:
            with (self.subTest(ms=override), patch.dict(h3_workers.os.environ),
                  patch.object(h3_workers.os, "sched_getaffinity", create=True, return_value=set(range(4))),
                  patch.object(run, "server"), patch.object(run, "measure") as measure,
                  patch.object(h3_workers.Path, "read_text") as udp, patch("builtins.print")):
                def sockets():
                    _, text = run.server.call_args.kwargs["prepare"](None, "[modules.http]\n")
                    config = tomllib.loads(text)["modules"]["http"]
                    count = len(config.get("listeners", [])) + 1
                    return "header\n" + "".join(
                        f"0 0100007F:{9843+i:04X}\n" * config["http3_receive_queues"] for i in range(count)
                    )
                udp.side_effect = sockets
                measure.side_effect = lambda *a, **kw: dict(ok=1, h3_port_base=20000)
                h3_workers.compare([20000], False, override)
                self.assertEqual([call.args[4] for call in measure.call_args_list],
                                 [expected[c[3]] for _, c, _ in h3_workers.windows([20000])])

    def test_requires_fixed_ports_and_no_udp_or_client_errors(self):
        clean = dict(h3_port_base=20000, ok=1, errors=0, drain_errors=0, unsent=0,
                     UdpInErrors=0, UdpRcvbufErrors=0, UdpSndbufErrors=0)
        h3_workers.validate(clean, 20000)
        for key in ("errors", "drain_errors", "unsent", "UdpInErrors",
                    "UdpRcvbufErrors", "UdpSndbufErrors"):
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                h3_workers.validate({**clean, key: 1}, 20000)
        for sample in ({"failure": "setup"}, dict(clean, h3_port_base=20001),
                       {k: v for k, v in clean.items() if k != "h3_port_base"}):
            with self.assertRaises(RuntimeError):
                h3_workers.validate(sample, 20000)

    def test_topology_matches_the_declared_listener_and_queue_counts(self):
        for queues, listeners, upload, rate in h3_workers.CASES:
            _, text = run.config("off", False, 2, 2, streams=4, upload_bytes=upload)
            http = tomllib.loads(h3_workers.topology(text, queues, listeners))["modules"]["http"]
            self.assertEqual(http["http3_receive_queues"], queues)
            addresses = http["listen"] + [x["address"] for x in http.get("listeners", [])]
            self.assertEqual(addresses, [f"127.0.0.1:{9843 + i}" for i in range(listeners)])
            self.assertEqual(http["routes"][0].get("method", "GET"), "POST" if upload else "GET")
            self.assertEqual(rate == 8000, listeners == 32)

    def test_each_port_group_has_two_directions_of_each_pair(self):
        windows = list(h3_workers.windows([20000, 23000]))
        self.assertEqual(len(windows), 8 * len(h3_workers.CASES))
        for port in [20000, 23000]:
            for case in h3_workers.CASES:
                variants = [v for p, c, v in windows if c == case and p == port]
                self.assertEqual(variants[0], variants[-1])
                self.assertCountEqual(variants[:2], ["before", "after"])
                self.assertEqual(variants, variants[::-1])
