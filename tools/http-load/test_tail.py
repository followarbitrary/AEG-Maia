from collections import defaultdict
import contextlib
import csv
import io
import itertools
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import phases
import tail


class TailTests(unittest.TestCase):
    def test_four_rounds_balance_position_and_immediate_predecessor(self):
        orders = [tail.order(i, "focus") for i in range(4)]
        variants = {"before", "repeat", "phase", "optimized"}
        for group in [*orders, *zip(*orders)]:
            self.assertCountEqual(group, variants)
        adjacent = [pair for row in orders for pair in zip(row, row[1:])]
        self.assertCountEqual(adjacent, itertools.permutations(variants, 2))

    def test_coverage_reverses_each_pair(self):
        self.assertEqual(tail.order(0, "coverage"), ["before", "optimized"])
        self.assertEqual(tail.order(1, "coverage"), ["optimized", "before"])

    def test_suites_cover_each_protocol_method_and_load_once(self):
        focus = list(tail.cases("focus"))
        self.assertCountEqual(focus, [("h1", 4096, 0), ("h2", 0, 10000), ("h3", 0, 10000)])
        self.assertCountEqual(focus + list(tail.cases("coverage")),
                              itertools.product(("h1", "h2", "h3"), (0, 4096), (0, 10000)))

    def test_h3_tail_pairs_only_the_three_remaining_workloads(self):
        self.assertEqual(tail.cases("h3-tail"),
                         [("h3", 0, 0), ("h3", 4096, 0), ("h3", 4096, 10000)])
        for i in range(2):
            self.assertEqual(tail.order(i, "h3-tail"), tail.order(i, "coverage"))

    def test_contended_post_uses_identical_offered_work_and_swaps_order(self):
        self.assertEqual(tail.cases("h3-cpu"), [("h3", 4096, 0)])
        for i in range(2):
            self.assertEqual(tail.order(i, "h3-cpu"), tail.order(i, "coverage"))

    def test_cpu_competitors_stop_on_error(self):
        with patch("tail.subprocess.Popen") as spawn:
            process = spawn.return_value
            process.stdout.readline.return_value = b"ready\n"
            process.poll.return_value = None
            with self.assertRaisesRegex(RuntimeError, "measurement"):
                with tail.competitors(7, 1):
                    self.assertEqual(spawn.call_args.args[0][-1], "7")
                    raise RuntimeError("measurement")
            process.terminate.assert_called_once()
            process.wait.assert_called_once()

    def test_fixed_rate_backlog_columns_preserve_zeros_and_missing_values(self):
        components = {"serial_blocked_mean": 1.5, "pool_blocked_mean": 0, "ready_mean": 0.5}
        for old_client in (False, True):
            def measure(*args, **kwargs):
                rate = args[6]
                result = defaultdict(int, ok=10, rate=rate, scheduled=10)
                if rate:
                    result.update(unstarted_mean=2, in_flight_mean=4, backlog_mean=6)
                    if not old_client:
                        result.update(components)
                return result

            for suite in ("phases", "h3-tail"):
                with (
                    self.subTest(suite=suite, old_client=old_client),
                    patch("os.sched_getaffinity", return_value={0, 1, 2}, create=True),
                    patch("run.server", return_value=contextlib.nullcontext([1])),
                    patch("run.measure", side_effect=measure),
                    contextlib.redirect_stdout(io.StringIO()) as output,
                    contextlib.redirect_stderr(io.StringIO()),
                ):
                    if suite == "phases":
                        phases.compare(1, 1, 1, 10000)
                    else:
                        tail.compare(SimpleNamespace(suite=suite, first_round=1, rounds=1,
                                                     ms=1, competitors=0))
                    rows = list(csv.DictReader(io.StringIO(output.getvalue())))
                    self.assertTrue(rows)
                    for row in rows:
                        fixed = int(row["rate"]) > 0
                        self.assertEqual(row["backlog_mean"], "6" if fixed else "")
                        self.assertEqual(row["in_flight_mean"], "4" if fixed else "")
                        self.assertEqual(row["unstarted_mean"], "2" if fixed else "")
                        for key, value in components.items():
                            self.assertEqual(row[key], str(value) if fixed and not old_client else "")
